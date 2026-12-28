package dev.piko.shared.data

import dev.piko.shared.log.PikoLog
import dev.piko.shared.state.ShareTreeDataSource
import dev.piko.shared.work.PikoDurableStore
import io.github.nihildigit.pikpak.FileStat
import io.github.nihildigit.pikpak.shareIdFromUrl
import kotlin.time.Clock
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext

/**
 * Lightweight on-demand incremental updater ("Option B") for reference-saved PikPak share links.
 *
 * Given a target folder in [AccountVaultLedger] and one of its recorded PikPak share links:
 * 1. Reads the existing local virtual folder skeleton and compact 128-bit `(gcid, size)` +
 *    `(parentFolderId, name, size)` fingerprints directly from SQLite.
 * 2. Streams pages from the live PikPak share via [ShareTreeDataSource] (respecting cancellation).
 * 3. Appends ONLY newly discovered files (never deleting or altering existing references so old
 *    files remain playable even if removed from the remote share).
 * 4. Lazily creates missing virtual subfolders only when at least one new file belongs there,
 *    preserving the share's relative path and avoiding double-nesting when the share has a single
 *    root folder matching [targetFolderName].
 * 5. Commits in bounded batches (`<= 1,000` ops per batch) via [AccountVaultLedger.applyLocalOpsWithReport],
 *    automatically queueing cloud replication via `VaultOpsSync`.
 */
object VaultShareIncrementalSync {

    private const val TAG = "VaultShareSync"
    private const val MAX_OPS_PER_BATCH = 2_000
    private const val DEFAULT_CONCURRENCY = 6
    private const val MAX_CONCURRENCY = 8
    private const val PIPELINE_CAPACITY = 2

    data class DetectedShareSource(
        val shareId: String,
        val canonicalUrl: String,
        val rawUrl: String,
        val existingFileCount: Int,
        val savedPassCode: String,
    )

    data class SyncProgress(
        val foldersScanned: Int,
        val filesScanned: Int,
        val addedFolders: Int,
        val addedFiles: Int,
        val skippedFiles: Int,
        val currentFolderName: String,
    )

    data class SyncOutcome(
        val shareId: String,
        val shareTitle: String,
        val foldersScanned: Int,
        val filesScanned: Int,
        val addedFolders: Int,
        val addedFiles: Int,
        val skippedFiles: Int,
        val batchesCommitted: Int,
        val touchedFolders: Set<String>,
    )

    /**
     * Scans SQLite aggregates under [folderId] and returns all distinct PikPak share links found
     * on active reference files, sorted by file count descending.
     */
    suspend fun discoverShareSources(
        ledger: AccountVaultLedger,
        folderId: String,
    ): List<DetectedShareSource> = withContext(Dispatchers.Default) {
        val (_, countsByFolder) = ledger.readSubtreeFolderSkeletonAndSourceCounts(folderId)
        val countByShareId = LinkedHashMap<String, Int>()
        val rawByShareId = LinkedHashMap<String, String>()
        for ((_, sourceMap) in countsByFolder) {
            for ((rawSrc, count) in sourceMap) {
                val trimmed = rawSrc.trim()
                if (trimmed.isEmpty() || count <= 0) continue
                val shareId = shareIdFromUrl(trimmed)?.takeIf { it.isNotBlank() } ?: continue
                countByShareId[shareId] = (countByShareId[shareId] ?: 0) + count
                if (shareId !in rawByShareId) {
                    rawByShareId[shareId] = trimmed
                }
            }
        }
        countByShareId.entries
            .sortedByDescending { it.value }
            .map { (shareId, count) ->
                val raw = rawByShareId.getValue(shareId)
                val remembered = ledger.getSharePassCode(shareId).orEmpty()
                val embedded = extractPassCodeFromUrl(raw).orEmpty()
                DetectedShareSource(
                    shareId = shareId,
                    canonicalUrl = "https://mypikpak.com/s/$shareId",
                    rawUrl = raw,
                    existingFileCount = count,
                    savedPassCode = remembered.ifBlank { embedded },
                )
            }
    }

    /**
     * Traverses the remote PikPak share [shareId] and incrementally adds any files not yet present
     * under [targetFolderId] into [ledger].
     */
    suspend fun syncShareIntoFolder(
        ledger: AccountVaultLedger,
        account: String,
        dataSource: ShareTreeDataSource,
        targetFolderId: String,
        targetFolderName: String,
        shareId: String,
        passCode: String = "",
        sourceUrl: String = "https://mypikpak.com/s/$shareId",
        concurrency: Int = DEFAULT_CONCURRENCY,
        nowMs: () -> Long = { Clock.System.now().toEpochMilliseconds() },
        onProgress: (SyncProgress) -> Unit = {},
    ): Result<SyncOutcome> = withContext(Dispatchers.Default) {
        runSuspendCatching {
            val cleanShareId = shareId.trim()
            require(cleanShareId.isNotEmpty()) { "shareId must not be blank" }
            val cleanPassCode = passCode.trim().ifBlank {
                ledger.getSharePassCode(cleanShareId).orEmpty().ifBlank {
                    extractPassCodeFromUrl(sourceUrl).orEmpty()
                }
            }

            // 1. Probe share root (throws ShareUnavailableException(needsPassCode=true) if passcode needed).
            val info = dataSource.shareInfo(cleanShareId, cleanPassCode).getOrThrow()
            if (cleanPassCode.isNotBlank()) {
                ledger.saveSharePassCode(cleanShareId, cleanPassCode)
            }
            val passCodeToken = info.passCodeToken
            val shareTitle = info.title.ifBlank {
                info.files.singleOrNull()?.takeIf { it.isFolder && info.nextPageToken.isEmpty() }?.name.orEmpty()
            }.ifBlank { cleanShareId }

            // 2. Build compact local dedup index directly from SQLite.
            val gcidSizeSet = CompactHash128Set()
            val folderNameSizeSet = CompactHash128Set()
            val childFolderByParentAndName = HashMap<String, HashMap<String, String>>()
            val folders = ledger.readSubtreeFoldersAndStreamActiveFiles(targetFolderId) { parentId, name, size, gcid ->
                val gcidUpper = gcid.trim().uppercase()
                if (gcidUpper.isNotEmpty()) {
                    gcidSizeSet.add(fingerprint128("$gcidUpper:$size"))
                }
                folderNameSizeSet.add(fingerprint128("$parentId\u0000$name\u0000$size"))
            }
            for (f in folders) {
                childFolderByParentAndName
                    .getOrPut(f.parentFolderId) { HashMap() }[f.name] = VirtualVaultLocation.of(f.nodeId)
            }

            // 3. Load all root pages so we can perform smart single-root alignment cleanly.
            val rootEntries = ArrayList<FileStat>(info.files.size)
            rootEntries.addAll(info.files)
            var rootNextToken = info.nextPageToken
            while (rootNextToken.isNotEmpty()) {
                currentCoroutineContext().ensureActive()
                val page = dataSource.shareFolderPage(cleanShareId, passCodeToken, "", rootNextToken).getOrThrow()
                rootEntries.addAll(page.files)
                rootNextToken = page.nextPageToken
            }

            // If the share has a single root folder matching targetFolderName (and targetFolderId does
            // not already contain a subfolder with that same name), align that single root folder to
            // targetFolderId directly to avoid double-nesting (`Series/Series/...`).
            val existingTopNames = childFolderByParentAndName[targetFolderId]?.keys.orEmpty()
            val stripSingleRoot = rootEntries.size == 1 &&
                rootEntries[0].isFolder &&
                rootEntries[0].name == targetFolderName &&
                rootEntries[0].name !in existingTopNames

            data class RemoteFolderTask(
                val remoteFolderId: String,
                val relativePath: List<String>,
                val displayName: String,
                val preloadedEntries: List<FileStat>? = null,
            )

            val queue = ArrayDeque<RemoteFolderTask>()
            val visitedRemoteFolders = HashSet<String>()
            if (stripSingleRoot) {
                val rootFolder = rootEntries[0]
                visitedRemoteFolders.add(rootFolder.id)
                queue.addLast(RemoteFolderTask(rootFolder.id, emptyList(), rootFolder.name))
            } else {
                visitedRemoteFolders.add("")
                queue.addLast(RemoteFolderTask("", emptyList(), shareTitle, preloadedEntries = rootEntries))
            }

            val canonicalSource = sourceUrl.trim().ifBlank { "https://mypikpak.com/s/$cleanShareId" }
            val effectiveConcurrency = concurrency.coerceIn(1, MAX_CONCURRENCY)
            val pendingOps = ArrayList<VaultOp>(MAX_OPS_PER_BATCH)
            val touchedFolders = LinkedHashSet<String>()
            var timestamp = nowMs()
            var foldersScanned = 0
            var filesScanned = 0
            var addedFolders = 0
            var addedFiles = 0
            var skippedFiles = 0
            var batchesCommitted = 0

            fun ensureLocalFolderPath(relativePath: List<String>): String {
                var currentParent = targetFolderId
                for (segment in relativePath) {
                    val children = childFolderByParentAndName.getOrPut(currentParent) { HashMap() }
                    val existing = children[segment]
                    if (existing != null) {
                        currentParent = existing
                    } else {
                        val nodeId = PikoDurableStore.randomHexId(8)
                        val vId = VirtualVaultLocation.of(nodeId)
                        pendingOps += VaultOp.UpsertFolder(
                            nodeId = nodeId,
                            parentFolderId = currentParent,
                            name = segment,
                            createdAt = timestamp++,
                        )
                        children[segment] = vId
                        addedFolders++
                        currentParent = vId
                    }
                }
                return currentParent
            }

            fun reportProgress(folderName: String) {
                onProgress(
                    SyncProgress(
                        foldersScanned = foldersScanned,
                        filesScanned = filesScanned,
                        addedFolders = addedFolders,
                        addedFiles = addedFiles,
                        skippedFiles = skippedFiles,
                        currentFolderName = folderName,
                    ),
                )
            }

            suspend fun fetchAllPagesOfFolder(task: RemoteFolderTask): Pair<RemoteFolderTask, List<FileStat>> {
                currentCoroutineContext().ensureActive()
                if (task.preloadedEntries != null) {
                    return task to task.preloadedEntries
                }
                val collected = ArrayList<FileStat>()
                var nextToken = ""
                var firstPage = true
                while (firstPage || nextToken.isNotEmpty()) {
                    currentCoroutineContext().ensureActive()
                    val page = dataSource.shareFolderPage(cleanShareId, passCodeToken, task.remoteFolderId, nextToken).getOrThrow()
                    collected.addAll(page.files)
                    nextToken = page.nextPageToken
                    firstPage = false
                }
                return task to collected
            }

            reportProgress(shareTitle)

            // Bounded producer-consumer pipeline: concurrent folder wave fetches overlap with SQLite
            // batch commits while keeping single-threaded deterministic mutation of dedup/folder maps.
            coroutineScope {
                val commitChannel = Channel<Pair<List<VaultOp>, Long>>(capacity = PIPELINE_CAPACITY)
                val writer = async {
                    val writtenTouched = LinkedHashSet<String>()
                    var count = 0
                    for ((chunk, batchTs) in commitChannel) {
                        currentCoroutineContext().ensureActive()
                        val report = ledger.applyLocalOpsWithReport(account, chunk, nowMs = batchTs).getOrThrow()
                        writtenTouched += report.touchedFolders
                        count++
                    }
                    count to writtenTouched
                }

                suspend fun flushPendingOps() {
                    if (pendingOps.isEmpty()) return
                    val chunk = pendingOps.toList()
                    pendingOps.clear()
                    commitChannel.send(chunk to timestamp++)
                }

                try {
                    while (queue.isNotEmpty()) {
                        currentCoroutineContext().ensureActive()
                        val wave = ArrayList<RemoteFolderTask>(effectiveConcurrency)
                        while (wave.size < effectiveConcurrency && queue.isNotEmpty()) {
                            wave += queue.removeFirst()
                        }

                        val fetchedWave = if (wave.size <= 1) {
                            listOf(fetchAllPagesOfFolder(wave[0]))
                        } else {
                            wave.map { task ->
                                async { fetchAllPagesOfFolder(task) }
                            }.awaitAll()
                        }

                        for ((task, entries) in fetchedWave) {
                            foldersScanned++
                            var existingLocalDest: String? = targetFolderId
                            for (segment in task.relativePath) {
                                existingLocalDest = existingLocalDest?.let { childFolderByParentAndName[it]?.get(segment) }
                            }

                            for (stat in entries) {
                                if (stat.isFolder) {
                                    if (visitedRemoteFolders.add(stat.id)) {
                                        queue.addLast(
                                            RemoteFolderTask(
                                                remoteFolderId = stat.id,
                                                relativePath = task.relativePath + stat.name,
                                                displayName = stat.name,
                                            ),
                                        )
                                    }
                                } else {
                                    filesScanned++
                                    val gcid = stat.hash.trim()
                                    if (gcid.isEmpty()) {
                                        skippedFiles++
                                        continue
                                    }
                                    val gcidFp = fingerprint128("${gcid.uppercase()}:${stat.sizeBytes}")
                                    if (gcidSizeSet.contains(gcidFp)) {
                                        skippedFiles++
                                        continue
                                    }
                                    if (existingLocalDest != null) {
                                        val pathFp = fingerprint128("$existingLocalDest\u0000${stat.name}\u0000${stat.sizeBytes}")
                                        if (folderNameSizeSet.contains(pathFp)) {
                                            skippedFiles++
                                            continue
                                        }
                                    }

                                    val destFolderId = existingLocalDest ?: ensureLocalFolderPath(task.relativePath).also {
                                        existingLocalDest = it
                                    }
                                    val meta = VaultMediaMeta.fromFileStat(stat).takeUnless { it.isEmpty }
                                    val createdAt = timestamp++
                                    pendingOps += VaultOp.UpsertFile(
                                        nodeId = PikoDurableStore.randomHexId(8),
                                        parentFolderId = destFolderId,
                                        name = stat.name,
                                        size = stat.sizeBytes,
                                        gcid = gcid,
                                        source = canonicalSource,
                                        meta = meta,
                                        createdAt = createdAt,
                                    )
                                    gcidSizeSet.add(gcidFp)
                                    folderNameSizeSet.add(fingerprint128("$destFolderId\u0000${stat.name}\u0000${stat.sizeBytes}"))
                                    addedFiles++

                                    if (pendingOps.size >= MAX_OPS_PER_BATCH) {
                                        flushPendingOps()
                                        reportProgress(task.displayName)
                                    }
                                }
                            }
                            reportProgress(task.displayName)
                        }
                    }
                    flushPendingOps()
                } finally {
                    commitChannel.close()
                }

                val (writtenBatches, writtenTouched) = writer.await()
                batchesCommitted = writtenBatches
                touchedFolders += writtenTouched
            }

            reportProgress(shareTitle)

            PikoLog.i(
                TAG,
                "Incremental share sync finished: share=${maskShareId(cleanShareId)}, foldersScanned=$foldersScanned, " +
                    "filesScanned=$filesScanned, addedFiles=$addedFiles, addedFolders=$addedFolders, " +
                    "skippedFiles=$skippedFiles, batches=$batchesCommitted",
            )

            SyncOutcome(
                shareId = cleanShareId,
                shareTitle = shareTitle,
                foldersScanned = foldersScanned,
                filesScanned = filesScanned,
                addedFolders = addedFolders,
                addedFiles = addedFiles,
                skippedFiles = skippedFiles,
                batchesCommitted = batchesCommitted,
                touchedFolders = touchedFolders,
            )
        }
    }

    internal fun extractPassCodeFromUrl(url: String): String? {
        val query = url.substringAfter('?', "").substringBefore('#')
        if (query.isNotEmpty()) {
            for (part in query.split('&')) {
                val eq = part.indexOf('=')
                if (eq <= 0) continue
                val key = part.substring(0, eq).lowercase()
                if (key == "pwd" || key == "pass_code" || key == "passcode" || key == "code") {
                    val value = part.substring(eq + 1).trim()
                    if (value.isNotEmpty()) return value
                }
            }
        }
        return null
    }

    private fun maskShareId(id: String): String = if (id.length <= 6) "***" else "${id.take(4)}…"

    private data class Hash128(val lo: Long, val hi: Long)

    private fun fingerprint128(text: String): Hash128 {
        var h1 = -3750763034362895579L // FNV-1a 64 offset basis
        var h2 = 0x9E3779B97F4A7C15UL.toLong()
        for (i in 0 until text.length) {
            val c = text[i].code.toLong()
            h1 = (h1 xor c) * 1099511628211L
            h2 = ((h2 shl 7) or (h2 ushr 57)) xor (c * -7046029254386353131L)
            h2 *= 0x517CC1B727220A95L
        }
        // Avoid (0L, 0L) sentinel used for empty slots in CompactHash128Set.
        if (h1 == 0L && h2 == 0L) h1 = 1L
        return Hash128(h1, h2)
    }

    /**
     * Primitive open-addressing 128-bit hash set (~24 bytes per live entry at 67% load factor) so
     * deduplicating hundreds of thousands of `(gcid, size)` entries never creates String/Box churn.
     */
    private class CompactHash128Set(initialCapacity: Int = 256) {
        private var keysLo = LongArray(nextPow2(initialCapacity))
        private var keysHi = LongArray(keysLo.size)
        private var size = 0

        fun contains(fp: Hash128): Boolean {
            val mask = keysLo.size - 1
            var idx = (fp.lo xor (fp.lo ushr 32)).toInt() and mask
            while (true) {
                val lo = keysLo[idx]
                val hi = keysHi[idx]
                if (lo == 0L && hi == 0L) return false
                if (lo == fp.lo && hi == fp.hi) return true
                idx = (idx + 1) and mask
            }
        }

        fun add(fp: Hash128): Boolean {
            if ((size + 1) * 3 >= keysLo.size * 2) {
                rehash(keysLo.size * 2)
            }
            val mask = keysLo.size - 1
            var idx = (fp.lo xor (fp.lo ushr 32)).toInt() and mask
            while (true) {
                val lo = keysLo[idx]
                val hi = keysHi[idx]
                if (lo == 0L && hi == 0L) {
                    keysLo[idx] = fp.lo
                    keysHi[idx] = fp.hi
                    size++
                    return true
                }
                if (lo == fp.lo && hi == fp.hi) return false
                idx = (idx + 1) and mask
            }
        }

        private fun rehash(newCapacity: Int) {
            val oldLo = keysLo
            val oldHi = keysHi
            val nextLo = LongArray(newCapacity)
            val nextHi = LongArray(newCapacity)
            val mask = newCapacity - 1
            for (i in oldLo.indices) {
                val lo = oldLo[i]
                val hi = oldHi[i]
                if (lo == 0L && hi == 0L) continue
                var idx = (lo xor (lo ushr 32)).toInt() and mask
                while (nextLo[idx] != 0L || nextHi[idx] != 0L) {
                    idx = (idx + 1) and mask
                }
                nextLo[idx] = lo
                nextHi[idx] = hi
            }
            keysLo = nextLo
            keysHi = nextHi
        }

        private companion object {
            fun nextPow2(n: Int): Int {
                var v = n.coerceAtLeast(16) - 1
                v = v or (v ushr 1)
                v = v or (v ushr 2)
                v = v or (v ushr 4)
                v = v or (v ushr 8)
                v = v or (v ushr 16)
                return v + 1
            }
        }
    }
}
