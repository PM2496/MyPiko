package dev.piko.shared.sync

import dev.piko.shared.data.AccountVaultLedger
import dev.piko.shared.data.CheckpointExportResult
import dev.piko.shared.data.DriveChange
import dev.piko.shared.data.PikoClientProvider
import dev.piko.shared.data.PikoDriveRepository
import dev.piko.shared.data.VaultBatchSyncState
import dev.piko.shared.data.VaultOpBatch
import dev.piko.shared.data.createOrClaimFolder
import dev.piko.shared.data.isPikPakDuplicateNameError
import dev.piko.shared.data.runSuspendCatching
import dev.piko.shared.log.PikoLog
import dev.piko.shared.log.logFailure
import dev.piko.shared.memory.currentHeapUsageSnapshot
import io.github.nihildigit.pikpak.ApiRequestPriority
import io.github.nihildigit.pikpak.FileStat
import io.github.nihildigit.pikpak.PikPakClient
import io.github.nihildigit.pikpak.PikPakException
import io.github.nihildigit.pikpak.PikPakHash
import io.github.nihildigit.pikpak.TaskPhase
import io.github.nihildigit.pikpak.batchDelete
import io.github.nihildigit.pikpak.listFiles
import io.github.nihildigit.pikpak.withApiPriority
import kotlin.random.Random
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory

enum class VaultOpsSyncOutcome {
    COMPLETE,
    PENDING_RETRY,
    SPACE_FULL,
    SKIPPED,
}

/**
 * Multi-head causal replication of [AccountVaultLedger] batches under `.piko/vault-ops/`.
 *
 * Streams checkpoint snapshots directly to/from disk files (download, parse, digest verification,
 * export, and multipart upload all operate in O(1) Java heap regardless of tree size), skips
 * already-applied remote snapshots without re-downloading, and pulls incremental op-batches in
 * causal order using bounded memory windows with bounded concurrency and durable SQLite commits.
 */
class VaultOpsSync(
    private val clients: PikoClientProvider,
    private val driveRepo: PikoDriveRepository,
    private val scope: CoroutineScope,
    private val enabled: Flow<Boolean>,
    private val pushDelayMs: Long = DEFAULT_PUSH_DELAY_MS,
    private val compactionThreshold: Int = DEFAULT_COMPACTION_THRESHOLD,
    private val pullChunkMaxBatches: Int = DEFAULT_PULL_CHUNK_MAX_BATCHES,
    private val pullChunkMaxBytes: Long = DEFAULT_PULL_CHUNK_MAX_BYTES,
    private val pullConcurrency: Int = DEFAULT_PULL_CONCURRENCY,
    private val maxCompactionNodes: Int? = null,
    private val useGzipSnapshots: Boolean = true,
    private val autoMigrateUncompressedSnapshot: Boolean = (compactionThreshold == DEFAULT_COMPACTION_THRESHOLD),
) {
    private val syncLock = Mutex()
    private val vaultOpsFolderByAccount = HashMap<String, String>()
    private val folderMapLock = dev.piko.shared.util.PikoLock()
    private val sessionTempTag = Random.nextLong().toULong().toString(16).take(8)
    private var syncRoundCounter: Long = 0L
    private val compactionFailedByAccount = HashMap<String, TimeMark>()

    private data class SnapshotFileKey(
        val logicalClock: Long,
        val actorId: String,
        val digestPrefix: String,
    )

    private data class CandidateOrderKey(
        val actorId: String,
        val actorSeq: Long,
        val createdTime: String,
        val name: String,
    ) : Comparable<CandidateOrderKey> {
        override fun compareTo(other: CandidateOrderKey): Int {
            val a = actorId.compareTo(other.actorId)
            if (a != 0) return a
            val s = actorSeq.compareTo(other.actorSeq)
            if (s != 0) return s
            val t = createdTime.compareTo(other.createdTime)
            if (t != 0) return t
            return name.compareTo(other.name)
        }
    }

    @OptIn(FlowPreview::class)
    fun start() {
        val ledger = driveRepo.vaultLedger ?: return
        val readyFlow = driveRepo.durableStore?.readyState
        scope.launch {
            val activeSyncClient = if (readyFlow != null) {
                combine(clients.currentClient, enabled, readyFlow) { client, on, ready ->
                    client?.takeIf { on && ready?.account == it.account }
                }
            } else {
                combine(clients.currentClient, enabled) { client, on -> client?.takeIf { on } }
            }
            activeSyncClient
                .distinctUntilChanged { a, b -> a === b }
                .collectLatest { client ->
                    if (client == null) return@collectLatest
                    val account = client.account
                    syncWithRetry(client)
                    val outboxSignal = ledger.projection
                        .filter { it.account == account && (it.unsyncedCount > 0 || it.unmaterializedCount > 0) && it.syncState != VaultBatchSyncState.SPACE_FULL }
                        .map { it.unsyncedCount to it.unmaterializedCount }
                        .distinctUntilChanged()
                        .map { account }
                    merge(
                        ledger.localBatchSignal.filter { it == account },
                        outboxSignal,
                    )
                        .debounce(pushDelayMs)
                        .collect {
                            if (enabled.first() && clients.currentClient.value === client) {
                                syncWithRetry(client)
                            }
                        }
                }
        }
    }

    private suspend fun syncWithRetry(client: PikPakClient) {
        var attempt = 0
        while (attempt < MAX_AUTO_RETRIES && clients.currentClient.value === client && enabled.first()) {
            val outcome = syncClient(client).getOrDefault(VaultOpsSyncOutcome.PENDING_RETRY)
            if (outcome != VaultOpsSyncOutcome.PENDING_RETRY) return
            delay(pushDelayMs shl attempt.coerceAtMost(3))
            attempt++
        }
    }

    suspend fun syncIfEnabled(): Boolean {
        if (!enabled.first()) return false
        return syncNow()
    }

    suspend fun syncNow(): Boolean {
        val client = clients.currentClient.value ?: return false
        val outcome = syncClient(client).getOrNull() ?: return false
        return outcome == VaultOpsSyncOutcome.COMPLETE
    }

    suspend fun syncAccount(expectedAccount: String): Result<VaultOpsSyncOutcome> {
        val client = clients.currentClient.value?.takeIf { it.account == expectedAccount }
            ?: return Result.failure(SyncAccountSwitchedException())
        return syncClient(client)
    }

    private suspend fun syncClient(boundClient: PikPakClient): Result<VaultOpsSyncOutcome> = syncLock.withLock {
        val ledger = driveRepo.vaultLedger ?: return@withLock Result.success(VaultOpsSyncOutcome.COMPLETE)
        if (clients.currentClient.value !== boundClient) {
            return@withLock Result.failure(SyncAccountSwitchedException())
        }
        runSuspendCatching {
            withApiPriority(ApiRequestPriority.BACKGROUND) {
                runSyncCycle(boundClient, ledger)
            }
        }.onFailure { err ->
            if (err !is SyncAccountSwitchedException && err !is CancellationException) {
                PikoLog.w(TAG, "Vault-ops sync cycle failed: ${err::class.simpleName} (heap=${heapSummary()})", err)
            }
        }
    }

    private suspend fun runSyncCycle(boundClient: PikPakClient, ledger: AccountVaultLedger): VaultOpsSyncOutcome {
        val round = ++syncRoundCounter
        val cycleMark = TimeSource.Monotonic.markNow()
        val account = boundClient.account
        requireBoundClient(boundClient)
        val hasUnsyncedBefore = ledger.hasUnsyncedBatches(account)
        val folderId = try {
            resolveVaultOpsFolder(boundClient, createIfNeeded = hasUnsyncedBefore)
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (err: Throwable) {
            if (isSpaceNotEnough(err)) {
                PikoLog.w(TAG, "Cloud storage full while creating .piko/vault-ops folder; keeping local reference tree intact")
                ledger.markAllUnsyncedBatchesSpaceFull(account)
                return VaultOpsSyncOutcome.SPACE_FULL
            }
            throw err
        }
        requireBoundClient(boundClient)

        var hadPullGap = false
        val remoteByBatchId = HashMap<String, FileStat>()
        var remoteListing: List<FileStat> = emptyList()
        var totalDecoded = 0
        var totalInserted = 0
        var totalPromoted = 0
        var totalChunksCommitted = 0
        var candidatesCount = 0
        val duplicateCoveredOps = ArrayList<Pair<String, String>>()

        if (folderId != null) {
            val listMark = TimeSource.Monotonic.markNow()
            remoteListing = runSuspendCatching { boundClient.listFiles(folderId) }.getOrElse { err ->
                invalidateCachedFolder(account)
                throw err
            }
            requireBoundClient(boundClient)

            // 1. Apply/merge all unapplied verified COMPLETE checkpoint snapshots (newest first).
            //    Accepts both compressed `.json.gz` and legacy plaintext `.json` snapshots.
            val snapshotFiles = remoteListing.filter(::isCompleteSnapshotFile)
                .sortedWith(CANONICAL_SNAPSHOT_ORDER.reversed())

            for (snapFile in snapshotFiles) {
                requireBoundClient(boundClient)
                val key = parseSnapshotFileName(snapFile.name)
                if (key != null && ledger.isRemoteSnapshotApplied(
                        account = account,
                        remoteFileId = snapFile.id,
                        remoteFileName = snapFile.name,
                        remoteSizeBytes = snapFile.sizeBytes,
                        remoteContentHash = snapFile.hash,
                        logicalClock = key.logicalClock,
                        actorId = key.actorId,
                        digestPrefix = key.digestPrefix,
                    )
                ) {
                    PikoLog.d(
                        TAG,
                        "VaultOpsSync[#$round] snapshot skipped (already applied, size=${snapFile.sizeBytes}B, listMs=${listMark.elapsedNow().inWholeMilliseconds}, heap=${heapSummary()})",
                    )
                    continue
                }
                val snapMark = TimeSource.Monotonic.markNow()
                val tmpSnap = newTempSnapshotPath("pull", gzip = snapFile.name.endsWith(GZIP_SNAPSHOT_SUFFIX))
                try {
                    val downloadedBytes = downloadRemoteToFile(boundClient, snapFile.id, tmpSnap)
                        .logFailure(TAG, "Failed to download vault snapshot")
                        .getOrNull()
                    if (downloadedBytes == null || downloadedBytes <= 0L ||
                        (snapFile.sizeBytes > 0L && downloadedBytes != snapFile.sizeBytes)
                    ) {
                        PikoLog.w(
                            TAG,
                            "VaultOpsSync[#$round] snapshot download incomplete/mismatch (downloaded=$downloadedBytes, remote=${snapFile.sizeBytes})",
                        )
                        hadPullGap = true
                        continue
                    }
                    val dlMs = snapMark.elapsedNow().inWholeMilliseconds
                    val appliedSnap = ledger.applyCheckpointSnapshotFile(
                        account = account,
                        filePath = tmpSnap,
                        remoteFileName = snapFile.name,
                        remoteFileId = snapFile.id,
                        remoteSizeBytes = downloadedBytes,
                        remoteContentHash = snapFile.hash,
                    )
                    if (appliedSnap.isSuccess) {
                        val stats = appliedSnap.getOrThrow()
                        PikoLog.i(
                            TAG,
                            "VaultOpsSync[#$round] snapshot stage done: applied=${stats.applied}, skippedCovered=${stats.skippedAsCovered}, " +
                                "bytes=$downloadedBytes, snapNodes=${stats.nodeCount}, promoted=${stats.promotedCount}, " +
                                "waitingParents=${stats.pendingUnmaterializedCount}, activeNodes=${stats.activeNodeCount}, " +
                                "downloadMs=$dlMs, totalMs=${snapMark.elapsedNow().inWholeMilliseconds}, heap=${heapSummary()}",
                        )
                        if (stats.touchedFolders.isNotEmpty() && clients.currentClient.value === boundClient) {
                            driveRepo.applyChange(DriveChange.ContentsChanged(stats.touchedFolders))
                        }
                    } else {
                        PikoLog.w(
                            TAG,
                            "VaultOpsSync[#$round] snapshot apply failed (${appliedSnap.exceptionOrNull()?.let { it::class.simpleName }}, bytes=$downloadedBytes, heap=${heapSummary()})",
                        )
                        hadPullGap = true
                    }
                } finally {
                    deleteQuietly(tmpSnap)
                }
            }

            // 2. Index all COMPLETE remote op-batches (used both for pull and outbox dedup acknowledgement).
            for (stat in remoteListing) {
                if (!stat.isFolder && !stat.trashed && stat.phase == TaskPhase.COMPLETE &&
                    stat.name.startsWith(FILE_PREFIX) && stat.name.endsWith(FILE_SUFFIX)
                ) {
                    remoteByBatchId[batchIdFromFileName(stat.name)] = stat
                }
            }

            val knownIds = ledger.knownBatchIds(account)
            // Sort by (actorId, numeric actorSeq, createdTime, name) so causal parents precede children.
            val remoteCandidates = remoteByBatchId.entries
                .asSequence()
                .filter { (bId, _) -> bId !in knownIds }
                .map { (bId, stat) -> candidateOrderKey(bId, stat) to stat }
                .sortedBy { it.first }
                .map { it.second }
                .toList()
            candidatesCount = remoteCandidates.size

            if (remoteCandidates.isNotEmpty()) {
                val effectiveConcurrency = pullConcurrency.coerceIn(1, MAX_PULL_CONCURRENCY)
                PikoLog.i(
                    TAG,
                    "VaultOpsSync[#$round] pull start: remoteTotal=${remoteByBatchId.size}, known=${knownIds.size}, " +
                        "candidates=$candidatesCount, chunkMaxBatches=$pullChunkMaxBatches, chunkMaxBytes=$pullChunkMaxBytes, " +
                        "concurrency=$effectiveConcurrency, heap=${heapSummary()}",
                )

                var cursor = 0
                while (cursor < remoteCandidates.size) {
                    requireBoundClient(boundClient)
                    val chunkMark = TimeSource.Monotonic.markNow()

                    // Slice a single bounded causal window (at least 1 file even if larger than chunkMaxBytes).
                    val window = ArrayList<FileStat>(pullChunkMaxBatches.coerceAtLeast(1))
                    var estWindowBytes = 0L
                    while (cursor < remoteCandidates.size && window.size < pullChunkMaxBatches) {
                        val nextStat = remoteCandidates[cursor]
                        val nextSize = nextStat.sizeBytes.coerceAtLeast(1_024L)
                        if (window.isNotEmpty() && estWindowBytes + nextSize > pullChunkMaxBytes) {
                            break
                        }
                        window += nextStat
                        estWindowBytes += nextSize
                        cursor++
                    }

                    // Download bounded window concurrently while preserving exact causal order.
                    val downloadedWindow: List<Pair<FileStat, ByteArray?>> = if (effectiveConcurrency <= 1 || window.size <= 1) {
                        window.map { file ->
                            requireBoundClient(boundClient)
                            val bytes = readRemoteBytes(boundClient, file.id)
                                .logFailure(TAG, "Failed to download remote vault-op")
                                .getOrNull()
                            file to bytes
                        }
                    } else {
                        val sem = Semaphore(effectiveConcurrency)
                        coroutineScope {
                            window.map { file ->
                                async {
                                    sem.withPermit {
                                        requireBoundClient(boundClient)
                                        val bytes = readRemoteBytes(boundClient, file.id)
                                            .logFailure(TAG, "Failed to download remote vault-op")
                                            .getOrNull()
                                        file to bytes
                                    }
                                }
                            }.awaitAll()
                        }
                    }

                    val chunk = ArrayList<Pair<String, VaultOpBatch>>(window.size)
                    var chunkRawBytes = 0L
                    for ((remoteFile, bytes) in downloadedWindow) {
                        if (bytes == null) {
                            hadPullGap = true
                            continue
                        }
                        val decoded = AccountVaultLedger.decodeBatch(bytes.decodeToString())
                        if (decoded == null) {
                            hadPullGap = true
                            PikoLog.w(TAG, "Ignoring malformed vault-op batch (size=${bytes.size})")
                            continue
                        }
                        val expectedBatchId = batchIdFromFileName(remoteFile.name)
                        if (decoded.batchId != expectedBatchId) {
                            val innerAlreadyKnown = decoded.batchId in knownIds
                            if (!innerAlreadyKnown) {
                                hadPullGap = true
                            } else {
                                val prefix = "$FILE_PREFIX${decoded.batchId}"
                                val suffixPart = if (remoteFile.name.startsWith(prefix) && remoteFile.name.endsWith(FILE_SUFFIX)) {
                                    remoteFile.name.removePrefix(prefix).removeSuffix(FILE_SUFFIX)
                                } else {
                                    ""
                                }
                                if (DUPLICATE_OP_SUFFIX_REGEX.matches(suffixPart)) {
                                    val recomputed = AccountVaultLedger.computeBatchDigest(
                                        decoded.actorId,
                                        decoded.actorSeq,
                                        decoded.logicalClock,
                                        decoded.parents,
                                        decoded.ops,
                                    )
                                    val expectedIdFromContent = "${decoded.actorId}-${decoded.actorSeq}-${recomputed.take(12)}"
                                    if (recomputed.equals(decoded.digest, ignoreCase = true) &&
                                        decoded.batchId == expectedIdFromContent
                                    ) {
                                        duplicateCoveredOps += remoteFile.id to decoded.batchId
                                    }
                                }
                            }
                            PikoLog.w(TAG, "Ignoring vault-op batch with filename/payload batchId mismatch (known=$innerAlreadyKnown, size=${bytes.size})")
                            continue
                        }
                        totalDecoded++
                        chunk += remoteFile.id to decoded
                        chunkRawBytes += bytes.size.toLong()
                    }

                    if (chunk.isNotEmpty()) {
                        requireBoundClient(boundClient)
                        val commitMark = TimeSource.Monotonic.markNow()
                        val stats = ledger.applyRemoteBatchesWithStats(account, chunk).getOrThrow()
                        if (stats.skippedDigestCount > 0) {
                            hadPullGap = true
                        }
                        val committedCount = chunk.size
                        chunk.clear()
                        totalChunksCommitted++
                        totalInserted += stats.insertedCount
                        totalPromoted += stats.promotedCount

                        val refreshMark = TimeSource.Monotonic.markNow()
                        if (stats.touchedFolders.isNotEmpty() && clients.currentClient.value === boundClient) {
                            driveRepo.applyChange(DriveChange.ContentsChanged(stats.touchedFolders))
                        }
                        val refreshMs = refreshMark.elapsedNow().inWholeMilliseconds

                        if (totalChunksCommitted == 1 || totalChunksCommitted % PROGRESS_LOG_CHUNK_INTERVAL == 0 ||
                            cursor >= remoteCandidates.size || stats.usedFullReplay
                        ) {
                            PikoLog.i(
                                TAG,
                                "VaultOpsSync[#$round] chunk #$totalChunksCommitted committed: " +
                                    "chunkBatches=$committedCount, chunkBytes=$chunkRawBytes, " +
                                    "decoded=$totalDecoded/$candidatesCount, inserted=$totalInserted, promoted=$totalPromoted, " +
                                    "waitingParents=${stats.pendingUnmaterializedCount}, activeNodes=${stats.activeNodeCount}, " +
                                    "fullReplay=${stats.usedFullReplay}, touchedFolders=${stats.touchedFolders.size}, " +
                                    "chunkMs=${chunkMark.elapsedNow().inWholeMilliseconds}, commitMs=${commitMark.elapsedNow().inWholeMilliseconds}, " +
                                    "refreshMs=$refreshMs, heap=${heapSummary()}",
                            )
                        }
                    }
                }
            }
            if (totalChunksCommitted == 0 && ledger.hasUnmaterializedBatches(account)) {
                val stats = ledger.applyRemoteBatchesWithStats(account, emptyList()).getOrThrow()
                totalPromoted += stats.promotedCount
                if (stats.touchedFolders.isNotEmpty() && clients.currentClient.value === boundClient) {
                    driveRepo.applyChange(DriveChange.ContentsChanged(stats.touchedFolders))
                }
            }
        }

        if (ledger.hasUnmaterializedBatches(account)) {
            hadPullGap = true
        }

        var pushedCount = 0
        if (ledger.hasUnsyncedBatches(account)) {
            val targetFolderId = folderId ?: try {
                resolveVaultOpsFolder(boundClient, createIfNeeded = true)
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (err: Throwable) {
                if (isSpaceNotEnough(err)) {
                    PikoLog.w(TAG, "Cloud storage full while creating .piko/vault-ops folder; keeping local reference tree intact")
                    ledger.markAllUnsyncedBatchesSpaceFull(account)
                    return VaultOpsSyncOutcome.SPACE_FULL
                }
                throw err
            } ?: return VaultOpsSyncOutcome.PENDING_RETRY

            // Stream unsynced outbox in memory-bounded pages so large offline backlogs never OOM.
            val processedInCycle = HashSet<String>()
            while (true) {
                requireBoundClient(boundClient)
                val page = ledger.listUnsyncedBatchesBounded(account, maxBatches = 32, maxJsonBytes = pullChunkMaxBytes)
                if (page.isEmpty()) break
                // Zero-progress guard: if SQLite returned any batch already processed in this cycle,
                // abort cleanly instead of looping infinitely!
                if (page.any { it.batch.batchId in processedInCycle }) {
                    PikoLog.w(TAG, "VaultOpsSync[#$round] stopping outbox loop: repeated batch detected (possible DB write failure)")
                    hadPullGap = true
                    break
                }
                val syncedInPage = ArrayList<Pair<String, String>>(page.size)
                try {
                    for (stored in page) {
                        requireBoundClient(boundClient)
                        processedInCycle += stored.batch.batchId
                        val existingRemote = remoteByBatchId[stored.batch.batchId]
                        if (existingRemote != null && verifyMatchingRemoteBatch(boundClient, existingRemote.id, stored.batch)) {
                            syncedInPage += stored.batch.batchId to existingRemote.id
                            pushedCount++
                            continue
                        }
                        val fileName = "$FILE_PREFIX${stored.batch.batchId}$FILE_SUFFIX"
                        val payloadBytes = AccountVaultLedger.encodeBatch(stored.batch).encodeToByteArray()
                        val uploaded = uploadRemoteBytes(boundClient, targetFolderId, fileName, payloadBytes)
                        val err = uploaded.exceptionOrNull()
                        if (err != null) {
                            if (err is CancellationException) throw err
                            if (err.isPikPakDuplicateNameError()) {
                                val refreshed = runSuspendCatching { boundClient.listFiles(targetFolderId) }.getOrNull().orEmpty()
                                val matched = refreshed.firstOrNull { !it.isFolder && !it.trashed && it.name == fileName && it.phase == TaskPhase.COMPLETE }
                                if (matched != null && verifyMatchingRemoteBatch(boundClient, matched.id, stored.batch)) {
                                    syncedInPage += stored.batch.batchId to matched.id
                                    pushedCount++
                                    continue
                                }
                            }
                            if (isSpaceNotEnough(err)) {
                                PikoLog.w(TAG, "Cloud storage full while syncing vault-op ${stored.batch.batchId}; keeping local reference tree intact")
                                if (syncedInPage.isNotEmpty()) {
                                    ledger.markBatchesSynced(account, syncedInPage)
                                    syncedInPage.clear()
                                }
                                ledger.markBatchSyncState(account, stored.batch.batchId, VaultBatchSyncState.SPACE_FULL)
                                return VaultOpsSyncOutcome.SPACE_FULL
                            }
                            throw err
                        }
                        syncedInPage += stored.batch.batchId to uploaded.getOrThrow()
                        pushedCount++
                    }
                } finally {
                    if (syncedInPage.isNotEmpty()) {
                        val marked = ledger.markBatchesSynced(account, syncedInPage)
                        if (marked.isFailure) {
                            hadPullGap = true
                        }
                    }
                }
                if (hadPullGap) break
            }
        }
        if (pushedCount > 0 && !ledger.hasUnsyncedBatches(account)) {
            ledger.notifyCursorsReadyForSync(account)
        }

        // 3. Recover any interrupted .json -> .json.gz migration (stream-verifying an unverified
        //    canonical .json.gz so legacy .json can be safely pruned), idempotently prune obsolete
        //    remote op-batches and verified-covered peer snapshots, then run streaming compaction.
        val activeFolderId = folderId ?: dev.piko.shared.util.withPikoLock(folderMapLock) { vaultOpsFolderByAccount[account] }
        if (!hadPullGap && activeFolderId != null) {
            if (remoteListing.isNotEmpty()) {
                recoverUnverifiedMigratedGzipSnapshot(boundClient, remoteListing, ledger, round)
                pruneRedundantRemoteHistory(boundClient, activeFolderId, remoteListing, ledger, duplicateCoveredOps, round)
            }
            if (maybeCompactHistory(boundClient, activeFolderId, remoteListing, ledger, round)) {
                // P2-01: a concurrent peer snapshot appeared during compaction upload; signal
                // PENDING_RETRY so syncWithRetry() schedules a bounded follow-up pull/merge round.
                hadPullGap = true
            }
        }

        val outcome = if (hadPullGap) VaultOpsSyncOutcome.PENDING_RETRY else VaultOpsSyncOutcome.COMPLETE
        val diag = ledger.diagnosticsSnapshot(account)
        if (candidatesCount > 0 || pushedCount > 0 || hadPullGap) {
            PikoLog.i(
                TAG,
                "VaultOpsSync[#$round] cycle finished: outcome=$outcome, candidates=$candidatesCount, " +
                    "decoded=$totalDecoded, inserted=$totalInserted, promoted=$totalPromoted, chunks=$totalChunksCommitted, " +
                    "pushed=$pushedCount, waitingParents=${diag?.unmaterializedBatches ?: 0}, " +
                    "activeNodes=${diag?.activeNodeCount ?: 0}, elapsedMs=${cycleMark.elapsedNow().inWholeMilliseconds}, heap=${heapSummary()}",
            )
        }
        return outcome
    }

    private suspend fun verifyMatchingRemoteBatch(
        boundClient: PikPakClient,
        remoteFileId: String,
        expected: VaultOpBatch,
    ): Boolean {
        val bytes = readRemoteBytes(boundClient, remoteFileId).getOrNull() ?: return false
        val decoded = AccountVaultLedger.decodeBatch(bytes.decodeToString()) ?: return false
        val recomputed = AccountVaultLedger.computeBatchDigest(
            decoded.actorId,
            decoded.actorSeq,
            decoded.logicalClock,
            decoded.parents,
            decoded.ops,
        )
        return decoded.batchId == expected.batchId &&
            decoded.digest.equals(expected.digest, ignoreCase = true) &&
            recomputed.equals(expected.digest, ignoreCase = true)
    }

    /**
     * P1-NEW-01 + P1-03 recovery: if a previous `.json -> .json.gz` migration uploaded a canonical
     * `.json.gz` and exited before completing local verification/cleanup (so both `.json` and
     * `.json.gz` coexist on remote), this function:
     * 1. Stream-downloads & physically verifies the canonical `.json.gz` winner if unverified.
     * 2. Once `.json.gz` is physically verified (`prunable == true`), checks any coexisting legacy
     *    `.json` snapshots that lack a `verified_remote_snapshots_v1` entry (e.g. upgraded from
     *    older versions prior to physical tracking) and stream-verifies each once via the unified
     *    [AccountVaultLedger.verifySnapshotFileStrictlyCoveredBy] (requiring matching full digest
     *    and equal-covered nodes-only digest) before [pruneRedundantRemoteHistory] removes it.
     *
     * If either file is corrupt or has divergent node state, records per-account backoff and
     * leaves the legacy `.json` untouched.
     */
    private suspend fun recoverUnverifiedMigratedGzipSnapshot(
        boundClient: PikPakClient,
        remoteListing: List<FileStat>,
        ledger: AccountVaultLedger,
        round: Long,
    ) {
        if (!useGzipSnapshots || !autoMigrateUncompressedSnapshot) return
        val account = boundClient.account
        if (isCompactionInBackoff(account)) return
        val meta = ledger.checkpointMeta(account) ?: return
        val completeSnapshots = remoteListing.filter(::isCompleteSnapshotFile)
        val plainSnapshots = completeSnapshots.filter { !it.name.endsWith(GZIP_SNAPSHOT_SUFFIX) }
        if (plainSnapshots.isEmpty()) return
        val globalCanonical = completeSnapshots.maxWithOrNull(CANONICAL_SNAPSHOT_ORDER) ?: return
        val canonicalGzName = snapshotFileName(meta.logicalClock, meta.actorId, meta.digest, gzip = true)
        if (globalCanonical.name != canonicalGzName || globalCanonical.sizeBytes <= 0L) return
        // P1-NEW-02 guard: if the winning canonical .json.gz was already verified & merged as a
        // non-prunable divergent snapshot (`prunable == false`), NEVER re-download it in recovery
        // and NEVER promote it to authorize pruning of legacy snapshots.
        if (ledger.isSnapshotMarkedNonPrunable(
                account = account,
                fileId = globalCanonical.id,
                fileName = globalCanonical.name,
                sizeBytes = globalCanonical.sizeBytes,
                contentHash = globalCanonical.hash,
            )
        ) {
            return
        }

        // Step 1: ensure the winning canonical .json.gz is physically verified & prunable.
        if (!ledger.isRemoteSnapshotPhysicallyVerified(
                account = account,
                fileId = globalCanonical.id,
                fileName = globalCanonical.name,
                sizeBytes = globalCanonical.sizeBytes,
                contentHash = globalCanonical.hash,
                expectedLogicalDigest = meta.digest,
            )
        ) {
            val tmpSnap = newTempSnapshotPath("recover-gz", gzip = true)
            try {
                val downloadedBytes = downloadRemoteToFile(boundClient, globalCanonical.id, tmpSnap)
                    .logFailure(TAG, "VaultOpsSync[#$round] migration recovery download failed")
                    .getOrNull()
                if (downloadedBytes == null || downloadedBytes <= 0L || downloadedBytes != globalCanonical.sizeBytes) {
                    recordCompactionFailure(account)
                    PikoLog.w(
                        TAG,
                        "VaultOpsSync[#$round] migration recovery aborted: size mismatch (downloaded=$downloadedBytes, remote=${globalCanonical.sizeBytes})",
                    )
                    return
                }
                val verified = ledger.applyCheckpointSnapshotFile(
                    account = account,
                    filePath = tmpSnap,
                    remoteFileName = globalCanonical.name,
                    remoteFileId = globalCanonical.id,
                    remoteSizeBytes = downloadedBytes,
                    remoteContentHash = globalCanonical.hash,
                )
                if (verified.isFailure) {
                    recordCompactionFailure(account)
                    PikoLog.w(
                        TAG,
                        "VaultOpsSync[#$round] migration recovery verification failed for ${globalCanonical.name}; preserving legacy .json",
                        verified.exceptionOrNull(),
                    )
                    return
                }
                PikoLog.i(
                    TAG,
                    "VaultOpsSync[#$round] migration recovery verified ${globalCanonical.name} ($downloadedBytes B)",
                )
            } finally {
                deleteQuietly(tmpSnap)
            }
        }

        // Re-confirm the canonical .json.gz is now physically verified (and not divergent/non-prunable).
        val currentMeta = ledger.checkpointMeta(account) ?: return
        if (!ledger.isRemoteSnapshotPhysicallyVerified(
                account = account,
                fileId = globalCanonical.id,
                fileName = globalCanonical.name,
                sizeBytes = globalCanonical.sizeBytes,
                contentHash = globalCanonical.hash,
                expectedLogicalDigest = currentMeta.digest,
            )
        ) {
            return
        }

        // Step 2 (P1-03): if any coexisting legacy .json snapshot lacks physical verification
        // (e.g. upgraded from a version before verified_remote_snapshots_v1 existed), stream-verify
        // it once (full digest + equal-covered nodes-only digest) and persist its verification so
        // pruneRedundantRemoteHistory can safely free cloud space after winner re-confirmation.
        val currentCovered = currentMeta.coveredBatchIds.toHashSet()
        for (legacy in plainSnapshots) {
            if (legacy.id == globalCanonical.id) continue
            if (ledger.isSnapshotProvenCoveredByCurrentCheckpoint(
                    account = account,
                    fileId = legacy.id,
                    fileName = legacy.name,
                    sizeBytes = legacy.sizeBytes,
                    contentHash = legacy.hash,
                )
            ) {
                continue
            }
            if (ledger.isSnapshotMarkedNonPrunable(
                    account = account,
                    fileId = legacy.id,
                    fileName = legacy.name,
                    sizeBytes = legacy.sizeBytes,
                    contentHash = legacy.hash,
                )
            ) {
                continue
            }
            val tmpLegacy = newTempSnapshotPath("recover-legacy", gzip = false)
            try {
                val legacyBytes = downloadRemoteToFile(boundClient, legacy.id, tmpLegacy)
                    .logFailure(TAG, "VaultOpsSync[#$round] legacy snapshot verification download failed")
                    .getOrNull()
                if (legacyBytes == null || legacyBytes <= 0L || (legacy.sizeBytes > 0L && legacyBytes != legacy.sizeBytes)) {
                    recordCompactionFailure(account)
                    PikoLog.w(
                        TAG,
                        "VaultOpsSync[#$round] legacy snapshot recovery aborted: size mismatch (downloaded=$legacyBytes, remote=${legacy.sizeBytes})",
                    )
                    return
                }
                val legacyVerified = ledger.verifySnapshotFileStrictlyCoveredBy(
                    account = account,
                    filePath = tmpLegacy,
                    coveredSet = currentCovered,
                    useActiveNodesAsReference = false,
                    recordRemoteFileId = legacy.id,
                    recordRemoteFileName = legacy.name,
                    recordRemoteSizeBytes = legacyBytes,
                    recordRemoteContentHash = legacy.hash,
                )
                if (!legacyVerified) {
                    recordCompactionFailure(account)
                    PikoLog.w(
                        TAG,
                        "VaultOpsSync[#$round] legacy snapshot ${legacy.name} failed coverage/node-state verification; preserving",
                    )
                    return
                }
                PikoLog.i(
                    TAG,
                    "VaultOpsSync[#$round] legacy snapshot ${legacy.name} ($legacyBytes B) verified against canonical .json.gz; ready to prune",
                )
            } finally {
                deleteQuietly(tmpLegacy)
            }
        }
    }

    /**
     * Re-lists [folderId] immediately before calling `batchDelete` and confirms [expectedWinner]
     * is still present, COMPLETE, has identical physical identity, and remains the unique global
     * canonical winner under [CANONICAL_SNAPSHOT_ORDER].
     */
    private suspend fun confirmCanonicalWinnerBeforeDelete(
        boundClient: PikPakClient,
        folderId: String,
        expectedWinner: FileStat,
    ): Boolean {
        requireBoundClient(boundClient)
        val recheckListing = runSuspendCatching { boundClient.listFiles(folderId) }.getOrNull() ?: return false
        val recheckWinner = recheckListing.filter(::isCompleteSnapshotFile)
            .maxWithOrNull(CANONICAL_SNAPSHOT_ORDER) ?: return false
        if (recheckWinner.id != expectedWinner.id ||
            recheckWinner.name != expectedWinner.name ||
            recheckWinner.sizeBytes <= 0L ||
            recheckWinner.sizeBytes != expectedWinner.sizeBytes
        ) {
            return false
        }
        if (expectedWinner.hash.isNotBlank() && recheckWinner.hash.isNotBlank() &&
            !recheckWinner.hash.equals(expectedWinner.hash, ignoreCase = true)
        ) {
            return false
        }
        return true
    }

    private fun isCompactionInBackoff(account: String): Boolean {
        if (compactionThreshold != DEFAULT_COMPACTION_THRESHOLD) return false
        val failedMark = compactionFailedByAccount[account] ?: return false
        return failedMark.elapsedNow() < COMPACTION_FAILURE_BACKOFF
    }

    private fun recordCompactionFailure(account: String) {
        compactionFailedByAccount[account] = TimeSource.Monotonic.markNow()
    }

    private fun clearCompactionFailure(account: String) {
        compactionFailedByAccount.remove(account)
    }

    /**
     * Safely and idempotently removes remote `vault-op-*.json` files and older snapshots that are
     * already provably superseded by the SINGLE global canonical COMPLETE snapshot elected via
     * [CANONICAL_SNAPSHOT_ORDER] (identical to [maybeCompactHistory], preventing cross-deletion
     * between peers with identical covered sets).
     *
     * Requires BOTH physical verification of the winning canonical snapshot AND physical identity
     * verification of every superseded snapshot before deleting anything, and re-verifies remote
     * presence immediately before deletion.
     */
    private suspend fun pruneRedundantRemoteHistory(
        boundClient: PikPakClient,
        folderId: String,
        remoteListing: List<FileStat>,
        ledger: AccountVaultLedger,
        duplicateCoveredOps: List<Pair<String, String>>,
        round: Long,
    ) {
        val account = boundClient.account
        val meta = ledger.checkpointMeta(account) ?: return
        val canonicalGzName = snapshotFileName(meta.logicalClock, meta.actorId, meta.digest, gzip = true)
        val canonicalPlainName = snapshotFileName(meta.logicalClock, meta.actorId, meta.digest, gzip = false)
        val completeSnapshots = remoteListing.filter(::isCompleteSnapshotFile)
        val globalCanonical = completeSnapshots.maxWithOrNull(CANONICAL_SNAPSHOT_ORDER) ?: return

        // Global election guard (P0-01): only the device whose local checkpoint strictly matches
        // the single global winner may prune, preventing peers with equal covered sets from
        // cross-deleting each other's snapshots.
        if (globalCanonical.name != canonicalGzName && globalCanonical.name != canonicalPlainName) return
        if (globalCanonical.sizeBytes <= 0L) return

        // Physical verification guard (P0-02): never trust an unverified remote snapshot (e.g. a
        // corrupted .json.gz sharing the old .json's logical metadata) as authority to delete!
        if (!ledger.isRemoteSnapshotPhysicallyVerified(
                account = account,
                fileId = globalCanonical.id,
                fileName = globalCanonical.name,
                sizeBytes = globalCanonical.sizeBytes,
                contentHash = globalCanonical.hash,
                expectedLogicalDigest = meta.digest,
            )
        ) {
            return
        }

        val obsoleteIds = LinkedHashSet<String>()
        var obsoleteSnapCount = 0
        for (other in completeSnapshots) {
            if (other.id == globalCanonical.id) continue
            // Physical identity guard (P1-01): require exact verified (fileId, name, size, hash).
            if (ledger.isSnapshotProvenCoveredByCurrentCheckpoint(
                    account = account,
                    fileId = other.id,
                    fileName = other.name,
                    sizeBytes = other.sizeBytes,
                    contentHash = other.hash,
                )
            ) {
                obsoleteIds += other.id
                obsoleteSnapCount++
            }
        }

        val coveredSet = meta.coveredBatchIds.toHashSet()
        val leafSet = meta.leafBatchIds.toHashSet()
        var obsoleteOpCount = 0
        for (stat in remoteListing) {
            if (stat.isFolder || stat.trashed || stat.phase != TaskPhase.COMPLETE) continue
            if (stat.name.startsWith(FILE_PREFIX) && stat.name.endsWith(FILE_SUFFIX)) {
                val bId = batchIdFromFileName(stat.name)
                if (bId in coveredSet && bId !in leafSet) {
                    if (obsoleteIds.add(stat.id)) obsoleteOpCount++
                }
            }
        }
        for ((dupFileId, innerBatchId) in duplicateCoveredOps) {
            if (innerBatchId in coveredSet && innerBatchId !in leafSet) {
                if (obsoleteIds.add(dupFileId)) obsoleteOpCount++
            }
        }

        if (obsoleteIds.isEmpty()) return
        if (!confirmCanonicalWinnerBeforeDelete(boundClient, folderId, globalCanonical)) return

        val idList = obsoleteIds.toList()
        var deletedCount = 0
        idList.chunked(REMOTE_DELETE_BATCH_SIZE).forEach { batch ->
            if (clients.currentClient.value !== boundClient) return@forEach
            val res = runSuspendCatching { boundClient.batchDelete(batch) }
                .logFailure(TAG, "Failed to prune redundant vault-ops files (chunkSize=${batch.size})")
            if (res.isSuccess) deletedCount += batch.size
        }
        PikoLog.i(
            TAG,
            "VaultOpsSync[#$round] pruned redundant remote history behind ${globalCanonical.name}: " +
                "obsoleteSnapshots=$obsoleteSnapCount, obsoleteOps=$obsoleteOpCount, deleted=$deletedCount/${idList.size}",
        )
    }

    /**
     * Returns `true` when compaction deferred remote cleanup because a brand-new concurrent peer
     * snapshot appeared mid-upload and a follow-up sync round should pull & merge it.
     */
    private suspend fun maybeCompactHistory(
        boundClient: PikPakClient,
        folderId: String,
        remoteListing: List<FileStat>,
        ledger: AccountVaultLedger,
        round: Long,
    ): Boolean {
        val account = boundClient.account
        if (isCompactionInBackoff(account)) return false
        val activeNodes = ledger.diagnosticsSnapshot(account)?.activeNodeCount ?: 0
        val completeBefore = remoteListing.filter(::isCompleteSnapshotFile)
        val preCompactionSnapshotIds = completeBefore.mapTo(HashSet()) { it.id }
        val migratingUncompressed = useGzipSnapshots && autoMigrateUncompressedSnapshot &&
            completeBefore.any { !it.name.endsWith(GZIP_SNAPSHOT_SUFFIX) } &&
            completeBefore.none { it.name.endsWith(GZIP_SNAPSHOT_SUFFIX) } &&
            ledger.checkpointMeta(account) != null
        val effectiveThreshold = if (migratingUncompressed) 0 else effectiveCompactionThreshold(compactionThreshold, activeNodes)
        val compactMark = TimeSource.Monotonic.markNow()
        val tmpOut = newTempSnapshotPath("export", gzip = useGzipSnapshots)
        var succeeded = false
        var shouldBackoffOnAbort = false
        try {
            val exportRes = ledger.exportCheckpointSnapshotToFileDetailed(
                account = account,
                destPath = tmpOut,
                minSyncedBatches = effectiveThreshold,
                maxNodes = maxCompactionNodes ?: Int.MAX_VALUE,
                compressGzip = useGzipSnapshots,
            )
            val (meta, snapSizeBytes) = when (exportRes) {
                CheckpointExportResult.NotNeeded -> return false
                is CheckpointExportResult.IntegrityDrift -> {
                    shouldBackoffOnAbort = true
                    return false
                }
                is CheckpointExportResult.Exported -> exportRes.meta to exportRes.sizeBytes
            }
            shouldBackoffOnAbort = true
            val localFileHash = computeFilePikPakHash(tmpOut, snapSizeBytes)
            if (localFileHash.isBlank()) {
                PikoLog.w(TAG, "VaultOpsSync[#$round] compaction aborted: failed to compute local snapshot PikPakHash")
                return false
            }
            requireBoundClient(boundClient)
            val snapName = snapshotFileName(meta.logicalClock, meta.actorId, meta.digest, gzip = useGzipSnapshots)
            val uploadedId = uploadRemoteFile(boundClient, folderId, snapName, tmpOut, snapSizeBytes)
                .logFailure(TAG, "Failed to upload streaming vault snapshot (bytes=$snapSizeBytes, gzip=$useGzipSnapshots)")
                .getOrNull() ?: return false
            requireBoundClient(boundClient)
            val freshListing = runSuspendCatching { boundClient.listFiles(folderId) }.getOrNull() ?: return false
            val confirmedSnap = freshListing.firstOrNull {
                it.id == uploadedId && !it.trashed && it.phase == TaskPhase.COMPLETE
            } ?: return false
            if (confirmedSnap.name != snapName) return false
            // Strict physical integrity guard (P0-02): require exact non-zero byte length and
            // matching PikPakHash whenever the server reports a hash.
            if (confirmedSnap.sizeBytes <= 0L || confirmedSnap.sizeBytes != snapSizeBytes) {
                PikoLog.w(
                    TAG,
                    "VaultOpsSync[#$round] compaction aborted: remote snapshot size mismatch (remote=${confirmedSnap.sizeBytes}B, local=${snapSizeBytes}B)",
                )
                return false
            }
            if (confirmedSnap.hash.isNotBlank() &&
                !confirmedSnap.hash.equals(localFileHash, ignoreCase = true)
            ) {
                PikoLog.w(
                    TAG,
                    "VaultOpsSync[#$round] compaction aborted: remote snapshot content hash mismatch",
                )
                return false
            }

            // P2-01 + P1-01 guard: check whether ANY concurrent peer snapshot appeared during our
            // upload BEFORE checking canonical winner election, so both lower-ordered AND
            // higher-ordered concurrent snapshots trigger PENDING_RETRY (bounded follow-up sync)
            // without deleting remote files or entering compaction failure backoff.
            val completeSnapshots = freshListing.filter(::isCompleteSnapshotFile)
            val concurrentPeer = completeSnapshots.firstOrNull {
                it.id != confirmedSnap.id && it.id !in preCompactionSnapshotIds
            }
            if (concurrentPeer != null) {
                PikoLog.i(
                    TAG,
                    "VaultOpsSync[#$round] compaction deferred remote cleanup: concurrent peer snapshot ${concurrentPeer.name} appeared during upload",
                )
                shouldBackoffOnAbort = false
                return true
            }
            val canonicalSnap = completeSnapshots.maxWithOrNull(CANONICAL_SNAPSHOT_ORDER) ?: return false
            if (canonicalSnap.id != confirmedSnap.id) return false

            val coveredSet = meta.coveredBatchIds.toHashSet()
            // For pre-existing unverified snapshots (e.g. legacy .json upgraded from older version
            // or stale pre-merge records lacking target checkpoint dominance proof), require
            // unified causal node-dominance verification before pruning.
            val obsoleteSnapshots = ArrayList<String>()
            for (other in completeSnapshots) {
                if (other.id == confirmedSnap.id) continue
                if (ledger.isSnapshotProvenCoveredByCurrentCheckpoint(
                        account = account,
                        fileId = other.id,
                        fileName = other.name,
                        sizeBytes = other.sizeBytes,
                        contentHash = other.hash,
                        targetCheckpointDigest = meta.digest,
                        verifyActiveNodesDominateCurrentCheckpoint = !migratingUncompressed,
                    )
                ) {
                    obsoleteSnapshots += other.id
                    continue
                }
                if (ledger.isSnapshotMarkedNonPrunable(
                        account = account,
                        fileId = other.id,
                        fileName = other.name,
                        sizeBytes = other.sizeBytes,
                        contentHash = other.hash,
                    )
                ) {
                    PikoLog.i(
                        TAG,
                        "VaultOpsSync[#$round] compaction deferred remote cleanup: peer snapshot ${other.name} is marked non-prunable",
                    )
                    shouldBackoffOnAbort = false
                    return false
                }
                val tmpPeer = newTempSnapshotPath("peer", gzip = other.name.endsWith(GZIP_SNAPSHOT_SUFFIX))
                try {
                    val peerSize = downloadRemoteToFile(boundClient, other.id, tmpPeer).getOrNull() ?: return false
                    if (peerSize <= 0L || (other.sizeBytes > 0L && peerSize != other.sizeBytes)) return false
                    if (!ledger.verifySnapshotFileStrictlyCoveredBy(
                            account = account,
                            filePath = tmpPeer,
                            coveredSet = coveredSet,
                            useActiveNodesAsReference = !migratingUncompressed,
                        )
                    ) {
                        return false
                    }
                    obsoleteSnapshots += other.id
                } finally {
                    deleteQuietly(tmpPeer)
                }
            }

            val effectiveRemoteHash = confirmedSnap.hash.ifBlank { localFileHash }
            val localRetired = ledger.retireCoveredSyncedBatchesFromCurrentNodes(
                account = account,
                meta = meta,
                remoteFileName = snapName,
                remoteFileId = confirmedSnap.id,
                remoteSizeBytes = snapSizeBytes,
                remoteContentHash = effectiveRemoteHash,
            )
            if (!localRetired) {
                PikoLog.w(TAG, "VaultOpsSync[#$round] compaction aborted remote cleanup: local checkpoint retirement did not commit")
                return false
            }
            val leafSet = meta.leafBatchIds.toHashSet()
            val obsoleteFileIds = ArrayList<String>(obsoleteSnapshots)
            for (stat in freshListing) {
                if (stat.isFolder || stat.trashed || stat.phase != TaskPhase.COMPLETE) continue
                if (stat.name.startsWith(FILE_PREFIX) && stat.name.endsWith(FILE_SUFFIX)) {
                    val bId = batchIdFromFileName(stat.name)
                    if (bId in coveredSet && bId !in leafSet) {
                        obsoleteFileIds += stat.id
                    }
                }
            }
            var deletedCount = 0
            if (obsoleteFileIds.isNotEmpty() && clients.currentClient.value === boundClient) {
                // P2-NEW-02: re-confirm the winning snapshot is still intact & canonical on remote
                // right before calling batchDelete (especially after long verification/retirement).
                if (!confirmCanonicalWinnerBeforeDelete(boundClient, folderId, confirmedSnap)) {
                    PikoLog.w(TAG, "VaultOpsSync[#$round] compaction skipped remote delete: canonical snapshot recheck failed")
                    return false
                }
                obsoleteFileIds.chunked(REMOTE_DELETE_BATCH_SIZE).forEach { batch ->
                    if (clients.currentClient.value !== boundClient) return@forEach
                    val res = runSuspendCatching { boundClient.batchDelete(batch) }
                        .logFailure(TAG, "Failed to delete compacted vault-op files (chunkSize=${batch.size})")
                    if (res.isSuccess) deletedCount += batch.size
                }
            }
            succeeded = true
            clearCompactionFailure(account)
            PikoLog.i(
                TAG,
                "VaultOpsSync[#$round] streaming compaction done: gzip=$useGzipSnapshots, migratedUncompressed=$migratingUncompressed, " +
                    "snapBytes=$snapSizeBytes, coveredBatches=${meta.coveredBatchIds.size}, " +
                    "deletedRemoteFiles=$deletedCount/${obsoleteFileIds.size}, " +
                    "elapsedMs=${compactMark.elapsedNow().inWholeMilliseconds}, heap=${heapSummary()}",
            )
            return false
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (err: Throwable) {
            shouldBackoffOnAbort = true
            throw err
        } finally {
            if (shouldBackoffOnAbort && !succeeded) {
                recordCompactionFailure(account)
            }
            deleteQuietly(tmpOut)
        }
    }

    private fun computeFilePikPakHash(path: Path, sizeBytes: Long): String = runCatching {
        SystemFileSystem.source(path).buffered().use { src ->
            PikPakHash.fromSource(src, sizeBytes)
        }
    }.getOrDefault("")

    private suspend fun readRemoteBytes(boundClient: PikPakClient, fileId: String): Result<ByteArray> {
        requireBoundClient(boundClient)
        return driveRepo.readBytes(fileId).also { requireBoundClient(boundClient) }
    }

    private suspend fun downloadRemoteToFile(boundClient: PikPakClient, fileId: String, destPath: Path): Result<Long> {
        requireBoundClient(boundClient)
        return driveRepo.downloadToFile(fileId, destPath).also { requireBoundClient(boundClient) }
    }

    private suspend fun uploadRemoteBytes(
        boundClient: PikPakClient,
        parentId: String,
        name: String,
        bytes: ByteArray,
    ): Result<String> {
        requireBoundClient(boundClient)
        return driveRepo.uploadBytes(parentId, name, bytes).also { requireBoundClient(boundClient) }
    }

    private suspend fun uploadRemoteFile(
        boundClient: PikPakClient,
        parentId: String,
        name: String,
        sourcePath: Path,
        size: Long,
    ): Result<String> {
        requireBoundClient(boundClient)
        return driveRepo.uploadFile(parentId, name, sourcePath, size).also { requireBoundClient(boundClient) }
    }

    private fun newTempSnapshotPath(purpose: String, gzip: Boolean = false): Path {
        val ext = if (gzip) GZIP_SNAPSHOT_SUFFIX else FILE_SUFFIX
        return Path(SystemTemporaryDirectory, "piko-vault-snap-$sessionTempTag-$purpose-${Random.nextLong().toULong()}$ext")
    }

    private fun deleteQuietly(path: Path) {
        runCatching { SystemFileSystem.delete(path, mustExist = false) }
    }

    private suspend fun resolveVaultOpsFolder(boundClient: PikPakClient, createIfNeeded: Boolean): String? {
        val account = boundClient.account
        dev.piko.shared.util.withPikoLock(folderMapLock) { vaultOpsFolderByAccount[account] }?.let { return it }

        val pikoFolderId = resolvePikoRootFolder(boundClient, createIfNeeded) ?: return null
        requireBoundClient(boundClient)
        val pikoChildren = boundClient.listFiles(pikoFolderId)
        requireBoundClient(boundClient)
        val existing = pikoChildren.firstOrNull { it.isFolder && !it.trashed && it.name == SUBFOLDER_NAME }?.id
        if (existing != null) {
            dev.piko.shared.util.withPikoLock(folderMapLock) { vaultOpsFolderByAccount[account] = existing }
            return existing
        }
        if (!createIfNeeded) return null
        val (createdId, _) = boundClient.createOrClaimFolder(pikoFolderId, SUBFOLDER_NAME)
        driveRepo.syncFolderCache.invalidateListing(account)
        dev.piko.shared.util.withPikoLock(folderMapLock) { vaultOpsFolderByAccount[account] = createdId }
        return createdId
    }

    private suspend fun resolvePikoRootFolder(boundClient: PikPakClient, createIfNeeded: Boolean): String? =
        driveRepo.syncFolderCache.resolveLock.withLock {
            val account = boundClient.account
            requireBoundClient(boundClient)
            driveRepo.syncFolderCache.freshListing(account, 8.seconds)?.let { return@withLock it.first }
            driveRepo.syncFolderCache.folderId(account)?.let { cachedId ->
                val listed = runSuspendCatching { boundClient.listFiles(cachedId) }
                if (listed.isSuccess) {
                    requireBoundClient(boundClient)
                    driveRepo.syncFolderCache.rememberListing(account, cachedId, listed.getOrThrow())
                    return@withLock cachedId
                }
                driveRepo.syncFolderCache.invalidateAccount(account)
            }
            val rootEntries = boundClient.listFiles("")
            requireBoundClient(boundClient)
            val existingPiko = rootEntries.firstOrNull { it.isFolder && !it.trashed && it.name == PikoSettingsSync.FOLDER_NAME }?.id
            if (existingPiko != null) {
                val entries = boundClient.listFiles(existingPiko)
                requireBoundClient(boundClient)
                driveRepo.syncFolderCache.rememberListing(account, existingPiko, entries)
                return@withLock existingPiko
            }
            if (!createIfNeeded) return@withLock null
            val (createdPiko, _) = boundClient.createOrClaimFolder("", PikoSettingsSync.FOLDER_NAME)
            requireBoundClient(boundClient)
            driveRepo.syncFolderCache.rememberListing(account, createdPiko, emptyList())
            createdPiko
        }

    private fun invalidateCachedFolder(account: String) {
        dev.piko.shared.util.withPikoLock(folderMapLock) {
            vaultOpsFolderByAccount.remove(account)
        }
    }

    private fun requireBoundClient(boundClient: PikPakClient) {
        if (clients.currentClient.value !== boundClient) {
            throw SyncAccountSwitchedException()
        }
    }

    private fun isCompleteSnapshotFile(stat: FileStat): Boolean =
        !stat.isFolder && !stat.trashed && stat.phase == TaskPhase.COMPLETE &&
            stat.name.startsWith(SNAPSHOT_PREFIX) &&
            (stat.name.endsWith(GZIP_SNAPSHOT_SUFFIX) || stat.name.endsWith(FILE_SUFFIX))

    private fun batchIdFromFileName(name: String): String =
        name.removePrefix(FILE_PREFIX).removeSuffix(FILE_SUFFIX)

    private fun snapshotFileName(
        logicalClock: Long,
        actorId: String,
        digest: String,
        gzip: Boolean = useGzipSnapshots,
    ): String {
        val ext = if (gzip) GZIP_SNAPSHOT_SUFFIX else FILE_SUFFIX
        return "$SNAPSHOT_PREFIX${logicalClock.toString().padStart(16, '0')}-$actorId-${digest.take(12)}$ext"
    }

    private fun parseSnapshotFileName(name: String): SnapshotFileKey? {
        if (!name.startsWith(SNAPSHOT_PREFIX)) return null
        val body = when {
            name.endsWith(GZIP_SNAPSHOT_SUFFIX) -> name.removePrefix(SNAPSHOT_PREFIX).removeSuffix(GZIP_SNAPSHOT_SUFFIX)
            name.endsWith(FILE_SUFFIX) -> name.removePrefix(SNAPSHOT_PREFIX).removeSuffix(FILE_SUFFIX)
            else -> return null
        }
        val firstDash = body.indexOf('-')
        val lastDash = body.lastIndexOf('-')
        if (firstDash <= 0 || lastDash <= firstDash + 1 || lastDash >= body.lastIndex) return null
        val clock = body.substring(0, firstDash).toLongOrNull() ?: return null
        val actorId = body.substring(firstDash + 1, lastDash)
        val digestPrefix = body.substring(lastDash + 1)
        if (actorId.isBlank() || digestPrefix.length < 8) return null
        return SnapshotFileKey(clock, actorId, digestPrefix)
    }

    private fun candidateOrderKey(batchId: String, stat: FileStat): CandidateOrderKey {
        // batchId format: "<actorId>-<actorSeq>-<digest12>"
        val lastDash = batchId.lastIndexOf('-')
        val prevDash = if (lastDash > 0) batchId.lastIndexOf('-', lastDash - 1) else -1
        if (prevDash > 0 && lastDash > prevDash + 1) {
            val seq = batchId.substring(prevDash + 1, lastDash).toLongOrNull()
            if (seq != null) {
                val actor = batchId.substring(0, prevDash)
                return CandidateOrderKey(actor, seq, stat.createdTime, stat.name)
            }
        }
        return CandidateOrderKey("", Long.MAX_VALUE, stat.createdTime, stat.name)
    }

    private fun heapSummary(): String = currentHeapUsageSnapshot()?.formatMiB() ?: "n/a"

    private fun isSpaceNotEnough(error: Throwable): Boolean {
        val ex = error as? PikPakException ?: return false
        return ex.errorCode == 8 ||
            ex.errorMessage == "file_space_not_enough" ||
            ex.rawBody?.contains("file_space_not_enough") == true
    }

    companion object {
        const val SUBFOLDER_NAME = "vault-ops"
        const val FILE_PREFIX = "vault-op-"
        const val SNAPSHOT_PREFIX = "vault-snapshot-"
        const val FILE_SUFFIX = ".json"
        const val GZIP_SNAPSHOT_SUFFIX = ".json.gz"
        private const val DEFAULT_PUSH_DELAY_MS = 1_500L
        private const val DEFAULT_COMPACTION_THRESHOLD = 64
        private const val DEFAULT_PULL_CHUNK_MAX_BATCHES = 64
        private const val DEFAULT_PULL_CHUNK_MAX_BYTES = 2L * 1024L * 1024L
        private const val DEFAULT_PULL_CONCURRENCY = 6
        private const val MAX_PULL_CONCURRENCY = 8
        private const val REMOTE_DELETE_BATCH_SIZE = 100
        private const val PROGRESS_LOG_CHUNK_INTERVAL = 10
        private const val MAX_AUTO_RETRIES = 3
        private const val TAG = "VaultOpsSync"
        private val COMPACTION_FAILURE_BACKOFF = 10.minutes
        private val DUPLICATE_OP_SUFFIX_REGEX = Regex("^\\([1-9][0-9]*\\)$")
        private val CANONICAL_SNAPSHOT_ORDER: Comparator<FileStat> =
            compareBy<FileStat>({ it.name }, { it.id })

        /**
         * Adapts the default compaction batch threshold for large reference libraries so multi-million-node
         * vaults (~800 MB snapshots) do not rewrite & re-upload a full snapshot every 64 tiny batches.
         * Explicit non-default thresholds (e.g. tests) are respected verbatim.
         */
        internal fun effectiveCompactionThreshold(baseThreshold: Int, activeNodeCount: Int): Int {
            if (baseThreshold != DEFAULT_COMPACTION_THRESHOLD) return baseThreshold
            return when {
                activeNodeCount >= 1_000_000 -> 512
                activeNodeCount >= 250_000 -> 256
                activeNodeCount >= 50_000 -> 128
                else -> baseThreshold
            }
        }
    }
}
