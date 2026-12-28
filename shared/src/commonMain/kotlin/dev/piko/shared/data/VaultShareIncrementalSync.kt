package dev.piko.shared.data

import dev.piko.shared.log.PikoLog
import dev.piko.shared.state.ShareTreeDataSource
import dev.piko.shared.work.PikoDurableStore
import io.github.nihildigit.pikpak.FileStat
import io.github.nihildigit.pikpak.ShareUpdateRecord
import io.github.nihildigit.pikpak.shareIdFromUrl
import kotlin.time.Clock
import kotlin.time.Instant
import kotlin.time.TimeSource
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

/**
 * High-efficiency on-demand incremental updater for reference-saved PikPak share links.
 *
 * Supports three complementary acceleration paths:
 * 1. **Fast server-updates mode ([SyncMode.FAST_UPDATES])**: queries PikPak's native
 *    `/share_updates/v1/review/all` feed + `ShareInfo.newIds` and walks ONLY the exact changed
 *    folder paths (and newly created subfolders), completing in seconds even on 30k-folder shares.
 * 2. **Scoped subfolder sync (`selectedRootFolderIds`)**: lets the user sync only chosen top-level
 *    folders inside a massive share instead of the whole share root.
 * 3. **Bounded-concurrency full scan ([SyncMode.FULL_SCAN])**: 6-way concurrent wave traversal
 *    pipelined with 2,000-op SQLite batch commits via `Channel(2)`.
 *
 * Always append-only (existing local references remain untouched even if removed remotely) and
 * deduplicates with a primitive 128-bit hash set (~24 bytes/file) streamed directly from SQLite.
 */
object VaultShareIncrementalSync {

    private const val TAG = "VaultShareSync"
    private const val MAX_OPS_PER_BATCH = 2_000
    private const val DEFAULT_CONCURRENCY = 6
    private const val MAX_CONCURRENCY = 8
    private const val PIPELINE_CAPACITY = 2
    private const val MAX_UPDATE_PAGES = 8
    private const val MAX_GLOBAL_FALLBACK_PAGES = 3
    private const val UPDATE_PAGE_SIZE = 50
    private const val MAX_FOLLOWED_SHARES_PAGES = 10
    private const val FOLLOWED_SHARES_PAGE_SIZE = 50
    private const val DEFAULT_FEED_PAGE_TIMEOUT_MS = 35_000L
    private const val DEFAULT_FEED_TOTAL_TIMEOUT_MS = 60_000L
    private const val GLOBAL_FALLBACK_TIMEOUT_MS = 15_000L
    private const val PROBE_FEED_TIMEOUT_MS = 10_000L
    private const val MAX_REMOTE_LISTING_CACHE_ENTRIES = 512
    private const val MAX_REMOTE_LISTING_CACHE_ITEMS = 50_000
    private const val DEAD_FORMAT_ABORT_THRESHOLD = 18
    private const val FIRST_RUN_TIME_SAFETY_MARGIN_MS = 24L * 60L * 60L * 1000L
    private const val MTIME_FALLBACK_SAFETY_MARGIN_MS = 5L * 60L * 1000L

    enum class SyncMode {
        /** Queries PikPak's share update feed + `newIds` and walks only changed branches. */
        FAST_UPDATES,
        /** Full bounded-concurrency scan of the share (or selected top-level subfolders). */
        FULL_SCAN,
    }

    data class DetectedShareSource(
        val shareId: String,
        val canonicalUrl: String,
        val rawUrl: String,
        val existingFileCount: Int,
        val savedPassCode: String,
        val latestLocalCreatedAtMs: Long? = null,
    )

    class PreloadedFolderSkeleton internal constructor(
        internal val folders: List<AccountVaultLedger.FolderLightRow>,
        internal val scopeFolderIds: Set<String>,
    )

    /** Preloads the virtual folder skeleton once so multi-link batch sync avoids repeating SQLite queries. */
    suspend fun preloadFolderSkeleton(
        ledger: AccountVaultLedger,
        folderId: String,
    ): PreloadedFolderSkeleton = withContext(Dispatchers.Default) {
        val (folders, scope) = ledger.loadSubtreeFolderSkeleton(folderId)
        PreloadedFolderSkeleton(folders, scope)
    }

    /**
     * Fetches the account's followed shares (`GET /share_updates/v1/follow/list`) once per batch (~0.3s)
     * and returns `shareId -> shareUpdateTime`. Unchanged links skip slow per-share `/review/all` calls
     * completely in 0 ms!
     */
    suspend fun preloadFollowedShareUpdateTimes(
        dataSource: ShareTreeDataSource,
    ): Map<String, String> = withContext(Dispatchers.Default) {
        val start = TimeSource.Monotonic.markNow()
        val out = LinkedHashMap<String, String>()
        var pageToken = ""
        var pages = 0
        while (pages < MAX_FOLLOWED_SHARES_PAGES) {
            currentCoroutineContext().ensureActive()
            val page = dataSource.followedShares(pageToken = pageToken, pageSize = FOLLOWED_SHARES_PAGE_SIZE)
                .getOrNull() ?: break
            pages++
            for (share in page.shares) {
                val id = share.shareId.trim()
                val updateTime = share.shareUpdateTime.trim()
                if (id.isNotEmpty() && updateTime.isNotEmpty()) {
                    out[id] = updateTime
                }
            }
            pageToken = page.nextPageToken
            if (pageToken.isEmpty() || page.shares.isEmpty()) break
        }
        PikoLog.i(
            TAG,
            "Preloaded followed share update times: count=${out.size}, pages=$pages, elapsedMs=${start.elapsedNow().inWholeMilliseconds}",
        )
        out
    }

    data class RemoteSubfolderOption(
        val remoteId: String,
        val name: String,
        val isNew: Boolean,
        val modifiedTime: String,
    )

    data class ShareSyncProbe(
        val shareId: String,
        val shareTitle: String,
        val isFollowed: Boolean,
        val forbidFollow: Boolean,
        val newIdsCount: Int,
        val recentUpdatesCount: Int,
        val pendingUpdatesSinceCursor: Int,
        val hasCursor: Boolean,
        val selectableSubfolders: List<RemoteSubfolderOption>,
    ) {
        val fastFeedAvailable: Boolean get() = recentUpdatesCount > 0 || newIdsCount > 0
    }

    data class SyncProgress(
        val foldersScanned: Int,
        val filesScanned: Int,
        val addedFolders: Int,
        val addedFiles: Int,
        val skippedFiles: Int,
        val currentFolderName: String,
        val phaseLabel: String = "",
    )

    data class SyncOutcome(
        val shareId: String,
        val shareTitle: String,
        val usedMode: SyncMode,
        val serverUpdatesChecked: Int,
        val serverUpdatesAvailable: Boolean,
        val fastPathUnresolvedCount: Int = 0,
        val followedNow: Boolean,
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
        val rows = ledger.readSubtreeSourceStats(folderId)
        val countByShareId = LinkedHashMap<String, Int>()
        val rawByShareId = LinkedHashMap<String, String>()
        val latestTsByShareId = HashMap<String, Long>()
        for (row in rows) {
            val trimmed = row.source.trim()
            if (trimmed.isEmpty() || row.count <= 0) continue
            val shareId = shareIdFromUrl(trimmed)?.takeIf { it.isNotBlank() } ?: continue
            countByShareId[shareId] = (countByShareId[shareId] ?: 0) + row.count
            if (shareId !in rawByShareId) {
                rawByShareId[shareId] = trimmed
            }
            val prevTs = latestTsByShareId[shareId] ?: 0L
            if (row.latestCreatedAt > prevTs) {
                latestTsByShareId[shareId] = row.latestCreatedAt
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
                    latestLocalCreatedAtMs = latestTsByShareId[shareId]?.takeIf { it > 0L },
                )
            }
    }

    /**
     * Lightweight pre-flight probe (2 API calls) returning top-level selectable folders, follow
     * state, `newIds` count, and whether PikPak's fast update feed has records for [shareId].
     */
    suspend fun probeShareForSync(
        ledger: AccountVaultLedger,
        dataSource: ShareTreeDataSource,
        targetFolderId: String,
        targetFolderName: String,
        shareId: String,
        passCode: String = "",
        sourceUrl: String = "https://mypikpak.com/s/$shareId",
        account: String? = null,
        preloadedLatestFileCreatedAtMs: Long? = null,
        usePreloadedLatestFileCreatedAt: Boolean = false,
    ): Result<ShareSyncProbe> = withContext(Dispatchers.Default) {
        runSuspendCatching {
            val cleanShareId = shareId.trim()
            require(cleanShareId.isNotEmpty()) { "shareId must not be blank" }
            val cleanPassCode = passCode.trim().ifBlank {
                ledger.getSharePassCode(cleanShareId, expectedAccount = account).orEmpty().ifBlank {
                    extractPassCodeFromUrl(sourceUrl).orEmpty()
                }
            }

            val info = dataSource.shareInfo(cleanShareId, cleanPassCode).getOrThrow()
            if (cleanPassCode.isNotBlank()) {
                ledger.saveSharePassCode(cleanShareId, cleanPassCode, expectedAccount = account)
            }
            val shareTitle = info.title.ifBlank {
                info.files.singleOrNull()?.takeIf { it.isFolder && info.nextPageToken.isEmpty() }?.name.orEmpty()
            }.ifBlank { cleanShareId }

            // Collect top-level entries (and peel single matching root folder so user sees meaningful subfolders).
            val rootEntries = ArrayList<FileStat>(info.files.size).apply { addAll(info.files) }
            var nextRootToken = info.nextPageToken
            while (nextRootToken.isNotEmpty()) {
                currentCoroutineContext().ensureActive()
                val page = dataSource.shareFolderPage(cleanShareId, info.passCodeToken, "", nextRootToken).getOrThrow()
                rootEntries.addAll(page.files)
                nextRootToken = page.nextPageToken
            }

            val topLevelEntries: List<FileStat> = if (rootEntries.size == 1 && rootEntries[0].isFolder) {
                val singleRoot = rootEntries[0]
                val children = ArrayList<FileStat>()
                var token = ""
                var first = true
                while (first || token.isNotEmpty()) {
                    currentCoroutineContext().ensureActive()
                    val page = dataSource.shareFolderPage(cleanShareId, info.passCodeToken, singleRoot.id, token).getOrThrow()
                    children.addAll(page.files)
                    token = page.nextPageToken
                    first = false
                }
                children
            } else {
                rootEntries
            }

            val newIdSet = info.newIds.toHashSet()
            val folders = topLevelEntries
                .filter { it.isFolder }
                .map { stat ->
                    RemoteSubfolderOption(
                        remoteId = stat.id,
                        name = stat.name,
                        isNew = stat.id in newIdSet,
                        modifiedTime = stat.modifiedTime,
                    )
                }

            val lastCursor = ledger.getShareSyncCursor(cleanShareId, targetFolderId, expectedAccount = account)
            val firstRunCutoffMs = if (lastCursor == null) {
                val latestLocalTs = if (usePreloadedLatestFileCreatedAt) {
                    preloadedLatestFileCreatedAtMs
                } else {
                    ledger.latestFileCreatedAtForShare(targetFolderId, cleanShareId)
                }
                latestLocalTs?.let { (it - FIRST_RUN_TIME_SAFETY_MARGIN_MS).coerceAtLeast(0L) }
            } else {
                null
            }
            val updatesPage = withTimeoutOrNull(PROBE_FEED_TIMEOUT_MS) {
                dataSource.shareUpdatesForShare(cleanShareId, pageToken = "", pageSize = UPDATE_PAGE_SIZE).getOrNull()
            }
            val records = updatesPage?.records.orEmpty()
            val pendingSinceCursor = when {
                lastCursor != null -> records.count { it.autoId > lastCursor }
                firstRunCutoffMs != null -> records.count { rec ->
                    val ts = parseTimestampMillis(rec.updatedAt) ?: parseTimestampMillis(rec.createdAt)
                    ts == null || ts >= firstRunCutoffMs
                }
                else -> records.size
            }

            PikoLog.i(
                TAG,
                "Share probe: share=${maskShareId(cleanShareId)}, isFollow=${info.isFollow}, forbidFollow=${info.forbidFollow}, " +
                    "newIds=${info.newIds.size}, updatesPageRecords=${records.size}, pendingSinceCursor=$pendingSinceCursor, " +
                    "selectableFolders=${folders.size}",
            )

            ShareSyncProbe(
                shareId = cleanShareId,
                shareTitle = shareTitle,
                isFollowed = info.isFollow,
                forbidFollow = info.forbidFollow,
                newIdsCount = info.newIds.size,
                recentUpdatesCount = records.size,
                pendingUpdatesSinceCursor = pendingSinceCursor,
                hasCursor = lastCursor != null,
                selectableSubfolders = folders,
            )
        }
    }

    /**
     * Traverses the remote PikPak share [shareId] (via fast update feed, scoped subfolders, or
     * bounded-concurrency full scan) and incrementally adds any files not yet present under
     * [targetFolderId] into [ledger].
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
        mode: SyncMode = SyncMode.FAST_UPDATES,
        selectedRootFolderIds: Set<String>? = null,
        autoFollow: Boolean = false,
        fallbackToFullScanIfNoFeed: Boolean = true,
        concurrency: Int = DEFAULT_CONCURRENCY,
        preloadedFolderSkeleton: PreloadedFolderSkeleton? = null,
        preloadedLatestFileCreatedAtMs: Long? = null,
        usePreloadedLatestFileCreatedAt: Boolean = false,
        preloadedFollowedUpdateTimes: Map<String, String>? = null,
        feedPageTimeoutMs: Long = DEFAULT_FEED_PAGE_TIMEOUT_MS,
        nowMs: () -> Long = { Clock.System.now().toEpochMilliseconds() },
        onBatchTouched: (Set<String>) -> Unit = {},
        onProgress: (SyncProgress) -> Unit = {},
    ): Result<SyncOutcome> = withContext(Dispatchers.Default) {
        runSuspendCatching {
            val startMark = TimeSource.Monotonic.markNow()
            val cleanShareId = shareId.trim()
            require(cleanShareId.isNotEmpty()) { "shareId must not be blank" }
            val hasSubfolderScopeEarly = !selectedRootFolderIds.isNullOrEmpty()
            val remoteShareUpdateTime: String? = if (!hasSubfolderScopeEarly) {
                val map = preloadedFollowedUpdateTimes ?: if (mode == SyncMode.FAST_UPDATES) {
                    preloadFollowedShareUpdateTimes(dataSource)
                } else {
                    emptyMap()
                }
                map[cleanShareId]?.trim()?.takeIf { it.isNotEmpty() }
            } else {
                null
            }
            val savedShareUpdateTime = if (!hasSubfolderScopeEarly) {
                ledger.getShareSyncUpdateTime(cleanShareId, targetFolderId, expectedAccount = account)
            } else {
                null
            }
            val requiredUpdateClock = if (!hasSubfolderScopeEarly) {
                ledger.getShareSyncUpdateClock(cleanShareId, targetFolderId, expectedAccount = account) ?: 0L
            } else {
                0L
            }
            val localVaultClock = if (requiredUpdateClock > 0L) ledger.currentLogicalClock(account) else 0L
            val vaultCausallyReady = requiredUpdateClock <= 0L || localVaultClock >= requiredUpdateClock
            if (mode == SyncMode.FAST_UPDATES &&
                !hasSubfolderScopeEarly &&
                vaultCausallyReady &&
                remoteShareUpdateTime != null &&
                savedShareUpdateTime != null &&
                remoteShareUpdateTime == savedShareUpdateTime
            ) {
                PikoLog.i(
                    TAG,
                    "Fast-update skipped via shareUpdateTime: share=${maskShareId(cleanShareId)}, " +
                        "updateTime=$remoteShareUpdateTime, clock=$localVaultClock/$requiredUpdateClock, " +
                        "elapsedMs=${startMark.elapsedNow().inWholeMilliseconds}",
                )
                return@runSuspendCatching SyncOutcome(
                    shareId = cleanShareId,
                    shareTitle = cleanShareId,
                    usedMode = SyncMode.FAST_UPDATES,
                    serverUpdatesChecked = 0,
                    serverUpdatesAvailable = true,
                    fastPathUnresolvedCount = 0,
                    followedNow = false,
                    foldersScanned = 0,
                    filesScanned = 0,
                    addedFolders = 0,
                    addedFiles = 0,
                    skippedFiles = 0,
                    batchesCommitted = 0,
                    touchedFolders = emptySet(),
                )
            }

            val cleanPassCode = passCode.trim().ifBlank {
                ledger.getSharePassCode(cleanShareId, expectedAccount = account).orEmpty().ifBlank {
                    extractPassCodeFromUrl(sourceUrl).orEmpty()
                }
            }

            // 1. Probe share root (throws ShareUnavailableException(needsPassCode=true) if passcode needed).
            val info = dataSource.shareInfo(cleanShareId, cleanPassCode).getOrThrow()
            if (cleanPassCode.isNotBlank()) {
                ledger.saveSharePassCode(cleanShareId, cleanPassCode, expectedAccount = account)
            }
            val passCodeToken = info.passCodeToken
            val shareTitle = info.title.ifBlank {
                info.files.singleOrNull()?.takeIf { it.isFolder && info.nextPageToken.isEmpty() }?.name.orEmpty()
            }.ifBlank { cleanShareId }

            var followedNow = false
            if (autoFollow && !info.isFollow && !info.forbidFollow) {
                followedNow = dataSource.followShare(cleanShareId, passCodeToken).isSuccess
            }

            // 2. Load ONLY the lightweight folder skeleton (1 single SQLite query, reused across batch links).
            // File-level dedup indices are deferred lazily until we confirm there are remote folders to scan!
            val (folders, scopeFolderIds) = if (preloadedFolderSkeleton != null) {
                preloadedFolderSkeleton.folders to preloadedFolderSkeleton.scopeFolderIds
            } else {
                ledger.loadSubtreeFolderSkeleton(targetFolderId)
            }
            val childFolderByParentAndName = HashMap<String, HashMap<String, String>>()
            val folderIdsByName = HashMap<String, MutableList<String>>()
            val folderNameByVirtualId = HashMap<String, String>()
            val parentByVirtualId = HashMap<String, String>()
            for (f in folders) {
                val vId = VirtualVaultLocation.of(f.nodeId)
                childFolderByParentAndName
                    .getOrPut(f.parentFolderId) { HashMap() }[f.name] = vId
                folderIdsByName.getOrPut(f.name) { ArrayList(1) }.add(vId)
                folderNameByVirtualId[vId] = f.name
                parentByVirtualId[vId] = f.parentFolderId
            }

            // If targetFolderId already contains a source-grouped subfolder for this share (e.g.
            // "分享-<shareId>" / "Share-<shareId>" created by "Group by source link"), land new
            // folders directly inside it so repeated syncs never scatter folders outside their group!
            val directTargetChildren = folders.filter { it.parentFolderId == targetFolderId }
            val existingGroupRootId: String = run {
                val matchingGroups = directTargetChildren.filter { child ->
                    child.name.endsWith("-$cleanShareId") || child.name == cleanShareId
                }
                val chosen = matchingGroups.firstOrNull { child ->
                    val vId = VirtualVaultLocation.of(child.nodeId)
                    childFolderByParentAndName[vId]?.isNotEmpty() == true
                } ?: matchingGroups.firstOrNull()
                chosen?.let { VirtualVaultLocation.of(it.nodeId) } ?: targetFolderId
            }

            val groupSubtreeFolderIds: Set<String>? = if (existingGroupRootId != targetFolderId) {
                val sub = HashSet<String>()
                val q = ArrayDeque<String>()
                q.addLast(existingGroupRootId)
                sub.add(existingGroupRootId)
                while (q.isNotEmpty()) {
                    val cur = q.removeFirst()
                    childFolderByParentAndName[cur]?.values?.forEach { childVId ->
                        if (sub.add(childVId)) q.addLast(childVId)
                    }
                }
                sub
            } else {
                null
            }

            /**
             * Resolves a remote relative path against the local vault tree under [targetFolderId].
             * When a dedicated group folder ([existingGroupRootId]) exists for this share, strictly
             * restricts matching to its own subtree so updates can never cross-contaminate sibling
             * source groups that happen to share subfolder names!
             */
            fun resolveExistingLocalDest(relativePath: List<String>): String? {
                if (relativePath.isEmpty()) return existingGroupRootId
                fun walkFrom(baseId: String, startIdx: Int): String? {
                    var cur: String? = baseId
                    for (i in startIdx until relativePath.size) {
                        cur = cur?.let { childFolderByParentAndName[it]?.get(relativePath[i]) }
                    }
                    return cur
                }
                if (groupSubtreeFolderIds != null) {
                    walkFrom(existingGroupRootId, 0)?.let { return it }
                    if (relativePath.size >= 2) {
                        walkFrom(existingGroupRootId, 1)?.let { return it }
                    }
                    val leafName = relativePath.last()
                    val candidates = folderIdsByName[leafName]?.filter { it in groupSubtreeFolderIds }.orEmpty()
                    if (relativePath.size >= 2) {
                        val parentName = relativePath[relativePath.size - 2]
                        val parentMatched = candidates.filter { candId ->
                            val pId = parentByVirtualId[candId]
                            pId != null && folderNameByVirtualId[pId] == parentName
                        }
                        if (parentMatched.size == 1) return parentMatched[0]
                    }
                    if (candidates.size == 1) return candidates[0]
                    return null
                }

                walkFrom(targetFolderId, 0)?.let { return it }
                if (relativePath.size >= 2) {
                    walkFrom(targetFolderId, 1)?.let { return it }
                }
                // Do NOT fall back to global unique leaf-name matching across targetFolderId when
                // no dedicated group folder exists: sibling source groups may contain same-named
                // subfolders and must never be cross-contaminated!
                return null
            }

            // 3. Load all root pages for single-root alignment and path resolution.
            val rootEntries = ArrayList<FileStat>(info.files.size)
            rootEntries.addAll(info.files)
            var rootNextToken = info.nextPageToken
            while (rootNextToken.isNotEmpty()) {
                currentCoroutineContext().ensureActive()
                val page = dataSource.shareFolderPage(cleanShareId, passCodeToken, "", rootNextToken).getOrThrow()
                rootEntries.addAll(page.files)
                rootNextToken = page.nextPageToken
            }

            val existingTopNames = childFolderByParentAndName[targetFolderId]?.keys.orEmpty()
            val singleRootFolder = rootEntries.singleOrNull()?.takeIf { it.isFolder }
            val stripSingleRoot = singleRootFolder != null &&
                singleRootFolder.name == targetFolderName &&
                singleRootFolder.name !in existingTopNames

            // Bounded concurrency-safe memoized remote listing cache (bounded by BOTH folder count
            // AND total cached FileStat count) so giant remote folders never blow Android 512 MiB heap.
            val remoteListingCacheMutex = Mutex()
            val remoteListingCache = LinkedHashMap<String, CompletableDeferred<List<FileStat>>>()
            val remoteListingSizes = HashMap<String, Int>()
            var totalCachedListingItems = rootEntries.size
            remoteListingCache[""] = CompletableDeferred(rootEntries)
            remoteListingSizes[""] = rootEntries.size

            suspend fun listRemoteFolderAllPages(remoteFolderId: String): List<FileStat> {
                val (deferred, isOwner) = remoteListingCacheMutex.withLock {
                    val existing = remoteListingCache[remoteFolderId]
                    if (existing != null) {
                        existing to false
                    } else {
                        while (remoteListingCache.size >= MAX_REMOTE_LISTING_CACHE_ENTRIES ||
                            totalCachedListingItems >= MAX_REMOTE_LISTING_CACHE_ITEMS
                        ) {
                            val victim = remoteListingCache.entries.firstOrNull { (k, v) -> k.isNotEmpty() && v.isCompleted }?.key
                                ?: break
                            remoteListingCache.remove(victim)
                            totalCachedListingItems = (totalCachedListingItems - (remoteListingSizes.remove(victim) ?: 0)).coerceAtLeast(0)
                        }
                        val created = CompletableDeferred<List<FileStat>>()
                        remoteListingCache[remoteFolderId] = created
                        created to true
                    }
                }
                if (!isOwner) return deferred.await()
                return try {
                    val collected = ArrayList<FileStat>()
                    var nextToken = ""
                    var firstPage = true
                    while (firstPage || nextToken.isNotEmpty()) {
                        currentCoroutineContext().ensureActive()
                        val page = dataSource.shareFolderPage(cleanShareId, passCodeToken, remoteFolderId, nextToken).getOrThrow()
                        collected.addAll(page.files)
                        nextToken = page.nextPageToken
                        firstPage = false
                    }
                    deferred.complete(collected)
                    remoteListingCacheMutex.withLock {
                        if (remoteListingCache[remoteFolderId] === deferred) {
                            if (collected.size > MAX_REMOTE_LISTING_CACHE_ITEMS / 2) {
                                // Huge folder listing: don't pin it in cache after returning!
                                remoteListingCache.remove(remoteFolderId)
                            } else {
                                remoteListingSizes[remoteFolderId] = collected.size
                                totalCachedListingItems += collected.size
                            }
                        }
                    }
                    collected
                } catch (err: Throwable) {
                    remoteListingCacheMutex.withLock {
                        if (remoteListingCache[remoteFolderId] === deferred) {
                            remoteListingCache.remove(remoteFolderId)
                            totalCachedListingItems = (totalCachedListingItems - (remoteListingSizes.remove(remoteFolderId) ?: 0)).coerceAtLeast(0)
                        }
                    }
                    deferred.completeExceptionally(err)
                    throw err
                }
            }

            data class RemoteFolderTask(
                val remoteFolderId: String,
                val relativePath: List<String>,
                val displayName: String,
                /** When true (fast-update targeted node), descend only into new/changed child folders. */
                val pruneUnchangedSubfolders: Boolean = false,
                /** Optional `FileStat.modifiedTime` cutoff for timeout fallback traversal. */
                val modifiedTimeCutoffMs: Long? = null,
            )

            val queue = ArrayDeque<RemoteFolderTask>()
            val visitedRemoteFolders = HashSet<String>()
            val changedNodeIds = HashSet<String>().apply { addAll(info.newIds) }
            var usedMode = mode
            var serverUpdatesChecked = 0
            var serverUpdatesAvailable = false
            var fastPathUnresolvedCount = 0
            var highestUpdateAutoId = 0L
            var allowSaveCursor = false
            var allowSaveUpdateTime = false

            val effectiveConcurrency = concurrency.coerceIn(1, MAX_CONCURRENCY)
            val hasSubfolderScope = !selectedRootFolderIds.isNullOrEmpty()
            val effectiveBaseRemoteId = if (stripSingleRoot) singleRootFolder!!.id else ""

            if (hasSubfolderScope) {
                // User explicitly picked specific top-level subfolders to sync (fast scoped scan).
                usedMode = SyncMode.FULL_SCAN
                val baseEntries = if (singleRootFolder != null) {
                    listRemoteFolderAllPages(singleRootFolder.id)
                } else {
                    rootEntries
                }
                val basePrefix = if (singleRootFolder != null && !stripSingleRoot) {
                    listOf(singleRootFolder.name)
                } else {
                    emptyList()
                }
                for (stat in baseEntries) {
                    if (stat.isFolder && stat.id in selectedRootFolderIds!!) {
                        if (visitedRemoteFolders.add(stat.id)) {
                            queue.addLast(
                                RemoteFolderTask(
                                    remoteFolderId = stat.id,
                                    relativePath = basePrefix + stat.name,
                                    displayName = stat.name,
                                    pruneUnchangedSubfolders = false,
                                ),
                            )
                        }
                    }
                }
            } else if (mode == SyncMode.FAST_UPDATES) {
                onProgress(SyncProgress(0, 0, 0, 0, 0, shareTitle, phaseLabel = "fast_probe"))
                val lastCursor = ledger.getShareSyncCursor(cleanShareId, targetFolderId, expectedAccount = account)
                // On first run (no cursor yet), stop scanning historical review records older than
                // (latest local saved file timestamp - 24h) so we don't chase years-old history.
                val firstRunCutoffMs = if (lastCursor == null) {
                    val latestLocalTs = if (usePreloadedLatestFileCreatedAt) {
                        preloadedLatestFileCreatedAtMs
                    } else {
                        ledger.latestFileCreatedAtForShare(targetFolderId, cleanShareId, preloadedScopeFolderIds = scopeFolderIds)
                    }
                    latestLocalTs?.let { (it - FIRST_RUN_TIME_SAFETY_MARGIN_MS).coerceAtLeast(0L) }
                } else {
                    null
                }
                val collectedRecords = ArrayList<ShareUpdateRecord>()
                var pageToken = ""
                var pageIdx = 0
                var reachedWatermark = false
                var skippedOldByTime = 0
                var feedCallSucceeded = false
                var usedGlobalFallback = false
                var feedError: String? = null
                val feedBudgetMark = TimeSource.Monotonic.markNow()
                val feedTotalBudgetMs = if (feedPageTimeoutMs > 0L) {
                    maxOf(feedPageTimeoutMs, DEFAULT_FEED_TOTAL_TIMEOUT_MS)
                } else {
                    0L
                }
                val seenFeedTokens = HashSet<String>()
                while (pageIdx < MAX_UPDATE_PAGES && !reachedWatermark) {
                    currentCoroutineContext().ensureActive()
                    val pageRes = if (feedPageTimeoutMs > 0L) {
                        val remainingTotalMs = feedTotalBudgetMs - feedBudgetMark.elapsedNow().inWholeMilliseconds
                        if (remainingTotalMs <= 0L) {
                            Result.failure(RuntimeException("Feed total budget exceeded (${feedTotalBudgetMs}ms)"))
                        } else {
                            val pageCapMs = minOf(feedPageTimeoutMs, remainingTotalMs)
                            withTimeoutOrNull(pageCapMs) {
                                dataSource.shareUpdatesForShare(cleanShareId, pageToken = pageToken, pageSize = UPDATE_PAGE_SIZE)
                            } ?: Result.failure(RuntimeException("Feed page timed out after ${pageCapMs}ms"))
                        }
                    } else {
                        dataSource.shareUpdatesForShare(cleanShareId, pageToken = pageToken, pageSize = UPDATE_PAGE_SIZE)
                    }
                    val page = pageRes.getOrElse { err ->
                        feedError = "${err::class.simpleName}:${err.message?.take(60)}"
                        break
                    }
                    feedCallSucceeded = true
                    if (page.records.isEmpty()) {
                        val nextTok = page.nextPageToken
                        pageIdx++
                        if (nextTok.isEmpty() || !seenFeedTokens.add(nextTok)) {
                            pageToken = ""
                            break
                        }
                        pageToken = nextTok
                        continue
                    }
                    // PikPak's `/review/all` commonly returns records in ASCENDING (oldest-first) autoId
                    // order, NOT descending! Only break early when a page is genuinely descending; for
                    // ascending/unsorted pages, filter with `continue` so trailing new updates aren't missed!
                    val firstPositiveAutoId = page.records.firstOrNull { it.autoId > 0L }?.autoId ?: 0L
                    val lastPositiveAutoId = page.records.lastOrNull { it.autoId > 0L }?.autoId ?: 0L
                    val isDescendingPage = page.records.size >= 2 && firstPositiveAutoId > lastPositiveAutoId
                    for (rec in page.records) {
                        if (rec.autoId > highestUpdateAutoId) highestUpdateAutoId = rec.autoId
                        if (lastCursor != null && rec.autoId > 0L && rec.autoId <= lastCursor) {
                            if (isDescendingPage) {
                                reachedWatermark = true
                                break
                            } else {
                                continue
                            }
                        }
                        if (firstRunCutoffMs != null) {
                            val recMs = parseTimestampMillis(rec.updatedAt) ?: parseTimestampMillis(rec.createdAt)
                            if (recMs != null && recMs < firstRunCutoffMs) {
                                skippedOldByTime++
                                if (isDescendingPage) {
                                    reachedWatermark = true
                                    break
                                } else {
                                    continue
                                }
                            }
                        }
                        collectedRecords += rec
                    }
                    val nextTok = page.nextPageToken
                    pageIdx++
                    if (nextTok.isEmpty() || !seenFeedTokens.add(nextTok)) {
                        pageToken = ""
                        break
                    }
                    pageToken = nextTok
                }

                // True ONLY when per-share `/review/all` completed without error and without hitting
                // MAX_UPDATE_PAGES truncation while more pages remained.
                val perSharePaginationComplete = feedCallSucceeded &&
                    feedError == null &&
                    (reachedWatermark || pageToken.isEmpty())

                // Fallback to PikPak's fast global recent updates feed (`/share_updates/v1/review`)
                // whenever per-share `/review/all` times out or fails on slow shares.
                val perShareFeedFailed = !feedCallSucceeded || feedError != null
                var globalFallbackComplete = false
                if (!feedCallSucceeded) {
                    var globalToken = ""
                    var globalPageIdx = 0
                    val seenGlobalTokens = HashSet<String>()
                    while (globalPageIdx < MAX_GLOBAL_FALLBACK_PAGES) {
                        currentCoroutineContext().ensureActive()
                        val gPage = withTimeoutOrNull(GLOBAL_FALLBACK_TIMEOUT_MS) {
                            dataSource.shareUpdates(pageToken = globalToken, pageSize = UPDATE_PAGE_SIZE).getOrNull()
                        } ?: break
                        usedGlobalFallback = true
                        feedCallSucceeded = true
                        if (gPage.records.isEmpty()) {
                            val nextG = gPage.nextPageToken
                            globalPageIdx++
                            if (nextG.isEmpty() || !seenGlobalTokens.add(nextG)) {
                                globalFallbackComplete = true
                                break
                            }
                            globalToken = nextG
                            continue
                        }
                        for (rec in gPage.records) {
                            if (rec.shareId != cleanShareId) continue
                            if (rec.autoId > highestUpdateAutoId) highestUpdateAutoId = rec.autoId
                            if (lastCursor != null && rec.autoId > 0L && rec.autoId <= lastCursor) continue
                            collectedRecords += rec
                        }
                        val nextG = gPage.nextPageToken
                        globalPageIdx++
                        if (nextG.isEmpty() || !seenGlobalTokens.add(nextG)) {
                            globalFallbackComplete = true
                            break
                        }
                        globalToken = nextG
                    }
                }
                val paginationComplete = perSharePaginationComplete || (usedGlobalFallback && globalFallbackComplete)

                serverUpdatesChecked = collectedRecords.size
                val previouslySeenNewIds = if (lastCursor != null) {
                    ledger.getShareSeenNewIds(cleanShareId, targetFolderId, expectedAccount = account)
                } else {
                    emptySet()
                }
                val unseenNewIds = info.newIds.filterNotTo(HashSet()) { it in previouslySeenNewIds }
                val hasUnseenNewIds = unseenNewIds.isNotEmpty()
                serverUpdatesAvailable = collectedRecords.isNotEmpty() || hasUnseenNewIds ||
                    (feedCallSucceeded && (lastCursor != null || skippedOldByTime > 0))

                for (rec in collectedRecords) {
                    parseUpdateFileIds(rec.fileIds).forEach(changedNodeIds::add)
                }

                // Extract unique normalized candidate paths from update records.
                // Note: PikPak's review/all commonly returns `folderPath = "/<rootId>/<targetFolderId>"`
                // while `folderName` is the display name of `<targetFolderId>` itself (NOT a child folder!).
                // When `base` ends with a PikPak ID, resolve `base` directly without appending `folderName`
                // so we avoid wasting an extra API listing on every single target folder during resolution.
                val uniquePathVariants = LinkedHashSet<Pair<List<String>, List<String>?>>()
                for (rec in collectedRecords) {
                    val base = normalizeUpdateFolderPath(rec.folderPath, rec.folderName)
                    val cleanName = rec.folderName.trim()
                    val baseEndsWithId = base.isNotEmpty() && looksLikePikPakId(base.last())
                    val withLeaf = if (!baseEndsWithId && cleanName.isNotEmpty() && base.isNotEmpty() && base.last() != cleanName) {
                        base + cleanName
                    } else {
                        null
                    }
                    uniquePathVariants += (withLeaf ?: base) to (if (withLeaf != null) base else null)
                }

                // Privacy-safe structural diagnostic sample (logged IMMEDIATELY before path resolution!).
                val sampleDiag = collectedRecords.firstOrNull()?.let { rec ->
                    val segs = normalizeUpdateFolderPath(rec.folderPath, rec.folderName)
                    val firstSeg = segs.firstOrNull().orEmpty()
                    val lastSeg = segs.lastOrNull().orEmpty()
                    val fids = parseUpdateFileIds(rec.fileIds)
                    val parsedTs = parseTimestampMillis(rec.updatedAt) ?: parseTimestampMillis(rec.createdAt)
                    "recType=${rec.recordType},fpLen=${rec.folderPath.length},fnLen=${rec.folderName.length}," +
                        "hasSlash=${'/' in rec.folderPath},hasGt=${'>' in rec.folderPath},hasJson=${'[' in rec.folderPath}," +
                        "segs=${segs.size},firstIdLike=${looksLikePikPakId(firstSeg)},lastIdLike=${looksLikePikPakId(lastSeg)}," +
                        "fids=${fids.size},fid0IdLike=${looksLikePikPakId(fids.firstOrNull().orEmpty())}," +
                        "uLen=${rec.updatedAt.length},cLen=${rec.createdAt.length},tsOk=${parsedTs != null}"
                } ?: "none"

                PikoLog.i(
                    TAG,
                    "Fast-update feed: share=${maskShareId(cleanShareId)}, pages=$pageIdx, records=$serverUpdatesChecked, " +
                        "skippedOldByTime=$skippedOldByTime, cutoffMs=$firstRunCutoffMs, uniquePaths=${uniquePathVariants.size}, " +
                        "newIds=${unseenNewIds.size}/${info.newIds.size}, cursor=$lastCursor, globalFallback=$usedGlobalFallback, " +
                        "feedErr=$feedError, sample=[$sampleDiag]",
                )

                // Pre-index both root folders AND (when singleRootFolder != null) its immediate children
                // by name AND by remote ID so owner-prefixed / ID-based / root-omitted paths all resolve!
                val rootChildrenForMatch = rootEntries.filter { it.isFolder }
                val rootFolderKeys = HashSet<String>().apply {
                    for (f in rootChildrenForMatch) {
                        add(f.name)
                        add(f.id)
                    }
                }
                val singleRootChildren = if (singleRootFolder != null && (uniquePathVariants.isNotEmpty() || hasUnseenNewIds)) {
                    listRemoteFolderAllPages(singleRootFolder.id)
                } else {
                    emptyList()
                }
                val singleRootChildFolderKeys = HashSet<String>().apply {
                    for (f in singleRootChildren) {
                        if (f.isFolder) {
                            add(f.name)
                            add(f.id)
                        }
                    }
                }

                data class PathResolveResult(
                    val task: RemoteFolderTask?,
                    val partialLeafFallback: Boolean = false,
                    val modifiedTimeMs: Long? = null,
                )

                suspend fun resolvePathCandidate(segments: List<String>): PathResolveResult {
                    if (segments.isEmpty()) {
                        return PathResolveResult(
                            RemoteFolderTask(
                                remoteFolderId = effectiveBaseRemoteId,
                                relativePath = emptyList(),
                                displayName = shareTitle,
                                pruneUnchangedSubfolders = true,
                            ),
                            modifiedTimeMs = singleRootFolder?.modifiedTime?.let(::parseTimestampMillis),
                        )
                    }

                    val candidateStarts = ArrayList<Pair<String, Pair<List<String>, List<String>>>>()
                    // 1) Direct from share root ("")
                    candidateStarts += "" to (emptyList<String>() to segments)
                    // 2) Suffix starting from any segment matching a share-root folder name or ID
                    for (i in 1 until segments.size) {
                        if (segments[i] in rootFolderKeys) {
                            candidateStarts += "" to (emptyList<String>() to segments.subList(i, segments.size))
                        }
                    }
                    // 3) Inside singleRootFolder (direct, stripped root, or suffix matching any of its child folders!)
                    if (singleRootFolder != null) {
                        val baseRel = if (stripSingleRoot) emptyList() else listOf(singleRootFolder.name)
                        val trimmed = if (segments.firstOrNull() == singleRootFolder.name || segments.firstOrNull() == singleRootFolder.id) {
                            segments.drop(1)
                        } else {
                            segments
                        }
                        candidateStarts += singleRootFolder.id to (baseRel to trimmed)
                        for (i in 1 until segments.size) {
                            if (segments[i] in singleRootChildFolderKeys) {
                                candidateStarts += singleRootFolder.id to (baseRel to segments.subList(i, segments.size))
                            }
                        }
                    }

                    for ((startRemoteId, relAndRemaining) in candidateStarts) {
                        val (startRel, remaining) = relAndRemaining
                        var curRemoteId = startRemoteId
                        var lastMatchedStat: FileStat? = if (startRemoteId == singleRootFolder?.id) singleRootFolder else null
                        val curRel = ArrayList(startRel)
                        var matchedSteps = 0
                        var fullMatch = true
                        var partialLeaf = false
                        for (idx in remaining.indices) {
                            val seg = remaining[idx]
                            val children = listRemoteFolderAllPages(curRemoteId)
                            val nextFolder = children.firstOrNull {
                                it.isFolder && (it.name == seg || it.id == seg)
                            }
                            if (nextFolder != null) {
                                curRemoteId = nextFolder.id
                                lastMatchedStat = nextFolder
                                if (!(stripSingleRoot && startRemoteId == "" && curRel.isEmpty() && nextFolder.id == singleRootFolder?.id)) {
                                    curRel += nextFolder.name
                                }
                                matchedSteps++
                            } else {
                                // If the LAST segment is a FILE inside curRemoteId (or a moved/deleted leaf
                                // after matching >= 1 real folder), scan curRemoteId instead of dropping the path!
                                val isLast = idx == remaining.lastIndex
                                val matchesFileInCur = isLast && children.any { !it.isFolder && (it.name == seg || it.id == seg) }
                                if (matchesFileInCur || (isLast && matchedSteps > 0)) {
                                    partialLeaf = true
                                    break
                                }
                                fullMatch = false
                                break
                            }
                        }
                        if (fullMatch && (matchedSteps > 0 || remaining.isEmpty())) {
                            return PathResolveResult(
                                task = RemoteFolderTask(
                                    remoteFolderId = curRemoteId,
                                    relativePath = curRel,
                                    displayName = curRel.lastOrNull() ?: shareTitle,
                                    pruneUnchangedSubfolders = true,
                                ),
                                partialLeafFallback = partialLeaf,
                                modifiedTimeMs = lastMatchedStat?.modifiedTime?.let(::parseTimestampMillis),
                            )
                        }
                    }
                    return PathResolveResult(null)
                }

                var resolvedPathCount = 0
                var unresolvedPathCount = 0
                var partialLeafFallbackCount = 0
                var skippedOldByFolderMod = 0
                var matchedLocalFolderCount = 0
                var abortedDeadFormat = false

                // Resolve update paths concurrently in bounded waves with live UI progress and
                // an early dead-format circuit breaker (prevents burning hundreds of API calls on
                // an incompatible path prefix).
                val pathList = uniquePathVariants.toList()
                var pathIdx = 0
                while (pathIdx < pathList.size) {
                    currentCoroutineContext().ensureActive()
                    val waveEnd = (pathIdx + effectiveConcurrency).coerceAtMost(pathList.size)
                    val wave = pathList.subList(pathIdx, waveEnd)
                    val waveResults = coroutineScope {
                        wave.map { (primarySegs, fallbackSegs) ->
                            async {
                                val primary = resolvePathCandidate(primarySegs)
                                if (primary.task != null) {
                                    primary
                                } else if (fallbackSegs != null) {
                                    resolvePathCandidate(fallbackSegs)
                                } else {
                                    primary
                                }
                            }
                        }.awaitAll()
                    }
                    for (res in waveResults) {
                        val task = res.task
                        if (task != null) {
                            resolvedPathCount++
                            if (res.partialLeafFallback) partialLeafFallbackCount++
                            val localDest = resolveExistingLocalDest(task.relativePath)
                            if (localDest != null) matchedLocalFolderCount++
                            // On first run (no cursor or savedUpdateTime yet), PikPak's review/all returns empty
                            // record timestamps and hundreds of historical records. Skip already-saved folders
                            // whose remote `modifiedTime` is strictly older than (latestLocalCreatedAt - 24h)
                            // and not in newIds.
                            val isUnchangedHistoricalFolder = lastCursor == null &&
                                savedShareUpdateTime == null &&
                                firstRunCutoffMs != null &&
                                localDest != null &&
                                task.remoteFolderId !in info.newIds &&
                                res.modifiedTimeMs != null &&
                                res.modifiedTimeMs < firstRunCutoffMs
                            if (isUnchangedHistoricalFolder) {
                                skippedOldByFolderMod++
                            } else if (visitedRemoteFolders.add(task.remoteFolderId)) {
                                queue.addLast(task)
                            }
                        } else {
                            unresolvedPathCount++
                        }
                    }
                    pathIdx = waveEnd
                    if (pathList.size > 1) {
                        onProgress(
                            SyncProgress(
                                foldersScanned = 0,
                                filesScanned = 0,
                                addedFolders = 0,
                                addedFiles = 0,
                                skippedFiles = 0,
                                currentFolderName = "$pathIdx / ${pathList.size}",
                                phaseLabel = "resolve_paths",
                            ),
                        )
                    }
                    if (resolvedPathCount == 0 && unresolvedPathCount >= DEAD_FORMAT_ABORT_THRESHOLD) {
                        abortedDeadFormat = true
                        unresolvedPathCount += (pathList.size - pathIdx)
                        break
                    }
                }

                // Also seed any folders/files marked in ShareInfo.newIds not yet processed in prior syncs!
                if (hasUnseenNewIds) {
                    suspend fun seedNewIdsIn(parentRemoteId: String, parentRel: List<String>) {
                        val entries = listRemoteFolderAllPages(parentRemoteId)
                        for (stat in entries) {
                            if (stat.id !in unseenNewIds) continue
                            if (stat.isFolder) {
                                val nextRel = if (stripSingleRoot && parentRemoteId == "" && stat.id == singleRootFolder?.id) {
                                    emptyList()
                                } else {
                                    parentRel + stat.name
                                }
                                if (visitedRemoteFolders.add(stat.id)) {
                                    queue.addLast(
                                        RemoteFolderTask(
                                            remoteFolderId = stat.id,
                                            relativePath = nextRel,
                                            displayName = stat.name,
                                            pruneUnchangedSubfolders = true,
                                        ),
                                    )
                                }
                            } else {
                                if (visitedRemoteFolders.add(parentRemoteId)) {
                                    queue.addLast(
                                        RemoteFolderTask(
                                            remoteFolderId = parentRemoteId,
                                            relativePath = parentRel,
                                            displayName = parentRel.lastOrNull() ?: shareTitle,
                                            pruneUnchangedSubfolders = true,
                                        ),
                                    )
                                }
                            }
                        }
                    }
                    seedNewIdsIn("", emptyList())
                    if (singleRootFolder != null) {
                        val srRel = if (stripSingleRoot) emptyList() else listOf(singleRootFolder.name)
                        seedNewIdsIn(singleRootFolder.id, srRel)
                    }
                }

                // When per-share `/review/all` timed out or failed and global `/review` yielded no
                // concrete folder paths (e.g. only pathless `recType=follow` or 0 records), fall back
                // to a bounded `modifiedTime`-guided scan from the share root: descends ONLY into
                // brand-new folders and folders whose `modifiedTime >= mtimeFallbackCutoffMs`, pruning
                // all unchanged historical subtrees in O(1)!
                val hasConcreteFeedPaths = uniquePathVariants.any { (primary, fallback) ->
                    primary.isNotEmpty() || !fallback.isNullOrEmpty()
                }
                val savedUpdateMs = savedShareUpdateTime?.let(::parseTimestampMillis)
                val mtimeFallbackCutoffMs = savedUpdateMs?.let { (it - MTIME_FALLBACK_SAFETY_MARGIN_MS).coerceAtLeast(0L) }
                    ?: firstRunCutoffMs
                var usedMtimeFallback = false
                if (perShareFeedFailed &&
                    (usedGlobalFallback || !fallbackToFullScanIfNoFeed) &&
                    !hasConcreteFeedPaths &&
                    skippedOldByFolderMod == 0 &&
                    mtimeFallbackCutoffMs != null &&
                    mtimeFallbackCutoffMs > 0L
                ) {
                    val mtimeRootRemoteId = singleRootFolder?.id ?: effectiveBaseRemoteId
                    val mtimeRootRelPath = if (singleRootFolder != null && !stripSingleRoot &&
                        childFolderByParentAndName[existingGroupRootId]?.containsKey(singleRootFolder.name) == true
                    ) {
                        listOf(singleRootFolder.name)
                    } else {
                        emptyList()
                    }
                    val mtimeRootTask = RemoteFolderTask(
                        remoteFolderId = mtimeRootRemoteId,
                        relativePath = mtimeRootRelPath,
                        displayName = singleRootFolder?.name ?: shareTitle,
                        pruneUnchangedSubfolders = true,
                        modifiedTimeCutoffMs = mtimeFallbackCutoffMs,
                    )
                    if (queue.isNotEmpty()) {
                        val upgraded = ArrayDeque<RemoteFolderTask>(queue.size)
                        var replacedRoot = false
                        while (queue.isNotEmpty()) {
                            val t = queue.removeFirst()
                            if (t.remoteFolderId == effectiveBaseRemoteId || t.remoteFolderId == "") {
                                if (!replacedRoot) {
                                    visitedRemoteFolders.add(mtimeRootRemoteId)
                                    upgraded.addLast(mtimeRootTask)
                                    replacedRoot = true
                                }
                            } else {
                                upgraded.addLast(t)
                            }
                        }
                        queue.addAll(upgraded)
                        if (!replacedRoot && visitedRemoteFolders.add(mtimeRootRemoteId)) {
                            queue.addLast(mtimeRootTask)
                            usedMtimeFallback = true
                        } else {
                            usedMtimeFallback = replacedRoot
                        }
                    } else if (visitedRemoteFolders.add(mtimeRootRemoteId)) {
                        queue.addLast(mtimeRootTask)
                        usedMtimeFallback = true
                    }
                    if (usedMtimeFallback) {
                        serverUpdatesAvailable = true
                    }
                }

                fastPathUnresolvedCount = unresolvedPathCount
                PikoLog.i(
                    TAG,
                    "Fast-update plan: share=${maskShareId(cleanShareId)}, records=$serverUpdatesChecked, skippedOldByTime=$skippedOldByTime, " +
                        "skippedOldMod=$skippedOldByFolderMod, matchedLocal=$matchedLocalFolderCount/$resolvedPathCount, " +
                        "uniquePaths=${uniquePathVariants.size}, resolvedPaths=$resolvedPathCount (partialLeaf=$partialLeafFallbackCount, abortedDead=$abortedDeadFormat), " +
                        "unresolvedPaths=$unresolvedPathCount, newIds=${info.newIds.size}, seededFolders=${queue.size}, " +
                        "mtimeFallback=$usedMtimeFallback, pageComplete=$paginationComplete, cursor=$lastCursor, maxAutoId=$highestUpdateAutoId, feedErr=$feedError",
                )

                // Strict completeness guard: NEVER advance cursor or shareUpdateTime if any update
                // record failed path resolution or pagination was truncated/errored!
                val allPathsResolved = unresolvedPathCount == 0 && !abortedDeadFormat
                val remoteUpdateMs = remoteShareUpdateTime?.let(::parseTimestampMillis)
                val shareOlderThanLocalSave = collectedRecords.isEmpty() &&
                    !hasUnseenNewIds &&
                    remoteUpdateMs != null &&
                    firstRunCutoffMs != null &&
                    remoteUpdateMs < firstRunCutoffMs
                if (shareOlderThanLocalSave) {
                    serverUpdatesAvailable = true
                }
                allowSaveCursor = paginationComplete &&
                    allPathsResolved &&
                    highestUpdateAutoId > 0L &&
                    (queue.isNotEmpty() || skippedOldByFolderMod > 0 || (collectedRecords.isEmpty() && (lastCursor != null || skippedOldByTime > 0)))
                allowSaveUpdateTime = allPathsResolved && remoteShareUpdateTime != null && (
                    allowSaveCursor ||
                        usedMtimeFallback ||
                        (paginationComplete && skippedOldByFolderMod > 0) ||
                        (paginationComplete && shareOlderThanLocalSave) ||
                        (feedCallSucceeded && paginationComplete && collectedRecords.isEmpty() && !hasUnseenNewIds && (lastCursor != null || skippedOldByTime > 0))
                    )

                if (collectedRecords.isNotEmpty() && queue.isEmpty() && skippedOldByFolderMod == 0) {
                    // Server returned update records, but NONE resolved -> mark fast feed unresolved so UI never lies!
                    serverUpdatesAvailable = false
                }

                val shouldFallback = when {
                    queue.isNotEmpty() -> false
                    skippedOldByFolderMod > 0 -> false
                    shareOlderThanLocalSave -> false
                    feedCallSucceeded && collectedRecords.isEmpty() && !hasUnseenNewIds && (lastCursor != null || skippedOldByTime > 0) -> false
                    else -> fallbackToFullScanIfNoFeed
                }
                if (shouldFallback) {
                    usedMode = SyncMode.FULL_SCAN
                    visitedRemoteFolders.clear()
                    visitedRemoteFolders.add(effectiveBaseRemoteId)
                    queue.addLast(
                        RemoteFolderTask(
                            remoteFolderId = effectiveBaseRemoteId,
                            relativePath = emptyList(),
                            displayName = if (stripSingleRoot) singleRootFolder!!.name else shareTitle,
                            pruneUnchangedSubfolders = false,
                        ),
                    )
                }
            } else {
                // Explicit FULL_SCAN from aligned share root.
                usedMode = SyncMode.FULL_SCAN
                visitedRemoteFolders.add(effectiveBaseRemoteId)
                queue.addLast(
                    RemoteFolderTask(
                        remoteFolderId = effectiveBaseRemoteId,
                        relativePath = emptyList(),
                        displayName = if (stripSingleRoot) singleRootFolder!!.name else shareTitle,
                        pruneUnchangedSubfolders = false,
                    ),
                )
            }

            val canonicalSource = sourceUrl.trim().ifBlank { "https://mypikpak.com/s/$cleanShareId" }
            val pendingOps = ArrayList<VaultOp>(MAX_OPS_PER_BATCH)
            val touchedFolders = LinkedHashSet<String>()
            var timestamp = nowMs()
            var foldersScanned = 0
            var filesScanned = 0
            var addedFolders = 0
            var addedFiles = 0
            var skippedFiles = 0
            var batchesCommitted = 0

            // Lazy file-level dedup indices: built ONLY when queue.isNotEmpty()!
            // 1) Share-wide (gcid, size) set loaded in 1 single SQLite query (skips unrelated shares).
            // 2) Per-folder indexed lookup (`parent_ref`) loaded on demand ONLY for local folders actually visited.
            val gcidSizeSet = CompactHash128Set()
            val folderNameSizeSet = CompactHash128Set()
            val loadedLocalDedupFolders = HashSet<String>()
            if (queue.isNotEmpty()) {
                ledger.streamActiveGcidSizesForShare(scopeFolderIds, cleanShareId) { gcidUpper, size ->
                    gcidSizeSet.add(fingerprint128("$gcidUpper:$size"))
                }
            }
            fun ensureLocalFolderDedupLoaded(localFolderId: String) {
                if (!loadedLocalDedupFolders.add(localFolderId)) return
                for (row in ledger.directActiveFileKeysIn(localFolderId)) {
                    if (row.gcidUpper.isNotEmpty()) {
                        gcidSizeSet.add(fingerprint128("${row.gcidUpper}:${row.size}"))
                    }
                    folderNameSizeSet.add(fingerprint128("$localFolderId\u0000${row.name}\u0000${row.size}"))
                }
            }

            fun ensureLocalFolderPath(relativePath: List<String>): String {
                var currentParent = existingGroupRootId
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
                        phaseLabel = if (usedMode == SyncMode.FAST_UPDATES) "fast_sync" else "full_scan",
                    ),
                )
            }

            suspend fun fetchTaskEntries(task: RemoteFolderTask): Pair<RemoteFolderTask, List<FileStat>> {
                currentCoroutineContext().ensureActive()
                val cached = remoteListingCacheMutex.withLock { remoteListingCache[task.remoteFolderId] }
                if (cached != null) return task to cached.await()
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
                        if (report.touchedFolders.isNotEmpty()) {
                            writtenTouched += report.touchedFolders
                            onBatchTouched(report.touchedFolders)
                        }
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
                            listOf(fetchTaskEntries(wave[0]))
                        } else {
                            wave.map { task ->
                                async { fetchTaskEntries(task) }
                            }.awaitAll()
                        }

                        for ((task, entries) in fetchedWave) {
                            foldersScanned++
                            var existingLocalDest = resolveExistingLocalDest(task.relativePath)
                            if (existingLocalDest != null) {
                                ensureLocalFolderDedupLoaded(existingLocalDest)
                            }

                            var skippedInThisFolder = 0
                            val childFolders = ArrayList<FileStat>()
                            for (stat in entries) {
                                if (stat.isFolder) {
                                    childFolders += stat
                                    continue
                                }
                                filesScanned++
                                val gcid = stat.hash.trim()
                                if (gcid.isEmpty()) {
                                    skippedFiles++
                                    skippedInThisFolder++
                                    continue
                                }
                                val gcidFp = fingerprint128("${gcid.uppercase()}:${stat.sizeBytes}")
                                if (gcidSizeSet.contains(gcidFp)) {
                                    skippedFiles++
                                    skippedInThisFolder++
                                    continue
                                }
                                if (existingLocalDest != null) {
                                    val pathFp = fingerprint128("$existingLocalDest\u0000${stat.name}\u0000${stat.sizeBytes}")
                                    if (folderNameSizeSet.contains(pathFp)) {
                                        skippedFiles++
                                        skippedInThisFolder++
                                        continue
                                    }
                                }

                                val destFolderId = existingLocalDest ?: ensureLocalFolderPath(task.relativePath).also {
                                    existingLocalDest = it
                                    val leafName = task.relativePath.lastOrNull()
                                    if (leafName != null) {
                                        folderIdsByName.getOrPut(leafName) { ArrayList(1) }.add(it)
                                        folderNameByVirtualId[it] = leafName
                                    }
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

                            for (stat in childFolders) {
                                val existsUnderParent = existingLocalDest?.let {
                                    childFolderByParentAndName[it]?.containsKey(stat.name) == true
                                } == true
                                val existsAnywhereInScope = stat.name in folderIdsByName
                                val childModMs = parseTimestampMillis(stat.modifiedTime)
                                val recentlyModified = task.modifiedTimeCutoffMs != null &&
                                    childModMs != null &&
                                    childModMs >= task.modifiedTimeCutoffMs
                                val shouldDescend = if (!task.pruneUnchangedSubfolders) {
                                    true
                                } else if (stat.id in changedNodeIds || recentlyModified) {
                                    true
                                } else if (existingLocalDest != null) {
                                    // Parent matched locally -> only descend into genuinely new child subfolders!
                                    !existsUnderParent
                                } else {
                                    // Parent path did not match locally -> do NOT explode into historical subtrees
                                    // of an already-saved folder; only descend into genuinely new folders!
                                    skippedInThisFolder == 0 && !existsAnywhereInScope
                                }
                                if (shouldDescend && visitedRemoteFolders.add(stat.id)) {
                                    val isBrandNewSubfolder = !existsUnderParent &&
                                        (existingLocalDest != null || (skippedInThisFolder == 0 && !existsAnywhereInScope))
                                    queue.addLast(
                                        RemoteFolderTask(
                                            remoteFolderId = stat.id,
                                            relativePath = task.relativePath + stat.name,
                                            displayName = stat.name,
                                            // Once inside a brand-new folder, scan its entire new subtree!
                                            pruneUnchangedSubfolders = task.pruneUnchangedSubfolders && !isBrandNewSubfolder,
                                            modifiedTimeCutoffMs = if (isBrandNewSubfolder) null else task.modifiedTimeCutoffMs,
                                        ),
                                    )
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

            if (allowSaveCursor && highestUpdateAutoId > 0L && !hasSubfolderScope) {
                ledger.saveShareSyncCursor(cleanShareId, targetFolderId, highestUpdateAutoId, expectedAccount = account)
            }
            if (!hasSubfolderScope && remoteShareUpdateTime != null && (allowSaveUpdateTime || usedMode == SyncMode.FULL_SCAN)) {
                val clockNow = ledger.currentLogicalClock(account)
                if (clockNow > 0L) {
                    ledger.saveShareSyncUpdateClock(cleanShareId, targetFolderId, clockNow, expectedAccount = account)
                }
                ledger.saveShareSyncUpdateTime(cleanShareId, targetFolderId, remoteShareUpdateTime, expectedAccount = account)
            }
            if (!hasSubfolderScope && (allowSaveCursor || allowSaveUpdateTime || usedMode == SyncMode.FULL_SCAN)) {
                ledger.saveShareSeenNewIds(cleanShareId, targetFolderId, info.newIds, expectedAccount = account)
            }

            reportProgress(shareTitle)

            PikoLog.i(
                TAG,
                "Incremental share sync finished: share=${maskShareId(cleanShareId)}, mode=$usedMode, " +
                    "updatesChecked=$serverUpdatesChecked, foldersScanned=$foldersScanned, filesScanned=$filesScanned, " +
                    "addedFiles=$addedFiles, addedFolders=$addedFolders, skippedFiles=$skippedFiles, " +
                    "batches=$batchesCommitted, elapsedMs=${startMark.elapsedNow().inWholeMilliseconds}",
            )

            SyncOutcome(
                shareId = cleanShareId,
                shareTitle = shareTitle,
                usedMode = usedMode,
                serverUpdatesChecked = serverUpdatesChecked,
                serverUpdatesAvailable = serverUpdatesAvailable,
                fastPathUnresolvedCount = fastPathUnresolvedCount,
                followedNow = followedNow,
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

    internal fun normalizeUpdateFolderPath(folderPath: String, folderName: String): List<String> {
        val rawPath = folderPath.trim()
        val segs: MutableList<String> = when {
            rawPath.startsWith("[") && rawPath.endsWith("]") -> {
                rawPath.removePrefix("[").removeSuffix("]")
                    .split(',')
                    .map { it.trim().trim('"', '\'') }
                    .filter { it.isNotEmpty() }
                    .toMutableList()
            }
            '>' in rawPath && '/' !in rawPath -> {
                rawPath.split('>').map { it.trim() }.filter { it.isNotEmpty() }.toMutableList()
            }
            else -> {
                rawPath.replace('\\', '/').split('/').map { it.trim() }.filter { it.isNotEmpty() }.toMutableList()
            }
        }
        val cleanName = folderName.trim()
        if (cleanName.isNotEmpty() && segs.isEmpty()) {
            segs += cleanName
        }
        return segs
    }

    internal fun parseTimestampMillis(raw: String): Long? {
        val s = raw.trim()
        if (s.isEmpty()) return null
        if (s.all { it in '0'..'9' }) {
            val numeric = s.toLongOrNull() ?: return null
            return when {
                s.length <= 10 -> numeric * 1000L
                s.length <= 13 -> numeric
                else -> numeric / 1000L
            }
        }
        runCatching { Instant.parse(s).toEpochMilliseconds() }.getOrNull()?.let { return it }
        // Handle "YYYY-MM-DD HH:MM:SS" (space separator / missing Z).
        val normalized = buildString {
            append(s.replace(' ', 'T'))
            if (!s.endsWith("Z", ignoreCase = true) && !s.contains('+') && s.indexOf('-', startIndex = 10) < 0) {
                append('Z')
            }
        }
        return runCatching { Instant.parse(normalized).toEpochMilliseconds() }.getOrNull()
    }

    private fun looksLikePikPakId(seg: String): Boolean =
        seg.length in 16..40 && seg.all { it in 'A'..'Z' || it in 'a'..'z' || it in '0'..'9' || it == '_' || it == '-' }

    internal fun parseUpdateFileIds(raw: String): List<String> {
        val trimmed = raw.trim()
        if (trimmed.isEmpty()) return emptyList()
        val unwrapped = trimmed.removePrefix("[").removeSuffix("]")
        return unwrapped.split(',', ';', ' ')
            .map { it.trim().trim('"', '\'') }
            .filter { it.isNotEmpty() }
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
