package dev.piko.shared.sync

import dev.piko.shared.data.AccountVaultLedger
import dev.piko.shared.data.DriveChange
import dev.piko.shared.data.PikoClientProvider
import dev.piko.shared.data.PikoDriveRepository
import dev.piko.shared.data.VaultBatchSyncState
import dev.piko.shared.data.VaultOpBatch
import dev.piko.shared.data.VaultSnapshotStreaming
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
import io.github.nihildigit.pikpak.TaskPhase
import io.github.nihildigit.pikpak.batchDelete
import io.github.nihildigit.pikpak.listFiles
import io.github.nihildigit.pikpak.withApiPriority
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.FlowPreview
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
import kotlinx.coroutines.sync.withLock

enum class VaultOpsSyncOutcome {
    COMPLETE,
    PENDING_RETRY,
    SPACE_FULL,
    SKIPPED,
}

/**
 * Multi-head causal replication of [AccountVaultLedger] batches under `.piko/vault-ops/`.
 *
 * Preserves concurrent device operation logs (`vault-op-<batchId>.json`), pulls remote batches in
 * causal order using bounded memory chunks with incremental SQLite commits, skips already-applied
 * remote snapshots without re-downloading, and streams snapshot verification to stay safely within
 * Android's 512 MiB heap limit.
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
    private val maxCompactionNodes: Int? = null,
) {
    private val syncLock = Mutex()
    private val vaultOpsFolderByAccount = HashMap<String, String>()
    private val folderMapLock = dev.piko.shared.util.PikoLock()
    private var syncRoundCounter: Long = 0L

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
        val unsyncedBefore = ledger.listUnsyncedBatches(account)
        val folderId = try {
            resolveVaultOpsFolder(boundClient, createIfNeeded = unsyncedBefore.isNotEmpty())
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (err: Throwable) {
            if (isSpaceNotEnough(err)) {
                PikoLog.w(TAG, "Cloud storage full while creating .piko/vault-ops folder; keeping local reference tree intact")
                unsyncedBefore.forEach { stored ->
                    ledger.markBatchSyncState(account, stored.batch.batchId, VaultBatchSyncState.SPACE_FULL)
                }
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

        if (folderId != null) {
            val listMark = TimeSource.Monotonic.markNow()
            remoteListing = runSuspendCatching { boundClient.listFiles(folderId) }.getOrElse { err ->
                invalidateCachedFolder(account)
                throw err
            }
            requireBoundClient(boundClient)

            // 1. Bootstrap from latest verified COMPLETE checkpoint snapshot if present and not already applied.
            val snapshotFiles = remoteListing.filter { stat ->
                !stat.isFolder && !stat.trashed && stat.phase == TaskPhase.COMPLETE &&
                    stat.name.startsWith(SNAPSHOT_PREFIX) && stat.name.endsWith(FILE_SUFFIX)
            }.sortedByDescending { it.name }

            for (snapFile in snapshotFiles) {
                requireBoundClient(boundClient)
                val key = parseSnapshotFileName(snapFile.name)
                if (key != null && ledger.isRemoteSnapshotApplied(account, snapFile.name, key.logicalClock, key.actorId, key.digestPrefix)) {
                    PikoLog.d(
                        TAG,
                        "VaultOpsSync[#$round] snapshot skipped (already applied, size=${snapFile.sizeBytes}B, listMs=${listMark.elapsedNow().inWholeMilliseconds}, heap=${heapSummary()})",
                    )
                    break
                }
                val snapMark = TimeSource.Monotonic.markNow()
                val rawBytes = readRemoteBytes(boundClient, snapFile.id)
                    .logFailure(TAG, "Failed to download vault snapshot")
                    .getOrNull()
                if (rawBytes == null) {
                    hadPullGap = true
                    continue
                }
                val dlMs = snapMark.elapsedNow().inWholeMilliseconds
                val appliedSnap = ledger.applyCheckpointSnapshotBytes(account, rawBytes, remoteFileName = snapFile.name)
                if (appliedSnap.isSuccess) {
                    val stats = appliedSnap.getOrThrow()
                    PikoLog.i(
                        TAG,
                        "VaultOpsSync[#$round] snapshot stage done: applied=${stats.applied}, skippedCovered=${stats.skippedAsCovered}, " +
                            "bytes=${rawBytes.size}, snapNodes=${stats.nodeCount}, promoted=${stats.promotedCount}, " +
                            "waitingParents=${stats.pendingUnmaterializedCount}, activeNodes=${stats.activeNodeCount}, " +
                            "downloadMs=$dlMs, totalMs=${snapMark.elapsedNow().inWholeMilliseconds}, heap=${heapSummary()}",
                    )
                    if (stats.touchedFolders.isNotEmpty() && clients.currentClient.value === boundClient) {
                        driveRepo.applyChange(DriveChange.ContentsChanged(stats.touchedFolders))
                    }
                    break
                } else {
                    PikoLog.w(
                        TAG,
                        "VaultOpsSync[#$round] snapshot apply failed (${appliedSnap.exceptionOrNull()?.let { it::class.simpleName }}, bytes=${rawBytes.size}, heap=${heapSummary()})",
                    )
                    hadPullGap = true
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
                PikoLog.i(
                    TAG,
                    "VaultOpsSync[#$round] pull start: remoteTotal=${remoteByBatchId.size}, known=${knownIds.size}, " +
                        "candidates=$candidatesCount, chunkMaxBatches=$pullChunkMaxBatches, chunkMaxBytes=$pullChunkMaxBytes, heap=${heapSummary()}",
                )
                val chunk = ArrayList<Pair<String, VaultOpBatch>>(pullChunkMaxBatches.coerceAtLeast(1))
                var chunkRawBytes = 0L
                var chunkMark = TimeSource.Monotonic.markNow()

                suspend fun flushChunk() {
                    if (chunk.isEmpty()) return
                    requireBoundClient(boundClient)
                    val commitMark = TimeSource.Monotonic.markNow()
                    val stats = ledger.applyRemoteBatchesWithStats(account, chunk).getOrThrow()
                    val committedCount = chunk.size
                    val committedBytes = chunkRawBytes
                    chunk.clear()
                    chunkRawBytes = 0L
                    totalChunksCommitted++
                    totalInserted += stats.insertedCount
                    totalPromoted += stats.promotedCount

                    val refreshMark = TimeSource.Monotonic.markNow()
                    if (stats.touchedFolders.isNotEmpty() && clients.currentClient.value === boundClient) {
                        driveRepo.applyChange(DriveChange.ContentsChanged(stats.touchedFolders))
                    }
                    val refreshMs = refreshMark.elapsedNow().inWholeMilliseconds

                    if (totalChunksCommitted == 1 || totalChunksCommitted % PROGRESS_LOG_CHUNK_INTERVAL == 0 ||
                        totalDecoded >= candidatesCount || stats.usedFullReplay
                    ) {
                        PikoLog.i(
                            TAG,
                            "VaultOpsSync[#$round] chunk #$totalChunksCommitted committed: " +
                                "chunkBatches=$committedCount, chunkBytes=$committedBytes, " +
                                "decoded=$totalDecoded/$candidatesCount, inserted=$totalInserted, promoted=$totalPromoted, " +
                                "waitingParents=${stats.pendingUnmaterializedCount}, activeNodes=${stats.activeNodeCount}, " +
                                "fullReplay=${stats.usedFullReplay}, touchedFolders=${stats.touchedFolders.size}, " +
                                "chunkMs=${chunkMark.elapsedNow().inWholeMilliseconds}, commitMs=${commitMark.elapsedNow().inWholeMilliseconds}, " +
                                "refreshMs=$refreshMs, heap=${heapSummary()}",
                        )
                    }
                    chunkMark = TimeSource.Monotonic.markNow()
                }

                for (remoteFile in remoteCandidates) {
                    requireBoundClient(boundClient)
                    val bytes = readRemoteBytes(boundClient, remoteFile.id)
                        .logFailure(TAG, "Failed to download remote vault-op")
                        .getOrNull()
                    if (bytes == null) {
                        hadPullGap = true
                        continue
                    }
                    val decoded = AccountVaultLedger.decodeBatch(bytes.decodeToString())
                    if (decoded == null) {
                        PikoLog.w(TAG, "Ignoring malformed vault-op batch (size=${bytes.size})")
                        continue
                    }
                    totalDecoded++
                    chunk += remoteFile.id to decoded
                    chunkRawBytes += bytes.size.toLong()
                    if (chunk.size >= pullChunkMaxBatches || chunkRawBytes >= pullChunkMaxBytes) {
                        flushChunk()
                    }
                }
                flushChunk()
            } else if (ledger.hasUnmaterializedBatches(account)) {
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
        val pendingOutbox = ledger.listUnsyncedBatches(account)
        if (pendingOutbox.isNotEmpty()) {
            val targetFolderId = folderId ?: try {
                resolveVaultOpsFolder(boundClient, createIfNeeded = true)
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (err: Throwable) {
                if (isSpaceNotEnough(err)) {
                    PikoLog.w(TAG, "Cloud storage full while creating .piko/vault-ops folder; keeping local reference tree intact")
                    pendingOutbox.forEach { stored ->
                        ledger.markBatchSyncState(account, stored.batch.batchId, VaultBatchSyncState.SPACE_FULL)
                    }
                    return VaultOpsSyncOutcome.SPACE_FULL
                }
                throw err
            } ?: return VaultOpsSyncOutcome.PENDING_RETRY

            for (stored in pendingOutbox) {
                requireBoundClient(boundClient)
                val existingRemote = remoteByBatchId[stored.batch.batchId]
                if (existingRemote != null && verifyMatchingRemoteBatch(boundClient, existingRemote.id, stored.batch)) {
                    ledger.markBatchSynced(account, stored.batch.batchId, existingRemote.id)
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
                            ledger.markBatchSynced(account, stored.batch.batchId, matched.id)
                            pushedCount++
                            continue
                        }
                    }
                    if (isSpaceNotEnough(err)) {
                        PikoLog.w(TAG, "Cloud storage full while syncing vault-op ${stored.batch.batchId}; keeping local reference tree intact")
                        ledger.markBatchSyncState(account, stored.batch.batchId, VaultBatchSyncState.SPACE_FULL)
                        return VaultOpsSyncOutcome.SPACE_FULL
                    }
                    throw err
                }
                ledger.markBatchSynced(account, stored.batch.batchId, uploaded.getOrThrow())
                pushedCount++
            }
        }

        // 3. Optional history compaction behind verified COMPLETE snapshot (memory-guarded).
        val activeFolderId = folderId ?: dev.piko.shared.util.withPikoLock(folderMapLock) { vaultOpsFolderByAccount[account] }
        if (!hadPullGap && activeFolderId != null) {
            maybeCompactHistory(boundClient, activeFolderId, ledger, round)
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

    private fun safeCompactionNodeBudget(): Int {
        maxCompactionNodes?.let { return it }
        val heap = currentHeapUsageSnapshot() ?: return DEFAULT_MAX_COMPACTION_NODES
        // Serializing a snapshot into a single upload ByteArray takes ~4x JSON bytes in peak RAM
        // (nodes list + JSON string + UTF-8 bytes + HTTP buffer). Keep snapshot JSON <= maxHeap / 12
        // and <= 24 MiB so compaction never triggers OOM on mobile or desktop.
        val maxJsonBytes = minOf(heap.maxBytes / 12L, 24L * 1024L * 1024L)
        return (maxJsonBytes / ESTIMATED_BYTES_PER_SNAPSHOT_NODE).toInt().coerceIn(2_000, DEFAULT_MAX_COMPACTION_NODES)
    }

    private suspend fun maybeCompactHistory(
        boundClient: PikPakClient,
        folderId: String,
        ledger: AccountVaultLedger,
        round: Long,
    ) {
        val account = boundClient.account
        val nodeBudget = safeCompactionNodeBudget()
        val candidateSnapshot = ledger.exportCheckpointSnapshot(
            account = account,
            minSyncedBatches = compactionThreshold,
            maxNodes = nodeBudget,
        ) ?: return
        requireBoundClient(boundClient)
        val paddedClock = candidateSnapshot.logicalClock.toString().padStart(16, '0')
        val snapName = "$SNAPSHOT_PREFIX$paddedClock-${candidateSnapshot.actorId}-${candidateSnapshot.digest.take(12)}$FILE_SUFFIX"
        val snapBytes = AccountVaultLedger.encodeSnapshot(candidateSnapshot).encodeToByteArray()
        val uploadedId = uploadRemoteBytes(boundClient, folderId, snapName, snapBytes).getOrNull() ?: return
        requireBoundClient(boundClient)
        val freshListing = runSuspendCatching { boundClient.listFiles(folderId) }.getOrNull() ?: return
        val confirmedSnap = freshListing.firstOrNull {
            it.id == uploadedId && !it.trashed && it.phase == TaskPhase.COMPLETE
        } ?: return
        if (confirmedSnap.name != snapName) return

        // Concurrent compaction guard: deterministically elect the single highest-ordered COMPLETE
        // snapshot as canonical. If another device uploaded a higher-ordered snapshot concurrently,
        // abort deletion so both devices can never mutually delete each other's snapshots.
        val completeSnapshots = freshListing.filter {
            !it.isFolder && !it.trashed && it.phase == TaskPhase.COMPLETE &&
                it.name.startsWith(SNAPSHOT_PREFIX) && it.name.endsWith(FILE_SUFFIX)
        }
        val canonicalSnap = completeSnapshots.maxByOrNull { it.name } ?: return
        if (canonicalSnap.id != confirmedSnap.id) return

        val coveredSet = candidateSnapshot.coveredBatchIds.toHashSet()
        // Only retire older snapshots proven to be strictly covered by candidateSnapshot.
        val obsoleteSnapshots = ArrayList<String>()
        for (other in completeSnapshots) {
            if (other.id == confirmedSnap.id) continue
            val otherBytes = readRemoteBytes(boundClient, other.id).getOrNull() ?: return
            val otherNodes = ArrayList<dev.piko.shared.data.VaultCheckpointNode>()
            val header = VaultSnapshotStreaming.parseSnapshotBytes(otherBytes) { otherNodes += it } ?: return
            val otherExpected = AccountVaultLedger.computeSnapshotDigest(
                header.logicalClock,
                header.actorId,
                header.coveredBatchIds,
                header.leafBatchIds,
                otherNodes,
            )
            if (!otherExpected.equals(header.digest, ignoreCase = true)) return
            if (!header.coveredBatchIds.all { it in coveredSet }) {
                return
            }
            obsoleteSnapshots += other.id
        }

        ledger.retireCoveredSyncedBatches(account, candidateSnapshot, remoteFileName = snapName)
        val leafSet = candidateSnapshot.leafBatchIds.toHashSet()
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
        if (obsoleteFileIds.isNotEmpty() && clients.currentClient.value === boundClient) {
            runSuspendCatching { boundClient.batchDelete(obsoleteFileIds) }
                .logFailure(TAG, "Failed to delete compacted vault-op files (count=${obsoleteFileIds.size})")
        }
        PikoLog.i(
            TAG,
            "VaultOpsSync[#$round] compacted history: snapshotNodes=${candidateSnapshot.nodes.size}, " +
                "coveredBatches=${candidateSnapshot.coveredBatchIds.size}, retiredRemoteFiles=${obsoleteFileIds.size}, heap=${heapSummary()}",
        )
    }

    private suspend fun readRemoteBytes(boundClient: PikPakClient, fileId: String): Result<ByteArray> {
        requireBoundClient(boundClient)
        return driveRepo.readBytes(fileId).also { requireBoundClient(boundClient) }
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

    private fun batchIdFromFileName(name: String): String =
        name.removePrefix(FILE_PREFIX).removeSuffix(FILE_SUFFIX)

    private fun parseSnapshotFileName(name: String): SnapshotFileKey? {
        if (!name.startsWith(SNAPSHOT_PREFIX) || !name.endsWith(FILE_SUFFIX)) return null
        val body = name.removePrefix(SNAPSHOT_PREFIX).removeSuffix(FILE_SUFFIX)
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
        private const val DEFAULT_PUSH_DELAY_MS = 1_500L
        private const val DEFAULT_COMPACTION_THRESHOLD = 64
        private const val DEFAULT_PULL_CHUNK_MAX_BATCHES = 64
        private const val DEFAULT_PULL_CHUNK_MAX_BYTES = 2L * 1024L * 1024L
        private const val DEFAULT_MAX_COMPACTION_NODES = 60_000
        private const val ESTIMATED_BYTES_PER_SNAPSHOT_NODE = 420L
        private const val PROGRESS_LOG_CHUNK_INTERVAL = 10
        private const val MAX_AUTO_RETRIES = 3
        private const val TAG = "VaultOpsSync"
    }
}
