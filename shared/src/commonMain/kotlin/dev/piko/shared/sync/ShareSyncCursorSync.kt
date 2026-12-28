package dev.piko.shared.sync

import dev.piko.shared.data.AccountVaultLedger
import dev.piko.shared.data.PikoClientProvider
import dev.piko.shared.data.PikoDriveRepository
import dev.piko.shared.data.runSuspendCatching
import dev.piko.shared.log.PikoLog
import kotlin.time.Clock
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

/**
 * Syncs per-share incremental update watermarks (`shareId:targetFolderId -> autoId`) across
 * devices via `.piko/share-sync-cursors-<ts>.json` using a strictly monotonic CRDT merge
 * (`max(local, remote)` per key).
 *
 * Once any device completes an incremental share sync and advances a watermark, all other devices
 * pull the updated watermark automatically and skip historical feed pages in seconds.
 */
class ShareSyncCursorSync(
    private val clients: PikoClientProvider,
    private val driveRepo: PikoDriveRepository,
    private val remote: RemoteSettingsStore,
    private val scope: CoroutineScope,
    private val enabled: Flow<Boolean>,
    private val now: () -> Long = { Clock.System.now().toEpochMilliseconds() },
) {
    constructor(
        clients: PikoClientProvider,
        driveRepo: PikoDriveRepository,
        scope: CoroutineScope,
        enabled: Flow<Boolean>,
    ) : this(
        clients = clients,
        driveRepo = driveRepo,
        remote = DriveSettingsStore(clients, driveRepo, FILE_PREFIX, TAG),
        scope = scope,
        enabled = enabled,
    )

    private val lock = Mutex()

    @Serializable
    private data class Payload(
        val version: Int = SCHEMA_VERSION,
        val cursors: Map<String, Long> = emptyMap(),
        val updateTimes: Map<String, String> = emptyMap(),
        val updateClocks: Map<String, Long> = emptyMap(),
    )

    internal data class SyncState(
        val cursors: Map<String, Long> = emptyMap(),
        val updateTimes: Map<String, String> = emptyMap(),
        val updateClocks: Map<String, Long> = emptyMap(),
    )

    @OptIn(FlowPreview::class)
    fun start() {
        val ledger = driveRepo.vaultLedger ?: return
        val readyFlow = driveRepo.durableStore?.readyState
        scope.launch {
            val activeAccountFlow = if (readyFlow != null) {
                combine(clients.currentClient, enabled, readyFlow) { client, on, ready ->
                    client?.account?.takeIf { on && ready?.account == it }
                }
            } else {
                combine(clients.currentClient, enabled) { client, on ->
                    client?.account?.takeIf { on }
                }
            }
            activeAccountFlow
                .distinctUntilChanged()
                .collectLatest { account ->
                    if (account == null) return@collectLatest
                    syncSnapshot(account)
                    ledger.shareSyncCursorSignal
                        .filter { it == account }
                        .debounce(PUSH_DELAY_MS)
                        .collect {
                            syncSnapshot(account)
                        }
                }
        }
    }

    suspend fun syncNow(): Boolean = syncSnapshot().isSuccess

    /** Runs sync ONLY when user settings have cloud sync enabled (safe for automatic UI triggers). */
    suspend fun syncIfEnabled(): Boolean {
        if (!enabled.first()) return false
        return syncNow()
    }

    private suspend fun syncSnapshot(expectedAccount: String? = null): Result<Map<String, Long>> = lock.withLock {
        val ledger = driveRepo.vaultLedger ?: return@withLock Result.success(emptyMap())
        val account = clients.currentClient.value?.account
            ?: return@withLock Result.failure(IllegalStateException("No active account"))
        if (expectedAccount != null && account != expectedAccount) {
            PikoLog.d(TAG, "Skipped sync: active account changed")
            return@withLock Result.failure(SyncAccountSwitchedException())
        }
        if (!ledger.awaitReady(account)) {
            return@withLock Result.failure(SyncAccountSwitchedException())
        }
        runSuspendCatching { sync(account, ledger) }.onFailure { err ->
            if (err is SyncAccountSwitchedException) {
                PikoLog.d(TAG, "Skipped sync: active account changed")
            } else {
                PikoLog.w(TAG, "Share sync cursors sync failed", err)
            }
        }
    }

    private fun checkAccount(account: String) {
        if (clients.currentClient.value?.account != account) throw SyncAccountSwitchedException()
    }

    private suspend fun sync(account: String, ledger: AccountVaultLedger): Map<String, Long> {
        checkAccount(account)
        val localCursorsBefore = ledger.listAllShareSyncCursorsOrNull(account)
            ?: throw IllegalStateException("Durable database unavailable for share cursor read")
        val localUpdateTimesBefore = ledger.listAllShareSyncUpdateTimesOrNull(account)
            ?: throw IllegalStateException("Durable database unavailable for share update-time read")
        val localUpdateClocksBefore = ledger.listAllShareSyncUpdateClocksOrNull(account)
            ?: throw IllegalStateException("Durable database unavailable for share update-clock read")
        val text = remote.read(account)
        checkAccount(account)
        val remoteState = if (text != null) {
            decodeState(text) ?: run {
                PikoLog.w(TAG, "Remote share sync cursors file is malformed or unsupported version; preserving remote file")
                return localCursorsBefore
            }
        } else {
            SyncState()
        }
        val mergedCursors = ledger.mergeShareSyncCursorsOrNull(remoteState.cursors, account)
            ?: throw IllegalStateException("Durable database unavailable for share cursor merge")
        val mergedUpdateTimes = ledger.mergeShareSyncUpdateTimesOrNull(remoteState.updateTimes, account)
            ?: throw IllegalStateException("Durable database unavailable for share update-time merge")
        val mergedUpdateClocks = ledger.mergeShareSyncUpdateClocksOrNull(remoteState.updateClocks, account)
            ?: throw IllegalStateException("Durable database unavailable for share update-clock merge")
        val hasAny = mergedCursors.isNotEmpty() || mergedUpdateTimes.isNotEmpty() || mergedUpdateClocks.isNotEmpty()
        val needsPush = hasAny && (
            mergedCursors != remoteState.cursors ||
                mergedUpdateTimes != remoteState.updateTimes ||
                mergedUpdateClocks != remoteState.updateClocks
            )
        // Causal ordering guard: do NOT publish advanced cursors/updateTimes to cloud while local
        // vault reference batches are still unsynced (or DB check is unavailable)!
        val unsyncedCheck = if (needsPush) ledger.hasUnsyncedBatchesOrNull(account) else false
        val hasUnsyncedVaultBatches = needsPush && (unsyncedCheck != false)
        val pushed = needsPush && !hasUnsyncedVaultBatches
        if (pushed) {
            checkAccount(account)
            remote.write(account, encode(mergedCursors, mergedUpdateTimes, mergedUpdateClocks), now())
            checkAccount(account)
        } else if (hasUnsyncedVaultBatches) {
            PikoLog.d(TAG, "Deferring share sync cursor push until local vault-ops outbox drains (check=$unsyncedCheck)")
        }
        PikoLog.i(
            TAG,
            "Share sync cursors synced: cursors(local=${localCursorsBefore.size}, remote=${if (text == null) "none" else remoteState.cursors.size.toString()}, merged=${mergedCursors.size}), " +
                "updateTimes(local=${localUpdateTimesBefore.size}, remote=${if (text == null) "none" else remoteState.updateTimes.size.toString()}, merged=${mergedUpdateTimes.size}), " +
                "updateClocks(local=${localUpdateClocksBefore.size}, merged=${mergedUpdateClocks.size}), pushed=$pushed, deferredOutbox=$hasUnsyncedVaultBatches",
        )
        return mergedCursors
    }

    companion object {
        const val FILE_PREFIX = "share-sync-cursors-"
        private const val SCHEMA_VERSION = 1
        private const val PUSH_DELAY_MS = 1_200L
        private const val TAG = "ShareSyncCursorSync"

        private val json = Json {
            ignoreUnknownKeys = true
            encodeDefaults = true
        }

        internal fun encode(
            cursors: Map<String, Long>,
            updateTimes: Map<String, String> = emptyMap(),
            updateClocks: Map<String, Long> = emptyMap(),
        ): String {
            val sortedCursors = LinkedHashMap<String, Long>(cursors.size)
            for (k in cursors.keys.sorted()) {
                val v = cursors[k] ?: continue
                if (k.isNotBlank() && v > 0L) sortedCursors[k] = v
            }
            val sortedUpdateTimes = LinkedHashMap<String, String>(updateTimes.size)
            for (k in updateTimes.keys.sorted()) {
                val v = updateTimes[k]?.trim() ?: continue
                if (k.isNotBlank() && v.isNotEmpty()) sortedUpdateTimes[k] = v
            }
            val sortedUpdateClocks = LinkedHashMap<String, Long>(updateClocks.size)
            for (k in updateClocks.keys.sorted()) {
                val v = updateClocks[k] ?: continue
                if (k.isNotBlank() && v > 0L) sortedUpdateClocks[k] = v
            }
            return json.encodeToString(
                Payload.serializer(),
                Payload(
                    version = SCHEMA_VERSION,
                    cursors = sortedCursors,
                    updateTimes = sortedUpdateTimes,
                    updateClocks = sortedUpdateClocks,
                ),
            )
        }

        internal fun decodeState(text: String): SyncState? {
            val payload = runCatching { json.decodeFromString(Payload.serializer(), text) }.getOrNull() ?: return null
            if (payload.version !in 1..SCHEMA_VERSION) return null
            val cursors = LinkedHashMap<String, Long>(payload.cursors.size)
            for ((k, v) in payload.cursors) {
                val clean = k.trim()
                if (clean.isNotEmpty() && v > 0L) cursors[clean] = v
            }
            val updateTimes = LinkedHashMap<String, String>(payload.updateTimes.size)
            for ((k, v) in payload.updateTimes) {
                val cleanKey = k.trim()
                val cleanVal = v.trim()
                if (cleanKey.isNotEmpty() && cleanVal.isNotEmpty()) updateTimes[cleanKey] = cleanVal
            }
            val updateClocks = LinkedHashMap<String, Long>(payload.updateClocks.size)
            for ((k, v) in payload.updateClocks) {
                val clean = k.trim()
                if (clean.isNotEmpty() && v > 0L) updateClocks[clean] = v
            }
            return SyncState(cursors = cursors, updateTimes = updateTimes, updateClocks = updateClocks)
        }

        internal fun decode(text: String): Map<String, Long>? = decodeState(text)?.cursors
    }
}
