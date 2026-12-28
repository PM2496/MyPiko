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
        val localBefore = ledger.listAllShareSyncCursors()
        val text = remote.read(account)
        checkAccount(account)
        val remoteCursors = if (text != null) {
            decode(text) ?: run {
                PikoLog.w(TAG, "Remote share sync cursors file is malformed or unsupported version; preserving remote file")
                return localBefore
            }
        } else {
            emptyMap()
        }
        val merged = ledger.mergeShareSyncCursors(remoteCursors)
        val pushed = merged.isNotEmpty() && merged != remoteCursors
        if (pushed) {
            checkAccount(account)
            remote.write(account, encode(merged), now())
            checkAccount(account)
        }
        PikoLog.i(
            TAG,
            "Share sync cursors synced: local=${localBefore.size}, remote=${if (text == null) "none" else remoteCursors.size.toString()}, " +
                "merged=${merged.size}, pushed=$pushed",
        )
        return merged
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

        internal fun encode(cursors: Map<String, Long>): String {
            val sorted = LinkedHashMap<String, Long>(cursors.size)
            for (k in cursors.keys.sorted()) {
                val v = cursors[k] ?: continue
                if (k.isNotBlank() && v > 0L) sorted[k] = v
            }
            return json.encodeToString(Payload.serializer(), Payload(version = SCHEMA_VERSION, cursors = sorted))
        }

        internal fun decode(text: String): Map<String, Long>? {
            val payload = runCatching { json.decodeFromString(Payload.serializer(), text) }.getOrNull() ?: return null
            if (payload.version !in 1..SCHEMA_VERSION) return null
            val out = LinkedHashMap<String, Long>(payload.cursors.size)
            for ((k, v) in payload.cursors) {
                val clean = k.trim()
                if (clean.isNotEmpty() && v > 0L) out[clean] = v
            }
            return out
        }
    }
}
