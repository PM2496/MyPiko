package dev.piko.shared.data

import dev.piko.data.repository.isPlayableVideo
import dev.piko.data.repository.isPreviewableImage
import dev.piko.shared.log.PikoLog
import dev.piko.shared.log.logFailure
import dev.piko.shared.memory.currentHeapUsageSnapshot
import dev.piko.shared.search.prepareCjkQuery
import dev.piko.shared.util.PikoLock
import dev.piko.shared.util.withPikoLock
import dev.piko.shared.work.PikoDurableStore
import io.github.nihildigit.pikpak.FileKind
import io.github.nihildigit.pikpak.FileStat
import io.github.nihildigit.pikpak.PikPakHash
import io.github.nihildigit.pikpak.SearchHit
import io.github.nihildigit.pikpak.TaskPhase
import io.github.nihildigit.pikpak.shareIdFromUrl
import kotlin.time.Clock
import kotlin.time.Instant
import kotlin.time.TimeSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.io.Buffer
import kotlinx.io.RawSource
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json

private const val LEDGER_TAG = "AccountVaultLedger"
private const val REAL_PARENT_PREFIX = "real:"
private const val META_KEY_STATS_VERSION = "stats_schema_version"
private const val META_KEY_APPLIED_SNAPSHOTS = "applied_snapshot_files"
private const val META_KEY_VERIFIED_REMOTE_SNAPSHOTS = "verified_remote_snapshots_v1"
private const val META_KEY_NON_PRUNABLE_SNAPSHOTS = "non_prunable_remote_snapshots_v1"
private const val CURRENT_STATS_VERSION = "1"
private const val MAX_TRACKED_APPLIED_SNAPSHOTS = 128
private const val MAX_TRACKED_VERIFIED_SNAPSHOTS = 128

enum class VaultBatchSyncState(val wireName: String) {
    PENDING("PENDING"),
    SYNCED("SYNCED"),
    SPACE_FULL("SPACE_FULL"),
}

@Serializable
data class VaultNodeSnapshot(
    val nodeId: String,
    val isFolder: Boolean,
    val parentFolderId: String,
    val name: String,
    val size: Long = 0L,
    val gcid: String = "",
    val source: String? = null,
    val meta: VaultMediaMeta? = null,
    val restoredFileId: String? = null,
    val createdAt: Long,
    val updatedAt: Long,
)

@Serializable
sealed interface VaultOp {
    @Serializable
    @SerialName("upsert_folder")
    data class UpsertFolder(
        val nodeId: String,
        val parentFolderId: String,
        val name: String,
        val createdAt: Long,
    ) : VaultOp

    @Serializable
    @SerialName("upsert_file")
    data class UpsertFile(
        val nodeId: String,
        val parentFolderId: String,
        val name: String,
        val size: Long,
        val gcid: String,
        val source: String? = null,
        val meta: VaultMediaMeta? = null,
        val createdAt: Long,
    ) : VaultOp

    @Serializable
    @SerialName("rename")
    data class RenameNode(
        val nodeId: String,
        val newName: String,
        val updatedAt: Long,
    ) : VaultOp

    @Serializable
    @SerialName("move")
    data class MoveNode(
        val nodeId: String,
        val newParentFolderId: String,
        val updatedAt: Long,
    ) : VaultOp

    @Serializable
    @SerialName("delete")
    data class DeleteNode(
        val nodeId: String,
        val deletedAt: Long,
    ) : VaultOp

    @Serializable
    @SerialName("restore_snapshot")
    data class RestoreSnapshot(
        val nodes: List<VaultNodeSnapshot>,
        val restoredAt: Long,
    ) : VaultOp

    @Serializable
    @SerialName("mark_restored")
    data class MarkRestored(
        val nodeId: String,
        val restoredFileId: String? = null,
        val updatedAt: Long,
    ) : VaultOp
}

@Serializable
data class VaultOpBatch(
    val schema: Int = 1,
    val batchId: String,
    val actorId: String,
    val actorSeq: Long,
    val logicalClock: Long,
    val createdAt: Long,
    val parents: List<String> = emptyList(),
    val ops: List<VaultOp>,
    val digest: String,
)

data class StoredVaultBatch(
    val batch: VaultOpBatch,
    val synced: Boolean,
    val remoteFileId: String?,
    val syncState: VaultBatchSyncState,
    val materialized: Boolean = true,
)

@Serializable
data class VaultCheckpointNode(
    val nodeId: String,
    val isFolder: Boolean,
    val parentFolderId: String,
    val name: String,
    val size: Long = 0L,
    val gcid: String = "",
    val source: String? = null,
    val meta: VaultMediaMeta? = null,
    val restoredFileId: String? = null,
    val createdAt: Long,
    val updatedAt: Long,
    val updatedClock: Long,
    val updatedActor: String,
    val deletedAt: Long? = null,
    val deletedClock: Long? = null,
    val deletedActor: String? = null,
)

@Serializable
data class VaultCheckpointSnapshot(
    val schema: Int = 1,
    val logicalClock: Long,
    val actorId: String,
    val createdAt: Long,
    val coveredBatchIds: List<String>,
    val leafBatchIds: List<String>,
    val nodes: List<VaultCheckpointNode>,
    val digest: String,
)

data class VaultCheckpointMeta(
    val schema: Int,
    val logicalClock: Long,
    val actorId: String,
    val createdAt: Long,
    val coveredBatchIds: List<String>,
    val leafBatchIds: List<String>,
    val digest: String,
)

@Serializable
data class VerifiedRemoteSnapshot(
    val fileId: String,
    val fileName: String,
    val sizeBytes: Long,
    val contentHash: String = "",
    val logicalDigest: String,
    val prunable: Boolean = true,
    val dominatedByCheckpointDigest: String? = null,
)

sealed interface CheckpointExportResult {
    data object NotNeeded : CheckpointExportResult
    data class IntegrityDrift(val reason: String) : CheckpointExportResult
    data class Exported(val meta: VaultCheckpointMeta, val sizeBytes: Long) : CheckpointExportResult
}

data class VaultBatchApplyStats(
    val insertedCount: Int,
    val skippedDigestCount: Int,
    val promotedCount: Int,
    val pendingUnmaterializedCount: Int,
    val usedFullReplay: Boolean,
    val activeNodeCount: Int,
    val touchedFolders: Set<String>,
)

data class VaultSnapshotApplyStats(
    val applied: Boolean,
    val skippedAsCovered: Boolean,
    val nodeCount: Int,
    val promotedCount: Int,
    val pendingUnmaterializedCount: Int,
    val activeNodeCount: Int,
    val touchedFolders: Set<String>,
)

data class VaultLedgerDiagnostics(
    val totalBatches: Int,
    val syncedBatches: Int,
    val unsyncedBatches: Int,
    val unmaterializedBatches: Int,
    val checkpointCoveredCount: Int,
    val activeNodeCount: Int,
    val activeFolderCount: Int,
)

data class LocalOpsReport(
    val touchedFolders: Set<String>,
    val skippedMoveIds: Set<String> = emptySet(),
)

data class VirtualImportOutcome(
    val containerFolderId: String?,
    val confirmedByPath: Map<String, String>,
    val touchedFolders: Set<String>,
)

/**
 * Account-scoped durable virtual reference ledger (`vault_batches` + `vault_nodes` + `vault_folder_stats`).
 *
 * Disk (SQLite WAL) owns all virtual files, folders, checkpoint baseline nodes, and folder aggregates.
 * The in-memory [Projection] keeps only lightweight account/revision/sync metadata and real anchor IDs
 * so multi-million-node reference trees stay within Android's 512 MiB heap limit during sync, browsing,
 * and cold start.
 */
class AccountVaultLedger(
    val store: PikoDurableStore,
) {
    data class NodeRecord(
        val nodeId: String,
        val isFolder: Boolean,
        val parentFolderId: String,
        val name: String,
        val size: Long,
        val gcid: String,
        val source: String?,
        val meta: VaultMediaMeta?,
        val restoredFileId: String?,
        val createdAt: Long,
        val updatedAt: Long,
        val updatedClock: Long,
        val updatedActor: String,
        val deletedAt: Long?,
        val deletedClock: Long?,
        val deletedActor: String?,
    ) {
        val isActive: Boolean get() = deletedAt == null
        val virtualFolderId: String get() = VirtualVaultLocation.of(nodeId)

        fun toVaultEntry(): VaultEntry = VaultEntry(
            id = nodeId,
            name = name,
            size = size,
            gcid = gcid,
            cid = meta?.cid,
            addedAt = createdAt,
            restoredFileId = restoredFileId,
            source = source,
            duration = meta?.duration,
            width = meta?.width,
            height = meta?.height,
            mimeType = meta?.mimeType,
            createdAt = createdAt,
            updatedAt = updatedAt,
        )

        fun toFolderFileStat(coverThumbnailUrl: String = ""): FileStat {
            val iso = Instant.fromEpochMilliseconds(updatedAt.coerceAtLeast(createdAt)).toString()
            val createdIso = Instant.fromEpochMilliseconds(createdAt).toString()
            return FileStat(
                id = virtualFolderId,
                kind = FileKind.FOLDER,
                name = name,
                parentId = parentFolderId,
                size = "0",
                createdTime = createdIso,
                modifiedTime = iso,
                thumbnailLink = coverThumbnailUrl,
                phase = TaskPhase.COMPLETE,
            )
        }

        fun toSnapshot(): VaultNodeSnapshot = VaultNodeSnapshot(
            nodeId = nodeId,
            isFolder = isFolder,
            parentFolderId = parentFolderId,
            name = name,
            size = size,
            gcid = gcid,
            source = source,
            meta = meta,
            restoredFileId = restoredFileId,
            createdAt = createdAt,
            updatedAt = updatedAt,
        )
    }

    /**
     * Lightweight heap projection. Never holds the full `vault_nodes` table; callers query
     * individual folders/nodes via [AccountVaultLedger] methods backed by SQLite WAL indexes.
     */
    data class Projection(
        val account: String? = null,
        val revision: Long = 0L,
        val realFoldersWithVault: Set<String> = emptySet(),
        val activeNodeCount: Int = 0,
        val activeFolderCount: Int = 0,
        val unsyncedCount: Int = 0,
        val unmaterializedCount: Int = 0,
        val syncState: VaultBatchSyncState = VaultBatchSyncState.SYNCED,
    )

    private data class BatchMeta(
        val batchId: String,
        val actorId: String,
        val actorSeq: Long,
        val logicalClock: Long,
        val parents: List<String>,
        val materialized: Boolean,
    )

    private data class ParentAndKind(
        val parentFolderId: String,
        val isFolder: Boolean,
        val isActive: Boolean,
    )

    private data class PromoteReport(
        val promotedAny: Boolean,
        val promotedCount: Int,
        val usedFullReplay: Boolean,
        val touchedFolders: Set<String>,
    )

    private class FolderStatAcc {
        var count: Int = 0
        var bytes: Long = 0L
        var firstVideo: String? = null
        var firstImage: String? = null
    }

    private val lock = PikoLock()
    private val _projection = MutableStateFlow(Projection())
    val projection: StateFlow<Projection> = _projection.asStateFlow()

    private val _localBatchSignal = MutableSharedFlow<String>(extraBufferCapacity = 16)
    val localBatchSignal: SharedFlow<String> = _localBatchSignal.asSharedFlow()

    private val _shareSyncCursorSignal = MutableSharedFlow<String>(extraBufferCapacity = 16)
    val shareSyncCursorSignal: SharedFlow<String> = _shareSyncCursorSignal.asSharedFlow()

    fun isReadyFor(account: String): Boolean = _projection.value.account == account

    suspend fun awaitReady(account: String, timeoutMillis: Long = 5_000L): Boolean {
        if (_projection.value.account == account) return true
        return withTimeoutOrNull(timeoutMillis) {
            _projection.first { it.account == account }
            true
        } ?: (_projection.value.account == account)
    }

    init {
        store.registerAccountHook { account, db ->
            withPikoLock(lock) {
                if (account != null && db != null) {
                    val mark = TimeSource.Monotonic.markNow()
                    initializeSchemaAndMigrateLocked(db)
                    publishProjectionLocked(account, db, bumpRevision = true)
                    val proj = _projection.value
                    val heap = currentHeapUsageSnapshot()?.formatMiB() ?: "n/a"
                    PikoLog.i(
                        LEDGER_TAG,
                        "Vault ledger ready: activeNodes=${proj.activeNodeCount}, folders=${proj.activeFolderCount}, " +
                            "anchors=${proj.realFoldersWithVault.size}, unsynced=${proj.unsyncedCount}, " +
                            "unmaterialized=${proj.unmaterializedCount}, elapsedMs=${mark.elapsedNow().inWholeMilliseconds}, heap=$heap",
                    )
                } else {
                    _projection.value = Projection()
                }
            }
        }
    }

    private fun activeDbOrNull(): PikoTreeDatabase? {
        val account = _projection.value.account ?: return null
        return store.databaseFor(account)
    }

    private fun initializeSchemaAndMigrateLocked(db: PikoTreeDatabase) = db.transaction {
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_batches (
                batch_id TEXT PRIMARY KEY,
                actor_id TEXT NOT NULL,
                actor_seq INTEGER NOT NULL,
                logical_clock INTEGER NOT NULL,
                parents_json TEXT NOT NULL,
                ops_json TEXT NOT NULL,
                digest TEXT NOT NULL,
                synced INTEGER NOT NULL DEFAULT 0,
                remote_file_id TEXT,
                sync_state TEXT NOT NULL DEFAULT 'PENDING',
                created_at INTEGER NOT NULL,
                materialized INTEGER NOT NULL DEFAULT 1
            )
            """.trimIndent(),
        )
        runCatching {
            db.execute("ALTER TABLE vault_batches ADD COLUMN materialized INTEGER NOT NULL DEFAULT 1")
        }
        db.execute("CREATE INDEX IF NOT EXISTS idx_vault_batches_synced ON vault_batches(synced, created_at)")
        db.execute(
            "CREATE INDEX IF NOT EXISTS idx_vault_batches_mat_order ON vault_batches(materialized, logical_clock, actor_id, actor_seq, batch_id)",
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_checkpoint (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                snapshot_json TEXT NOT NULL
            )
            """.trimIndent(),
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_checkpoint_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                schema_version INTEGER NOT NULL,
                logical_clock INTEGER NOT NULL,
                actor_id TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                covered_batch_ids_json TEXT NOT NULL,
                leaf_batch_ids_json TEXT NOT NULL,
                digest TEXT NOT NULL
            )
            """.trimIndent(),
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_checkpoint_nodes (
                node_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                parent_ref TEXT NOT NULL,
                name TEXT NOT NULL,
                size INTEGER NOT NULL DEFAULT 0,
                gcid TEXT NOT NULL DEFAULT '',
                source TEXT,
                meta_json TEXT,
                restored_file_id TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                updated_clock INTEGER NOT NULL,
                updated_actor TEXT NOT NULL,
                deleted_at INTEGER,
                deleted_clock INTEGER,
                deleted_actor TEXT
            )
            """.trimIndent(),
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_checkpoint_staging (
                node_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                parent_ref TEXT NOT NULL,
                name TEXT NOT NULL,
                size INTEGER NOT NULL DEFAULT 0,
                gcid TEXT NOT NULL DEFAULT '',
                source TEXT,
                meta_json TEXT,
                restored_file_id TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                updated_clock INTEGER NOT NULL,
                updated_actor TEXT NOT NULL,
                deleted_at INTEGER,
                deleted_clock INTEGER,
                deleted_actor TEXT
            )
            """.trimIndent(),
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_nodes (
                node_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                parent_ref TEXT NOT NULL,
                name TEXT NOT NULL,
                size INTEGER NOT NULL DEFAULT 0,
                gcid TEXT NOT NULL DEFAULT '',
                source TEXT,
                meta_json TEXT,
                restored_file_id TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                updated_clock INTEGER NOT NULL,
                updated_actor TEXT NOT NULL,
                deleted_at INTEGER,
                deleted_clock INTEGER,
                deleted_actor TEXT
            )
            """.trimIndent(),
        )
        db.execute("CREATE INDEX IF NOT EXISTS idx_vault_nodes_parent ON vault_nodes(parent_ref, deleted_at)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_vault_nodes_kind_active ON vault_nodes(kind, deleted_at, parent_ref)")
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_folder_stats (
                folder_id TEXT PRIMARY KEY,
                file_count INTEGER NOT NULL,
                total_bytes INTEGER NOT NULL,
                cover_token TEXT
            )
            """.trimIndent(),
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS vault_ledger_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """.trimIndent(),
        )

        // One-time migration from legacy monolithic vault_checkpoint(id=1, snapshot_json) into split tables.
        // Streams the SQLite TEXT column in bounded chunks via `substr()` into `vault_checkpoint_staging`,
        // verifies the recomputed digest, and only swaps atomically on full verification (O(1) heap!).
        val hasSplitMeta = db.scalarString("SELECT digest FROM vault_checkpoint_meta WHERE id = 1") != null
        if (!hasSplitMeta) {
            val legacyCharLen = db.query("SELECT length(snapshot_json) FROM vault_checkpoint WHERE id = 1").use { c ->
                if (c.next()) c.long(0) else null
            } ?: 0L
            if (legacyCharLen > 0L) {
                db.execute("DELETE FROM vault_checkpoint_staging")
                val sqliteTextSource = object : RawSource {
                    private var nextCharPos = 1L // SQLite substr() is 1-indexed
                    private var pendingBytes: ByteArray = ByteArray(0)
                    private var pendingPos = 0

                    override fun readAtMostTo(sink: Buffer, byteCount: Long): Long {
                        if (byteCount <= 0L) return 0L
                        while (pendingPos >= pendingBytes.size) {
                            if (nextCharPos > legacyCharLen) return -1L
                            val chunk = db.scalarString(
                                "SELECT substr(snapshot_json, ?, ?) FROM vault_checkpoint WHERE id = 1",
                                listOf(nextCharPos, 65_536L),
                            )
                            if (chunk.isNullOrEmpty()) return -1L
                            nextCharPos += countUnicodeCodePoints(chunk)
                            pendingBytes = chunk.encodeToByteArray()
                            pendingPos = 0
                        }
                        val take = minOf(byteCount, (pendingBytes.size - pendingPos).toLong()).toInt()
                        sink.write(pendingBytes, pendingPos, pendingPos + take)
                        pendingPos += take
                        return take.toLong()
                    }

                    override fun close() = Unit
                }
                val header = sqliteTextSource.buffered().use { src ->
                    VaultSnapshotStreaming.parseSnapshotSource(src) { node ->
                        upsertCheckpointNodeInTx(db, "vault_checkpoint_staging", node)
                    }
                }
                val verified = if (header != null) {
                    val actualDigest = computeCheckpointDigestFromTableInTx(
                        db = db,
                        tableName = "vault_checkpoint_staging",
                        logicalClock = header.logicalClock,
                        actorId = header.actorId,
                        coveredBatchIds = header.coveredBatchIds,
                        leafBatchIds = header.leafBatchIds,
                    )
                    actualDigest.equals(header.digest, ignoreCase = true)
                } else {
                    false
                }
                if (header != null && verified) {
                    db.execute("DELETE FROM vault_checkpoint_nodes")
                    db.execute("INSERT INTO vault_checkpoint_nodes SELECT * FROM vault_checkpoint_staging")
                    db.execute("DELETE FROM vault_checkpoint_staging")
                    writeCheckpointMetaInTx(
                        db = db,
                        meta = VaultCheckpointMeta(
                            schema = header.schema,
                            logicalClock = header.logicalClock,
                            actorId = header.actorId,
                            createdAt = header.createdAt,
                            coveredBatchIds = header.coveredBatchIds,
                            leafBatchIds = header.leafBatchIds,
                            digest = header.digest,
                        ),
                    )
                    db.execute("DELETE FROM vault_checkpoint")
                    PikoLog.i(LEDGER_TAG, "Migrated legacy vault checkpoint into split SQLite tables (nodes=${header.nodeCount})")
                } else {
                    db.execute("DELETE FROM vault_checkpoint_staging")
                    PikoLog.w(LEDGER_TAG, "Legacy vault checkpoint migration skipped: parse or digest verification failed; preserving original row")
                }
            }
        }

        // One-time population of vault_folder_stats for upgraded databases.
        val statsVersion = db.scalarString("SELECT value FROM vault_ledger_meta WHERE key = ?", listOf(META_KEY_STATS_VERSION))
        if (statsVersion != CURRENT_STATS_VERSION) {
            recomputeAllFolderStatsInTx(db)
            db.execute(
                "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                listOf(META_KEY_STATS_VERSION, CURRENT_STATS_VERSION),
            )
        }
    }

    enum class VirtualFolderPresence {
        EXISTS,
        MISSING,
        UNKNOWN,
    }

    /**
     * Distinguishes a confirmed missing/deleted virtual folder ([VirtualFolderPresence.MISSING]) from
     * transient database unavailability ([VirtualFolderPresence.UNKNOWN]) so callers never falsely
     * treat a switching/initializing ledger as "folder gone".
     */
    fun virtualFolderPresence(folderId: String): VirtualFolderPresence {
        val nodeId = VirtualVaultLocation.nodeIdOf(folderId) ?: return VirtualFolderPresence.MISSING
        val db = activeDbOrNull() ?: return VirtualFolderPresence.UNKNOWN
        return runCatching {
            db.readTransaction {
                val info = loadParentAndKindInDb(db, nodeId) ?: return@readTransaction VirtualFolderPresence.MISSING
                if (info.isFolder && info.isActive && isParentChainReachableInDb(db, info.parentFolderId, initialVisited = nodeId)) {
                    VirtualFolderPresence.EXISTS
                } else {
                    VirtualFolderPresence.MISSING
                }
            }
        }.getOrDefault(VirtualFolderPresence.UNKNOWN)
    }

    fun hasVirtualFolder(folderId: String): Boolean =
        virtualFolderPresence(folderId) == VirtualFolderPresence.EXISTS

    fun hasEntry(entryId: String): Boolean {
        val db = activeDbOrNull() ?: return false
        return runCatching {
            db.readTransaction {
                val info = loadParentAndKindInDb(db, entryId) ?: return@readTransaction false
                !info.isFolder && info.isActive && isParentChainReachableInDb(db, info.parentFolderId)
            }
        }.getOrDefault(false)
    }

    fun nodeOf(nodeOrVirtualId: String): NodeRecord? {
        val key = VirtualVaultLocation.nodeIdOf(nodeOrVirtualId)
            ?: VaultEntry.entryIdOf(nodeOrVirtualId)
            ?: nodeOrVirtualId
        val db = activeDbOrNull() ?: return null
        return runCatching {
            db.readTransaction {
                val node = loadActiveNodeInDb(db, key) ?: return@readTransaction null
                if (!isParentChainReachableInDb(db, node.parentFolderId, initialVisited = if (node.isFolder) node.nodeId else null)) {
                    return@readTransaction null
                }
                node
            }
        }.getOrNull()
    }

    fun folderOfEntry(entryId: String): String? {
        val db = activeDbOrNull() ?: return null
        return runCatching {
            db.readTransaction {
                val node = loadActiveNodeInDb(db, entryId) ?: return@readTransaction null
                if (node.isFolder || node.restoredFileId != null) return@readTransaction null
                if (!isParentChainReachableInDb(db, node.parentFolderId)) return@readTransaction null
                node.parentFolderId
            }
        }.getOrNull()
    }

    fun breadcrumbChainForVirtualFolder(virtualFolderId: String): Pair<String, List<PikoPathBreadcrumb>>? {
        val startId = VirtualVaultLocation.nodeIdOf(virtualFolderId) ?: return null
        val db = activeDbOrNull() ?: return null
        return runCatching {
            db.readTransaction {
                val chain = ArrayDeque<PikoPathBreadcrumb>()
                var current = loadActiveNodeInDb(db, startId)?.takeIf { it.isFolder } ?: return@readTransaction null
                val visited = HashSet<String>()
                while (true) {
                    if (!visited.add(current.nodeId)) return@readTransaction null
                    chain.addFirst(PikoPathBreadcrumb(current.virtualFolderId, current.name))
                    val parent = current.parentFolderId
                    val parentNodeId = VirtualVaultLocation.nodeIdOf(parent) ?: return@readTransaction (parent to chain.toList())
                    current = loadActiveNodeInDb(db, parentNodeId)?.takeIf { it.isFolder } ?: return@readTransaction null
                }
                @Suppress("UNREACHABLE_CODE")
                null
            }
        }.getOrNull()
    }

    fun coverOf(folderId: String): String? {
        val db = activeDbOrNull() ?: return null
        return runCatching {
            db.read {
                db.scalarString("SELECT cover_token FROM vault_folder_stats WHERE folder_id = ?", listOf(folderId))
                    ?.takeIf { it.isNotEmpty() }
            }
        }.getOrNull()
    }

    fun subtreeUsageOf(folderId: String): Pair<Int, Long>? {
        val db = activeDbOrNull() ?: return null
        return runCatching {
            db.read {
                db.query("SELECT file_count, total_bytes FROM vault_folder_stats WHERE folder_id = ?", listOf(folderId)).use { cursor ->
                    if (!cursor.next()) return@read null
                    val count = (cursor.long(0) ?: 0L).toInt()
                    val bytes = cursor.long(1) ?: 0L
                    count to bytes
                }
            }
        }.getOrNull()
    }

    fun childrenOf(parentFolderId: String): List<NodeRecord> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                if (!isFolderReachableInDb(db, parentFolderId)) return@readTransaction emptyList()
                loadActiveChildrenInDb(db, parentFolderId)
            }
        }.getOrDefault(emptyList())
    }

    internal fun childrenWithSubtreeUsage(parentFolderId: String): List<Pair<NodeRecord, Pair<Int, Long>?>> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                if (!isFolderReachableInDb(db, parentFolderId)) return@readTransaction emptyList()
                val out = ArrayList<Pair<NodeRecord, Pair<Int, Long>?>>()
                db.query(
                    """
                    SELECT n.node_id, n.kind, n.parent_ref, n.name, n.size, n.gcid, n.source, n.meta_json, n.restored_file_id,
                           n.created_at, n.updated_at, n.updated_clock, n.updated_actor, n.deleted_at, n.deleted_clock, n.deleted_actor,
                           s.file_count, s.total_bytes
                    FROM vault_nodes n
                    LEFT JOIN vault_folder_stats s ON n.kind = 'FOLDER' AND s.folder_id = ('vdir:' || n.node_id)
                    WHERE n.parent_ref = ? AND n.deleted_at IS NULL
                    ORDER BY n.created_at ASC, n.node_id ASC
                    """.trimIndent(),
                    listOf(toParentRef(parentFolderId)),
                ).use { cursor ->
                    while (cursor.next()) {
                        val node = parseNodeRow(cursor) ?: continue
                        val usage = if (node.isFolder) {
                            val c = cursor.long(16)
                            val b = cursor.long(17)
                            if (c != null && b != null) c.toInt() to b else null
                        } else {
                            null
                        }
                        out += node to usage
                    }
                }
                out
            }
        }.getOrDefault(emptyList())
    }

    fun virtualFoldersIn(
        parentFolderId: String,
        coverUrlTransform: (String) -> String,
    ): List<FileStat> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                if (!isFolderReachableInDb(db, parentFolderId)) return@readTransaction emptyList()
                val out = ArrayList<FileStat>()
                db.query(
                    """
                    SELECT n.node_id, n.kind, n.parent_ref, n.name, n.size, n.gcid, n.source, n.meta_json, n.restored_file_id,
                           n.created_at, n.updated_at, n.updated_clock, n.updated_actor, n.deleted_at, n.deleted_clock, n.deleted_actor,
                           s.cover_token
                    FROM vault_nodes n
                    LEFT JOIN vault_folder_stats s ON s.folder_id = ('vdir:' || n.node_id)
                    WHERE n.parent_ref = ? AND n.deleted_at IS NULL AND n.kind = 'FOLDER'
                    ORDER BY n.created_at ASC, n.node_id ASC
                    """.trimIndent(),
                    listOf(toParentRef(parentFolderId)),
                ).use { cursor ->
                    while (cursor.next()) {
                        val folder = parseNodeRow(cursor) ?: continue
                        val rawCover = cursor.string(16)?.takeIf { it.isNotEmpty() }
                        val thumbUrl = rawCover?.let(coverUrlTransform).orEmpty()
                        out += folder.toFolderFileStat(thumbUrl)
                    }
                }
                out
            }
        }.getOrDefault(emptyList())
    }

    fun archivedEntriesIn(parentFolderId: String): List<VaultEntry> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                if (!isFolderReachableInDb(db, parentFolderId)) return@readTransaction emptyList()
                val out = ArrayList<VaultEntry>()
                db.query(
                    """
                    SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                           created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
                    FROM vault_nodes
                    WHERE parent_ref = ? AND deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NULL
                    ORDER BY created_at ASC, node_id ASC
                    """.trimIndent(),
                    listOf(toParentRef(parentFolderId)),
                ).use { cursor ->
                    while (cursor.next()) {
                        parseNodeRow(cursor)?.toVaultEntry()?.let(out::add)
                    }
                }
                out
            }
        }.getOrDefault(emptyList())
    }

    fun restoredEntriesIn(parentFolderId: String): List<VaultEntry> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                if (!isFolderReachableInDb(db, parentFolderId)) return@readTransaction emptyList()
                val out = ArrayList<VaultEntry>()
                db.query(
                    """
                    SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                           created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
                    FROM vault_nodes
                    WHERE parent_ref = ? AND deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NOT NULL
                    ORDER BY created_at ASC, node_id ASC
                    """.trimIndent(),
                    listOf(toParentRef(parentFolderId)),
                ).use { cursor ->
                    while (cursor.next()) {
                        parseNodeRow(cursor)?.toVaultEntry()?.let(out::add)
                    }
                }
                out
            }
        }.getOrDefault(emptyList())
    }

    fun browsableChildrenInVirtualFolder(
        virtualFolderId: String,
        vaultStars: VaultStars,
        coverUrlTransform: (String) -> String,
    ): List<FileStat> {
        val folders = virtualFoldersIn(virtualFolderId, coverUrlTransform)
        val files = archivedEntriesIn(virtualFolderId).map { entry ->
            entry.toFileStat(virtualFolderId, starred = vaultStars.isStarred(entry.id))
        }
        return folders + files
    }

    fun descendantSubtreeSnapshot(rootNodeOrVirtualId: String): List<VaultNodeSnapshot> {
        val rootKey = VirtualVaultLocation.nodeIdOf(rootNodeOrVirtualId)
            ?: VaultEntry.entryIdOf(rootNodeOrVirtualId)
            ?: rootNodeOrVirtualId
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                val root = loadActiveNodeInDb(db, rootKey) ?: return@readTransaction emptyList()
                if (!isParentChainReachableInDb(db, root.parentFolderId, initialVisited = if (root.isFolder) root.nodeId else null)) {
                    return@readTransaction emptyList()
                }
                val out = ArrayList<VaultNodeSnapshot>()
                val queue = ArrayDeque<NodeRecord>()
                val seen = HashSet<String>()
                queue.addLast(root)
                while (queue.isNotEmpty()) {
                    val node = queue.removeFirst()
                    if (!seen.add(node.nodeId)) continue
                    out += node.toSnapshot()
                    if (node.isFolder) {
                        loadActiveChildrenInDb(db, node.virtualFolderId).forEach(queue::addLast)
                    }
                }
                out
            }
        }.getOrDefault(emptyList())
    }

    fun searchLocal(
        query: String,
        parentId: String,
        vaultStars: VaultStars,
        coverUrlTransform: (String) -> String,
        realFolderBreadcrumbs: (String) -> List<String>,
        isRealDescendantOfScope: (String) -> Boolean = { true },
    ): List<SearchHit> {
        val clean = query.trim()
        if (clean.isEmpty()) return emptyList()
        if (_projection.value.activeNodeCount == 0) return emptyList()
        val db = activeDbOrNull() ?: return emptyList()
        val prepared = prepareCjkQuery(clean)

        return runCatching {
            db.readTransaction {
                val reachableMemo = HashMap<String, Boolean>()
                val scopeMemo = HashMap<String, Boolean>()
                val breadcrumbMemo = HashMap<String, List<String>>()

                fun isFolderReachableCached(folderId: String): Boolean {
                    if (!VirtualVaultLocation.isVirtualFolder(folderId)) return true
                    reachableMemo[folderId]?.let { return it }
                    val ok = isFolderReachableInDb(db, folderId)
                    reachableMemo[folderId] = ok
                    return ok
                }

                fun isUnderScope(folderId: String): Boolean {
                    if (parentId.isEmpty()) return true
                    scopeMemo[folderId]?.let { return it }
                    var cur = folderId
                    val seen = HashSet<String>()
                    var matched = false
                    while (cur.isNotEmpty() && seen.add(cur)) {
                        if (cur == parentId) {
                            matched = true
                            break
                        }
                        val vNodeId = VirtualVaultLocation.nodeIdOf(cur)
                        if (vNodeId != null) {
                            val info = loadParentAndKindInDb(db, vNodeId)?.takeIf { it.isActive && it.isFolder }
                            if (info != null) {
                                cur = info.parentFolderId
                            } else {
                                matched = false
                                break
                            }
                        } else {
                            matched = isRealDescendantOfScope(cur)
                            break
                        }
                    }
                    if (!matched && cur == parentId) matched = true
                    scopeMemo[folderId] = matched
                    return matched
                }

                fun virtualBreadcrumbInTx(virtualFolderId: String): Pair<String, List<PikoPathBreadcrumb>>? {
                    val startId = VirtualVaultLocation.nodeIdOf(virtualFolderId) ?: return null
                    val chain = ArrayDeque<PikoPathBreadcrumb>()
                    var current = loadActiveNodeInDb(db, startId)?.takeIf { it.isFolder } ?: return null
                    val visited = HashSet<String>()
                    while (true) {
                        if (!visited.add(current.nodeId)) return null
                        chain.addFirst(PikoPathBreadcrumb(current.virtualFolderId, current.name))
                        val parent = current.parentFolderId
                        val parentNodeId = VirtualVaultLocation.nodeIdOf(parent) ?: return (parent to chain.toList())
                        current = loadActiveNodeInDb(db, parentNodeId)?.takeIf { it.isFolder } ?: return null
                    }
                }

                fun displayParentPath(folderId: String): List<String> =
                    breadcrumbMemo.getOrPut(folderId) {
                        val chain = if (VirtualVaultLocation.isVirtualFolder(folderId)) {
                            virtualBreadcrumbInTx(folderId)
                        } else {
                            null
                        }
                        if (chain != null) {
                            val full = realFolderBreadcrumbs(chain.first) + chain.second.map { it.name }
                            if (VirtualVaultLocation.isVirtualFolder(parentId)) {
                                val scopeChain = virtualBreadcrumbInTx(parentId)?.second?.size ?: 0
                                val anchorCount = realFolderBreadcrumbs(chain.first).size
                                full.drop((anchorCount + scopeChain).coerceAtMost(full.size))
                            } else {
                                full
                            }
                        } else {
                            realFolderBreadcrumbs(folderId)
                        }
                    }

                // Stream rows directly from SQLite; check name match BEFORE allocating NodeRecord / decoding meta_json.
                val hits = ArrayList<SearchHit>()
                db.query(
                    """
                    SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                           created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
                    FROM vault_nodes
                    WHERE deleted_at IS NULL AND (kind = 'FOLDER' OR restored_file_id IS NULL)
                    ORDER BY created_at ASC, node_id ASC
                    """.trimIndent(),
                ).use { cursor ->
                    while (cursor.next()) {
                        val name = cursor.string(3) ?: continue
                        if (prepared.score(name) == null) continue
                        val parentRef = cursor.string(2) ?: continue
                        val parentFolderId = fromParentRef(parentRef)
                        if (!isFolderReachableCached(parentFolderId)) continue
                        if (!isUnderScope(parentFolderId)) continue
                        val node = parseNodeRow(cursor) ?: continue
                        val stat = if (node.isFolder) {
                            val cover = db.scalarString(
                                "SELECT cover_token FROM vault_folder_stats WHERE folder_id = ?",
                                listOf(node.virtualFolderId),
                            )?.takeIf { it.isNotEmpty() }?.let(coverUrlTransform).orEmpty()
                            node.toFolderFileStat(cover)
                        } else {
                            val entry = node.toVaultEntry()
                            entry.toFileStat(node.parentFolderId, starred = vaultStars.isStarred(entry.id))
                        }
                        hits += SearchHit(stat, displayParentPath(node.parentFolderId))
                    }
                }
                hits
            }
        }.getOrDefault(emptyList())
    }

    internal data class FolderLightRow(
        val nodeId: String,
        val parentFolderId: String,
        val name: String,
        val createdAt: Long,
    )

    internal data class FileSourceLightRow(
        val nodeId: String,
        val parentFolderId: String,
        val name: String,
        val source: String?,
        val restoredFileId: String?,
    )

    /**
     * Loads all active virtual folders reachable under [parentFolderId] in ONE single indexed SQLite
     * query (`kind = 'FOLDER' AND deleted_at IS NULL`) instead of N per-folder queries, cutting
     * 42k-folder subtree discovery from ~40 seconds down to ~40 milliseconds.
     */
    private fun loadSubtreeFoldersSingleQueryInDb(
        db: PikoTreeDatabase,
        parentFolderId: String,
    ): Pair<List<FolderLightRow>, HashSet<String>> {
        if (!isFolderReachableInDb(db, parentFolderId)) {
            return emptyList<FolderLightRow>() to HashSet()
        }
        val byParent = HashMap<String, MutableList<FolderLightRow>>()
        db.query(
            """
            SELECT node_id, parent_ref, name, created_at
            FROM vault_nodes
            WHERE deleted_at IS NULL AND kind = 'FOLDER'
            ORDER BY created_at ASC, node_id ASC
            """.trimIndent(),
        ).use { cursor ->
            while (cursor.next()) {
                val id = cursor.string(0) ?: continue
                val pRef = cursor.string(1) ?: continue
                val name = cursor.string(2) ?: continue
                val createdAt = cursor.long(3) ?: 0L
                val parentId = fromParentRef(pRef)
                byParent.getOrPut(parentId) { ArrayList() } += FolderLightRow(id, parentId, name, createdAt)
            }
        }
        val folders = ArrayList<FolderLightRow>()
        val scopeFolderIds = HashSet<String>().apply { add(parentFolderId) }
        val queue = ArrayDeque<String>().apply { addLast(parentFolderId) }
        while (queue.isNotEmpty()) {
            val cur = queue.removeFirst()
            val children = byParent[cur] ?: continue
            for (row in children) {
                val vId = VirtualVaultLocation.of(row.nodeId)
                if (scopeFolderIds.add(vId)) {
                    folders += row
                    queue.addLast(vId)
                }
            }
        }
        return folders to scopeFolderIds
    }

    /**
     * Reads only the virtual folder skeleton and per-folder `(source, fileCount)` aggregates under
     * [parentFolderId] using 2 SQLite queries so grouping hundreds of thousands of reference files by
     * source link stays fast and within O(folders) memory.
     */
    internal fun readSubtreeFolderSkeletonAndSourceCounts(
        parentFolderId: String,
    ): Pair<List<FolderLightRow>, Map<String, Map<String, Int>>> {
        val db = activeDbOrNull() ?: return emptyList<FolderLightRow>() to emptyMap()
        return runCatching {
            db.readTransaction {
                val (folders, scopeFolderIds) = loadSubtreeFoldersSingleQueryInDb(db, parentFolderId)
                if (scopeFolderIds.isEmpty()) {
                    return@readTransaction emptyList<FolderLightRow>() to emptyMap<String, Map<String, Int>>()
                }
                val countsByFolder = HashMap<String, MutableMap<String, Int>>()
                db.query(
                    """
                    SELECT parent_ref, COALESCE(source, ''), COUNT(*)
                    FROM vault_nodes
                    WHERE deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NULL
                    GROUP BY parent_ref, COALESCE(source, '')
                    """.trimIndent(),
                ).use { cursor ->
                    while (cursor.next()) {
                        val pRef = cursor.string(0) ?: continue
                        val folderId = fromParentRef(pRef)
                        if (folderId !in scopeFolderIds) continue
                        val src = cursor.string(1).orEmpty()
                        val cnt = (cursor.long(2) ?: 0L).toInt()
                        if (cnt > 0) {
                            countsByFolder.getOrPut(folderId) { LinkedHashMap() }[src] = cnt
                        }
                    }
                }
                folders to countsByFolder
            }
        }.getOrDefault(emptyList<FolderLightRow>() to emptyMap())
    }

    /** Reads only the virtual folder skeleton under [parentFolderId] in 1 single SQLite query. */
    internal fun loadSubtreeFolderSkeleton(parentFolderId: String): Pair<List<FolderLightRow>, Set<String>> {
        val db = activeDbOrNull() ?: return emptyList<FolderLightRow>() to emptySet()
        return runCatching {
            db.readTransaction {
                loadSubtreeFoldersSingleQueryInDb(db, parentFolderId)
            }
        }.getOrDefault(emptyList<FolderLightRow>() to emptySet())
    }

    internal data class SourceAggregateRow(
        val source: String,
        val count: Int,
        val latestCreatedAt: Long,
    )

    /**
     * Single-pass aggregate of `(source, count, MAX(created_at))` across all active reference files
     * under [parentFolderId], avoiding per-share `LIKE` full-table scans when discovering or batch-syncing
     * multiple share links.
     */
    internal fun readSubtreeSourceStats(parentFolderId: String): List<SourceAggregateRow> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                val (_, scopeFolderIds) = loadSubtreeFoldersSingleQueryInDb(db, parentFolderId)
                if (scopeFolderIds.isEmpty()) return@readTransaction emptyList<SourceAggregateRow>()
                val counts = LinkedHashMap<String, Int>()
                val latestBySource = HashMap<String, Long>()
                db.query(
                    """
                    SELECT parent_ref, COALESCE(source, ''), COUNT(*), MAX(created_at)
                    FROM vault_nodes
                    WHERE deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NULL
                    GROUP BY parent_ref, COALESCE(source, '')
                    """.trimIndent(),
                ).use { cursor ->
                    while (cursor.next()) {
                        val pRef = cursor.string(0) ?: continue
                        if (fromParentRef(pRef) !in scopeFolderIds) continue
                        val src = cursor.string(1).orEmpty()
                        val cnt = (cursor.long(2) ?: 0L).toInt()
                        val maxTs = cursor.long(3) ?: 0L
                        if (cnt > 0) {
                            counts[src] = (counts[src] ?: 0) + cnt
                            val prev = latestBySource[src] ?: 0L
                            if (maxTs > prev) latestBySource[src] = maxTs
                        }
                    }
                }
                counts.entries.map { (src, cnt) ->
                    SourceAggregateRow(
                        source = src,
                        count = cnt,
                        latestCreatedAt = latestBySource[src] ?: 0L,
                    )
                }
            }
        }.getOrDefault(emptyList())
    }

    internal data class ActiveFileKeyRow(
        val name: String,
        val size: Long,
        val gcidUpper: String,
    )

    /** Fast indexed (`parent_ref`) lookup of active file dedup keys in one single local folder. */
    internal fun directActiveFileKeysIn(parentFolderId: String): List<ActiveFileKeyRow> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                val out = ArrayList<ActiveFileKeyRow>()
                db.query(
                    """
                    SELECT name, size, gcid
                    FROM vault_nodes
                    WHERE parent_ref = ? AND deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NULL
                    """.trimIndent(),
                    listOf(toParentRef(parentFolderId)),
                ).use { cursor ->
                    while (cursor.next()) {
                        val name = cursor.string(0) ?: continue
                        val size = cursor.long(1) ?: 0L
                        val gcid = cursor.string(2).orEmpty().trim().uppercase()
                        out += ActiveFileKeyRow(name, size, gcid)
                    }
                }
                out
            }
        }.getOrDefault(emptyList())
    }

    /**
     * Streams `(gcidUpper, size)` for active files belonging to [shareId] inside [scopeFolderIds]
     * in ONE single SQLite query, avoiding scanning unrelated shares or issuing N per-folder queries.
     */
    internal fun streamActiveGcidSizesForShare(
        scopeFolderIds: Set<String>,
        shareId: String,
        onFile: (gcidUpper: String, size: Long) -> Unit,
    ) {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty() || scopeFolderIds.isEmpty()) return
        val db = activeDbOrNull() ?: return
        val escapedLike = "%${escapeSqlLike(cleanId)}%"
        runCatching {
            db.readTransaction {
                db.query(
                    """
                    SELECT parent_ref, gcid, size, source
                    FROM vault_nodes
                    WHERE deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NULL AND source LIKE ? ESCAPE '\'
                    """.trimIndent(),
                    listOf(escapedLike),
                ).use { cursor ->
                    while (cursor.next()) {
                        val pRef = cursor.string(0) ?: continue
                        if (fromParentRef(pRef) !in scopeFolderIds) continue
                        val rawSource = cursor.string(3).orEmpty()
                        val parsedShareId = shareIdFromUrl(rawSource)
                        if (parsedShareId != null && parsedShareId != cleanId) continue
                        val gcid = cursor.string(1).orEmpty().trim().uppercase()
                        if (gcid.isEmpty()) continue
                        val size = cursor.long(2) ?: 0L
                        onFile(gcid, size)
                    }
                }
            }
        }
    }

    internal fun directActiveFilesLightIn(parentFolderId: String): List<FileSourceLightRow> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                if (!isFolderReachableInDb(db, parentFolderId)) return@readTransaction emptyList()
                val out = ArrayList<FileSourceLightRow>()
                db.query(
                    """
                    SELECT node_id, name, source, restored_file_id
                    FROM vault_nodes
                    WHERE parent_ref = ? AND deleted_at IS NULL AND kind = 'FILE'
                    ORDER BY created_at ASC, node_id ASC
                    """.trimIndent(),
                    listOf(toParentRef(parentFolderId)),
                ).use { cursor ->
                    while (cursor.next()) {
                        val id = cursor.string(0) ?: continue
                        val name = cursor.string(1) ?: continue
                        val src = cursor.string(2)
                        val restored = cursor.string(3)
                        out += FileSourceLightRow(id, parentFolderId, name, src, restored)
                    }
                }
                out
            }
        }.getOrDefault(emptyList())
    }

    /**
     * Streams the virtual folder skeleton and every active file `(parentFolderId, name, size, gcid)`
     * inside [parentFolderId]'s subtree directly from SQLite so incremental share sync can deduplicate
     * without materializing full [NodeRecord] objects in RAM.
     */
    internal fun readSubtreeFoldersAndStreamActiveFiles(
        parentFolderId: String,
        onFile: (parentFolderId: String, name: String, size: Long, gcid: String) -> Unit,
    ): List<FolderLightRow> {
        val db = activeDbOrNull() ?: return emptyList()
        return runCatching {
            db.readTransaction {
                if (!isFolderReachableInDb(db, parentFolderId)) return@readTransaction emptyList()
                val folders = ArrayList<FolderLightRow>()
                val scopeFolderIds = HashSet<String>().apply { add(parentFolderId) }
                val queue = ArrayDeque<String>().apply { addLast(parentFolderId) }
                while (queue.isNotEmpty()) {
                    val cur = queue.removeFirst()
                    db.query(
                        """
                        SELECT node_id, name, created_at
                        FROM vault_nodes
                        WHERE parent_ref = ? AND deleted_at IS NULL AND kind = 'FOLDER'
                        ORDER BY created_at ASC, node_id ASC
                        """.trimIndent(),
                        listOf(toParentRef(cur)),
                    ).use { cursor ->
                        while (cursor.next()) {
                            val id = cursor.string(0) ?: continue
                            val name = cursor.string(1) ?: continue
                            val createdAt = cursor.long(2) ?: 0L
                            val vId = VirtualVaultLocation.of(id)
                            if (scopeFolderIds.add(vId)) {
                                folders += FolderLightRow(id, cur, name, createdAt)
                                queue.addLast(vId)
                            }
                        }
                    }
                }
                for (folderId in scopeFolderIds) {
                    db.query(
                        """
                        SELECT name, size, gcid
                        FROM vault_nodes
                        WHERE parent_ref = ? AND deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NULL
                        """.trimIndent(),
                        listOf(toParentRef(folderId)),
                    ).use { cursor ->
                        while (cursor.next()) {
                            val name = cursor.string(0) ?: continue
                            val size = cursor.long(1) ?: 0L
                            val gcid = cursor.string(2).orEmpty()
                            onFile(folderId, name, size, gcid)
                        }
                    }
                }
                folders
            }
        }.getOrDefault(emptyList())
    }

    private fun dbForAccount(expectedAccount: String?): PikoTreeDatabase? =
        if (expectedAccount != null) store.databaseFor(expectedAccount) else activeDbOrNull()

    /** Reads a locally remembered share passcode for [shareId], or null if none saved. */
    fun getSharePassCode(shareId: String, expectedAccount: String? = null): String? {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return null
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.readTransaction {
                db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf("share_passcode:$cleanId"),
                )?.takeIf { it.isNotBlank() }
            }
        }.getOrNull()
    }

    /** Persists (or clears when blank) a locally remembered share passcode for [shareId]. */
    fun saveSharePassCode(shareId: String, passCode: String, expectedAccount: String? = null) {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return
        val db = dbForAccount(expectedAccount) ?: return
        val cleanCode = passCode.trim()
        runCatching {
            db.transaction {
                val key = "share_passcode:$cleanId"
                if (cleanCode.isEmpty()) {
                    db.execute("DELETE FROM vault_ledger_meta WHERE key = ?", listOf(key))
                } else {
                    db.execute(
                        "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                        listOf(key, cleanCode),
                    )
                }
            }
        }
    }

    /** Reads the highest `ShareUpdateRecord.autoId` already synced for `(shareId, targetFolderId)`. */
    fun getShareSyncCursor(shareId: String, targetFolderId: String, expectedAccount: String? = null): Long? {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return null
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.readTransaction {
                db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf("$SHARE_SYNC_CURSOR_KEY_PREFIX$cleanId:$targetFolderId"),
                )?.toLongOrNull()
            }
        }.getOrNull()
    }

    /** Persists the latest `ShareUpdateRecord.autoId` watermark monotonically for `(shareId, targetFolderId)`. */
    fun saveShareSyncCursor(shareId: String, targetFolderId: String, autoId: Long, expectedAccount: String? = null) {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty() || autoId <= 0L) return
        val db = dbForAccount(expectedAccount) ?: return
        val account = expectedAccount ?: _projection.value.account
        var raised = false
        runCatching {
            db.transaction {
                val key = "$SHARE_SYNC_CURSOR_KEY_PREFIX$cleanId:$targetFolderId"
                val existing = db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf(key),
                )?.toLongOrNull() ?: 0L
                if (autoId > existing) {
                    db.execute(
                        "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                        listOf(key, autoId.toString()),
                    )
                    raised = true
                }
            }
        }
        if (raised && !account.isNullOrBlank()) {
            _shareSyncCursorSignal.tryEmit(account)
        }
    }

    /** Returns the set of `ShareInfo.newIds` already processed for `(shareId, targetFolderId)`. */
    fun getShareSeenNewIds(shareId: String, targetFolderId: String, expectedAccount: String? = null): Set<String> {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return emptySet()
        val db = dbForAccount(expectedAccount) ?: return emptySet()
        return runCatching {
            db.readTransaction {
                db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf("share_sync_seen_new_ids:$cleanId:$targetFolderId"),
                )?.split(',')?.mapNotNullTo(HashSet()) { it.trim().takeIf(String::isNotEmpty) }.orEmpty()
            }
        }.getOrDefault(emptySet())
    }

    /** Persists the latest processed `ShareInfo.newIds` snapshot so stale unread tags aren't re-crawled. */
    fun saveShareSeenNewIds(shareId: String, targetFolderId: String, newIds: Collection<String>, expectedAccount: String? = null) {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return
        val db = dbForAccount(expectedAccount) ?: return
        val encoded = newIds.asSequence().map(String::trim).filter(String::isNotEmpty).distinct().sorted().joinToString(",")
        runCatching {
            db.transaction {
                val key = "share_sync_seen_new_ids:$cleanId:$targetFolderId"
                if (encoded.isEmpty()) {
                    db.execute("DELETE FROM vault_ledger_meta WHERE key = ?", listOf(key))
                } else {
                    db.execute(
                        "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                        listOf(key, encoded),
                    )
                }
            }
        }
    }

    /** Returns all local `shareId:targetFolderId -> autoId` watermarks, or null if DB is unavailable/errored. */
    fun listAllShareSyncCursorsOrNull(expectedAccount: String? = null): Map<String, Long>? {
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.readTransaction {
                val out = LinkedHashMap<String, Long>()
                db.query(
                    "SELECT key, value FROM vault_ledger_meta WHERE key LIKE ? ORDER BY key",
                    listOf("$SHARE_SYNC_CURSOR_KEY_PREFIX%"),
                ).use { cursor ->
                    while (cursor.next()) {
                        val rawKey = cursor.string(0) ?: continue
                        if (!rawKey.startsWith(SHARE_SYNC_CURSOR_KEY_PREFIX)) continue
                        val suffix = rawKey.removePrefix(SHARE_SYNC_CURSOR_KEY_PREFIX)
                        val autoId = cursor.string(1)?.toLongOrNull() ?: continue
                        if (suffix.isNotEmpty() && autoId > 0L) {
                            out[suffix] = autoId
                        }
                    }
                }
                out
            }
        }.getOrNull()
    }

    /** Returns all local `shareId:targetFolderId -> autoId` watermarks for cloud multi-device sync. */
    fun listAllShareSyncCursors(expectedAccount: String? = null): Map<String, Long> =
        listAllShareSyncCursorsOrNull(expectedAccount).orEmpty()

    /**
     * Monotonically merges remote `shareId:targetFolderId -> autoId` watermarks into local SQLite
     * (taking `max(local, remote)` per key) and returns the complete merged map, or null on DB error.
     */
    fun mergeShareSyncCursorsOrNull(remote: Map<String, Long>, expectedAccount: String? = null): Map<String, Long>? {
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.transaction {
                val merged = LinkedHashMap<String, Long>()
                db.query(
                    "SELECT key, value FROM vault_ledger_meta WHERE key LIKE ? ORDER BY key",
                    listOf("$SHARE_SYNC_CURSOR_KEY_PREFIX%"),
                ).use { cursor ->
                    while (cursor.next()) {
                        val rawKey = cursor.string(0) ?: continue
                        if (!rawKey.startsWith(SHARE_SYNC_CURSOR_KEY_PREFIX)) continue
                        val suffix = rawKey.removePrefix(SHARE_SYNC_CURSOR_KEY_PREFIX)
                        val autoId = cursor.string(1)?.toLongOrNull() ?: continue
                        if (suffix.isNotEmpty() && autoId > 0L) {
                            merged[suffix] = autoId
                        }
                    }
                }
                for ((suffix, remoteAutoId) in remote) {
                    val cleanSuffix = suffix.trim()
                    if (cleanSuffix.isEmpty() || remoteAutoId <= 0L) continue
                    val localAutoId = merged[cleanSuffix] ?: 0L
                    if (remoteAutoId > localAutoId) {
                        merged[cleanSuffix] = remoteAutoId
                        db.execute(
                            "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                            listOf("$SHARE_SYNC_CURSOR_KEY_PREFIX$cleanSuffix", remoteAutoId.toString()),
                        )
                    }
                }
                merged
            }
        }.getOrNull()
    }

    fun mergeShareSyncCursors(remote: Map<String, Long>, expectedAccount: String? = null): Map<String, Long> =
        mergeShareSyncCursorsOrNull(remote, expectedAccount).orEmpty()

    /** Reads the last verified `FollowedShare.shareUpdateTime` watermark for `(shareId, targetFolderId)`. */
    fun getShareSyncUpdateTime(shareId: String, targetFolderId: String, expectedAccount: String? = null): String? {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return null
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.readTransaction {
                db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf("$SHARE_SYNC_UPDATE_TIME_KEY_PREFIX$cleanId:$targetFolderId"),
                )?.trim()?.takeIf { it.isNotEmpty() }
            }
        }.getOrNull()
    }

    /** Persists the latest `FollowedShare.shareUpdateTime` watermark monotonically for `(shareId, targetFolderId)`. */
    fun saveShareSyncUpdateTime(shareId: String, targetFolderId: String, shareUpdateTime: String, expectedAccount: String? = null) {
        val cleanId = shareId.trim()
        val cleanTime = shareUpdateTime.trim()
        if (cleanId.isEmpty() || cleanTime.isEmpty()) return
        val db = dbForAccount(expectedAccount) ?: return
        val account = expectedAccount ?: _projection.value.account
        var raised = false
        runCatching {
            db.transaction {
                val key = "$SHARE_SYNC_UPDATE_TIME_KEY_PREFIX$cleanId:$targetFolderId"
                val existing = db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf(key),
                )?.trim()
                if (isShareUpdateTimeNewer(cleanTime, existing)) {
                    db.execute(
                        "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                        listOf(key, cleanTime),
                    )
                    raised = true
                }
            }
        }
        if (raised && !account.isNullOrBlank()) {
            _shareSyncCursorSignal.tryEmit(account)
        }
    }

    /** Returns all local `shareId:targetFolderId -> shareUpdateTime` watermarks, or null if DB is unavailable/errored. */
    fun listAllShareSyncUpdateTimesOrNull(expectedAccount: String? = null): Map<String, String>? {
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.readTransaction {
                val out = LinkedHashMap<String, String>()
                db.query(
                    "SELECT key, value FROM vault_ledger_meta WHERE key LIKE ? ORDER BY key",
                    listOf("$SHARE_SYNC_UPDATE_TIME_KEY_PREFIX%"),
                ).use { cursor ->
                    while (cursor.next()) {
                        val rawKey = cursor.string(0) ?: continue
                        if (!rawKey.startsWith(SHARE_SYNC_UPDATE_TIME_KEY_PREFIX)) continue
                        val suffix = rawKey.removePrefix(SHARE_SYNC_UPDATE_TIME_KEY_PREFIX)
                        val value = cursor.string(1)?.trim().orEmpty()
                        if (suffix.isNotEmpty() && value.isNotEmpty()) {
                            out[suffix] = value
                        }
                    }
                }
                out
            }
        }.getOrNull()
    }

    /** Returns all local `shareId:targetFolderId -> shareUpdateTime` watermarks for cloud multi-device sync. */
    fun listAllShareSyncUpdateTimes(expectedAccount: String? = null): Map<String, String> =
        listAllShareSyncUpdateTimesOrNull(expectedAccount).orEmpty()

    /**
     * Monotonically merges remote `shareId:targetFolderId -> shareUpdateTime` watermarks into local
     * SQLite (keeping the newer timestamp per key) and returns the complete merged map, or null on DB error.
     */
    fun mergeShareSyncUpdateTimesOrNull(remote: Map<String, String>, expectedAccount: String? = null): Map<String, String>? {
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.transaction {
                val merged = LinkedHashMap<String, String>()
                db.query(
                    "SELECT key, value FROM vault_ledger_meta WHERE key LIKE ? ORDER BY key",
                    listOf("$SHARE_SYNC_UPDATE_TIME_KEY_PREFIX%"),
                ).use { cursor ->
                    while (cursor.next()) {
                        val rawKey = cursor.string(0) ?: continue
                        if (!rawKey.startsWith(SHARE_SYNC_UPDATE_TIME_KEY_PREFIX)) continue
                        val suffix = rawKey.removePrefix(SHARE_SYNC_UPDATE_TIME_KEY_PREFIX)
                        val value = cursor.string(1)?.trim().orEmpty()
                        if (suffix.isNotEmpty() && value.isNotEmpty()) {
                            merged[suffix] = value
                        }
                    }
                }
                for ((suffix, remoteTime) in remote) {
                    val cleanSuffix = suffix.trim()
                    val cleanTime = remoteTime.trim()
                    if (cleanSuffix.isEmpty() || cleanTime.isEmpty()) continue
                    val localTime = merged[cleanSuffix]
                    if (isShareUpdateTimeNewer(cleanTime, localTime)) {
                        merged[cleanSuffix] = cleanTime
                        db.execute(
                            "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                            listOf("$SHARE_SYNC_UPDATE_TIME_KEY_PREFIX$cleanSuffix", cleanTime),
                        )
                    }
                }
                merged
            }
        }.getOrNull()
    }

    fun mergeShareSyncUpdateTimes(remote: Map<String, String>, expectedAccount: String? = null): Map<String, String> =
        mergeShareSyncUpdateTimesOrNull(remote, expectedAccount).orEmpty()

    /** Reads the causal vault logical clock recorded when `(shareId, targetFolderId)` was synced. */
    fun getShareSyncUpdateClock(shareId: String, targetFolderId: String, expectedAccount: String? = null): Long? {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return null
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.readTransaction {
                db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf("$SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX$cleanId:$targetFolderId"),
                )?.toLongOrNull()
            }
        }.getOrNull()
    }

    /** Persists the causal vault logical clock monotonically for `(shareId, targetFolderId)`. */
    fun saveShareSyncUpdateClock(shareId: String, targetFolderId: String, vaultClock: Long, expectedAccount: String? = null) {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty() || vaultClock <= 0L) return
        val db = dbForAccount(expectedAccount) ?: return
        runCatching {
            db.transaction {
                val key = "$SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX$cleanId:$targetFolderId"
                val existing = db.scalarString(
                    "SELECT value FROM vault_ledger_meta WHERE key = ?",
                    listOf(key),
                )?.toLongOrNull() ?: 0L
                if (vaultClock > existing) {
                    db.execute(
                        "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                        listOf(key, vaultClock.toString()),
                    )
                }
            }
        }
    }

    fun listAllShareSyncUpdateClocksOrNull(expectedAccount: String? = null): Map<String, Long>? {
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.readTransaction {
                val out = LinkedHashMap<String, Long>()
                db.query(
                    "SELECT key, value FROM vault_ledger_meta WHERE key LIKE ? ORDER BY key",
                    listOf("$SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX%"),
                ).use { cursor ->
                    while (cursor.next()) {
                        val rawKey = cursor.string(0) ?: continue
                        if (!rawKey.startsWith(SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX)) continue
                        val suffix = rawKey.removePrefix(SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX)
                        val clk = cursor.string(1)?.toLongOrNull() ?: continue
                        if (suffix.isNotEmpty() && clk > 0L) out[suffix] = clk
                    }
                }
                out
            }
        }.getOrNull()
    }

    fun mergeShareSyncUpdateClocksOrNull(remote: Map<String, Long>, expectedAccount: String? = null): Map<String, Long>? {
        val db = dbForAccount(expectedAccount) ?: return null
        return runCatching {
            db.transaction {
                val merged = LinkedHashMap<String, Long>()
                db.query(
                    "SELECT key, value FROM vault_ledger_meta WHERE key LIKE ? ORDER BY key",
                    listOf("$SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX%"),
                ).use { cursor ->
                    while (cursor.next()) {
                        val rawKey = cursor.string(0) ?: continue
                        if (!rawKey.startsWith(SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX)) continue
                        val suffix = rawKey.removePrefix(SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX)
                        val clk = cursor.string(1)?.toLongOrNull() ?: continue
                        if (suffix.isNotEmpty() && clk > 0L) merged[suffix] = clk
                    }
                }
                for ((suffix, remoteClk) in remote) {
                    val cleanSuffix = suffix.trim()
                    if (cleanSuffix.isEmpty() || remoteClk <= 0L) continue
                    val localClk = merged[cleanSuffix] ?: 0L
                    if (remoteClk > localClk) {
                        merged[cleanSuffix] = remoteClk
                        db.execute(
                            "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                            listOf("$SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX$cleanSuffix", remoteClk.toString()),
                        )
                    }
                }
                merged
            }
        }.getOrNull()
    }

    /** Returns the highest logical clock materialized in [account]'s ledger (snapshot + batches). */
    fun currentLogicalClock(account: String): Long = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock 0L
        runCatching {
            db.readTransaction {
                val snapClock = loadCheckpointMetaInDb(db)?.logicalClock ?: 0L
                val batchClock = db.query("SELECT MAX(logical_clock) FROM vault_batches WHERE materialized = 1").use { c ->
                    if (c.next()) c.long(0) else null
                } ?: 0L
                maxOf(snapClock, batchClock)
            }
        }.getOrDefault(0L)
    }

    /** Clears the saved update cursor for `(shareId, targetFolderId)`. */
    fun clearShareSyncCursor(shareId: String, targetFolderId: String, expectedAccount: String? = null) {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return
        val db = dbForAccount(expectedAccount) ?: return
        runCatching {
            db.transaction {
                db.execute(
                    "DELETE FROM vault_ledger_meta WHERE key = ?",
                    listOf("$SHARE_SYNC_CURSOR_KEY_PREFIX$cleanId:$targetFolderId"),
                )
                db.execute(
                    "DELETE FROM vault_ledger_meta WHERE key = ?",
                    listOf("$SHARE_SYNC_UPDATE_TIME_KEY_PREFIX$cleanId:$targetFolderId"),
                )
                db.execute(
                    "DELETE FROM vault_ledger_meta WHERE key = ?",
                    listOf("$SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX$cleanId:$targetFolderId"),
                )
                db.execute(
                    "DELETE FROM vault_ledger_meta WHERE key = ?",
                    listOf("share_sync_seen_new_ids:$cleanId:$targetFolderId"),
                )
            }
        }
    }

    /**
     * Returns the latest `created_at` epoch millis among active reference files from [shareId] inside
     * [parentFolderId]'s subtree, used as a safe first-run time cutoff so fast-update sync skips
     * years-old historical events that predate the initial save.
     */
    internal fun latestFileCreatedAtForShare(
        parentFolderId: String,
        shareId: String,
        preloadedScopeFolderIds: Set<String>? = null,
    ): Long? {
        val cleanId = shareId.trim()
        if (cleanId.isEmpty()) return null
        val db = activeDbOrNull() ?: return null
        return runCatching {
            db.readTransaction {
                val scopeFolderIds = preloadedScopeFolderIds ?: loadSubtreeFoldersSingleQueryInDb(db, parentFolderId).second
                if (scopeFolderIds.isEmpty()) return@readTransaction null
                var latest = 0L
                val likePattern = "%${escapeSqlLike(cleanId)}%"
                db.query(
                    """
                    SELECT parent_ref, source, MAX(created_at)
                    FROM vault_nodes
                    WHERE deleted_at IS NULL AND kind = 'FILE' AND restored_file_id IS NULL AND source LIKE ? ESCAPE '\'
                    GROUP BY parent_ref, source
                    """.trimIndent(),
                    listOf(likePattern),
                ).use { cursor ->
                    while (cursor.next()) {
                        val pRef = cursor.string(0) ?: continue
                        if (fromParentRef(pRef) !in scopeFolderIds) continue
                        val rawSource = cursor.string(1).orEmpty()
                        val parsedShareId = shareIdFromUrl(rawSource)
                        if (parsedShareId != null && parsedShareId != cleanId) continue
                        val maxTs = cursor.long(2) ?: 0L
                        if (maxTs > latest) latest = maxTs
                    }
                }
                latest.takeIf { it > 0L }
            }
        }.getOrNull()
    }

    /** Test/diagnostic helper returning all active reachable nodes; avoid calling on huge production datasets. */
    internal fun activeNodesSnapshot(): Map<String, NodeRecord> {
        val db = activeDbOrNull() ?: return emptyMap()
        return runCatching {
            db.readTransaction {
                val all = LinkedHashMap<String, NodeRecord>()
                db.query(
                    """
                    SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                           created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
                    FROM vault_nodes
                    WHERE deleted_at IS NULL
                    ORDER BY created_at ASC, node_id ASC
                    """.trimIndent(),
                ).use { cursor ->
                    while (cursor.next()) {
                        val node = parseNodeRow(cursor) ?: continue
                        all[node.nodeId] = node
                    }
                }
                val reachable = LinkedHashMap<String, NodeRecord>(all.size)
                for (node in all.values) {
                    var parent = node.parentFolderId
                    var ok = true
                    val seen = HashSet<String>()
                    while (VirtualVaultLocation.isVirtualFolder(parent)) {
                        if (!seen.add(parent)) {
                            ok = false
                            break
                        }
                        val pNode = VirtualVaultLocation.nodeIdOf(parent)?.let { all[it] }
                        if (pNode == null || !pNode.isFolder) {
                            ok = false
                            break
                        }
                        parent = pNode.parentFolderId
                    }
                    if (ok) reachable[node.nodeId] = node
                }
                reachable
            }
        }.getOrDefault(emptyMap())
    }

    suspend fun importTree(
        account: String,
        anchorFolderId: String,
        containerName: String?,
        items: List<InstantFileItem>,
        names: Map<String, String>,
        keepStructure: Boolean,
        source: String?,
        knownMetaLookup: (gcid: String, size: Long) -> VaultMediaMeta? = { _, _ -> null },
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
    ): Result<VirtualImportOutcome> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                val readyItems = items.filter { !it.file.gcid.isNullOrBlank() }
                val ops = ArrayList<VaultOp>(readyItems.size + 16)
                val touchedFolders = LinkedHashSet<String>().apply { add(anchorFolderId) }

                val folderIdByRelPath = HashMap<String, String>()
                class FolderChildIndex(
                    val foldersByName: HashMap<String, String>,
                    val filesByKey: HashMap<Triple<String, String, Long>, String>,
                )
                val existingIndexCache = HashMap<String, FolderChildIndex>()
                fun childIndexOf(folderId: String): FolderChildIndex =
                    existingIndexCache.getOrPut(folderId) {
                        val foldersMap = HashMap<String, String>()
                        val filesMap = HashMap<Triple<String, String, Long>, String>()
                        for (child in loadActiveChildrenInDb(db, folderId)) {
                            if (!child.isActive) continue
                            if (child.isFolder) {
                                if (child.name !in foldersMap) {
                                    foldersMap[child.name] = child.virtualFolderId
                                }
                            } else if (child.restoredFileId == null) {
                                val key = Triple(child.name, child.gcid.uppercase(), child.size)
                                if (key !in filesMap) {
                                    filesMap[key] = child.toVaultEntry().virtualId
                                }
                            }
                        }
                        FolderChildIndex(foldersMap, filesMap)
                    }

                fun ensureVirtualSubfolder(parentFolderId: String, name: String): String {
                    val idx = childIndexOf(parentFolderId)
                    idx.foldersByName[name]?.let { return it }
                    val newId = PikoDurableStore.randomHexId(8)
                    val vFolderId = VirtualVaultLocation.of(newId)
                    ops += VaultOp.UpsertFolder(
                        nodeId = newId,
                        parentFolderId = parentFolderId,
                        name = name,
                        createdAt = nowMs,
                    )
                    idx.foldersByName[name] = vFolderId
                    // Pre-populate empty child index for brand-new virtual folder to avoid an extra SQLite round-trip.
                    existingIndexCache[vFolderId] = FolderChildIndex(HashMap(), HashMap())
                    touchedFolders += parentFolderId
                    touchedFolders += vFolderId
                    return vFolderId
                }

                val baseFolderId = if (!containerName.isNullOrBlank()) {
                    ensureVirtualSubfolder(anchorFolderId, containerName.trim())
                } else {
                    anchorFolderId
                }
                folderIdByRelPath[""] = baseFolderId

                if (keepStructure) {
                    val relDirs = readyItems
                        .map { it.file.path.substringBeforeLast('/', "") }
                        .filter { it.isNotEmpty() }
                        .flatMap { dir ->
                            val parts = dir.split('/')
                            parts.indices.map { i -> parts.subList(0, i + 1).joinToString("/") }
                        }
                        .distinct()
                        .sortedBy { it.count { ch -> ch == '/' } }
                    for (dir in relDirs) {
                        val parentRel = dir.substringBeforeLast('/', "")
                        val parentFolderId = folderIdByRelPath.getValue(parentRel)
                        val leafName = dir.substringAfterLast('/')
                        folderIdByRelPath[dir] = ensureVirtualSubfolder(parentFolderId, leafName)
                    }
                }

                val confirmedByPath = LinkedHashMap<String, String>(readyItems.size)
                for ((index, item) in readyItems.withIndex()) {
                    val gcid = requireNotNull(item.file.gcid)
                    val relDir = if (keepStructure) item.file.path.substringBeforeLast('/', "") else ""
                    val parentFolderId = folderIdByRelPath[relDir] ?: baseFolderId
                    val finalName = names[item.file.path] ?: item.file.name
                    val idx = childIndexOf(parentFolderId)
                    val fileKey = Triple(finalName, gcid.uppercase(), item.file.size)
                    val existingVirtualId = idx.filesByKey[fileKey]
                    if (existingVirtualId != null) {
                        confirmedByPath[item.file.path] = existingVirtualId
                        continue
                    }
                    val entryId = PikoDurableStore.randomHexId(8)
                    val resolvedMeta = item.meta ?: knownMetaLookup(gcid, item.file.size)
                    val createdAt = nowMs + index
                    ops += VaultOp.UpsertFile(
                        nodeId = entryId,
                        parentFolderId = parentFolderId,
                        name = finalName,
                        size = item.file.size,
                        gcid = gcid,
                        source = source,
                        meta = resolvedMeta,
                        createdAt = createdAt,
                    )
                    val virtualId = VaultEntry(
                        id = entryId,
                        name = finalName,
                        size = item.file.size,
                        gcid = gcid,
                        cid = resolvedMeta?.cid,
                        source = source,
                        addedAt = createdAt,
                        duration = resolvedMeta?.duration,
                        width = resolvedMeta?.width,
                        height = resolvedMeta?.height,
                        mimeType = resolvedMeta?.mimeType,
                        createdAt = createdAt,
                    ).virtualId
                    idx.filesByKey[fileKey] = virtualId
                    confirmedByPath[item.file.path] = virtualId
                    touchedFolders += parentFolderId
                }

                if (ops.isNotEmpty()) {
                    commitLocalOpsLocked(account, db, ops, nowMs)
                }
                VirtualImportOutcome(
                    containerFolderId = baseFolderId.takeIf { !containerName.isNullOrBlank() },
                    confirmedByPath = confirmedByPath,
                    touchedFolders = touchedFolders,
                )
            }
        }
    }

    suspend fun applyLocalOps(
        account: String,
        ops: List<VaultOp>,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
    ): Result<Set<String>> = applyLocalOpsWithReport(account, ops, nowMs).map { it.touchedFolders }

    suspend fun applyLocalOpsWithReport(
        account: String,
        ops: List<VaultOp>,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
    ): Result<LocalOpsReport> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            if (ops.isEmpty()) return@withPikoLock Result.success(LocalOpsReport(emptySet()))
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                commitLocalOpsLocked(account, db, ops, nowMs)
            }
        }
    }

    /**
     * Atomically applies [ops] and, if [virtualFolderId] has no remaining active children under the
     * same ledger lock, deletes the empty virtual folder node in the same critical section so
     * concurrently synced children can never be wiped by a check-then-delete race.
     */
    suspend fun applyLocalOpsAndPruneEmptyVirtualFolder(
        account: String,
        ops: List<VaultOp>,
        virtualFolderId: String,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
    ): Result<Pair<Set<String>, VaultNodeSnapshot?>> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            if (ops.isEmpty()) return@withPikoLock Result.success(emptySet<String>() to null)
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                val touched = LinkedHashSet<String>()
                touched += commitLocalOpsLocked(account, db, ops, nowMs).touchedFolders
                var prunedFolderSnap: VaultNodeSnapshot? = null
                if (VirtualVaultLocation.isVirtualFolder(virtualFolderId)) {
                    val stillHasKids = hasActiveChildrenInDb(db, virtualFolderId)
                    if (!stillHasKids) {
                        val vNodeId = VirtualVaultLocation.nodeIdOf(virtualFolderId)
                        if (vNodeId != null) {
                            prunedFolderSnap = loadActiveNodeInDb(db, vNodeId)?.toSnapshot()
                            touched += commitLocalOpsLocked(
                                account = account,
                                db = db,
                                ops = listOf(VaultOp.DeleteNode(vNodeId, nowMs + 1)),
                                nowMs = nowMs + 1,
                            ).touchedFolders
                        }
                    }
                }
                touched to prunedFolderSnap
            }
        }
    }

    /**
     * Atomically verifies each candidate virtual folder in [folderNodeIds] (deepest-first) under
     * the ledger lock and deletes ONLY those that still have zero active children (files or
     * subfolders). Prevents check-then-delete races with background sync or failed moves.
     */
    suspend fun deleteVirtualFoldersIfStrictlyEmpty(
        account: String,
        folderNodeIds: List<String>,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
    ): Result<LocalOpsReport> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            if (folderNodeIds.isEmpty()) return@withPikoLock Result.success(LocalOpsReport(emptySet()))
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                val ops = ArrayList<VaultOp>()
                val plannedDeleted = HashSet<String>()
                var ts = nowMs
                db.readTransaction {
                    for (nodeId in folderNodeIds) {
                        val node = loadActiveNodeInDb(db, nodeId) ?: continue
                        if (!node.isFolder) continue
                        val vId = VirtualVaultLocation.of(nodeId)
                        var hasRemainingChild = false
                        db.query(
                            "SELECT node_id FROM vault_nodes WHERE parent_ref = ? AND deleted_at IS NULL",
                            listOf(vId),
                        ).use { cursor ->
                            while (cursor.next()) {
                                val childId = cursor.string(0) ?: continue
                                if (childId !in plannedDeleted) {
                                    hasRemainingChild = true
                                    break
                                }
                            }
                        }
                        if (!hasRemainingChild) {
                            plannedDeleted += nodeId
                            ops += VaultOp.DeleteNode(nodeId = nodeId, deletedAt = ts++)
                        }
                    }
                }
                if (ops.isEmpty()) {
                    LocalOpsReport(emptySet())
                } else {
                    commitLocalOpsLocked(account, db, ops, nowMs)
                }
            }
        }
    }

    suspend fun applyRemoteBatches(
        account: String,
        remoteBatches: List<Pair<String, VaultOpBatch>>,
    ): Result<Set<String>> = applyRemoteBatchesWithStats(account, remoteBatches).map { it.touchedFolders }

    suspend fun applyRemoteBatchesWithStats(
        account: String,
        remoteBatches: List<Pair<String, VaultOpBatch>>,
    ): Result<VaultBatchApplyStats> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                val existingIds = HashSet<String>(loadKnownBatchIds(db)).apply {
                    loadCheckpointMetaInDb(db)?.coveredBatchIds?.let(::addAll)
                }
                val unseen = remoteBatches.filterNot { (_, batch) -> batch.batchId in existingIds }
                if (unseen.isEmpty() && countUnmaterializedBatches(db) == 0) {
                    val proj = _projection.value
                    return@runCatching VaultBatchApplyStats(
                        insertedCount = 0,
                        skippedDigestCount = 0,
                        promotedCount = 0,
                        pendingUnmaterializedCount = 0,
                        usedFullReplay = false,
                        activeNodeCount = proj.activeNodeCount,
                        touchedFolders = emptySet(),
                    )
                }

                val prevRealAnchors = _projection.value.realFoldersWithVault
                var insertedCount = 0
                var skippedDigestCount = 0
                lateinit var promoteReport: PromoteReport
                db.transaction {
                    for ((remoteFileId, batch) in unseen) {
                        val expectedDigest = computeBatchDigest(
                            batch.actorId,
                            batch.actorSeq,
                            batch.logicalClock,
                            batch.parents,
                            batch.ops,
                        )
                        if (!expectedDigest.equals(batch.digest, ignoreCase = true)) {
                            skippedDigestCount++
                            PikoLog.w(LEDGER_TAG, "Skipping remote vault-op batch ${batch.batchId}: digest mismatch")
                            continue
                        }
                        insertBatchRow(
                            db = db,
                            batch = batch,
                            synced = true,
                            remoteFileId = remoteFileId,
                            syncState = VaultBatchSyncState.SYNCED,
                            materialized = false,
                        )
                        insertedCount++
                    }
                    promoteReport = promoteReadyBatchesAndRematerializeInTx(db)
                }

                publishProjectionLocked(account, db, bumpRevision = promoteReport.promotedAny)
                val nextProj = _projection.value
                val touched = LinkedHashSet<String>()
                if (promoteReport.promotedAny) {
                    touched += promoteReport.touchedFolders
                    if (promoteReport.usedFullReplay) {
                        touched += prevRealAnchors
                        touched += nextProj.realFoldersWithVault
                    }
                }
                VaultBatchApplyStats(
                    insertedCount = insertedCount,
                    skippedDigestCount = skippedDigestCount,
                    promotedCount = promoteReport.promotedCount,
                    pendingUnmaterializedCount = nextProj.unmaterializedCount,
                    usedFullReplay = promoteReport.usedFullReplay,
                    activeNodeCount = nextProj.activeNodeCount,
                    touchedFolders = touched,
                )
            }
        }
    }

    /** Returns `true`/`false`, or `null` if the database is unavailable or errored. */
    fun hasUnsyncedBatchesOrNull(account: String): Boolean? = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock null
        runCatching {
            db.readTransaction {
                db.query("SELECT 1 FROM vault_batches WHERE synced = 0 AND materialized = 1 LIMIT 1").use { it.next() }
            }
        }.getOrNull()
    }

    fun hasUnsyncedBatches(account: String): Boolean = hasUnsyncedBatchesOrNull(account) == true

    /**
     * Streams a memory-bounded page of unsynced materialized batches (at most [maxBatches] rows and
     * roughly [maxJsonBytes] of `ops_json`, always returning at least 1 batch if any exist) so huge
     * offline backlogs upload in O(1) Java heap.
     */
    fun listUnsyncedBatchesBounded(
        account: String,
        maxBatches: Int = 32,
        maxJsonBytes: Long = 2_097_152L,
    ): List<StoredVaultBatch> = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock emptyList()
        val limit = maxBatches.coerceAtLeast(1)
        val out = ArrayList<StoredVaultBatch>(limit.coerceAtMost(64))
        var bytesAcc = 0L
        db.readTransaction {
            db.query(
                """
                SELECT batch_id, actor_id, actor_seq, logical_clock, parents_json, ops_json, digest,
                       synced, remote_file_id, sync_state, created_at, materialized
                FROM vault_batches
                WHERE synced = 0 AND materialized = 1
                ORDER BY logical_clock ASC, actor_id ASC, actor_seq ASC, batch_id ASC
                LIMIT ?
                """.trimIndent(),
                listOf(limit.toLong()),
            ).use { cursor ->
                while (cursor.next()) {
                    val rawOps = cursor.string(5).orEmpty()
                    val estBytes = rawOps.length.toLong()
                    if (out.isNotEmpty() && bytesAcc + estBytes > maxJsonBytes) break
                    val batchId = cursor.string(0) ?: continue
                    val actorId = cursor.string(1) ?: continue
                    val actorSeq = cursor.long(2) ?: 0L
                    val logicalClock = cursor.long(3) ?: 0L
                    val parents = runCatching {
                        json.decodeFromString(stringListSerializer, cursor.string(4).orEmpty())
                    }.getOrDefault(emptyList())
                    val ops = runCatching {
                        json.decodeFromString(opListSerializer, rawOps)
                    }.getOrNull() ?: continue
                    val digest = cursor.string(6).orEmpty()
                    val synced = (cursor.long(7) ?: 0L) != 0L
                    val remoteFileId = cursor.string(8)
                    val rawSyncState = cursor.string(9).orEmpty()
                    val createdAt = cursor.long(10) ?: 0L
                    val materialized = (cursor.long(11) ?: 1L) != 0L
                    val syncState = VaultBatchSyncState.entries.firstOrNull { it.wireName == rawSyncState }
                        ?: if (synced) VaultBatchSyncState.SYNCED else VaultBatchSyncState.PENDING
                    out += StoredVaultBatch(
                        batch = VaultOpBatch(
                            schema = 1,
                            batchId = batchId,
                            actorId = actorId,
                            actorSeq = actorSeq,
                            logicalClock = logicalClock,
                            createdAt = createdAt,
                            parents = parents,
                            ops = ops,
                            digest = digest,
                        ),
                        synced = synced,
                        remoteFileId = remoteFileId,
                        syncState = syncState,
                        materialized = materialized,
                    )
                    bytesAcc += estBytes
                }
            }
        }
        out
    }

    fun listUnsyncedBatches(account: String): List<StoredVaultBatch> = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock emptyList()
        readBatchesWhere(db, "WHERE synced = ? AND materialized = ?", listOf(0L, 1L))
    }

    fun markAllUnsyncedBatchesSpaceFull(account: String) = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock
        runCatching {
            db.execute(
                "UPDATE vault_batches SET sync_state = ? WHERE synced = 0 AND materialized = 1",
                listOf(VaultBatchSyncState.SPACE_FULL.wireName),
            )
            reloadSyncSummaryOnlyLocked(account, db)
        }.logFailure(LEDGER_TAG, "Failed to mark unsynced vault batches space-full")
    }

    fun markBatchesSynced(
        account: String,
        syncedBatchIdsAndRemoteIds: List<Pair<String, String>>,
    ): Result<Int> = withPikoLock(lock) {
        if (syncedBatchIdsAndRemoteIds.isEmpty()) return@withPikoLock Result.success(0)
        val db = store.databaseFor(account)
            ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
        runCatching {
            db.transaction {
                for ((batchId, remoteFileId) in syncedBatchIdsAndRemoteIds) {
                    db.execute(
                        "UPDATE vault_batches SET synced = ?, remote_file_id = ?, sync_state = ? WHERE batch_id = ?",
                        listOf(1L, remoteFileId, VaultBatchSyncState.SYNCED.wireName, batchId),
                    )
                }
            }
            reloadSyncSummaryOnlyLocked(account, db)
            syncedBatchIdsAndRemoteIds.size
        }.logFailure(LEDGER_TAG, "Failed to batch-mark ${syncedBatchIdsAndRemoteIds.size} vault batches synced")
    }

    /** Notifies cursor sync listeners that local outbox batches have finished uploading. */
    fun notifyCursorsReadyForSync(account: String) {
        if (account.isNotBlank()) {
            _shareSyncCursorSignal.tryEmit(account)
        }
    }

    fun listAllBatches(account: String): List<StoredVaultBatch> = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock emptyList()
        readBatchesWhere(db, "", emptyList())
    }

    fun hasUnmaterializedBatches(account: String): Boolean = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock false
        countUnmaterializedBatches(db) > 0
    }

    fun knownBatchIds(account: String): Set<String> = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock emptySet()
        val ids = HashSet<String>(loadKnownBatchIds(db))
        loadCheckpointMetaInDb(db)?.coveredBatchIds?.let(ids::addAll)
        ids
    }

    fun checkpointMeta(account: String): VaultCheckpointMeta? = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock null
        loadCheckpointMetaInDb(db)
    }

    fun isRemoteSnapshotApplied(
        account: String,
        remoteFileName: String,
        logicalClock: Long,
        actorId: String,
        digestPrefix: String,
        remoteFileId: String = "",
        remoteSizeBytes: Long = 0L,
        remoteContentHash: String = "",
    ): Boolean = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock false
        val verifiedList = loadVerifiedRemoteSnapshotsInDb(db)
        if (remoteFileId.isNotBlank()) {
            if (matchesVerifiedSnapshot(
                    verifiedList = verifiedList,
                    fileId = remoteFileId,
                    fileName = remoteFileName,
                    sizeBytes = remoteSizeBytes,
                    contentHash = remoteContentHash,
                    expectedLogicalDigest = null,
                    requirePrunable = false,
                )
            ) {
                return@withPikoLock true
            }
            // P1-01 guard: if we previously verified a DIFFERENT remote object (different fileId,
            // size, or hash) under this exact same filename, NEVER fall through to logical skip —
            // force re-download & re-verification of the replaced remote file!
            if (verifiedList.any { it.fileName == remoteFileName }) {
                return@withPikoLock false
            }
        }
        val meta = loadCheckpointMetaInDb(db)
        if (meta != null &&
            meta.logicalClock == logicalClock &&
            meta.actorId == actorId &&
            meta.digest.startsWith(digestPrefix, ignoreCase = true)
        ) {
            // Logical read-skip only (e.g. pure .json -> .json.gz migration under a new filename):
            // never authorizes deleting another snapshot (physical verification is checked separately).
            return@withPikoLock true
        }
        if (verifiedList.isEmpty() && remoteFileName in loadAppliedSnapshotFilesInDb(db)) {
            return@withPikoLock true
        }
        false
    }

    /**
     * Returns true ONLY when the exact remote snapshot object identified by
     * `(fileId, fileName, sizeBytes, contentHash)` has been physically verified (either downloaded
     * and full-digest validated or uploaded and confirmed with matching size/hash), and optionally
     * matches [expectedLogicalDigest].
     */
    fun isRemoteSnapshotPhysicallyVerified(
        account: String,
        fileId: String,
        fileName: String,
        sizeBytes: Long,
        contentHash: String = "",
        expectedLogicalDigest: String? = null,
    ): Boolean = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock false
        if (fileId.isBlank() || sizeBytes <= 0L) return@withPikoLock false
        matchesVerifiedSnapshot(
            verifiedList = loadVerifiedRemoteSnapshotsInDb(db),
            fileId = fileId,
            fileName = fileName,
            sizeBytes = sizeBytes,
            contentHash = contentHash,
            expectedLogicalDigest = expectedLogicalDigest,
            requirePrunable = true,
        )
    }

    /**
     * Returns true ONLY when the exact remote snapshot object `(fileId, fileName, sizeBytes, contentHash)`
     * was previously physically verified (`prunable == true`) AND proven causally dominated by the
     * target checkpoint digest (`dominatedByCheckpointDigest`), preventing stale or pre-upgrade
     * authorizations from bypassing causal node-dominance verification after a divergent merge.
     *
     * When [verifyActiveNodesDominateCurrentCheckpoint] is true (used by normal compaction before
     * `vault_nodes` is retired into `vault_checkpoint_nodes`), allows transitive proof
     * `other ≼ currentCheckpoint ≼ vault_nodes` iff SQLite confirms `vault_nodes` causally
     * dominates `vault_checkpoint_nodes`.
     */
    fun isSnapshotProvenCoveredByCurrentCheckpoint(
        account: String,
        fileId: String,
        fileName: String,
        sizeBytes: Long,
        contentHash: String = "",
        targetCheckpointDigest: String? = null,
        verifyActiveNodesDominateCurrentCheckpoint: Boolean = false,
    ): Boolean = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock false
        val currentMeta = loadCheckpointMetaInDb(db) ?: return@withPikoLock false
        if (fileId.isBlank() || sizeBytes <= 0L) return@withPikoLock false
        val expectedDominatorDigest = when {
            !verifyActiveNodesDominateCurrentCheckpoint -> targetCheckpointDigest ?: currentMeta.digest
            targetCheckpointDigest != null && targetCheckpointDigest.equals(currentMeta.digest, ignoreCase = true) -> currentMeta.digest
            else -> {
                if (!isTableDominatedByTableInTx(db, "vault_checkpoint_nodes", "vault_nodes")) {
                    return@withPikoLock false
                }
                currentMeta.digest
            }
        }
        matchesVerifiedSnapshot(
            verifiedList = loadVerifiedRemoteSnapshotsInDb(db),
            fileId = fileId,
            fileName = fileName,
            sizeBytes = sizeBytes,
            contentHash = contentHash,
            expectedLogicalDigest = null,
            requirePrunable = true,
            requiredDominatedByDigest = expectedDominatorDigest,
        )
    }

    /**
     * Returns true when this exact remote snapshot object was already verified and merged as a
     * non-prunable divergent snapshot (`prunable == false`), allowing callers to skip redundant
     * re-downloads while still refusing to delete it.
     */
    fun isSnapshotMarkedNonPrunable(
        account: String,
        fileId: String,
        fileName: String,
        sizeBytes: Long,
        contentHash: String = "",
    ): Boolean = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock false
        if (fileId.isBlank() || sizeBytes <= 0L) return@withPikoLock false
        loadVerifiedRemoteSnapshotsInDb(db).any { v ->
            !v.prunable &&
                v.fileId == fileId &&
                v.fileName == fileName &&
                v.sizeBytes > 0L &&
                v.sizeBytes == sizeBytes &&
                (contentHash.isBlank() || v.contentHash.isBlank() || v.contentHash.equals(contentHash, ignoreCase = true))
        }
    }

    fun diagnosticsSnapshot(account: String): VaultLedgerDiagnostics? = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock null
        val totalBatches = queryCount(db, "SELECT COUNT(*) FROM vault_batches")
        val syncedBatches = queryCount(db, "SELECT COUNT(*) FROM vault_batches WHERE synced = 1")
        val unsyncedBatches = queryCount(db, "SELECT COUNT(*) FROM vault_batches WHERE synced = 0 AND materialized = 1")
        val unmaterializedBatches = countUnmaterializedBatches(db)
        val coveredCount = loadCheckpointMetaInDb(db)?.coveredBatchIds?.size ?: 0
        val activeNodeCount = queryCount(db, "SELECT COUNT(*) FROM vault_nodes WHERE deleted_at IS NULL")
        val activeFolderCount = queryCount(db, "SELECT COUNT(*) FROM vault_nodes WHERE deleted_at IS NULL AND kind = 'FOLDER'")
        VaultLedgerDiagnostics(
            totalBatches = totalBatches,
            syncedBatches = syncedBatches,
            unsyncedBatches = unsyncedBatches,
            unmaterializedBatches = unmaterializedBatches,
            checkpointCoveredCount = coveredCount,
            activeNodeCount = activeNodeCount,
            activeFolderCount = activeFolderCount,
        )
    }

    fun markBatchSynced(account: String, batchId: String, remoteFileId: String) = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock
        runCatching {
            db.execute(
                "UPDATE vault_batches SET synced = ?, remote_file_id = ?, sync_state = ? WHERE batch_id = ?",
                listOf(1L, remoteFileId, VaultBatchSyncState.SYNCED.wireName, batchId),
            )
            reloadSyncSummaryOnlyLocked(account, db)
        }.logFailure(LEDGER_TAG, "Failed to mark vault batch synced id=$batchId")
    }

    fun markBatchSyncState(account: String, batchId: String, state: VaultBatchSyncState) = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock
        runCatching {
            db.execute(
                "UPDATE vault_batches SET sync_state = ? WHERE batch_id = ?",
                listOf(state.wireName, batchId),
            )
            reloadSyncSummaryOnlyLocked(account, db)
        }.logFailure(LEDGER_TAG, "Failed to update vault batch sync state id=$batchId")
    }

    suspend fun exportCheckpointSnapshot(
        account: String,
        minSyncedBatches: Int = 64,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
        maxNodes: Int = Int.MAX_VALUE,
    ): VaultCheckpointSnapshot? = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account) ?: return@withPikoLock null
            if (countUnmaterializedBatches(db) > 0) return@withPikoLock null
            if (queryCount(db, "SELECT COUNT(*) FROM vault_batches WHERE synced = 0") > 0) return@withPikoLock null
            val materializedMeta = readBatchMetaWhere(db, "WHERE materialized = 1", emptyList())
            val existingCheckpoint = loadCheckpointMetaInDb(db)
            val existingCovered = existingCheckpoint?.coveredBatchIds?.toHashSet().orEmpty()
            val uncoveredCount = materializedMeta.count { it.batchId !in existingCovered }
            if (uncoveredCount < minSyncedBatches) return@withPikoLock null
            val totalNodeCount = queryCount(db, "SELECT COUNT(*) FROM vault_nodes")
            if (totalNodeCount > maxNodes) {
                PikoLog.i(
                    LEDGER_TAG,
                    "Skipping in-memory checkpoint snapshot export: nodeCount=$totalNodeCount exceeds safe limit $maxNodes",
                )
                return@withPikoLock null
            }

            val covered = LinkedHashSet<String>().apply {
                existingCheckpoint?.coveredBatchIds?.let(::addAll)
                materializedMeta.forEach { add(it.batchId) }
            }.toList()
            val leaves = currentLeafBatchIdsInTx(db)
            val maxClock = maxOf(
                existingCheckpoint?.logicalClock ?: 0L,
                materializedMeta.maxOfOrNull { it.logicalClock } ?: 0L,
            )
            val actorId = store.actorIdFor(account).orEmpty().ifBlank { "checkpoint" }
            val digest = computeCheckpointDigestFromTableInTx(
                db = db,
                tableName = "vault_nodes",
                logicalClock = maxClock,
                actorId = actorId,
                coveredBatchIds = covered,
                leafBatchIds = leaves,
            )
            val allNodes = ArrayList<VaultCheckpointNode>(totalNodeCount)
            forEachCheckpointNodeInTableOrdered(db, "vault_nodes") { node ->
                allNodes += node
            }
            VaultCheckpointSnapshot(
                schema = 1,
                logicalClock = maxClock,
                actorId = actorId,
                createdAt = nowMs,
                coveredBatchIds = covered,
                leafBatchIds = leaves,
                nodes = allNodes,
                digest = digest,
            )
        }
    }

    /**
     * Streams a wire-compatible checkpoint snapshot directly from SQLite `vault_nodes` to [destPath]
     * on disk without materializing a [List] of nodes or full JSON [String]/[ByteArray] in heap.
     * When [compressGzip] is true, streams directly through RFC 1952 GZIP (~6–8x smaller on disk
     * and wire) while keeping the exact same canonical uncompressed [PikPakHash] digest.
     *
     * Returns `(meta, onDiskByteCount)`.
     */
    suspend fun exportCheckpointSnapshotToFile(
        account: String,
        destPath: Path,
        minSyncedBatches: Int = 64,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
        maxNodes: Int = Int.MAX_VALUE,
        compressGzip: Boolean = true,
    ): Pair<VaultCheckpointMeta, Long>? = when (
        val res = exportCheckpointSnapshotToFileDetailed(
            account = account,
            destPath = destPath,
            minSyncedBatches = minSyncedBatches,
            nowMs = nowMs,
            maxNodes = maxNodes,
            compressGzip = compressGzip,
        )
    ) {
        is CheckpointExportResult.Exported -> res.meta to res.sizeBytes
        else -> null
    }

    /**
     * Detailed variant of [exportCheckpointSnapshotToFile] that distinguishes [CheckpointExportResult.NotNeeded]
     * from [CheckpointExportResult.IntegrityDrift] so callers can apply backoff on expensive drift/failure
     * paths without suppressing normal threshold checks.
     */
    suspend fun exportCheckpointSnapshotToFileDetailed(
        account: String,
        destPath: Path,
        minSyncedBatches: Int = 64,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
        maxNodes: Int = Int.MAX_VALUE,
        compressGzip: Boolean = true,
    ): CheckpointExportResult = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account) ?: return@withPikoLock CheckpointExportResult.NotNeeded
            if (countUnmaterializedBatches(db) > 0) return@withPikoLock CheckpointExportResult.NotNeeded
            if (queryCount(db, "SELECT COUNT(*) FROM vault_batches WHERE synced = 0") > 0) return@withPikoLock CheckpointExportResult.NotNeeded
            val materializedMeta = readBatchMetaWhere(db, "WHERE materialized = 1", emptyList())
            val existingCheckpoint = loadCheckpointMetaInDb(db)
            if (materializedMeta.isEmpty() && existingCheckpoint == null) return@withPikoLock CheckpointExportResult.NotNeeded
            val existingCovered = existingCheckpoint?.coveredBatchIds?.toHashSet().orEmpty()
            val uncoveredCount = materializedMeta.count { it.batchId !in existingCovered }
            if (uncoveredCount < minSyncedBatches) return@withPikoLock CheckpointExportResult.NotNeeded
            val totalNodeCount = queryCount(db, "SELECT COUNT(*) FROM vault_nodes")
            if (totalNodeCount > maxNodes) {
                PikoLog.i(
                    LEDGER_TAG,
                    "Skipping checkpoint snapshot export: nodeCount=$totalNodeCount exceeds configured limit $maxNodes",
                )
                return@withPikoLock CheckpointExportResult.NotNeeded
            }

            val hasUncoveredBatches = existingCheckpoint == null || uncoveredCount > 0
            val sourceTable: String
            val meta: VaultCheckpointMeta
            if (!hasUncoveredBatches) {
                // Pure format migration (e.g. .json -> .json.gz) with zero new uncovered batches:
                // export directly from `vault_checkpoint_nodes` with exact original metadata and
                // assert both checkpoint and active tables match `existingCheckpoint.digest`.
                val checkpointDigest = computeCheckpointDigestFromTableInTx(
                    db = db,
                    tableName = "vault_checkpoint_nodes",
                    logicalClock = existingCheckpoint.logicalClock,
                    actorId = existingCheckpoint.actorId,
                    coveredBatchIds = existingCheckpoint.coveredBatchIds,
                    leafBatchIds = existingCheckpoint.leafBatchIds,
                )
                val activeDigest = computeCheckpointDigestFromTableInTx(
                    db = db,
                    tableName = "vault_nodes",
                    logicalClock = existingCheckpoint.logicalClock,
                    actorId = existingCheckpoint.actorId,
                    coveredBatchIds = existingCheckpoint.coveredBatchIds,
                    leafBatchIds = existingCheckpoint.leafBatchIds,
                )
                if (!checkpointDigest.equals(existingCheckpoint.digest, ignoreCase = true) ||
                    !activeDigest.equals(existingCheckpoint.digest, ignoreCase = true)
                ) {
                    PikoLog.w(
                        LEDGER_TAG,
                        "Aborting pure snapshot format migration: ledger projection digest diverges from stored checkpoint digest",
                    )
                    return@withPikoLock CheckpointExportResult.IntegrityDrift("Projection digest diverges from stored checkpoint digest")
                }
                sourceTable = "vault_checkpoint_nodes"
                meta = existingCheckpoint
            } else {
                val covered = LinkedHashSet<String>().apply {
                    existingCheckpoint?.coveredBatchIds?.let(::addAll)
                    materializedMeta.forEach { add(it.batchId) }
                }.toList()
                val leaves = currentLeafBatchIdsInTx(db)
                val rawMaxClock = maxOf(
                    existingCheckpoint?.logicalClock ?: 0L,
                    materializedMeta.maxOfOrNull { it.logicalClock } ?: 0L,
                )
                val maxClock = if (existingCheckpoint != null) {
                    maxOf(rawMaxClock, existingCheckpoint.logicalClock + 1L)
                } else {
                    rawMaxClock
                }
                val actorId = store.actorIdFor(account).orEmpty().ifBlank { "checkpoint" }
                val digest = computeCheckpointDigestFromTableInTx(
                    db = db,
                    tableName = "vault_nodes",
                    logicalClock = maxClock,
                    actorId = actorId,
                    coveredBatchIds = covered,
                    leafBatchIds = leaves,
                )
                sourceTable = "vault_nodes"
                meta = VaultCheckpointMeta(
                    schema = 1,
                    logicalClock = maxClock,
                    actorId = actorId,
                    createdAt = nowMs,
                    coveredBatchIds = covered,
                    leafBatchIds = leaves,
                    digest = digest,
                )
            }
            val rawBytesWritten = (if (compressGzip) openGzipFileSink(destPath).buffered() else SystemFileSystem.sink(destPath).buffered()).use { sink ->
                VaultSnapshotStreaming.writeSnapshotToSink(
                    meta = meta,
                    withNodes = { consumer -> withCheckpointNodesCursor(db, sourceTable, "ORDER BY created_at ASC, node_id ASC", consumer) },
                    sink = sink,
                )
            }
            val onDiskSize = if (compressGzip) {
                SystemFileSystem.metadataOrNull(destPath)?.size
                    ?: error("Exported GZIP snapshot file missing on disk")
            } else {
                rawBytesWritten
            }
            require(onDiskSize > 0L) { "Exported vault snapshot file is empty" }
            CheckpointExportResult.Exported(meta, onDiskSize)
        }
    }

    /**
     * Streams a JSON checkpoint snapshot file from [filePath] directly into SQLite staging, verifies
     * its digest streamingly, commits/merges in SQLite, and updates the lightweight projection with
     * O(1) Java heap regardless of snapshot size.
     */
    suspend fun applyCheckpointSnapshotFile(
        account: String,
        filePath: Path,
        remoteFileName: String? = null,
        remoteFileId: String? = null,
        remoteSizeBytes: Long = 0L,
        remoteContentHash: String = "",
    ): Result<VaultSnapshotApplyStats> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                val prevRealAnchors = _projection.value.realFoldersWithVault
                var parsedHeader: ParsedCheckpointHeader? = null
                var skippedAsCovered = false
                var promoteReport = PromoteReport(promotedAny = false, promotedCount = 0, usedFullReplay = false, touchedFolders = emptySet())

                db.transaction {
                    db.execute("DELETE FROM vault_checkpoint_staging")
                    val header = openAutoDecompressFileSource(filePath).use { source ->
                        VaultSnapshotStreaming.parseSnapshotSource(source) { node ->
                            upsertCheckpointNodeInTx(db, "vault_checkpoint_staging", node)
                        }
                    } ?: error("Malformed vault checkpoint snapshot file")
                    parsedHeader = header

                    val expectedDigest = computeCheckpointDigestFromTableInTx(
                        db = db,
                        tableName = "vault_checkpoint_staging",
                        logicalClock = header.logicalClock,
                        actorId = header.actorId,
                        coveredBatchIds = header.coveredBatchIds,
                        leafBatchIds = header.leafBatchIds,
                    )
                    require(expectedDigest.equals(header.digest, ignoreCase = true)) {
                        "Invalid vault checkpoint digest"
                    }

                    val verifiedRecord = if (!remoteFileId.isNullOrBlank() && !remoteFileName.isNullOrBlank() && remoteSizeBytes > 0L) {
                        VerifiedRemoteSnapshot(
                            fileId = remoteFileId,
                            fileName = remoteFileName,
                            sizeBytes = remoteSizeBytes,
                            contentHash = remoteContentHash,
                            logicalDigest = header.digest,
                        )
                    } else {
                        null
                    }

                    val currentMeta = loadCheckpointMetaInDb(db)
                    val currentCovered = currentMeta?.coveredBatchIds?.toHashSet().orEmpty()
                    val incomingCovered = header.coveredBatchIds.toHashSet()
                    val incomingSubsetOfCurrent = currentMeta != null && incomingCovered.all { it in currentCovered }
                    if (incomingSubsetOfCurrent) {
                        // P1-NEW-01 universal dominance guard (covers BOTH equal coveredBatchIds
                        // AND strict subset coveredBatchIds): skip as covered and authorize pruning
                        // ONLY when every node in staging is already dominated by vault_checkpoint_nodes
                        // under the commutative/associative join mergeCheckpointNodes().
                        val equalCoveredSameDigest = incomingCovered.size == currentCovered.size &&
                            header.digest.equals(currentMeta.digest, ignoreCase = true)
                        val dominatedByCurrent = equalCoveredSameDigest ||
                            isTableDominatedByTableInTx(db, "vault_checkpoint_staging", "vault_checkpoint_nodes")
                        if (dominatedByCurrent) {
                            skippedAsCovered = true
                            db.execute("DELETE FROM vault_checkpoint_staging")
                            if (remoteFileName != null) {
                                recordAppliedSnapshotFileInTx(db, remoteFileName)
                            }
                            if (verifiedRecord != null) {
                                recordVerifiedRemoteSnapshotInTx(
                                    db,
                                    verifiedRecord.copy(dominatedByCheckpointDigest = currentMeta.digest),
                                )
                            }
                            return@transaction
                        }
                        PikoLog.w(
                            LEDGER_TAG,
                            "Detected non-dominated node state for covered snapshot ($remoteFileName, incomingBatches=${incomingCovered.size}, currentBatches=${currentCovered.size}); merging deterministically without authorizing pruning",
                        )
                    }

                    val incomingMeta = VaultCheckpointMeta(
                        schema = header.schema,
                        logicalClock = header.logicalClock,
                        actorId = header.actorId,
                        createdAt = header.createdAt,
                        coveredBatchIds = header.coveredBatchIds,
                        leafBatchIds = header.leafBatchIds,
                        digest = header.digest,
                    )
                    promoteReport = commitStagedCheckpointInTx(
                        db = db,
                        currentMeta = currentMeta,
                        incomingMeta = incomingMeta,
                        remoteFileName = remoteFileName,
                        verifiedRecord = if (incomingSubsetOfCurrent) {
                            verifiedRecord?.copy(prunable = false, dominatedByCheckpointDigest = null)
                        } else {
                            verifiedRecord
                        },
                        forceMerge = incomingSubsetOfCurrent,
                    )
                }

                if (!skippedAsCovered) {
                    publishProjectionLocked(account, db, bumpRevision = true)
                }
                val nextProj = _projection.value
                val touched = LinkedHashSet<String>()
                if (!skippedAsCovered) {
                    touched += prevRealAnchors
                    touched += nextProj.realFoldersWithVault
                    touched += promoteReport.touchedFolders
                }
                VaultSnapshotApplyStats(
                    applied = !skippedAsCovered,
                    skippedAsCovered = skippedAsCovered,
                    nodeCount = parsedHeader?.nodeCount ?: 0,
                    promotedCount = promoteReport.promotedCount,
                    pendingUnmaterializedCount = nextProj.unmaterializedCount,
                    activeNodeCount = nextProj.activeNodeCount,
                    touchedFolders = touched,
                )
            }
        }
    }

    /**
     * Unified pruning-coverage verifier for peer/legacy snapshot files (used by both compaction
     * and interrupted migration recovery). Streams [filePath] into SQLite staging and requires:
     * 1. `header.coveredBatchIds` are all in [coveredSet];
     * 2. Full canonical snapshot digest matches `header.digest`;
     * 3. EVERY node in staging is dominated by the reference table (`vault_nodes` or
     *    `vault_checkpoint_nodes`) under [mergeCheckpointNodes] — covering BOTH equal-covered
     *    AND strict-subset snapshots so no divergent state can ever be pruned unmerged;
     * 4. Optionally persists a `prunable = true` [VerifiedRemoteSnapshot] entry once verified
     *    (monotonic non-prunable guard inside [recordVerifiedRemoteSnapshotInTx] still applies).
     */
    suspend fun verifySnapshotFileStrictlyCoveredBy(
        account: String,
        filePath: Path,
        coveredSet: Set<String>,
        useActiveNodesAsReference: Boolean = false,
        recordRemoteFileId: String? = null,
        recordRemoteFileName: String? = null,
        recordRemoteSizeBytes: Long = 0L,
        recordRemoteContentHash: String = "",
    ): Boolean = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account) ?: return@withPikoLock false
            runCatching {
                var covered = false
                db.transaction {
                    db.execute("DELETE FROM vault_checkpoint_staging")
                    val header = openAutoDecompressFileSource(filePath).use { source ->
                        VaultSnapshotStreaming.parseSnapshotSource(source) { node ->
                            upsertCheckpointNodeInTx(db, "vault_checkpoint_staging", node)
                        }
                    }
                    if (header != null && header.coveredBatchIds.all { it in coveredSet }) {
                        val expected = computeCheckpointDigestFromTableInTx(
                            db = db,
                            tableName = "vault_checkpoint_staging",
                            logicalClock = header.logicalClock,
                            actorId = header.actorId,
                            coveredBatchIds = header.coveredBatchIds,
                            leafBatchIds = header.leafBatchIds,
                        )
                        if (expected.equals(header.digest, ignoreCase = true)) {
                            val refTable = if (useActiveNodesAsReference) "vault_nodes" else "vault_checkpoint_nodes"
                            val exactSameCheckpoint = !useActiveNodesAsReference &&
                                header.coveredBatchIds.toHashSet().size == coveredSet.size &&
                                loadCheckpointMetaInDb(db)?.digest.equals(header.digest, ignoreCase = true)
                            val dominated = exactSameCheckpoint ||
                                isTableDominatedByTableInTx(db, "vault_checkpoint_staging", refTable)
                            if (dominated) {
                                covered = true
                                if (!recordRemoteFileId.isNullOrBlank() &&
                                    !recordRemoteFileName.isNullOrBlank() &&
                                    recordRemoteSizeBytes > 0L
                                ) {
                                    val dominatorDigest = if (useActiveNodesAsReference) null else loadCheckpointMetaInDb(db)?.digest
                                    recordAppliedSnapshotFileInTx(db, recordRemoteFileName)
                                    recordVerifiedRemoteSnapshotInTx(
                                        db,
                                        VerifiedRemoteSnapshot(
                                            fileId = recordRemoteFileId,
                                            fileName = recordRemoteFileName,
                                            sizeBytes = recordRemoteSizeBytes,
                                            contentHash = recordRemoteContentHash,
                                            logicalDigest = header.digest,
                                            prunable = true,
                                            dominatedByCheckpointDigest = dominatorDigest,
                                        ),
                                    )
                                }
                            }
                        }
                    }
                    db.execute("DELETE FROM vault_checkpoint_staging")
                }
                covered
            }.getOrDefault(false)
        }
    }

    /**
     * Records a freshly exported snapshot directly from `vault_nodes` into `vault_checkpoint_nodes`
     * in SQL (zero heap copy) and prunes covered synced non-leaf batches.
     *
     * Returns `true` ONLY when the local table digest still matches [meta.digest] and the SQLite
     * transaction committed cleanly; callers MUST NOT delete remote history if this returns `false`.
     */
    fun retireCoveredSyncedBatchesFromCurrentNodes(
        account: String,
        meta: VaultCheckpointMeta,
        remoteFileName: String? = null,
        remoteFileId: String? = null,
        remoteSizeBytes: Long = 0L,
        remoteContentHash: String = "",
    ): Boolean = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock false
        runCatching {
            var committed = false
            db.transaction {
                val actualDigest = computeCheckpointDigestFromTableInTx(
                    db = db,
                    tableName = "vault_nodes",
                    logicalClock = meta.logicalClock,
                    actorId = meta.actorId,
                    coveredBatchIds = meta.coveredBatchIds,
                    leafBatchIds = meta.leafBatchIds,
                )
                if (!actualDigest.equals(meta.digest, ignoreCase = true)) {
                    PikoLog.w(LEDGER_TAG, "Skipped local checkpoint retirement: vault_nodes changed after snapshot export")
                    return@transaction
                }
                val prevMeta = loadCheckpointMetaInDb(db)
                val prevDominatedByNew = prevMeta != null && (
                    prevMeta.digest.equals(meta.digest, ignoreCase = true) ||
                        isTableDominatedByTableInTx(db, "vault_checkpoint_nodes", "vault_nodes")
                    )
                db.execute("DELETE FROM vault_checkpoint_nodes")
                db.execute("INSERT INTO vault_checkpoint_nodes SELECT * FROM vault_nodes")
                writeCheckpointMetaInTx(db, meta)
                db.execute("DELETE FROM vault_checkpoint")
                if (prevDominatedByNew) {
                    promoteDominatedCheckpointDigestInTx(db, fromDigest = prevMeta.digest, toDigest = meta.digest)
                }
                if (remoteFileName != null) {
                    recordAppliedSnapshotFileInTx(db, remoteFileName)
                }
                if (!remoteFileId.isNullOrBlank() && !remoteFileName.isNullOrBlank() && remoteSizeBytes > 0L) {
                    recordVerifiedRemoteSnapshotInTx(
                        db,
                        VerifiedRemoteSnapshot(
                            fileId = remoteFileId,
                            fileName = remoteFileName,
                            sizeBytes = remoteSizeBytes,
                            contentHash = remoteContentHash,
                            logicalDigest = meta.digest,
                            prunable = true,
                            dominatedByCheckpointDigest = meta.digest,
                        ),
                    )
                }
                val leafSet = meta.leafBatchIds.toHashSet()
                for (cid in meta.coveredBatchIds) {
                    if (cid !in leafSet) {
                        db.execute("DELETE FROM vault_batches WHERE batch_id = ? AND synced = 1", listOf(cid))
                    }
                }
                committed = true
            }
            if (committed) {
                reloadSyncSummaryOnlyLocked(account, db)
            }
            committed
        }.logFailure(LEDGER_TAG, "Failed to record local vault checkpoint from current nodes").getOrDefault(false)
    }

    suspend fun applyCheckpointSnapshot(
        account: String,
        snapshot: VaultCheckpointSnapshot,
        remoteFileName: String? = null,
    ): Result<Set<String>> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                val expected = computeSnapshotDigest(
                    snapshot.logicalClock,
                    snapshot.actorId,
                    snapshot.coveredBatchIds,
                    snapshot.leafBatchIds,
                    snapshot.nodes,
                )
                require(expected.equals(snapshot.digest, ignoreCase = true)) { "Invalid vault checkpoint digest" }
                val prevRealAnchors = _projection.value.realFoldersWithVault
                val incomingMeta = VaultCheckpointMeta(
                    schema = snapshot.schema,
                    logicalClock = snapshot.logicalClock,
                    actorId = snapshot.actorId,
                    createdAt = snapshot.createdAt,
                    coveredBatchIds = snapshot.coveredBatchIds,
                    leafBatchIds = snapshot.leafBatchIds,
                    digest = snapshot.digest,
                )
                var skippedAsCovered = false
                var promoteReport = PromoteReport(promotedAny = false, promotedCount = 0, usedFullReplay = false, touchedFolders = emptySet())
                db.transaction {
                    db.execute("DELETE FROM vault_checkpoint_staging")
                    for (node in snapshot.nodes) {
                        upsertCheckpointNodeInTx(db, "vault_checkpoint_staging", node)
                    }
                    val currentMeta = loadCheckpointMetaInDb(db)
                    val currentCovered = currentMeta?.coveredBatchIds?.toHashSet().orEmpty()
                    val incomingCovered = snapshot.coveredBatchIds.toHashSet()
                    val incomingSubsetOfCurrent = currentMeta != null && incomingCovered.all { it in currentCovered }
                    if (incomingSubsetOfCurrent) {
                        val dominatedByCurrent = (incomingCovered.size == currentCovered.size &&
                            snapshot.digest.equals(currentMeta.digest, ignoreCase = true)) ||
                            isTableDominatedByTableInTx(db, "vault_checkpoint_staging", "vault_checkpoint_nodes")
                        if (dominatedByCurrent) {
                            skippedAsCovered = true
                            db.execute("DELETE FROM vault_checkpoint_staging")
                            if (remoteFileName != null) {
                                recordAppliedSnapshotFileInTx(db, remoteFileName)
                            }
                            return@transaction
                        }
                    }
                    promoteReport = commitStagedCheckpointInTx(
                        db = db,
                        currentMeta = currentMeta,
                        incomingMeta = incomingMeta,
                        remoteFileName = remoteFileName,
                        forceMerge = incomingSubsetOfCurrent,
                    )
                }
                if (skippedAsCovered) return@runCatching emptySet()
                publishProjectionLocked(account, db, bumpRevision = true)
                val touched = LinkedHashSet<String>()
                touched += prevRealAnchors
                touched += _projection.value.realFoldersWithVault
                touched += promoteReport.touchedFolders
                touched
            }
        }
    }

    /**
     * Streams a raw UTF-8 JSON checkpoint snapshot directly into SQLite staging, verifies its
     * [PikPakHash] digest streamingly without allocating full-file strings or node lists in heap,
     * merges/applies it in SQLite, and refreshes lightweight projections.
     */
    suspend fun applyCheckpointSnapshotBytes(
        account: String,
        rawBytes: ByteArray,
        remoteFileName: String? = null,
    ): Result<VaultSnapshotApplyStats> = withContext(Dispatchers.Default) {
        withPikoLock(lock) {
            val db = store.databaseFor(account)
                ?: return@withPikoLock Result.failure(IllegalStateException("Durable database unavailable for active account"))
            runCatching {
                val prevRealAnchors = _projection.value.realFoldersWithVault
                var parsedHeader: ParsedCheckpointHeader? = null
                var skippedAsCovered = false
                var promoteReport = PromoteReport(promotedAny = false, promotedCount = 0, usedFullReplay = false, touchedFolders = emptySet())

                db.transaction {
                    db.execute("DELETE FROM vault_checkpoint_staging")
                    val header = VaultSnapshotStreaming.parseSnapshotBytes(rawBytes) { node ->
                        upsertCheckpointNodeInTx(db, "vault_checkpoint_staging", node)
                    } ?: error("Malformed vault checkpoint snapshot")
                    parsedHeader = header

                    val expectedDigest = computeCheckpointDigestFromTableInTx(
                        db = db,
                        tableName = "vault_checkpoint_staging",
                        logicalClock = header.logicalClock,
                        actorId = header.actorId,
                        coveredBatchIds = header.coveredBatchIds,
                        leafBatchIds = header.leafBatchIds,
                    )
                    require(expectedDigest.equals(header.digest, ignoreCase = true)) {
                        "Invalid vault checkpoint digest"
                    }

                    val currentMeta = loadCheckpointMetaInDb(db)
                    val currentCovered = currentMeta?.coveredBatchIds?.toHashSet().orEmpty()
                    val incomingCovered = header.coveredBatchIds.toHashSet()
                    val incomingSubsetOfCurrent = currentMeta != null && incomingCovered.all { it in currentCovered }
                    if (incomingSubsetOfCurrent) {
                        val dominatedByCurrent = (incomingCovered.size == currentCovered.size &&
                            header.digest.equals(currentMeta.digest, ignoreCase = true)) ||
                            isTableDominatedByTableInTx(db, "vault_checkpoint_staging", "vault_checkpoint_nodes")
                        if (dominatedByCurrent) {
                            skippedAsCovered = true
                            db.execute("DELETE FROM vault_checkpoint_staging")
                            if (remoteFileName != null) {
                                recordAppliedSnapshotFileInTx(db, remoteFileName)
                            }
                            return@transaction
                        }
                    }

                    val incomingMeta = VaultCheckpointMeta(
                        schema = header.schema,
                        logicalClock = header.logicalClock,
                        actorId = header.actorId,
                        createdAt = header.createdAt,
                        coveredBatchIds = header.coveredBatchIds,
                        leafBatchIds = header.leafBatchIds,
                        digest = header.digest,
                    )
                    promoteReport = commitStagedCheckpointInTx(
                        db = db,
                        currentMeta = currentMeta,
                        incomingMeta = incomingMeta,
                        remoteFileName = remoteFileName,
                        forceMerge = incomingSubsetOfCurrent,
                    )
                }

                if (!skippedAsCovered) {
                    publishProjectionLocked(account, db, bumpRevision = true)
                }
                val nextProj = _projection.value
                val touched = LinkedHashSet<String>()
                if (!skippedAsCovered) {
                    touched += prevRealAnchors
                    touched += nextProj.realFoldersWithVault
                    touched += promoteReport.touchedFolders
                }
                VaultSnapshotApplyStats(
                    applied = !skippedAsCovered,
                    skippedAsCovered = skippedAsCovered,
                    nodeCount = parsedHeader?.nodeCount ?: 0,
                    promotedCount = promoteReport.promotedCount,
                    pendingUnmaterializedCount = nextProj.unmaterializedCount,
                    activeNodeCount = nextProj.activeNodeCount,
                    touchedFolders = touched,
                )
            }
        }
    }

    private fun commitStagedCheckpointInTx(
        db: PikoTreeDatabase,
        currentMeta: VaultCheckpointMeta?,
        incomingMeta: VaultCheckpointMeta,
        remoteFileName: String?,
        verifiedRecord: VerifiedRemoteSnapshot? = null,
        forceMerge: Boolean = false,
    ): PromoteReport {
        val currentCovered = currentMeta?.coveredBatchIds?.toHashSet().orEmpty()
        val incomingCovered = incomingMeta.coveredBatchIds.toHashSet()
        var effectiveVerifiedRecord = verifiedRecord
        var promotePreviousDominatorDigest: String? = null
        val chosenMeta = when {
            forceMerge && currentMeta != null -> {
                effectiveVerifiedRecord = effectiveVerifiedRecord?.copy(dominatedByCheckpointDigest = null)
                mergeStagedCheckpointInTx(db, currentMeta, incomingMeta)
            }
            currentMeta == null -> {
                db.execute("DELETE FROM vault_checkpoint_nodes")
                db.execute("INSERT INTO vault_checkpoint_nodes SELECT * FROM vault_checkpoint_staging")
                effectiveVerifiedRecord = effectiveVerifiedRecord?.copy(dominatedByCheckpointDigest = incomingMeta.digest)
                incomingMeta
            }
            currentMeta.coveredBatchIds.all { it in incomingCovered } -> {
                // Reverse P1-NEW-01 guard: only overwrite local checkpoint directly when incoming
                // strictly causally dominates every local checkpoint node; otherwise deterministically
                // merge without promoting prior pruning proofs!
                val incomingDominatesCurrent = currentMeta.digest.equals(incomingMeta.digest, ignoreCase = true) ||
                    isTableDominatedByTableInTx(db, "vault_checkpoint_nodes", "vault_checkpoint_staging")
                if (incomingDominatesCurrent) {
                    db.execute("DELETE FROM vault_checkpoint_nodes")
                    db.execute("INSERT INTO vault_checkpoint_nodes SELECT * FROM vault_checkpoint_staging")
                    promotePreviousDominatorDigest = currentMeta.digest
                    effectiveVerifiedRecord = effectiveVerifiedRecord?.copy(dominatedByCheckpointDigest = incomingMeta.digest)
                    incomingMeta
                } else {
                    PikoLog.w(
                        LEDGER_TAG,
                        "Incoming superset snapshot ($remoteFileName) does not dominate local checkpoint nodes; merging deterministically and marking non-prunable",
                    )
                    effectiveVerifiedRecord = effectiveVerifiedRecord?.copy(prunable = false, dominatedByCheckpointDigest = null)
                    mergeStagedCheckpointInTx(db, currentMeta, incomingMeta)
                }
            }
            incomingMeta.coveredBatchIds.all { it in currentCovered } -> currentMeta
            else -> {
                effectiveVerifiedRecord = effectiveVerifiedRecord?.copy(dominatedByCheckpointDigest = null)
                mergeStagedCheckpointInTx(db, currentMeta, incomingMeta)
            }
        }
        db.execute("DELETE FROM vault_checkpoint_staging")
        writeCheckpointMetaInTx(db, chosenMeta)
        db.execute("DELETE FROM vault_checkpoint")
        if (promotePreviousDominatorDigest != null) {
            promoteDominatedCheckpointDigestInTx(db, fromDigest = promotePreviousDominatorDigest, toDigest = chosenMeta.digest)
        }
        if (remoteFileName != null) {
            recordAppliedSnapshotFileInTx(db, remoteFileName)
        }
        if (effectiveVerifiedRecord != null) {
            recordVerifiedRemoteSnapshotInTx(db, effectiveVerifiedRecord)
        }

        val leafSet = chosenMeta.leafBatchIds.toHashSet()
        for (cid in chosenMeta.coveredBatchIds) {
            if (cid !in leafSet) {
                db.execute("DELETE FROM vault_batches WHERE batch_id = ? AND synced = 1", listOf(cid))
            }
        }
        return promoteReadyBatchesAndRematerializeInTx(db, forceRematerialize = true)
    }

    private fun mergeStagedCheckpointInTx(
        db: PikoTreeDatabase,
        a: VaultCheckpointMeta,
        b: VaultCheckpointMeta,
    ): VaultCheckpointMeta {
        val mergedCovered = LinkedHashSet<String>().apply {
            addAll(a.coveredBatchIds)
            addAll(b.coveredBatchIds)
        }.sorted()
        val mergedLeaves = LinkedHashSet<String>().apply {
            addAll(a.leafBatchIds)
            addAll(b.leafBatchIds)
        }.sorted()

        // Stream incoming staged nodes and merge conflict-free into vault_checkpoint_nodes
        // using the commutative, associative, idempotent total-order join.
        db.query(
            """
            SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                   created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            FROM vault_checkpoint_staging
            """.trimIndent(),
        ).use { cursor ->
            while (cursor.next()) {
                val incoming = parseCheckpointNodeRow(cursor) ?: continue
                val existing = loadCheckpointNodeInTx(db, "vault_checkpoint_nodes", incoming.nodeId)
                val resolved = if (existing == null) {
                    incoming
                } else {
                    mergeCheckpointNodes(existing, incoming)
                }
                upsertCheckpointNodeInTx(db, "vault_checkpoint_nodes", resolved)
            }
        }

        val newerMeta = if (compareStamp(b.logicalClock, b.actorId, a.logicalClock, a.actorId) >= 0) b else a
        val maxClock = maxOf(a.logicalClock, b.logicalClock)
        val digest = computeCheckpointDigestFromTableInTx(
            db = db,
            tableName = "vault_checkpoint_nodes",
            logicalClock = maxClock,
            actorId = newerMeta.actorId,
            coveredBatchIds = mergedCovered,
            leafBatchIds = mergedLeaves,
        )
        return VaultCheckpointMeta(
            schema = maxOf(a.schema, b.schema),
            logicalClock = maxClock,
            actorId = newerMeta.actorId,
            createdAt = maxOf(a.createdAt, b.createdAt),
            coveredBatchIds = mergedCovered,
            leafBatchIds = mergedLeaves,
            digest = digest,
        )
    }

    fun retireCoveredSyncedBatches(
        account: String,
        snapshot: VaultCheckpointSnapshot,
        remoteFileName: String? = null,
    ) = withPikoLock(lock) {
        val db = store.databaseFor(account) ?: return@withPikoLock
        runCatching {
            val expected = computeSnapshotDigest(
                snapshot.logicalClock,
                snapshot.actorId,
                snapshot.coveredBatchIds,
                snapshot.leafBatchIds,
                snapshot.nodes,
            )
            if (!expected.equals(snapshot.digest, ignoreCase = true)) return@runCatching
            db.transaction {
                db.execute("DELETE FROM vault_checkpoint_nodes")
                for (node in snapshot.nodes) {
                    upsertCheckpointNodeInTx(db, "vault_checkpoint_nodes", node)
                }
                writeCheckpointMetaInTx(
                    db,
                    VaultCheckpointMeta(
                        schema = snapshot.schema,
                        logicalClock = snapshot.logicalClock,
                        actorId = snapshot.actorId,
                        createdAt = snapshot.createdAt,
                        coveredBatchIds = snapshot.coveredBatchIds,
                        leafBatchIds = snapshot.leafBatchIds,
                        digest = snapshot.digest,
                    ),
                )
                db.execute("DELETE FROM vault_checkpoint")
                if (remoteFileName != null) {
                    recordAppliedSnapshotFileInTx(db, remoteFileName)
                }
                val leafSet = snapshot.leafBatchIds.toHashSet()
                for (cid in snapshot.coveredBatchIds) {
                    if (cid !in leafSet) {
                        db.execute("DELETE FROM vault_batches WHERE batch_id = ? AND synced = 1", listOf(cid))
                    }
                }
            }
            reloadSyncSummaryOnlyLocked(account, db)
        }.logFailure(LEDGER_TAG, "Failed to record local vault checkpoint")
    }

    private fun commitLocalOpsLocked(
        account: String,
        db: PikoTreeDatabase,
        ops: List<VaultOp>,
        nowMs: Long,
    ): LocalOpsReport {
        val (actorId, actorSeq) = store.nextActorStamp(account)
            ?: error("Unable to allocate actor sequence for vault ledger")
        var stepReport: StepApplyReport? = null
        db.transaction {
            val checkpointClock = loadCheckpointMetaInDb(db)?.logicalClock ?: 0L
            val maxBatchClock = db.query("SELECT MAX(logical_clock) FROM vault_batches").use { cursor ->
                if (cursor.next()) cursor.long(0) ?: 0L else 0L
            }
            val logicalClock = maxOf(nowMs, maxOf(checkpointClock, maxBatchClock) + 1L)
            val parents = currentLeafBatchIdsInTx(db)
            val digest = computeBatchDigest(actorId, actorSeq, logicalClock, parents, ops)
            val batchId = "$actorId-$actorSeq-${digest.take(12)}"
            val created = VaultOpBatch(
                schema = 1,
                batchId = batchId,
                actorId = actorId,
                actorSeq = actorSeq,
                logicalClock = logicalClock,
                createdAt = nowMs,
                parents = parents,
                ops = ops,
                digest = digest,
            )
            insertBatchRow(
                db = db,
                batch = created,
                synced = false,
                remoteFileId = null,
                syncState = VaultBatchSyncState.PENDING,
                materialized = true,
            )
            val report = applyOpsInTx(db, created.logicalClock, created.actorId, created.ops)
            if (report.requiresFullStatsRebuild) {
                recomputeAllFolderStatsInTx(db)
            } else {
                recomputeFolderStatsForDirtyInTx(db, report.dirtyParentFolders)
            }
            stepReport = report
        }
        val report = requireNotNull(stepReport)
        publishProjectionLocked(account, db, bumpRevision = true)
        _localBatchSignal.tryEmit(account)
        return LocalOpsReport(
            touchedFolders = report.touchedFolders,
            skippedMoveIds = report.skippedMoveIds,
        )
    }

    private data class StepApplyReport(
        val touchedFolders: Set<String>,
        val skippedMoveIds: Set<String>,
        val dirtyParentFolders: Set<String>,
        val requiresFullStatsRebuild: Boolean,
    )

    private fun applyOpsInTx(
        db: PikoTreeDatabase,
        clock: Long,
        actor: String,
        ops: List<VaultOp>,
    ): StepApplyReport {
        val touched = LinkedHashSet<String>()
        val skippedMoves = LinkedHashSet<String>()
        val dirtyParents = LinkedHashSet<String>()
        var needsFullStatsRebuild = false

        for (op in ops) {
            when (op) {
                is VaultOp.UpsertFolder -> {
                    val existing = loadNodeInTx(db, op.nodeId)
                    if (existing != null && compareStamp(clock, actor, existing.updatedClock, existing.updatedActor) < 0) {
                        continue
                    }
                    if (existing != null && existing.deletedClock != null &&
                        compareStamp(clock, actor, existing.deletedClock, existing.deletedActor.orEmpty()) < 0
                    ) {
                        continue
                    }
                    if (existing != null) {
                        dirtyParents += existing.parentFolderId
                        touched += existing.parentFolderId
                    }
                    val record = NodeRecord(
                        nodeId = op.nodeId,
                        isFolder = true,
                        parentFolderId = op.parentFolderId,
                        name = op.name,
                        size = 0L,
                        gcid = "",
                        source = null,
                        meta = null,
                        restoredFileId = null,
                        createdAt = existing?.createdAt ?: op.createdAt,
                        updatedAt = op.createdAt,
                        updatedClock = clock,
                        updatedActor = actor,
                        deletedAt = null,
                        deletedClock = null,
                        deletedActor = null,
                    )
                    upsertNodeRowInTx(db, record)
                    dirtyParents += op.parentFolderId
                    dirtyParents += record.virtualFolderId
                    touched += op.parentFolderId
                }
                is VaultOp.UpsertFile -> {
                    val existing = loadNodeInTx(db, op.nodeId)
                    if (existing != null && compareStamp(clock, actor, existing.updatedClock, existing.updatedActor) < 0) {
                        continue
                    }
                    if (existing != null && existing.deletedClock != null &&
                        compareStamp(clock, actor, existing.deletedClock, existing.deletedActor.orEmpty()) < 0
                    ) {
                        continue
                    }
                    if (existing != null) {
                        dirtyParents += existing.parentFolderId
                        touched += existing.parentFolderId
                    }
                    val record = NodeRecord(
                        nodeId = op.nodeId,
                        isFolder = false,
                        parentFolderId = op.parentFolderId,
                        name = op.name,
                        size = op.size,
                        gcid = op.gcid,
                        source = op.source,
                        meta = op.meta,
                        restoredFileId = existing?.restoredFileId,
                        createdAt = existing?.createdAt ?: op.createdAt,
                        updatedAt = op.createdAt,
                        updatedClock = clock,
                        updatedActor = actor,
                        deletedAt = null,
                        deletedClock = null,
                        deletedActor = null,
                    )
                    upsertNodeRowInTx(db, record)
                    dirtyParents += op.parentFolderId
                    touched += op.parentFolderId
                }
                is VaultOp.RenameNode -> {
                    val existing = loadNodeInTx(db, op.nodeId) ?: continue
                    if (!existing.isActive) continue
                    if (compareStamp(clock, actor, existing.updatedClock, existing.updatedActor) < 0) continue
                    val record = existing.copy(
                        name = op.newName,
                        updatedAt = op.updatedAt,
                        updatedClock = clock,
                        updatedActor = actor,
                    )
                    upsertNodeRowInTx(db, record)
                    dirtyParents += existing.parentFolderId
                    touched += existing.parentFolderId
                }
                is VaultOp.MoveNode -> {
                    val existing = loadNodeInTx(db, op.nodeId)
                    if (existing == null || !existing.isActive) {
                        skippedMoves += op.nodeId
                        continue
                    }
                    if (compareStamp(clock, actor, existing.updatedClock, existing.updatedActor) < 0) {
                        continue
                    }
                    if (VirtualVaultLocation.isVirtualFolder(op.newParentFolderId)) {
                        val destId = VirtualVaultLocation.nodeIdOf(op.newParentFolderId)
                        val destNode = destId?.let { loadNodeInTx(db, it) }
                        if (destNode == null || !destNode.isFolder || !destNode.isActive) {
                            skippedMoves += op.nodeId
                            continue
                        }
                    }
                    if (existing.isFolder && createsCycleInTx(db, op.nodeId, op.newParentFolderId)) {
                        skippedMoves += op.nodeId
                        continue
                    }
                    val record = existing.copy(
                        parentFolderId = op.newParentFolderId,
                        updatedAt = op.updatedAt,
                        updatedClock = clock,
                        updatedActor = actor,
                    )
                    upsertNodeRowInTx(db, record)
                    dirtyParents += existing.parentFolderId
                    dirtyParents += op.newParentFolderId
                    touched += existing.parentFolderId
                    touched += op.newParentFolderId
                    if (existing.isFolder) needsFullStatsRebuild = true
                }
                is VaultOp.DeleteNode -> {
                    val targets = collectSubtreeIdsInTx(db, op.nodeId)
                    for (targetId in targets) {
                        val existing = loadNodeInTx(db, targetId) ?: continue
                        if (existing.deletedClock != null &&
                            compareStamp(clock, actor, existing.deletedClock, existing.deletedActor.orEmpty()) < 0
                        ) {
                            continue
                        }
                        if (existing.isActive &&
                            compareStamp(clock, actor, existing.updatedClock, existing.updatedActor) < 0
                        ) {
                            continue
                        }
                        if (existing.isFolder) needsFullStatsRebuild = true
                        val tombstoned = existing.copy(
                            deletedAt = op.deletedAt,
                            deletedClock = clock,
                            deletedActor = actor,
                        )
                        upsertNodeRowInTx(db, tombstoned)
                        dirtyParents += existing.parentFolderId
                        touched += existing.parentFolderId
                    }
                }
                is VaultOp.RestoreSnapshot -> {
                    needsFullStatsRebuild = true
                    for (snap in op.nodes) {
                        val existing = loadNodeInTx(db, snap.nodeId)
                        if (existing != null && !existing.isActive && existing.deletedClock != null &&
                            compareStamp(clock, actor, existing.deletedClock, existing.deletedActor.orEmpty()) < 0
                        ) {
                            continue
                        }
                        val record = if (existing == null) {
                            NodeRecord(
                                nodeId = snap.nodeId,
                                isFolder = snap.isFolder,
                                parentFolderId = snap.parentFolderId,
                                name = snap.name,
                                size = snap.size,
                                gcid = snap.gcid,
                                source = snap.source,
                                meta = snap.meta,
                                restoredFileId = snap.restoredFileId,
                                createdAt = snap.createdAt,
                                updatedAt = op.restoredAt,
                                updatedClock = clock,
                                updatedActor = actor,
                                deletedAt = null,
                                deletedClock = null,
                                deletedActor = null,
                            )
                        } else if (!existing.isActive) {
                            existing.copy(
                                parentFolderId = snap.parentFolderId,
                                name = snap.name,
                                restoredFileId = snap.restoredFileId,
                                updatedAt = op.restoredAt,
                                updatedClock = clock,
                                updatedActor = actor,
                                deletedAt = null,
                                deletedClock = null,
                                deletedActor = null,
                            )
                        } else {
                            existing
                        }
                        upsertNodeRowInTx(db, record)
                        dirtyParents += record.parentFolderId
                        touched += record.parentFolderId
                    }
                }
                is VaultOp.MarkRestored -> {
                    val existing = loadNodeInTx(db, op.nodeId) ?: continue
                    if (!existing.isActive) continue
                    if (compareStamp(clock, actor, existing.updatedClock, existing.updatedActor) < 0) continue
                    val record = existing.copy(
                        restoredFileId = op.restoredFileId,
                        updatedAt = op.updatedAt,
                        updatedClock = clock,
                        updatedActor = actor,
                    )
                    upsertNodeRowInTx(db, record)
                    dirtyParents += existing.parentFolderId
                    touched += existing.parentFolderId
                }
            }
        }
        return StepApplyReport(touched, skippedMoves, dirtyParents, needsFullStatsRebuild)
    }

    /**
     * Promotes causally ready batches using metadata only (never loading all `ops_json` into heap).
     *
     * - **Fast incremental path**: when `!forceRematerialize` and every newly promoted batch sorts
     *   strictly after every previously materialized uncovered batch in canonical order, streams only
     *   the newly promoted batches one-by-one into `vault_nodes` and incrementally updates affected
     *   `vault_folder_stats`.
     * - **Streaming full replay path**: when an out-of-order concurrent branch arrives earlier in
     *   canonical order or `forceRematerialize == true`, resets `vault_nodes` from
     *   `vault_checkpoint_nodes` in SQL and streams all ready uncovered batches one-by-one directly
     *   against SQLite, keeping peak heap bounded to a single batch.
     */
    private fun promoteReadyBatchesAndRematerializeInTx(
        db: PikoTreeDatabase,
        forceRematerialize: Boolean = false,
    ): PromoteReport {
        val checkpointMeta = loadCheckpointMetaInDb(db)
        val coveredByCheckpoint = checkpointMeta?.coveredBatchIds?.toHashSet().orEmpty()
        val checkpointLeaves = checkpointMeta?.leafBatchIds?.toHashSet().orEmpty()
        val allMeta = readBatchMetaWhere(db, "", emptyList())

        // Self-heal pre-existing unmaterialized rows that are already covered by the checkpoint
        // (e.g. duplicate `(1)` batches inserted by older builds); otherwise `coveredByCheckpoint`
        // in `materializedIds` skips them forever and permanently deadlocks compaction.
        val healedCoveredRows = allMeta.filter { !it.materialized && it.batchId in coveredByCheckpoint }
        for (meta in healedCoveredRows) {
            if (meta.batchId !in checkpointLeaves) {
                db.execute("DELETE FROM vault_batches WHERE batch_id = ? AND synced = 1", listOf(meta.batchId))
            }
            db.execute("UPDATE vault_batches SET materialized = 1 WHERE batch_id = ?", listOf(meta.batchId))
        }

        val materializedIds = HashSet<String>(coveredByCheckpoint.size + allMeta.size).apply {
            addAll(coveredByCheckpoint)
            allMeta.forEach { if (it.materialized) add(it.batchId) }
        }

        val newlyPromoted = ArrayList<BatchMeta>()
        var progress = true
        while (progress) {
            progress = false
            for (meta in allMeta) {
                if (meta.batchId in materializedIds) continue
                if (meta.parents.all { it in materializedIds }) {
                    materializedIds += meta.batchId
                    newlyPromoted += meta
                    progress = true
                }
            }
        }
        if (newlyPromoted.isEmpty() && !forceRematerialize) {
            return PromoteReport(
                promotedAny = healedCoveredRows.isNotEmpty(),
                promotedCount = healedCoveredRows.size,
                usedFullReplay = false,
                touchedFolders = emptySet(),
            )
        }
        for (meta in newlyPromoted) {
            db.execute("UPDATE vault_batches SET materialized = 1 WHERE batch_id = ?", listOf(meta.batchId))
        }

        val prevMaterializedUncovered = allMeta.filter { it.materialized && it.batchId !in coveredByCheckpoint }
        val newUncovered = newlyPromoted.filter { it.batchId !in coveredByCheckpoint }
        val maxPrevOrder = prevMaterializedUncovered.maxWithOrNull(BATCH_META_ORDER)
        val minNewOrder = newUncovered.minWithOrNull(BATCH_META_ORDER)
        val canApplyIncrementally = !forceRematerialize && (
            maxPrevOrder == null ||
                minNewOrder == null ||
                BATCH_META_ORDER.compare(minNewOrder, maxPrevOrder) > 0
            )

        if (canApplyIncrementally) {
            val orderedNew = sortBatchMetaTopologically(newUncovered)
            val touched = LinkedHashSet<String>()
            val dirtyParents = LinkedHashSet<String>()
            var needsFullStats = false
            for (meta in orderedNew) {
                val ops = loadBatchOpsOrThrowInTx(db, meta.batchId)
                if (ops.isEmpty()) continue
                val report = applyOpsInTx(db, meta.logicalClock, meta.actorId, ops)
                touched += report.touchedFolders
                dirtyParents += report.dirtyParentFolders
                if (report.requiresFullStatsRebuild) needsFullStats = true
            }
            if (needsFullStats) {
                recomputeAllFolderStatsInTx(db)
            } else if (dirtyParents.isNotEmpty()) {
                recomputeFolderStatsForDirtyInTx(db, dirtyParents)
            }
            return PromoteReport(
                promotedAny = true,
                promotedCount = newlyPromoted.size,
                usedFullReplay = false,
                touchedFolders = touched,
            )
        }

        // Full deterministic streaming replay in SQLite (no in-memory nodesById / childrenIndex!).
        db.execute("DELETE FROM vault_nodes")
        db.execute("INSERT INTO vault_nodes SELECT * FROM vault_checkpoint_nodes")

        val readyUncovered = allMeta.filter { it.batchId in materializedIds && it.batchId !in coveredByCheckpoint }
        val canonicalReady = sortBatchMetaTopologically(readyUncovered)
        val touched = LinkedHashSet<String>()
        for (meta in canonicalReady) {
            val ops = loadBatchOpsOrThrowInTx(db, meta.batchId)
            if (ops.isEmpty()) continue
            val report = applyOpsInTx(db, meta.logicalClock, meta.actorId, ops)
            touched += report.touchedFolders
        }
        recomputeAllFolderStatsInTx(db)
        return PromoteReport(
            promotedAny = true,
            promotedCount = newlyPromoted.size,
            usedFullReplay = true,
            touchedFolders = touched,
        )
    }

    private fun recomputeFolderStatsForDirtyInTx(db: PikoTreeDatabase, dirtyParents: Set<String>) {
        if (dirtyParents.isEmpty()) return
        val depthByFolder = HashMap<String, Int>()
        val unreachableVirtual = HashSet<String>()

        for (dirty in dirtyParents) {
            if (!VirtualVaultLocation.isVirtualFolder(dirty)) {
                depthByFolder[dirty] = 0
                continue
            }
            val chain = ArrayList<String>()
            var cur = dirty
            val seen = HashSet<String>()
            var reachable = true
            while (VirtualVaultLocation.isVirtualFolder(cur)) {
                if (!seen.add(cur)) {
                    reachable = false
                    break
                }
                val nodeId = VirtualVaultLocation.nodeIdOf(cur)
                val info = nodeId?.let { loadParentAndKindInDb(db, it) }
                if (info == null || !info.isFolder || !info.isActive) {
                    reachable = false
                    break
                }
                chain += cur
                cur = info.parentFolderId
            }
            if (!reachable) {
                unreachableVirtual += dirty
                chain.forEach { unreachableVirtual += it }
            } else {
                // cur is the real anchor (depth 0); chain.last() has depth 1, ..., chain.first() has depth chain.size
                depthByFolder[cur] = 0
                for (i in chain.indices) {
                    val depth = chain.size - i
                    val existing = depthByFolder[chain[i]]
                    if (existing == null || depth > existing) {
                        depthByFolder[chain[i]] = depth
                    }
                }
            }
        }

        for (dead in unreachableVirtual) {
            db.execute("DELETE FROM vault_folder_stats WHERE folder_id = ?", listOf(dead))
        }

        // Process deepest virtual folders first so parent folders read freshly updated child stats.
        val ordered = depthByFolder.entries.sortedByDescending { it.value }.map { it.key }
        for (folderId in ordered) {
            var hasAnyChild = false
            var count = 0
            var bytes = 0L
            var directVideo: String? = null
            var directImage: String? = null
            var subVideo: String? = null
            var subImage: String? = null

            db.query(
                """
                SELECT n.kind, n.name, n.size, n.gcid, n.meta_json, n.restored_file_id,
                       s.file_count, s.total_bytes, s.cover_token
                FROM vault_nodes n
                LEFT JOIN vault_folder_stats s ON n.kind = 'FOLDER' AND s.folder_id = ('vdir:' || n.node_id)
                WHERE n.parent_ref = ? AND n.deleted_at IS NULL
                ORDER BY n.created_at ASC, n.node_id ASC
                """.trimIndent(),
                listOf(toParentRef(folderId)),
            ).use { cursor ->
                while (cursor.next()) {
                    hasAnyChild = true
                    val isFolder = cursor.string(0) == "FOLDER"
                    if (!isFolder) {
                        val restoredFileId = cursor.string(5)
                        if (restoredFileId == null) {
                            count += 1
                            bytes += cursor.long(2) ?: 0L
                            if (directVideo == null || directImage == null) {
                                val gcid = cursor.string(3).orEmpty()
                                if (gcid.isNotBlank()) {
                                    val name = cursor.string(1).orEmpty()
                                    val mime = parseMimeTypeOnly(cursor.string(4))
                                    val tok = fileCoverTokenFast(name, gcid, mime)
                                    if (tok != null) {
                                        if (tok.startsWith("img:")) {
                                            if (directImage == null) directImage = tok
                                        } else if (directVideo == null) {
                                            directVideo = tok
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        count += (cursor.long(6) ?: 0L).toInt()
                        bytes += cursor.long(7) ?: 0L
                        val subCover = cursor.string(8)?.takeIf { it.isNotEmpty() }
                        if (subCover != null) {
                            if (subCover.startsWith("img:")) {
                                if (subImage == null) subImage = subCover
                            } else if (subVideo == null) {
                                subVideo = subCover
                            }
                        }
                    }
                }
            }

            if (hasAnyChild) {
                val chosenCover = directVideo ?: subVideo ?: directImage ?: subImage
                db.execute(
                    "INSERT OR REPLACE INTO vault_folder_stats(folder_id, file_count, total_bytes, cover_token) VALUES (?, ?, ?, ?)",
                    listOf(folderId, count.toLong(), bytes, chosenCover),
                )
            } else {
                db.execute("DELETE FROM vault_folder_stats WHERE folder_id = ?", listOf(folderId))
            }
        }
    }

    /**
     * Recomputes `vault_folder_stats` across the entire tree without loading any file [NodeRecord]s
     * into Java heap: only folder skeleton edges and per-folder numeric accumulators reside in RAM
     * temporarily during the single streaming scan of `vault_nodes`.
     */
    private fun recomputeAllFolderStatsInTx(db: PikoTreeDatabase) {
        val folderParents = LinkedHashMap<String, String>() // folderNodeId -> parentFolderId (in created_at ASC order)
        db.query(
            """
            SELECT node_id, parent_ref
            FROM vault_nodes
            WHERE kind = 'FOLDER' AND deleted_at IS NULL
            ORDER BY created_at ASC, node_id ASC
            """.trimIndent(),
        ).use { cursor ->
            while (cursor.next()) {
                val nodeId = cursor.string(0) ?: continue
                val parentRef = cursor.string(1) ?: continue
                folderParents[nodeId] = fromParentRef(parentRef)
            }
        }

        // Determine reachable virtual folders and their depth from a real anchor.
        val depthByVirtualFolder = HashMap<String, Int>() // vdir:<id> -> depth (>= 1)
        val childFoldersByParent = LinkedHashMap<String, MutableList<String>>()
        for ((nodeId, parentFolderId) in folderParents) {
            var cur = parentFolderId
            var depth = 1
            var ok = true
            val seen = HashSet<String>().apply { add(VirtualVaultLocation.of(nodeId)) }
            while (VirtualVaultLocation.isVirtualFolder(cur)) {
                if (!seen.add(cur)) {
                    ok = false
                    break
                }
                val pNodeId = VirtualVaultLocation.nodeIdOf(cur)
                val pParent = pNodeId?.let { folderParents[it] }
                if (pParent == null) {
                    ok = false
                    break
                }
                depth++
                cur = pParent
            }
            if (ok) {
                val vId = VirtualVaultLocation.of(nodeId)
                depthByVirtualFolder[vId] = depth
                childFoldersByParent.getOrPut(parentFolderId) { ArrayList() } += vId
            }
        }

        val statsByFolder = HashMap<String, FolderStatAcc>(childFoldersByParent.size + 16)
        for (parentId in childFoldersByParent.keys) {
            statsByFolder.getOrPut(parentId) { FolderStatAcc() }
        }

        // Single streaming scan over active un-restored files (zero NodeRecord allocations!).
        db.query(
            """
            SELECT parent_ref, name, size, gcid, meta_json
            FROM vault_nodes
            WHERE kind = 'FILE' AND deleted_at IS NULL AND restored_file_id IS NULL
            ORDER BY created_at ASC, node_id ASC
            """.trimIndent(),
        ).use { cursor ->
            while (cursor.next()) {
                val parentRef = cursor.string(0) ?: continue
                val parentFolderId = fromParentRef(parentRef)
                if (VirtualVaultLocation.isVirtualFolder(parentFolderId) && parentFolderId !in depthByVirtualFolder) {
                    continue
                }
                val acc = statsByFolder.getOrPut(parentFolderId) { FolderStatAcc() }
                acc.count += 1
                acc.bytes += cursor.long(2) ?: 0L
                if (acc.firstVideo == null || acc.firstImage == null) {
                    val gcid = cursor.string(3).orEmpty()
                    if (gcid.isNotBlank()) {
                        val name = cursor.string(1).orEmpty()
                        val mime = parseMimeTypeOnly(cursor.string(4))
                        val tok = fileCoverTokenFast(name, gcid, mime)
                        if (tok != null) {
                            if (tok.startsWith("img:")) {
                                if (acc.firstImage == null) acc.firstImage = tok
                            } else if (acc.firstVideo == null) {
                                acc.firstVideo = tok
                            }
                        }
                    }
                }
            }
        }

        // Bottom-up propagation from deepest virtual folders to their parents (preserving child order).
        val allParentsOrdered = childFoldersByParent.keys.sortedByDescending { depthByVirtualFolder[it] ?: 0 }
        for (parentId in allParentsOrdered) {
            val acc = statsByFolder.getOrPut(parentId) { FolderStatAcc() }
            val subFolders = childFoldersByParent[parentId].orEmpty()
            for (subId in subFolders) {
                val sub = statsByFolder[subId] ?: continue
                acc.count += sub.count
                acc.bytes += sub.bytes
                val subCover = sub.firstVideo ?: sub.firstImage
                if (subCover != null) {
                    if (subCover.startsWith("img:")) {
                        if (acc.firstImage == null) acc.firstImage = subCover
                    } else if (acc.firstVideo == null) {
                        acc.firstVideo = subCover
                    }
                }
            }
        }

        db.execute("DELETE FROM vault_folder_stats")
        for ((folderId, acc) in statsByFolder) {
            val chosenCover = acc.firstVideo ?: acc.firstImage
            db.execute(
                "INSERT INTO vault_folder_stats(folder_id, file_count, total_bytes, cover_token) VALUES (?, ?, ?, ?)",
                listOf(folderId, acc.count.toLong(), acc.bytes, chosenCover),
            )
        }
    }

    private fun publishProjectionLocked(account: String, db: PikoTreeDatabase, bumpRevision: Boolean) {
        val realAnchors = LinkedHashSet<String>()
        db.query(
            """
            SELECT DISTINCT parent_ref
            FROM vault_nodes
            WHERE deleted_at IS NULL
              AND parent_ref LIKE 'real:%'
              AND (kind = 'FOLDER' OR restored_file_id IS NULL)
            """.trimIndent(),
        ).use { cursor ->
            while (cursor.next()) {
                cursor.string(0)?.let { realAnchors += fromParentRef(it) }
            }
        }
        val activeNodeCount = queryCount(db, "SELECT COUNT(*) FROM vault_nodes WHERE deleted_at IS NULL")
        val activeFolderCount = queryCount(db, "SELECT COUNT(*) FROM vault_nodes WHERE deleted_at IS NULL AND kind = 'FOLDER'")
        val (unsyncedCount, unmaterializedCount, syncState) = querySyncSummary(db)
        val prev = _projection.value
        val nextRev = if (bumpRevision || prev.account != account) prev.revision + 1L else prev.revision
        _projection.value = Projection(
            account = account,
            revision = nextRev,
            realFoldersWithVault = realAnchors,
            activeNodeCount = activeNodeCount,
            activeFolderCount = activeFolderCount,
            unsyncedCount = unsyncedCount,
            unmaterializedCount = unmaterializedCount,
            syncState = syncState,
        )
    }

    private fun reloadSyncSummaryOnlyLocked(account: String, db: PikoTreeDatabase) {
        val (unsyncedCount, unmaterializedCount, syncState) = querySyncSummary(db)
        _projection.value = _projection.value.copy(
            account = account,
            unsyncedCount = unsyncedCount,
            unmaterializedCount = unmaterializedCount,
            syncState = syncState,
        )
    }

    private fun upsertNodeRowInTx(db: PikoTreeDatabase, node: NodeRecord) {
        val metaJson = node.meta?.let { json.encodeToString(VaultMediaMeta.serializer(), it) }
        db.execute(
            """
            INSERT OR REPLACE INTO vault_nodes(
                node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent(),
            listOf(
                node.nodeId,
                if (node.isFolder) "FOLDER" else "FILE",
                toParentRef(node.parentFolderId),
                node.name,
                node.size,
                node.gcid,
                node.source,
                metaJson,
                node.restoredFileId,
                node.createdAt,
                node.updatedAt,
                node.updatedClock,
                node.updatedActor,
                node.deletedAt,
                node.deletedClock,
                node.deletedActor,
            ),
        )
    }

    private fun upsertCheckpointNodeInTx(db: PikoTreeDatabase, tableName: String, node: VaultCheckpointNode) {
        val metaJson = node.meta?.let { json.encodeToString(VaultMediaMeta.serializer(), it) }
        db.execute(
            """
            INSERT OR REPLACE INTO $tableName(
                node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent(),
            listOf(
                node.nodeId,
                if (node.isFolder) "FOLDER" else "FILE",
                toParentRef(node.parentFolderId),
                node.name,
                node.size,
                node.gcid,
                node.source,
                metaJson,
                node.restoredFileId,
                node.createdAt,
                node.updatedAt,
                node.updatedClock,
                node.updatedActor,
                node.deletedAt,
                node.deletedClock,
                node.deletedActor,
            ),
        )
    }

    private fun writeCheckpointMetaInTx(db: PikoTreeDatabase, meta: VaultCheckpointMeta) {
        db.execute(
            """
            INSERT OR REPLACE INTO vault_checkpoint_meta(
                id, schema_version, logical_clock, actor_id, created_at,
                covered_batch_ids_json, leaf_batch_ids_json, digest
            ) VALUES (1, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent(),
            listOf(
                meta.schema.toLong(),
                meta.logicalClock,
                meta.actorId,
                meta.createdAt,
                json.encodeToString(stringListSerializer, meta.coveredBatchIds),
                json.encodeToString(stringListSerializer, meta.leafBatchIds),
                meta.digest,
            ),
        )
    }

    private fun loadCheckpointMetaInDb(db: PikoTreeDatabase): VaultCheckpointMeta? {
        db.query(
            """
            SELECT schema_version, logical_clock, actor_id, created_at,
                   covered_batch_ids_json, leaf_batch_ids_json, digest
            FROM vault_checkpoint_meta
            WHERE id = 1
            """.trimIndent(),
        ).use { cursor ->
            if (!cursor.next()) return null
            val schema = (cursor.long(0) ?: 1L).toInt()
            val logicalClock = cursor.long(1) ?: 0L
            val actorId = cursor.string(2).orEmpty()
            val createdAt = cursor.long(3) ?: 0L
            val covered = runCatching {
                json.decodeFromString(stringListSerializer, cursor.string(4).orEmpty())
            }.getOrDefault(emptyList())
            val leaves = runCatching {
                json.decodeFromString(stringListSerializer, cursor.string(5).orEmpty())
            }.getOrDefault(emptyList())
            val digest = cursor.string(6).orEmpty()
            if (digest.isBlank()) return null
            return VaultCheckpointMeta(
                schema = schema,
                logicalClock = logicalClock,
                actorId = actorId,
                createdAt = createdAt,
                coveredBatchIds = covered,
                leafBatchIds = leaves,
                digest = digest,
            )
        }
    }

    private fun loadVerifiedSnapshotBucketInDb(db: PikoTreeDatabase, key: String): List<VerifiedRemoteSnapshot> {
        val raw = db.scalarString("SELECT value FROM vault_ledger_meta WHERE key = ?", listOf(key))
            ?.takeIf { it.isNotBlank() } ?: return emptyList()
        return runCatching {
            json.decodeFromString(verifiedSnapshotListSerializer, raw)
        }.getOrDefault(emptyList())
    }

    private fun loadVerifiedRemoteSnapshotsInDb(db: PikoTreeDatabase): List<VerifiedRemoteSnapshot> {
        // P2-02: merge separate non-prunable store with capped prunable cache (backward compatible
        // with legacy DBs that stored non-prunable entries inside verified_remote_snapshots_v1).
        val nonPrunable = loadVerifiedSnapshotBucketInDb(db, META_KEY_NON_PRUNABLE_SNAPSHOTS)
        val regular = loadVerifiedSnapshotBucketInDb(db, META_KEY_VERIFIED_REMOTE_SNAPSHOTS)
        if (nonPrunable.isEmpty()) return regular
        if (regular.isEmpty()) return nonPrunable
        val nonPrunableIds = nonPrunable.mapTo(HashSet()) { it.fileId }
        return nonPrunable + regular.filterNot { it.fileId in nonPrunableIds }
    }

    private fun recordVerifiedRemoteSnapshotInTx(db: PikoTreeDatabase, record: VerifiedRemoteSnapshot) {
        val existingNonPrunableBucket = loadVerifiedSnapshotBucketInDb(db, META_KEY_NON_PRUNABLE_SNAPSHOTS).toMutableList()
        val existingRegularBucket = loadVerifiedSnapshotBucketInDb(db, META_KEY_VERIFIED_REMOTE_SNAPSHOTS).toMutableList()
        // Migrate any legacy non-prunable entries out of the regular bucket into the dedicated store.
        val legacyNonPrunable = existingRegularBucket.filter { !it.prunable }
        if (legacyNonPrunable.isNotEmpty()) {
            existingRegularBucket.removeAll { !it.prunable }
            for (legacy in legacyNonPrunable) {
                if (existingNonPrunableBucket.none { it.fileId == legacy.fileId }) {
                    existingNonPrunableBucket.add(legacy)
                }
            }
        }
        // P1-NEW-02 monotonic guard: never allow routine re-verification to silently promote a
        // physical snapshot that was previously marked non-prunable (`prunable == false`) back to
        // `prunable == true` or attach a pruning proof to it.
        val alreadyNonPrunable = existingNonPrunableBucket.any { v ->
            v.fileId == record.fileId &&
                v.fileName == record.fileName &&
                v.sizeBytes == record.sizeBytes &&
                (record.contentHash.isBlank() || v.contentHash.isBlank() || v.contentHash.equals(record.contentHash, ignoreCase = true))
        }
        val effectiveRecord = if (alreadyNonPrunable || !record.prunable) {
            record.copy(prunable = false, dominatedByCheckpointDigest = null)
        } else {
            record
        }

        if (!effectiveRecord.prunable) {
            existingRegularBucket.removeAll { it.fileId == effectiveRecord.fileId }
            existingNonPrunableBucket.removeAll { it.fileId == effectiveRecord.fileId }
            existingNonPrunableBucket.add(effectiveRecord)
        } else {
            existingNonPrunableBucket.removeAll { it.fileId == effectiveRecord.fileId }
            existingRegularBucket.removeAll { it.fileId == effectiveRecord.fileId }
            existingRegularBucket.add(effectiveRecord)
        }
        val trimmedRegular = if (existingRegularBucket.size > MAX_TRACKED_VERIFIED_SNAPSHOTS) {
            existingRegularBucket.takeLast(MAX_TRACKED_VERIFIED_SNAPSHOTS)
        } else {
            existingRegularBucket
        }
        db.execute(
            "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
            listOf(META_KEY_VERIFIED_REMOTE_SNAPSHOTS, json.encodeToString(verifiedSnapshotListSerializer, trimmedRegular)),
        )
        if (existingNonPrunableBucket.isNotEmpty()) {
            db.execute(
                "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                listOf(META_KEY_NON_PRUNABLE_SNAPSHOTS, json.encodeToString(verifiedSnapshotListSerializer, existingNonPrunableBucket)),
            )
        } else {
            db.execute("DELETE FROM vault_ledger_meta WHERE key = ?", listOf(META_KEY_NON_PRUNABLE_SNAPSHOTS))
        }
    }

    /**
     * Transitive dominance promotion: ONLY called after proving `fromDigest ≼_causal toDigest`.
     * Updates existing `prunable == true` records whose `dominatedByCheckpointDigest == fromDigest`
     * to `toDigest`, while leaving all `prunable == false`, `null`, or mismatched-digest records
     * untouched.
     */
    private fun promoteDominatedCheckpointDigestInTx(
        db: PikoTreeDatabase,
        fromDigest: String,
        toDigest: String,
    ) {
        if (fromDigest.isBlank() || toDigest.isBlank() || fromDigest.equals(toDigest, ignoreCase = true)) return
        val regular = loadVerifiedSnapshotBucketInDb(db, META_KEY_VERIFIED_REMOTE_SNAPSHOTS)
        if (regular.isEmpty()) return
        var changed = false
        val updated = regular.map { v ->
            if (v.prunable && v.dominatedByCheckpointDigest != null && v.dominatedByCheckpointDigest.equals(fromDigest, ignoreCase = true)) {
                changed = true
                v.copy(dominatedByCheckpointDigest = toDigest)
            } else {
                v
            }
        }
        if (changed) {
            db.execute(
                "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
                listOf(META_KEY_VERIFIED_REMOTE_SNAPSHOTS, json.encodeToString(verifiedSnapshotListSerializer, updated)),
            )
        }
    }

    private fun matchesVerifiedSnapshot(
        verifiedList: List<VerifiedRemoteSnapshot>,
        fileId: String,
        fileName: String,
        sizeBytes: Long,
        contentHash: String,
        expectedLogicalDigest: String?,
        requirePrunable: Boolean = false,
        requiredDominatedByDigest: String? = null,
    ): Boolean = verifiedList.any { v ->
        (!requirePrunable || v.prunable) &&
            (requiredDominatedByDigest == null ||
                (!v.dominatedByCheckpointDigest.isNullOrBlank() &&
                    v.dominatedByCheckpointDigest.equals(requiredDominatedByDigest, ignoreCase = true))) &&
            v.fileId == fileId &&
            v.fileName == fileName &&
            v.sizeBytes > 0L &&
            sizeBytes > 0L &&
            v.sizeBytes == sizeBytes &&
            (contentHash.isBlank() || v.contentHash.isBlank() || v.contentHash.equals(contentHash, ignoreCase = true)) &&
            (expectedLogicalDigest == null || v.logicalDigest.equals(expectedLogicalDigest, ignoreCase = true))
    }

    private fun loadAppliedSnapshotFilesInDb(db: PikoTreeDatabase): Set<String> {
        val raw = db.scalarString("SELECT value FROM vault_ledger_meta WHERE key = ?", listOf(META_KEY_APPLIED_SNAPSHOTS))
            ?.takeIf { it.isNotBlank() } ?: return emptySet()
        return runCatching {
            json.decodeFromString(stringListSerializer, raw).toSet()
        }.getOrDefault(emptySet())
    }

    private fun recordAppliedSnapshotFileInTx(db: PikoTreeDatabase, remoteFileName: String) {
        val current = LinkedHashSet<String>()
        val raw = db.scalarString("SELECT value FROM vault_ledger_meta WHERE key = ?", listOf(META_KEY_APPLIED_SNAPSHOTS))
        if (!raw.isNullOrBlank()) {
            runCatching { json.decodeFromString(stringListSerializer, raw) }.getOrNull()?.let(current::addAll)
        }
        current.remove(remoteFileName)
        current.add(remoteFileName)
        val trimmed = if (current.size > MAX_TRACKED_APPLIED_SNAPSHOTS) {
            current.toList().takeLast(MAX_TRACKED_APPLIED_SNAPSHOTS)
        } else {
            current.toList()
        }
        db.execute(
            "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES (?, ?)",
            listOf(META_KEY_APPLIED_SNAPSHOTS, json.encodeToString(stringListSerializer, trimmed)),
        )
    }

    private fun computeCheckpointDigestFromTableInTx(
        db: PikoTreeDatabase,
        tableName: String,
        logicalClock: Long,
        actorId: String,
        coveredBatchIds: List<String>,
        leafBatchIds: List<String>,
    ): String = VaultSnapshotStreaming.computeDigestStreaming(
        logicalClock = logicalClock,
        actorId = actorId,
        coveredBatchIds = coveredBatchIds,
        leafBatchIds = leafBatchIds,
    ) { consumer ->
        withCheckpointNodesCursor(db, tableName, "ORDER BY node_id ASC", consumer)
    }

    /**
     * Streamingly verifies whether EVERY node in [sourceTable] is already dominated by
     * [targetTable] under the commutative/associative join [mergeCheckpointNodes], i.e.:
     * `for all s in sourceTable: target[s.nodeId] != null && mergeCheckpointNodes(target, s) == target`.
     *
     * Uses a single SQLite PRIMARY-KEY `LEFT JOIN` that skips byte-identical rows in native C,
     * holding O(1) JVM heap and short-circuiting on the first non-dominated node.
     */
    private fun isTableDominatedByTableInTx(
        db: PikoTreeDatabase,
        sourceTable: String,
        targetTable: String,
    ): Boolean {
        db.query(
            """
            SELECT s.node_id, s.kind, s.parent_ref, s.name, s.size, s.gcid, s.source, s.meta_json, s.restored_file_id,
                   s.created_at, s.updated_at, s.updated_clock, s.updated_actor, s.deleted_at, s.deleted_clock, s.deleted_actor,
                   t.node_id, t.kind, t.parent_ref, t.name, t.size, t.gcid, t.source, t.meta_json, t.restored_file_id,
                   t.created_at, t.updated_at, t.updated_clock, t.updated_actor, t.deleted_at, t.deleted_clock, t.deleted_actor
            FROM $sourceTable s
            LEFT JOIN $targetTable t ON t.node_id = s.node_id
            WHERE t.node_id IS NULL
               OR s.kind != t.kind
               OR s.parent_ref != t.parent_ref
               OR s.name != t.name
               OR s.size != t.size
               OR s.gcid != t.gcid
               OR IFNULL(s.source, '') != IFNULL(t.source, '')
               OR (s.source IS NULL) != (t.source IS NULL)
               OR IFNULL(s.meta_json, '') != IFNULL(t.meta_json, '')
               OR (s.meta_json IS NULL) != (t.meta_json IS NULL)
               OR IFNULL(s.restored_file_id, '') != IFNULL(t.restored_file_id, '')
               OR (s.restored_file_id IS NULL) != (t.restored_file_id IS NULL)
               OR s.created_at != t.created_at
               OR s.updated_at != t.updated_at
               OR s.updated_clock != t.updated_clock
               OR s.updated_actor != t.updated_actor
               OR IFNULL(s.deleted_at, -1) != IFNULL(t.deleted_at, -1)
               OR (s.deleted_at IS NULL) != (t.deleted_at IS NULL)
               OR IFNULL(s.deleted_clock, -1) != IFNULL(t.deleted_clock, -1)
               OR (s.deleted_clock IS NULL) != (t.deleted_clock IS NULL)
               OR IFNULL(s.deleted_actor, '') != IFNULL(t.deleted_actor, '')
               OR (s.deleted_actor IS NULL) != (t.deleted_actor IS NULL)
            """.trimIndent(),
        ).use { cursor ->
            while (cursor.next()) {
                if (cursor.string(16) == null) return false
                val src = parseCheckpointNodeRow(cursor, 0) ?: return false
                val dst = parseCheckpointNodeRow(cursor, 16) ?: return false
                if (!isNodeCausallyDominatedBy(dst, src)) return false
            }
        }
        return true
    }

    private fun withCheckpointNodesCursor(
        db: PikoTreeDatabase,
        tableName: String,
        orderByClause: String,
        consumer: (Iterator<VaultCheckpointNode>) -> Unit,
    ) {
        db.query(
            """
            SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                   created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            FROM $tableName
            $orderByClause
            """.trimIndent(),
        ).use { cursor ->
            val iter = object : Iterator<VaultCheckpointNode> {
                private var prepared: VaultCheckpointNode? = null
                private var checked = false

                private fun advance() {
                    if (checked) return
                    checked = true
                    prepared = null
                    while (cursor.next()) {
                        val row = parseCheckpointNodeRow(cursor)
                        if (row != null) {
                            prepared = row
                            break
                        }
                    }
                }

                override fun hasNext(): Boolean {
                    advance()
                    return prepared != null
                }

                override fun next(): VaultCheckpointNode {
                    advance()
                    val item = prepared ?: throw NoSuchElementException()
                    prepared = null
                    checked = false
                    return item
                }
            }
            consumer(iter)
        }
    }

    private fun forEachCheckpointNodeInTableOrdered(
        db: PikoTreeDatabase,
        tableName: String,
        consume: (VaultCheckpointNode) -> Unit,
    ) {
        db.query(
            """
            SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                   created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            FROM $tableName
            ORDER BY created_at ASC, node_id ASC
            """.trimIndent(),
        ).use { cursor ->
            while (cursor.next()) {
                parseCheckpointNodeRow(cursor)?.let(consume)
            }
        }
    }

    private fun loadCheckpointNodeInTx(db: PikoTreeDatabase, tableName: String, nodeId: String): VaultCheckpointNode? {
        db.query(
            """
            SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                   created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            FROM $tableName
            WHERE node_id = ?
            """.trimIndent(),
            listOf(nodeId),
        ).use { cursor ->
            if (!cursor.next()) return null
            return parseCheckpointNodeRow(cursor)
        }
    }

    private fun currentLeafBatchIdsInTx(db: PikoTreeDatabase): List<String> {
        val allIds = LinkedHashSet<String>()
        val referencedParents = HashSet<String>()
        loadCheckpointMetaInDb(db)?.leafBatchIds?.forEach(allIds::add)
        db.query("SELECT batch_id, parents_json FROM vault_batches WHERE materialized = 1 ORDER BY logical_clock ASC").use { cursor ->
            while (cursor.next()) {
                val id = cursor.string(0) ?: continue
                val parentsRaw = cursor.string(1).orEmpty()
                allIds += id
                if (parentsRaw.isNotBlank()) {
                    runCatching { json.decodeFromString(stringListSerializer, parentsRaw) }
                        .getOrNull()
                        ?.forEach(referencedParents::add)
                }
            }
        }
        return allIds.filterNot { it in referencedParents }
    }

    private fun insertBatchRow(
        db: PikoTreeDatabase,
        batch: VaultOpBatch,
        synced: Boolean,
        remoteFileId: String?,
        syncState: VaultBatchSyncState,
        materialized: Boolean = true,
    ) {
        db.execute(
            """
            INSERT OR IGNORE INTO vault_batches(
                batch_id, actor_id, actor_seq, logical_clock, parents_json, ops_json, digest,
                synced, remote_file_id, sync_state, created_at, materialized
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent(),
            listOf(
                batch.batchId,
                batch.actorId,
                batch.actorSeq,
                batch.logicalClock,
                json.encodeToString(stringListSerializer, batch.parents),
                json.encodeToString(opListSerializer, batch.ops),
                batch.digest,
                if (synced) 1L else 0L,
                remoteFileId,
                syncState.wireName,
                batch.createdAt,
                if (materialized) 1L else 0L,
            ),
        )
    }

    private fun createsCycleInTx(db: PikoTreeDatabase, movingFolderNodeId: String, newParentFolderId: String): Boolean {
        var cur = VirtualVaultLocation.nodeIdOf(newParentFolderId) ?: return false
        val visited = HashSet<String>()
        while (visited.add(cur)) {
            if (cur == movingFolderNodeId) return true
            val parentInfo = loadParentAndKindInDb(db, cur) ?: return false
            if (!parentInfo.isActive) return true
            cur = VirtualVaultLocation.nodeIdOf(parentInfo.parentFolderId) ?: return false
        }
        return true
    }

    private fun collectSubtreeIdsInTx(db: PikoTreeDatabase, rootNodeId: String): List<String> {
        val result = ArrayList<String>()
        val queue = ArrayDeque<String>()
        queue.addLast(rootNodeId)
        val seen = HashSet<String>()
        while (queue.isNotEmpty()) {
            val id = queue.removeFirst()
            if (!seen.add(id)) continue
            val info = loadParentAndKindInDb(db, id) ?: continue
            result += id
            if (info.isFolder) {
                db.query(
                    "SELECT node_id FROM vault_nodes WHERE parent_ref = ?",
                    listOf(VirtualVaultLocation.of(id)),
                ).use { cursor ->
                    while (cursor.next()) {
                        cursor.string(0)?.let(queue::addLast)
                    }
                }
            }
        }
        return result
    }

    private fun isFolderReachableInDb(db: PikoTreeDatabase, folderId: String): Boolean {
        if (!VirtualVaultLocation.isVirtualFolder(folderId)) return true
        val nodeId = VirtualVaultLocation.nodeIdOf(folderId) ?: return false
        val info = loadParentAndKindInDb(db, nodeId) ?: return false
        if (!info.isFolder || !info.isActive) return false
        return isParentChainReachableInDb(db, info.parentFolderId, initialVisited = nodeId)
    }

    private fun isParentChainReachableInDb(
        db: PikoTreeDatabase,
        parentFolderId: String,
        initialVisited: String? = null,
    ): Boolean {
        var cur = parentFolderId
        if (!VirtualVaultLocation.isVirtualFolder(cur)) return true
        val seen = HashSet<String>()
        if (initialVisited != null) seen += initialVisited
        while (VirtualVaultLocation.isVirtualFolder(cur)) {
            val pId = VirtualVaultLocation.nodeIdOf(cur) ?: return false
            if (!seen.add(pId)) return false
            val info = loadParentAndKindInDb(db, pId) ?: return false
            if (!info.isFolder || !info.isActive) return false
            cur = info.parentFolderId
        }
        return true
    }

    private fun loadParentAndKindInDb(db: PikoTreeDatabase, nodeId: String): ParentAndKind? {
        db.query(
            "SELECT parent_ref, kind, deleted_at FROM vault_nodes WHERE node_id = ?",
            listOf(nodeId),
        ).use { cursor ->
            if (!cursor.next()) return null
            val parentRef = cursor.string(0) ?: return null
            val isFolder = cursor.string(1) == "FOLDER"
            val isActive = cursor.long(2) == null
            return ParentAndKind(fromParentRef(parentRef), isFolder, isActive)
        }
    }

    private fun loadActiveNodeInDb(db: PikoTreeDatabase, nodeId: String): NodeRecord? {
        db.query(
            """
            SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                   created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            FROM vault_nodes
            WHERE node_id = ? AND deleted_at IS NULL
            """.trimIndent(),
            listOf(nodeId),
        ).use { cursor ->
            if (!cursor.next()) return null
            return parseNodeRow(cursor)
        }
    }

    private fun loadNodeInTx(db: PikoTreeDatabase, nodeId: String): NodeRecord? {
        db.query(
            """
            SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                   created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            FROM vault_nodes
            WHERE node_id = ?
            """.trimIndent(),
            listOf(nodeId),
        ).use { cursor ->
            if (!cursor.next()) return null
            return parseNodeRow(cursor)
        }
    }

    private fun loadActiveChildrenInDb(db: PikoTreeDatabase, parentFolderId: String): List<NodeRecord> {
        val out = ArrayList<NodeRecord>()
        db.query(
            """
            SELECT node_id, kind, parent_ref, name, size, gcid, source, meta_json, restored_file_id,
                   created_at, updated_at, updated_clock, updated_actor, deleted_at, deleted_clock, deleted_actor
            FROM vault_nodes
            WHERE parent_ref = ? AND deleted_at IS NULL
            ORDER BY created_at ASC, node_id ASC
            """.trimIndent(),
            listOf(toParentRef(parentFolderId)),
        ).use { cursor ->
            while (cursor.next()) {
                parseNodeRow(cursor)?.let(out::add)
            }
        }
        return out
    }

    private fun hasActiveChildrenInDb(db: PikoTreeDatabase, parentFolderId: String): Boolean {
        db.query(
            "SELECT 1 FROM vault_nodes WHERE parent_ref = ? AND deleted_at IS NULL LIMIT 1",
            listOf(toParentRef(parentFolderId)),
        ).use { cursor ->
            return cursor.next()
        }
    }

    private fun countUnmaterializedBatches(db: PikoTreeDatabase): Int =
        queryCount(db, "SELECT COUNT(*) FROM vault_batches WHERE materialized = 0")

    private fun queryCount(db: PikoTreeDatabase, sql: String, params: List<Any?> = emptyList()): Int {
        db.query(sql, params).use { cursor ->
            return if (cursor.next()) (cursor.long(0) ?: 0L).toInt() else 0
        }
    }

    private fun parseNodeRow(cursor: PikoTreeCursor, offset: Int = 0): NodeRecord? {
        val nodeId = cursor.string(offset + 0) ?: return null
        val kind = cursor.string(offset + 1) ?: return null
        val parentRef = cursor.string(offset + 2) ?: return null
        val name = cursor.string(offset + 3) ?: return null
        val size = cursor.long(offset + 4) ?: 0L
        val gcid = cursor.string(offset + 5).orEmpty()
        val source = cursor.string(offset + 6)
        val meta = cursor.string(offset + 7)?.takeIf { it.isNotBlank() }?.let {
            runCatching { json.decodeFromString(VaultMediaMeta.serializer(), it) }.getOrNull()
        }
        val restoredFileId = cursor.string(offset + 8)
        val createdAt = cursor.long(offset + 9) ?: 0L
        val updatedAt = cursor.long(offset + 10) ?: createdAt
        val updatedClock = cursor.long(offset + 11) ?: 0L
        val updatedActor = cursor.string(offset + 12).orEmpty()
        val deletedAt = cursor.long(offset + 13)
        val deletedClock = cursor.long(offset + 14)
        val deletedActor = cursor.string(offset + 15)
        return NodeRecord(
            nodeId = nodeId,
            isFolder = kind == "FOLDER",
            parentFolderId = fromParentRef(parentRef),
            name = name,
            size = size,
            gcid = gcid,
            source = source,
            meta = meta,
            restoredFileId = restoredFileId,
            createdAt = createdAt,
            updatedAt = updatedAt,
            updatedClock = updatedClock,
            updatedActor = updatedActor,
            deletedAt = deletedAt,
            deletedClock = deletedClock,
            deletedActor = deletedActor,
        )
    }

    private fun parseCheckpointNodeRow(cursor: PikoTreeCursor, offset: Int = 0): VaultCheckpointNode? {
        val n = parseNodeRow(cursor, offset) ?: return null
        return VaultCheckpointNode(
            nodeId = n.nodeId,
            isFolder = n.isFolder,
            parentFolderId = n.parentFolderId,
            name = n.name,
            size = n.size,
            gcid = n.gcid,
            source = n.source,
            meta = n.meta,
            restoredFileId = n.restoredFileId,
            createdAt = n.createdAt,
            updatedAt = n.updatedAt,
            updatedClock = n.updatedClock,
            updatedActor = n.updatedActor,
            deletedAt = n.deletedAt,
            deletedClock = n.deletedClock,
            deletedActor = n.deletedActor,
        )
    }

    private fun querySyncSummary(db: PikoTreeDatabase): Triple<Int, Int, VaultBatchSyncState> {
        var unsynced = 0
        var hasSpaceFull = false
        db.query("SELECT sync_state FROM vault_batches WHERE synced = ? AND materialized = 1", listOf(0L)).use { cursor ->
            while (cursor.next()) {
                unsynced++
                if (cursor.string(0) == VaultBatchSyncState.SPACE_FULL.wireName) {
                    hasSpaceFull = true
                }
            }
        }
        val unmaterialized = countUnmaterializedBatches(db)
        val state = when {
            hasSpaceFull -> VaultBatchSyncState.SPACE_FULL
            unsynced > 0 || unmaterialized > 0 -> VaultBatchSyncState.PENDING
            else -> VaultBatchSyncState.SYNCED
        }
        return Triple(unsynced, unmaterialized, state)
    }

    private fun parseMimeTypeOnly(metaJson: String?): String {
        if (metaJson.isNullOrBlank()) return ""
        return runCatching { json.decodeFromString(VaultMediaMeta.serializer(), metaJson).mimeType.orEmpty() }
            .getOrDefault("")
    }

    private fun fileCoverTokenFast(name: String, gcid: String, mimeType: String): String? {
        if (gcid.isBlank()) return null
        val probe = FileStat(
            id = "",
            kind = FileKind.FILE,
            name = name,
            mimeType = mimeType,
        )
        return when {
            probe.isPlayableVideo() -> gcid
            probe.isPreviewableImage() -> "img:$gcid"
            else -> null
        }
    }

    private fun loadKnownBatchIds(db: PikoTreeDatabase): Set<String> {
        val ids = HashSet<String>()
        db.query("SELECT batch_id FROM vault_batches").use { cursor ->
            while (cursor.next()) {
                cursor.string(0)?.let(ids::add)
            }
        }
        return ids
    }

    private fun readBatchMetaWhere(
        db: PikoTreeDatabase,
        whereClause: String,
        params: List<Any?>,
    ): List<BatchMeta> {
        val out = ArrayList<BatchMeta>()
        db.query(
            """
            SELECT batch_id, actor_id, actor_seq, logical_clock, parents_json, materialized
            FROM vault_batches
            $whereClause
            ORDER BY logical_clock ASC, actor_id ASC, actor_seq ASC, batch_id ASC
            """.trimIndent(),
            params,
        ).use { cursor ->
            while (cursor.next()) {
                val batchId = cursor.string(0) ?: continue
                val actorId = cursor.string(1) ?: continue
                val actorSeq = cursor.long(2) ?: 0L
                val logicalClock = cursor.long(3) ?: 0L
                val rawParents = cursor.string(4).orEmpty()
                val parents = if (rawParents.isBlank()) {
                    emptyList()
                } else {
                    runCatching { json.decodeFromString(stringListSerializer, rawParents) }.getOrElse { err ->
                        throw IllegalStateException("Corrupt vault batch parents_json for batch $batchId", err)
                    }
                }
                val materialized = (cursor.long(5) ?: 1L) != 0L
                out += BatchMeta(
                    batchId = batchId,
                    actorId = actorId,
                    actorSeq = actorSeq,
                    logicalClock = logicalClock,
                    parents = parents,
                    materialized = materialized,
                )
            }
        }
        return out
    }

    private fun loadBatchOpsOrThrowInTx(db: PikoTreeDatabase, batchId: String): List<VaultOp> {
        val raw = db.scalarString("SELECT ops_json FROM vault_batches WHERE batch_id = ?", listOf(batchId))
            ?: throw IllegalStateException("Missing vault batch ops row during replay: $batchId")
        return runCatching { json.decodeFromString(opListSerializer, raw) }.getOrElse { err ->
            throw IllegalStateException("Corrupt vault batch ops_json during replay: $batchId", err)
        }
    }

    private fun readBatchesWhere(
        db: PikoTreeDatabase,
        whereClause: String,
        params: List<Any?>,
    ): List<StoredVaultBatch> {
        val out = ArrayList<StoredVaultBatch>()
        db.query(
            """
            SELECT batch_id, actor_id, actor_seq, logical_clock, parents_json, ops_json, digest,
                   synced, remote_file_id, sync_state, created_at, materialized
            FROM vault_batches
            $whereClause
            ORDER BY logical_clock ASC, actor_id ASC, actor_seq ASC
            """.trimIndent(),
            params,
        ).use { cursor ->
            while (cursor.next()) {
                val batchId = cursor.string(0) ?: continue
                val actorId = cursor.string(1) ?: continue
                val actorSeq = cursor.long(2) ?: 0L
                val logicalClock = cursor.long(3) ?: 0L
                val rawParents = cursor.string(4).orEmpty()
                val parents = if (rawParents.isBlank()) {
                    emptyList()
                } else {
                    runCatching { json.decodeFromString(stringListSerializer, rawParents) }.getOrElse { err ->
                        throw IllegalStateException("Corrupt vault batch parents_json for batch $batchId", err)
                    }
                }
                val ops = runCatching {
                    json.decodeFromString(opListSerializer, cursor.string(5).orEmpty())
                }.getOrNull() ?: continue
                val digest = cursor.string(6).orEmpty()
                val synced = (cursor.long(7) ?: 0L) != 0L
                val remoteFileId = cursor.string(8)
                val rawSyncState = cursor.string(9).orEmpty()
                val createdAt = cursor.long(10) ?: 0L
                val materialized = (cursor.long(11) ?: 1L) != 0L
                val syncState = VaultBatchSyncState.entries.firstOrNull { it.wireName == rawSyncState }
                    ?: if (synced) VaultBatchSyncState.SYNCED else VaultBatchSyncState.PENDING
                out += StoredVaultBatch(
                    batch = VaultOpBatch(
                        schema = 1,
                        batchId = batchId,
                        actorId = actorId,
                        actorSeq = actorSeq,
                        logicalClock = logicalClock,
                        createdAt = createdAt,
                        parents = parents,
                        ops = ops,
                        digest = digest,
                    ),
                    synced = synced,
                    remoteFileId = remoteFileId,
                    syncState = syncState,
                    materialized = materialized,
                )
            }
        }
        return out
    }

    private fun sortBatchMetaTopologically(batches: List<BatchMeta>): List<BatchMeta> {
        if (batches.size <= 1) return batches
        val byId = batches.associateBy { it.batchId }
        val sortedByClock = batches.sortedWith(BATCH_META_ORDER)
        val visited = HashSet<String>(batches.size * 2)
        val result = ArrayList<BatchMeta>(batches.size)
        // Iterative post-order DFS to prevent StackOverflowError on deep 14,000+ batch linear chains!
        val stack = ArrayDeque<Pair<BatchMeta, Boolean>>()
        for (start in sortedByClock) {
            if (start.batchId in visited) continue
            stack.addLast(start to false)
            while (stack.isNotEmpty()) {
                val (item, expanded) = stack.removeLast()
                if (expanded) {
                    result += item
                    continue
                }
                if (!visited.add(item.batchId)) continue
                stack.addLast(item to true)
                val parents = item.parents.sorted()
                for (i in parents.lastIndex downTo 0) {
                    val parent = byId[parents[i]]
                    if (parent != null && parent.batchId !in visited) {
                        stack.addLast(parent to false)
                    }
                }
            }
        }
        return result
    }

    companion object {
        private const val SHARE_SYNC_CURSOR_KEY_PREFIX = "share_sync_cursor_v2:"
        private const val SHARE_SYNC_UPDATE_TIME_KEY_PREFIX = "share_sync_update_time_v1:"
        private const val SHARE_SYNC_UPDATE_CLOCK_KEY_PREFIX = "share_sync_update_clock_v1:"

        /** Counts Unicode code points (matching SQLite `substr(TEXT, ...)` character indexing). */
        internal fun countUnicodeCodePoints(s: String): Long {
            var count = 0L
            var i = 0
            while (i < s.length) {
                val ch = s[i]
                if (ch.isHighSurrogate() && i + 1 < s.length && s[i + 1].isLowSurrogate()) {
                    i += 2
                } else {
                    i++
                }
                count++
            }
            return count
        }

        internal fun isShareUpdateTimeNewer(candidate: String, existing: String?): Boolean {
            val cand = candidate.trim()
            if (cand.isEmpty()) return false
            val prev = existing?.trim()
            if (prev.isNullOrEmpty()) return true
            if (cand == prev) return false
            val candMs = VaultShareIncrementalSync.parseTimestampMillis(cand)
            val prevMs = VaultShareIncrementalSync.parseTimestampMillis(prev)
            return if (candMs != null && prevMs != null) {
                candMs > prevMs
            } else {
                cand > prev
            }
        }
        internal val json = Json {
            ignoreUnknownKeys = true
            encodeDefaults = true
            classDiscriminator = "op"
        }
        private val stringListSerializer = ListSerializer(String.serializer())
        private val verifiedSnapshotListSerializer = ListSerializer(VerifiedRemoteSnapshot.serializer())
        private val opListSerializer = ListSerializer(VaultOp.serializer())
        private val BATCH_META_ORDER: Comparator<BatchMeta> =
            compareBy<BatchMeta> { it.logicalClock }
                .thenBy { it.actorId }
                .thenBy { it.actorSeq }
                .thenBy { it.batchId }

        fun encodeBatch(batch: VaultOpBatch): String =
            json.encodeToString(VaultOpBatch.serializer(), batch)

        fun decodeBatch(raw: String): VaultOpBatch? =
            runCatching { json.decodeFromString(VaultOpBatch.serializer(), raw) }
                .getOrNull()
                ?.takeIf { it.schema == 1 && it.batchId.isNotBlank() }

        fun encodeSnapshot(snapshot: VaultCheckpointSnapshot): String =
            json.encodeToString(VaultCheckpointSnapshot.serializer(), snapshot)

        fun decodeSnapshot(raw: String): VaultCheckpointSnapshot? =
            runCatching { json.decodeFromString(VaultCheckpointSnapshot.serializer(), raw) }
                .getOrNull()
                ?.takeIf { it.schema == 1 && it.digest.isNotBlank() }

        fun computeBatchDigest(
            actorId: String,
            actorSeq: Long,
            logicalClock: Long,
            parents: List<String>,
            ops: List<VaultOp>,
        ): String {
            val canonical = buildString {
                append(actorId).append('|').append(actorSeq).append('|').append(logicalClock).append('|')
                append(parents.sorted().joinToString(",")).append('|')
                append(json.encodeToString(opListSerializer, ops))
            }
            val bytes = canonical.encodeToByteArray()
            return PikPakHash.fromSource(Buffer().apply { write(bytes) }, bytes.size.toLong()).lowercase()
        }

        fun computeSnapshotDigest(
            logicalClock: Long,
            actorId: String,
            coveredBatchIds: List<String>,
            leafBatchIds: List<String>,
            nodes: List<VaultCheckpointNode>,
        ): String {
            val sortedNodes = nodes.sortedBy { it.nodeId }
            return VaultSnapshotStreaming.computeDigestStreaming(
                logicalClock = logicalClock,
                actorId = actorId,
                coveredBatchIds = coveredBatchIds,
                leafBatchIds = leafBatchIds,
            ) { consumer ->
                consumer(sortedNodes.iterator())
            }
        }

        private fun toParentRef(folderId: String): String =
            if (VirtualVaultLocation.isVirtualFolder(folderId)) folderId else "$REAL_PARENT_PREFIX$folderId"

        private fun fromParentRef(parentRef: String): String =
            if (parentRef.startsWith(REAL_PARENT_PREFIX)) parentRef.removePrefix(REAL_PARENT_PREFIX) else parentRef

        private fun escapeSqlLike(raw: String): String = buildString(raw.length) {
            for (ch in raw) {
                if (ch == '\\' || ch == '%' || ch == '_') append('\\')
                append(ch)
            }
        }

        private fun compareStamp(clockA: Long, actorA: String, clockB: Long, actorB: String): Int {
            val c = clockA.compareTo(clockB)
            return if (c != 0) c else actorA.compareTo(actorB)
        }

        private fun compareNullableString(a: String?, b: String?): Int {
            val presence = (a != null).compareTo(b != null)
            if (presence != 0) return presence
            return if (a == null || b == null) 0 else a.compareTo(b)
        }

        private fun compareActiveState(a: VaultCheckpointNode, b: VaultCheckpointNode): Int {
            compareStamp(a.updatedClock, a.updatedActor, b.updatedClock, b.updatedActor).let { if (it != 0) return it }
            a.updatedAt.compareTo(b.updatedAt).let { if (it != 0) return it }
            a.isFolder.compareTo(b.isFolder).let { if (it != 0) return it }
            a.parentFolderId.compareTo(b.parentFolderId).let { if (it != 0) return it }
            a.name.compareTo(b.name).let { if (it != 0) return it }
            a.size.compareTo(b.size).let { if (it != 0) return it }
            a.gcid.compareTo(b.gcid).let { if (it != 0) return it }
            compareNullableString(a.source, b.source).let { if (it != 0) return it }
            compareNullableString(a.restoredFileId, b.restoredFileId).let { if (it != 0) return it }
            val metaA = a.meta?.let { json.encodeToString(VaultMediaMeta.serializer(), it) }
            val metaB = b.meta?.let { json.encodeToString(VaultMediaMeta.serializer(), it) }
            return compareNullableString(metaA, metaB)
        }

        private fun compareDeleteState(a: VaultCheckpointNode, b: VaultCheckpointNode): Int {
            val clkA = a.deletedClock
            val clkB = b.deletedClock
            (clkA != null).compareTo(clkB != null).let { if (it != 0) return it }
            if (clkA == null || clkB == null) return 0
            compareStamp(
                clkA,
                a.deletedActor.orEmpty(),
                clkB,
                b.deletedActor.orEmpty(),
            ).let { if (it != 0) return it }
            // P3-01: break ties between anomalous null vs "" deletedActor deterministically.
            compareNullableString(a.deletedActor, b.deletedActor).let { if (it != 0) return it }
            val atA = a.deletedAt
            val atB = b.deletedAt
            (atA != null).compareTo(atB != null).let { if (it != 0) return it }
            return if (atA == null || atB == null) 0 else atA.compareTo(atB)
        }

        /**
         * Commutative, associative, idempotent join of two [VaultCheckpointNode] versions.
         * Uses a strict total order over active fields when `(updatedClock, updatedActor)` ties
         * and keeps a tombstone iff its delete stamp is >= the winning active stamp.
         */
        internal fun mergeCheckpointNodes(a: VaultCheckpointNode, b: VaultCheckpointNode): VaultCheckpointNode {
            val winner = if (compareActiveState(a, b) >= 0) a else b
            val delWinner = if (compareDeleteState(a, b) >= 0) a else b
            val tombstoneWins = delWinner.deletedClock != null &&
                compareStamp(
                    delWinner.deletedClock,
                    delWinner.deletedActor.orEmpty(),
                    winner.updatedClock,
                    winner.updatedActor,
                ) >= 0
            return winner.copy(
                createdAt = minOf(a.createdAt, b.createdAt),
                deletedAt = if (tombstoneWins) delWinner.deletedAt else null,
                deletedClock = if (tombstoneWins) delWinner.deletedClock else null,
                deletedActor = if (tombstoneWins) delWinner.deletedActor else null,
            )
        }

        /**
         * Returns `true` iff [target] causally dominates [incoming] with NO unresolved same-stamp
         * content conflict:
         * 1. `mergeCheckpointNodes(target, incoming) == target` (merging [incoming] cannot change [target]);
         * 2. No active-field divergence at an identical `(updatedClock, updatedActor)` stamp;
         * 3. No tombstone-field divergence at an identical `(deletedClock, deletedActor)` stamp.
         */
        internal fun isNodeCausallyDominatedBy(target: VaultCheckpointNode, incoming: VaultCheckpointNode): Boolean {
            if (target == incoming) return true
            if (mergeCheckpointNodes(target, incoming) != target) return false
            if (compareStamp(target.updatedClock, target.updatedActor, incoming.updatedClock, incoming.updatedActor) == 0 &&
                compareActiveState(target, incoming) != 0
            ) {
                return false
            }
            val tDelClk = target.deletedClock
            val iDelClk = incoming.deletedClock
            if (tDelClk != null && iDelClk != null &&
                compareStamp(tDelClk, target.deletedActor.orEmpty(), iDelClk, incoming.deletedActor.orEmpty()) == 0 &&
                compareDeleteState(target, incoming) != 0
            ) {
                return false
            }
            return true
        }
    }
}
