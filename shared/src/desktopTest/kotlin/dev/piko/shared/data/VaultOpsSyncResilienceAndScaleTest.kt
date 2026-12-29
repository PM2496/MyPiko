package dev.piko.shared.data

import dev.piko.shared.smoke.FakePikPakServer
import dev.piko.shared.smoke.MemoryPreferences
import dev.piko.shared.smoke.smoke
import dev.piko.shared.state.ShareTreeDataSource
import dev.piko.shared.sync.VaultOpsSync
import dev.piko.shared.sync.VaultOpsSyncOutcome
import dev.piko.shared.work.PikoDurableStore
import io.github.nihildigit.pikpak.FileKind
import io.github.nihildigit.pikpak.FileStat
import io.github.nihildigit.pikpak.FollowedShare
import io.github.nihildigit.pikpak.FollowedShareListPage
import io.github.nihildigit.pikpak.InMemorySessionStore
import io.github.nihildigit.pikpak.PikPakClient
import io.github.nihildigit.pikpak.PikPakHash
import io.github.nihildigit.pikpak.RateLimiter
import io.github.nihildigit.pikpak.RetryPolicy
import io.github.nihildigit.pikpak.ShareFolderPage
import io.github.nihildigit.pikpak.ShareInfo
import io.github.nihildigit.pikpak.ShareStatus
import io.github.nihildigit.pikpak.ShareUnavailableException
import io.github.nihildigit.pikpak.ShareUpdateListPage
import io.github.nihildigit.pikpak.ShareUpdateRecord
import io.github.nihildigit.pikpak.batchDelete
import io.ktor.client.HttpClient
import java.nio.file.Files
import java.util.Collections
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.io.Buffer
import kotlinx.io.buffered
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readByteArray
import kotlinx.serialization.builtins.ListSerializer

class VaultOpsSyncResilienceAndScaleTest {

    private fun makeClient(http: HttpClient, account: String = "scale@piko.dev") = PikPakClient(
        account = account,
        password = "pw",
        sessionStore = InMemorySessionStore(),
        httpClient = http,
        rateLimiter = RateLimiter(capacity = 100_000, refillPerSecond = 100_000.0),
        retryPolicy = RetryPolicy.None,
    )

    private fun legacyComputeSnapshotDigest(
        logicalClock: Long,
        actorId: String,
        coveredBatchIds: List<String>,
        leafBatchIds: List<String>,
        nodes: List<VaultCheckpointNode>,
    ): String {
        val sortedNodes = nodes.sortedBy { it.nodeId }
        val canonical = buildString {
            append(logicalClock).append('|').append(actorId).append('|')
            append(coveredBatchIds.sorted().joinToString(",")).append('|')
            append(leafBatchIds.sorted().joinToString(",")).append('|')
            append(AccountVaultLedger.json.encodeToString(ListSerializer(VaultCheckpointNode.serializer()), sortedNodes))
        }
        val bytes = canonical.encodeToByteArray()
        return PikPakHash.fromSource(Buffer().apply { write(bytes) }, bytes.size.toLong()).lowercase()
    }

    private fun makeBatch(
        actorId: String,
        actorSeq: Long,
        logicalClock: Long,
        parents: List<String>,
        ops: List<VaultOp>,
        createdAt: Long = logicalClock,
    ): VaultOpBatch {
        val digest = AccountVaultLedger.computeBatchDigest(actorId, actorSeq, logicalClock, parents, ops)
        val batchId = "$actorId-$actorSeq-${digest.take(12)}"
        return VaultOpBatch(
            schema = 1,
            batchId = batchId,
            actorId = actorId,
            actorSeq = actorSeq,
            logicalClock = logicalClock,
            createdAt = createdAt,
            parents = parents,
            ops = ops,
            digest = digest,
        )
    }

    private fun makeSnapshot(
        logicalClock: Long,
        actorId: String,
        coveredBatchIds: List<String>,
        leafBatchIds: List<String>,
        nodes: List<VaultCheckpointNode>,
        createdAt: Long = logicalClock,
    ): VaultCheckpointSnapshot {
        val digest = AccountVaultLedger.computeSnapshotDigest(logicalClock, actorId, coveredBatchIds, leafBatchIds, nodes)
        return VaultCheckpointSnapshot(
            schema = 1,
            logicalClock = logicalClock,
            actorId = actorId,
            createdAt = createdAt,
            coveredBatchIds = coveredBatchIds,
            leafBatchIds = leafBatchIds,
            nodes = nodes,
            digest = digest,
        )
    }

    private fun snapshotFileNameOf(snapshot: VaultCheckpointSnapshot): String {
        val paddedClock = snapshot.logicalClock.toString().padStart(16, '0')
        return "${VaultOpsSync.SNAPSHOT_PREFIX}$paddedClock-${snapshot.actorId}-${snapshot.digest.take(12)}${VaultOpsSync.FILE_SUFFIX}"
    }

    @Test
    fun `streaming snapshot parser and digest match v1_8_0 byte-for-byte including edge characters`() = smoke { _ ->
        val workDir = Files.createTempDirectory("piko-snap-compat").toFile()
        try {
            val acct = "compat@piko.dev"
            val store = PikoDurableStore(DesktopPikoTreeDatabaseFactory(workDir)).also { it.enterAccount(acct) }
            val ledger = AccountVaultLedger(store)

            val cases = listOf(
                emptyList(),
                listOf(
                    VaultCheckpointNode(
                        nodeId = "n001",
                        isFolder = true,
                        parentFolderId = "real_root",
                        name = "中文 \"引号\" {花括号} [方括号] \\反斜杠\\ 🎬",
                        createdAt = 100L,
                        updatedAt = 100L,
                        updatedClock = 10L,
                        updatedActor = "actorA",
                    ),
                ),
                listOf(
                    VaultCheckpointNode(
                        nodeId = "z_file",
                        isFolder = false,
                        parentFolderId = "vdir:a_dir",
                        name = "Episode [01] \"Special\" {4K}.mp4",
                        size = 4_294_967_296L,
                        gcid = "AABBCCDD00112233445566778899AABBCCDDEEFF",
                        source = "magnet:?xt=urn:btih:0123456789abcdef",
                        meta = VaultMediaMeta(cid = "CID123", duration = "1420.5", width = "3840", height = "2160", mimeType = "video/mp4"),
                        createdAt = 200L,
                        updatedAt = 250L,
                        updatedClock = 20L,
                        updatedActor = "actorB",
                    ),
                    VaultCheckpointNode(
                        nodeId = "a_dir",
                        isFolder = true,
                        parentFolderId = "",
                        name = "Root Virtual Dir",
                        createdAt = 150L,
                        updatedAt = 150L,
                        updatedClock = 15L,
                        updatedActor = "actorA",
                    ),
                    VaultCheckpointNode(
                        nodeId = "m_deleted",
                        isFolder = false,
                        parentFolderId = "vdir:a_dir",
                        name = "Deleted.mkv",
                        size = 1234L,
                        gcid = "DEAD0000",
                        createdAt = 180L,
                        updatedAt = 190L,
                        updatedClock = 18L,
                        updatedActor = "actorA",
                        deletedAt = 300L,
                        deletedClock = 30L,
                        deletedActor = "actorB",
                    ),
                ),
            )

            for ((idx, nodes) in cases.withIndex()) {
                val covered = listOf("b-$idx-2", "b-$idx-1")
                val leaves = listOf("b-$idx-2")
                val expectedLegacy = legacyComputeSnapshotDigest(1000L + idx, "actorA", covered, leaves, nodes)
                val actualStreaming = AccountVaultLedger.computeSnapshotDigest(1000L + idx, "actorA", covered, leaves, nodes)
                assertEquals(expectedLegacy, actualStreaming, "Streaming digest must match legacy v1.8.0 digest for case #$idx")

                val snap = VaultCheckpointSnapshot(
                    schema = 1,
                    logicalClock = 1000L + idx,
                    actorId = "actorA",
                    createdAt = 2000L + idx,
                    coveredBatchIds = covered,
                    leafBatchIds = leaves,
                    nodes = nodes,
                    digest = expectedLegacy,
                )
                val rawBytes = AccountVaultLedger.encodeSnapshot(snap).encodeToByteArray()
                val applyStats = ledger.applyCheckpointSnapshotBytes(acct, rawBytes, remoteFileName = snapshotFileNameOf(snap)).getOrThrow()
                assertTrue(applyStats.applied)
                assertEquals(nodes.size, applyStats.nodeCount)
                assertTrue(
                    ledger.isRemoteSnapshotApplied(acct, snapshotFileNameOf(snap), snap.logicalClock, snap.actorId, snap.digest.take(12)),
                )
            }

            // Verify active vs tombstoned nodes from final case
            assertTrue(ledger.hasVirtualFolder("vdir:a_dir"))
            assertTrue(ledger.hasEntry("z_file"))
            assertFalse(ledger.hasEntry("m_deleted"))
            assertEquals(1 to 4_294_967_296L, ledger.subtreeUsageOf("vdir:a_dir"))
            assertEquals("AABBCCDD00112233445566778899AABBCCDDEEFF", ledger.coverOf("vdir:a_dir"))

            store.close()
        } finally {
            workDir.deleteRecursively()
        }
    }

    @Test
    fun `legacy vault_checkpoint table migrates cleanly to split tables and folder stats on reopen`() = smoke { _ ->
        val workDir = Files.createTempDirectory("piko-legacy-mig").toFile()
        try {
            val acct = "legacy@piko.dev"
            val factory = DesktopPikoTreeDatabaseFactory(workDir)
            val snapNodes = listOf(
                VaultCheckpointNode("f1", true, "anchor1", "LegacyFolder", createdAt = 10L, updatedAt = 10L, updatedClock = 10L, updatedActor = "desk"),
                VaultCheckpointNode("e1", false, "vdir:f1", "movie.mp4", size = 9000L, gcid = "GCID_MOVIE", createdAt = 11L, updatedAt = 11L, updatedClock = 10L, updatedActor = "desk"),
            )
            val snap = makeSnapshot(500L, "desk", listOf("desk-1-aaaa"), listOf("desk-1-aaaa"), snapNodes)
            val snapJson = AccountVaultLedger.encodeSnapshot(snap)

            // Seed a legacy-format DB directly before opening AccountVaultLedger.
            val rawDb = factory.open(acct)
            rawDb.transaction {
                rawDb.execute("CREATE TABLE IF NOT EXISTS vault_checkpoint (id INTEGER PRIMARY KEY CHECK (id = 1), snapshot_json TEXT NOT NULL)")
                rawDb.execute("INSERT OR REPLACE INTO vault_checkpoint(id, snapshot_json) VALUES (1, ?)", listOf(snapJson))
                rawDb.execute(
                    """
                    CREATE TABLE IF NOT EXISTS vault_nodes (
                        node_id TEXT PRIMARY KEY, kind TEXT NOT NULL, parent_ref TEXT NOT NULL, name TEXT NOT NULL,
                        size INTEGER NOT NULL DEFAULT 0, gcid TEXT NOT NULL DEFAULT '', source TEXT, meta_json TEXT,
                        restored_file_id TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
                        updated_clock INTEGER NOT NULL, updated_actor TEXT NOT NULL,
                        deleted_at INTEGER, deleted_clock INTEGER, deleted_actor TEXT
                    )
                    """.trimIndent(),
                )
                rawDb.execute(
                    "INSERT INTO vault_nodes VALUES ('f1','FOLDER','real:anchor1','LegacyFolder',0,'',NULL,NULL,NULL,10,10,10,'desk',NULL,NULL,NULL)",
                )
                rawDb.execute(
                    "INSERT INTO vault_nodes VALUES ('e1','FILE','vdir:f1','movie.mp4',9000,'GCID_MOVIE',NULL,NULL,NULL,11,11,10,'desk',NULL,NULL,NULL)",
                )
            }
            rawDb.close()

            val store = PikoDurableStore(factory).also { it.enterAccount(acct) }
            val ledger = AccountVaultLedger(store)
            assertTrue(ledger.isReadyFor(acct))
            assertTrue(ledger.hasVirtualFolder("vdir:f1"))
            assertTrue(ledger.hasEntry("e1"))
            assertEquals(1 to 9000L, ledger.subtreeUsageOf("vdir:f1"))
            assertEquals(1 to 9000L, ledger.subtreeUsageOf("anchor1"))
            assertEquals("GCID_MOVIE", ledger.coverOf("vdir:f1"))
            assertTrue(ledger.isRemoteSnapshotApplied(acct, snapshotFileNameOf(snap), snap.logicalClock, snap.actorId, snap.digest.take(12)))

            // Legacy monolithic row must be cleared after migration.
            val legacyCount = store.databaseFor(acct)!!.query("SELECT COUNT(*) FROM vault_checkpoint").use { c ->
                if (c.next()) c.long(0) ?: 0L else 0L
            }
            assertEquals(0L, legacyCount, "Legacy monolithic vault_checkpoint row should be pruned after split migration")
            store.close()
        } finally {
            workDir.deleteRecursively()
        }
    }

    @Test
    fun `chunked sync survives mid-download interruption and resumes after restart without redownloading committed batches`() = smoke { scope ->
        val workDir = Files.createTempDirectory("piko-chunk-resume").toFile()
        try {
            val acct = "resume@piko.dev"
            val server = FakePikPakServer()
            val anchor = server.addFolder("Library")
            val pikoDir = server.addFolder(".piko")
            val opsDir = server.addFolder(VaultOpsSync.SUBFOLDER_NAME, parentId = pikoDir.id)

            // Seed baseline snapshot with 1 folder + 5 files covering batch #0
            val baseNodes = buildList {
                add(VaultCheckpointNode("baseDir", true, anchor.id, "BaseCollection", createdAt = 100L, updatedAt = 100L, updatedClock = 100L, updatedActor = "pc"))
                for (i in 0 until 5) {
                    add(VaultCheckpointNode("baseFile_$i", false, "vdir:baseDir", "base_$i.mp4", size = 1000L + i, gcid = "GCID_BASE_$i", createdAt = 101L + i, updatedAt = 101L + i, updatedClock = 100L, updatedActor = "pc"))
                }
            }
            val baseSnap = makeSnapshot(100L, "pc", listOf("pc-0-base00000000"), listOf("pc-0-base00000000"), baseNodes)
            val snapName = snapshotFileNameOf(baseSnap)
            server.addFile(snapName, opsDir.id, content = AccountVaultLedger.encodeSnapshot(baseSnap).encodeToByteArray())

            // Seed 120 sequential batches on cloud (1 folder + 4 files per batch = 600 new nodes)
            val totalBatches = 120
            var prevBatchId = "pc-0-base00000000"
            val remoteFileIdToName = HashMap<String, String>()
            for (seq in 1..totalBatches) {
                val fId = "dir_$seq"
                val ops = buildList<VaultOp> {
                    add(VaultOp.UpsertFolder(fId, anchor.id, "Pack_${seq.toString().padStart(3, '0')}", createdAt = 1_000L + seq * 10L))
                    for (j in 0 until 4) {
                        add(
                            VaultOp.UpsertFile(
                                nodeId = "file_${seq}_$j",
                                parentFolderId = "vdir:$fId",
                                name = "clip_${seq}_$j.mp4",
                                size = 2_000L + j,
                                gcid = "GCID_${seq}_$j",
                                createdAt = 1_000L + seq * 10L + j + 1,
                            ),
                        )
                    }
                }
                val batch = makeBatch("pc", seq.toLong(), 1_000L + seq, listOf(prevBatchId), ops)
                val fileName = "${VaultOpsSync.FILE_PREFIX}${batch.batchId}${VaultOpsSync.FILE_SUFFIX}"
                val stat = server.addFile(fileName, opsDir.id, content = AccountVaultLedger.encodeBatch(batch).encodeToByteArray())
                remoteFileIdToName[stat.id] = fileName
                prevBatchId = batch.batchId
            }

            val snapshotReadCount = AtomicInteger(0)
            val batchReadsRound1 = Collections.synchronizedList(ArrayList<String>())
            val batchReadsRound2 = Collections.synchronizedList(ArrayList<String>())
            val batchReadsRound3 = Collections.synchronizedList(ArrayList<String>())
            val activePhase = AtomicInteger(1)
            val abortOnBatchReads = AtomicInteger(75) // Simulate crash mid-way through chunk #5 (after 4 chunks = 64 batches committed)

            fun openRepoAndSync(): Pair<PikoDriveRepository, VaultOpsSync> {
                val http = server.httpClient()
                val provider = server.provider(makeClient(http, acct))
                val repo = object : PikoDriveRepository(
                    provider,
                    MemoryPreferences(),
                    durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDir),
                ) {
                    override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                        snapshotReadCount.incrementAndGet()
                        return super.downloadToFile(fileId, destPath)
                    }

                    override suspend fun readBytes(fileId: String): Result<ByteArray> {
                        val name = remoteFileIdToName[fileId]
                        if (name == null) {
                            snapshotReadCount.incrementAndGet()
                        } else {
                            when (activePhase.get()) {
                                1 -> {
                                    val count = batchReadsRound1.size + 1
                                    if (count >= abortOnBatchReads.get()) {
                                        throw CancellationException("Simulated process kill mid-download")
                                    }
                                    batchReadsRound1 += name
                                }
                                2 -> batchReadsRound2 += name
                                else -> batchReadsRound3 += name
                            }
                        }
                        return super.readBytes(fileId)
                    }
                }
                val sync = VaultOpsSync(
                    clients = provider,
                    driveRepo = repo,
                    scope = scope,
                    enabled = MutableStateFlow(true),
                    pushDelayMs = 50_000L,
                    compactionThreshold = 10_000, // disable compaction for this resume test
                    pullChunkMaxBatches = 16,
                    pullChunkMaxBytes = 256L * 1024L,
                    pullConcurrency = 1, // deterministic batch #75 kill point
                )
                return repo to sync
            }

            // Round 1: interrupted mid-download after chunk #4 (64 batches committed).
            val (repo1, sync1) = openRepoAndSync()
            var cancelled = false
            try {
                sync1.syncNow()
            } catch (_: CancellationException) {
                cancelled = true
            }
            assertTrue(cancelled, "Expected simulated process cancellation mid-download")
            val diagAfterCrash = assertNotNull(repo1.vaultLedger!!.diagnosticsSnapshot(acct))
            assertEquals(64, diagAfterCrash.totalBatches, "First 4 chunks (64 batches) must be durably committed before crash")
            assertEquals(0, diagAfterCrash.unmaterializedBatches, "Causal ordering must materialize all 64 committed batches immediately")
            assertEquals(6 + 64 * 5, diagAfterCrash.activeNodeCount)
            assertEquals(1, snapshotReadCount.get())
            repo1.durableStore?.close()

            // Round 2: cold restart from SQLite, verify committed state survives and resume pulls ONLY remaining 56 batches!
            activePhase.set(2)
            val (repo2, sync2) = openRepoAndSync()
            val ledger2 = repo2.vaultLedger!!
            assertEquals(6 + 64 * 5, ledger2.projection.value.activeNodeCount, "Cold restart must retain all committed progress")
            assertTrue(ledger2.hasVirtualFolder("vdir:dir_64"))
            assertFalse(ledger2.hasVirtualFolder("vdir:dir_65"))

            assertTrue(sync2.syncNow(), "Resumed sync must complete cleanly")
            assertEquals(1, snapshotReadCount.get(), "Already-applied snapshot must NOT be re-downloaded on restart")
            assertEquals(56, batchReadsRound2.size, "Must download ONLY the 56 remaining batches, never re-downloading committed 64")
            assertTrue(batchReadsRound2.none { it in batchReadsRound1.take(64) }, "Zero overlap with already-committed batches")

            val diagFinal = assertNotNull(ledger2.diagnosticsSnapshot(acct))
            assertEquals(totalBatches, diagFinal.totalBatches)
            assertEquals(0, diagFinal.unmaterializedBatches)
            assertEquals(6 + totalBatches * 5, diagFinal.activeNodeCount)
            assertEquals(1 + totalBatches, diagFinal.activeFolderCount)
            assertTrue(ledger2.hasVirtualFolder("vdir:dir_120"))
            assertTrue(ledger2.hasEntry("file_120_3"))

            // Round 3: idempotent follow-up sync must perform ZERO snapshot or batch downloads.
            activePhase.set(3)
            assertTrue(sync2.syncNow())
            assertEquals(1, snapshotReadCount.get())
            assertEquals(0, batchReadsRound3.size, "Already-synced client must not re-download any batches")

            repo2.durableStore?.close()
        } finally {
            workDir.deleteRecursively()
        }
    }

    @Test
    fun `network timeout, delayed parent batches, duplicate deliveries, and compaction guard behave cleanly`() = smoke { scope ->
        val workDir = Files.createTempDirectory("piko-timeout-parent").toFile()
        try {
            val acct = "timeout@piko.dev"
            val server = FakePikPakServer()
            val anchor = server.addFolder("Docs")
            val pikoDir = server.addFolder(".piko")
            val opsDir = server.addFolder(VaultOpsSync.SUBFOLDER_NAME, parentId = pikoDir.id)

            val b1 = makeBatch("pc", 1, 100L, emptyList(), listOf(VaultOp.UpsertFolder("fA", anchor.id, "FolderA", 100L)))
            val b2 = makeBatch("pc", 2, 200L, listOf(b1.batchId), listOf(VaultOp.UpsertFile("e1", "vdir:fA", "a.mp4", 500L, "GCID_A", createdAt = 200L)))
            val b3 = makeBatch("pc", 3, 300L, listOf(b2.batchId), listOf(VaultOp.RenameNode("e1", "a_renamed.mp4", 300L)))
            val b4 = makeBatch("pc", 4, 400L, listOf(b3.batchId), listOf(VaultOp.UpsertFile("e2", "vdir:fA", "b.mp4", 700L, "GCID_B", createdAt = 400L)))

            val idByBatch = HashMap<String, String>()
            for (b in listOf(b1, b2, b3, b4)) {
                val stat = server.addFile(
                    "${VaultOpsSync.FILE_PREFIX}${b.batchId}${VaultOpsSync.FILE_SUFFIX}",
                    opsDir.id,
                    content = AccountVaultLedger.encodeBatch(b).encodeToByteArray(),
                )
                idByBatch[b.batchId] = stat.id
            }

            val failB2 = AtomicBoolean(true)
            val downloadedFileIds = Collections.synchronizedList(ArrayList<String>())
            val http = server.httpClient()
            val provider = server.provider(makeClient(http, acct))
            val repo = object : PikoDriveRepository(
                provider,
                MemoryPreferences(),
                durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDir),
            ) {
                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    downloadedFileIds += fileId
                    return super.downloadToFile(fileId, destPath)
                }

                override suspend fun readBytes(fileId: String): Result<ByteArray> {
                    downloadedFileIds += fileId
                    if (failB2.get() && fileId == idByBatch[b2.batchId]) {
                        return Result.failure(RuntimeException("Simulated SocketTimeoutException"))
                    }
                    return super.readBytes(fileId)
                }
            }
            val ledger = repo.vaultLedger!!
            val sync = VaultOpsSync(
                clients = provider,
                driveRepo = repo,
                scope = scope,
                enabled = MutableStateFlow(true),
                pushDelayMs = 50_000L,
                compactionThreshold = 4,
                pullChunkMaxBatches = 2,
                maxCompactionNodes = 1, // Force memory safety guard to skip compaction first
            )

            // Round 1: b2 times out; b1 materializes, b3 & b4 are durably staged waiting for b2!
            val outcome1 = sync.syncAccount(acct).getOrThrow()
            assertEquals(VaultOpsSyncOutcome.PENDING_RETRY, outcome1)
            assertTrue(ledger.hasVirtualFolder("vdir:fA"))
            assertFalse(ledger.hasEntry("e1"))
            assertFalse(ledger.hasEntry("e2"))
            assertEquals(2, ledger.projection.value.unmaterializedCount, "b3 and b4 must be staged waiting for parent b2")

            // Round 2: b2 succeeds -> ONLY b2 is downloaded; b3 & b4 promote automatically without re-downloading!
            downloadedFileIds.clear()
            failB2.set(false)
            val outcome2 = sync.syncAccount(acct).getOrThrow()
            assertEquals(VaultOpsSyncOutcome.COMPLETE, outcome2)
            assertEquals(listOf(idByBatch[b2.batchId]), downloadedFileIds, "Round 2 must download ONLY missing parent b2")
            assertEquals(0, ledger.projection.value.unmaterializedCount)
            assertEquals("a_renamed.mp4", ledger.nodeOf("e1")?.name)
            assertTrue(ledger.hasEntry("e2"))
            assertEquals(2 to 1200L, ledger.subtreeUsageOf("vdir:fA"))

            // Compaction was safely skipped because maxCompactionNodes=1 < 3 nodes
            assertEquals(null, ledger.checkpointMeta(acct), "Compaction must be skipped when node count exceeds safe budget")

            // Duplicate delivery of already-known batches must be a clean no-op
            val dupStats = ledger.applyRemoteBatchesWithStats(acct, listOf("dup" to b2, "dup2" to b4)).getOrThrow()
            assertEquals(0, dupStats.insertedCount)
            assertEquals(0, dupStats.promotedCount)
            assertEquals(3, ledger.projection.value.activeNodeCount)

            // Now allow compaction (maxCompactionNodes=100) and verify snapshot is uploaded & NOT re-downloaded on next sync!
            val syncWithCompaction = VaultOpsSync(
                clients = provider,
                driveRepo = repo,
                scope = scope,
                enabled = MutableStateFlow(true),
                pushDelayMs = 50_000L,
                compactionThreshold = 4,
                maxCompactionNodes = 100,
            )
            assertEquals(VaultOpsSyncOutcome.COMPLETE, syncWithCompaction.syncAccount(acct).getOrThrow())
            assertNotNull(ledger.checkpointMeta(acct), "Compaction must record local checkpoint metadata")

            downloadedFileIds.clear()
            assertEquals(VaultOpsSyncOutcome.COMPLETE, syncWithCompaction.syncAccount(acct).getOrThrow())
            assertTrue(downloadedFileIds.isEmpty(), "Next sync after compaction must skip re-downloading our own snapshot")

            repo.durableStore?.close()
        } finally {
            workDir.deleteRecursively()
        }
    }

    @Test
    fun `large-scale snapshot plus 1000 incremental batches (120k nodes) sync, browse, search, and cold-start within low heap`() = smoke { scope ->
        val workDir = Files.createTempDirectory("piko-vault-120k").toFile()
        try {
            val acct = "scale120k@piko.dev"
            val server = FakePikPakServer()
            val anchor = server.addFolder("ArchiveRoot")
            val pikoDir = server.addFolder(".piko")
            val opsDir = server.addFolder(VaultOpsSync.SUBFOLDER_NAME, parentId = pikoDir.id)

            // Build a 20,000-node verified snapshot (200 folders x 99 files + 200 folders = 20,000 nodes)
            val snapFolderCount = 200
            val snapFilesPerFolder = 99
            val snapNodes = ArrayList<VaultCheckpointNode>(snapFolderCount * (1 + snapFilesPerFolder))
            var expectedTotalBytes = 0L
            for (f in 0 until snapFolderCount) {
                val fId = "sf_$f"
                snapNodes += VaultCheckpointNode(
                    nodeId = fId,
                    isFolder = true,
                    parentFolderId = anchor.id,
                    name = "SnapFolder_${f.toString().padStart(3, '0')}",
                    createdAt = 1_000L + f,
                    updatedAt = 1_000L + f,
                    updatedClock = 100L,
                    updatedActor = "desktop",
                )
                for (i in 0 until snapFilesPerFolder) {
                    val sz = 10_000L + (f * 100 + i)
                    expectedTotalBytes += sz
                    snapNodes += VaultCheckpointNode(
                        nodeId = "se_${f}_$i",
                        isFolder = false,
                        parentFolderId = "vdir:$fId",
                        name = "snap_${f}_${i}.mp4",
                        size = sz,
                        gcid = "GCIDS${f}X$i",
                        createdAt = 2_000L + f * 100L + i,
                        updatedAt = 2_000L + f * 100L + i,
                        updatedClock = 100L,
                        updatedActor = "desktop",
                    )
                }
            }
            val snap = makeSnapshot(100L, "desktop", listOf("desktop-0-snap00000000"), listOf("desktop-0-snap00000000"), snapNodes)
            val snapBytes = AccountVaultLedger.encodeSnapshot(snap).encodeToByteArray()
            snapNodes.clear()
            server.addFile(snapshotFileNameOf(snap), opsDir.id, content = snapBytes)

            // Build 1,000 sequential incremental batches (each 1 folder + 99 files = 100,000 additional nodes -> 120,000 total!)
            val incrementalBatches = 1_000
            val filesPerBatch = 99
            var parentId = "desktop-0-snap00000000"
            for (b in 1..incrementalBatches) {
                val fId = "bf_$b"
                val ops = ArrayList<VaultOp>(1 + filesPerBatch)
                ops += VaultOp.UpsertFolder(fId, anchor.id, "BatchFolder_${b.toString().padStart(4, '0')}", createdAt = 100_000L + b)
                for (j in 0 until filesPerBatch) {
                    val sz = 20_000L + j
                    expectedTotalBytes += sz
                    val name = if (b == incrementalBatches && j == filesPerBatch - 1) {
                        "Needle_Final_Episode_9999.mp4"
                    } else {
                        "inc_${b}_$j.mp4"
                    }
                    ops += VaultOp.UpsertFile(
                        nodeId = "be_${b}_$j",
                        parentFolderId = "vdir:$fId",
                        name = name,
                        size = sz,
                        gcid = "GCIDB${b}X$j",
                        createdAt = 200_000L + b * 100L + j,
                    )
                }
                val batch = makeBatch("desktop", b.toLong(), 1_000L + b, listOf(parentId), ops)
                val fileName = "${VaultOpsSync.FILE_PREFIX}${batch.batchId}${VaultOpsSync.FILE_SUFFIX}"
                server.addFile(fileName, opsDir.id, content = AccountVaultLedger.encodeBatch(batch).encodeToByteArray())
                parentId = batch.batchId
            }

            val expectedFolders = snapFolderCount + incrementalBatches // 1,200
            val expectedFiles = snapFolderCount * snapFilesPerFolder + incrementalBatches * filesPerBatch // 118,800
            val expectedNodes = expectedFolders + expectedFiles // 120,000

            // Stage 1 + 2: Cold sync from empty DB under bounded chunking (512 MiB / 256 MiB lowHeap JVM!)
            val syncMark = TimeSource.Monotonic.markNow()
            val http1 = server.httpClient()
            val provider1 = server.provider(makeClient(http1, acct))
            val repo1 = PikoDriveRepository(
                provider1,
                MemoryPreferences(),
                durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDir),
            )
            val sync1 = VaultOpsSync(
                clients = provider1,
                driveRepo = repo1,
                scope = scope,
                enabled = MutableStateFlow(true),
                pushDelayMs = 50_000L,
                compactionThreshold = 50_000, // keep batches intact to verify non-compacted steady-state too
                pullChunkMaxBatches = 64,
                pullChunkMaxBytes = 2L * 1024L * 1024L,
            )
            assertTrue(sync1.syncNow(), "120k-node sync must finish cleanly without OOM")
            val syncElapsedMs = syncMark.elapsedNow().inWholeMilliseconds

            val ledger1 = repo1.vaultLedger!!
            assertEquals(expectedNodes, ledger1.projection.value.activeNodeCount)
            assertEquals(expectedFolders, ledger1.projection.value.activeFolderCount)
            assertEquals(expectedFiles to expectedTotalBytes, ledger1.subtreeUsageOf(anchor.id))
            assertEquals(setOf(anchor.id), ledger1.projection.value.realFoldersWithVault)
            assertTrue("vdir:bf_1000" in repo1.vaultedFolders.first { "vdir:bf_1000" in it })
            assertTrue("vdir:bf_1000" in repo1.fullyVaultedFolders.first { "vdir:bf_1000" in it })
            repo1.durableStore?.close()

            // Stage 3: Cold restart over 120,000-node SQLite DB, browse, search, space query, and re-sync!
            val coldMark = TimeSource.Monotonic.markNow()
            val http2 = server.httpClient()
            val provider2 = server.provider(makeClient(http2, acct))
            val downloadCountAfterRestart = AtomicInteger(0)
            val repo2 = object : PikoDriveRepository(
                provider2,
                MemoryPreferences(),
                durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDir),
            ) {
                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    downloadCountAfterRestart.incrementAndGet()
                    return super.downloadToFile(fileId, destPath)
                }

                override suspend fun readBytes(fileId: String): Result<ByteArray> {
                    downloadCountAfterRestart.incrementAndGet()
                    return super.readBytes(fileId)
                }
            }
            val ledger2 = repo2.vaultLedger!!
            val coldElapsedMs = coldMark.elapsedNow().inWholeMilliseconds

            assertEquals(expectedNodes, ledger2.projection.value.activeNodeCount)
            assertEquals(expectedFolders, ledger2.projection.value.activeFolderCount)
            assertEquals(expectedFiles to expectedTotalBytes, ledger2.subtreeUsageOf(anchor.id))
            assertEquals(filesPerBatch, ledger2.archivedEntriesIn("vdir:bf_1000").size)
            assertEquals("GCIDB1000X0", ledger2.coverOf("vdir:bf_1000"))

            // Streaming SQLite search across 120,000 nodes
            val searchHits = ledger2.searchLocal(
                query = "Needle_Final_Episode_9999",
                parentId = "",
                vaultStars = repo2.vaultStars,
                coverUrlTransform = { it },
                realFolderBreadcrumbs = { listOf("ArchiveRoot") },
            )
            assertEquals(1, searchHits.size)
            assertEquals("Needle_Final_Episode_9999.mp4", searchHits.single().file.name)

            // Space folder query on anchor & deep virtual folder
            val spaceSnap = repo2.observeSpaceFolder("vdir:bf_1000", includeVaulted = true).first()
            assertEquals(filesPerBatch.toLong(), spaceSnap.fileCount)

            // Follow-up sync after cold start must download ZERO files!
            val sync2 = VaultOpsSync(
                clients = provider2,
                driveRepo = repo2,
                scope = scope,
                enabled = MutableStateFlow(true),
                pushDelayMs = 50_000L,
                compactionThreshold = 50_000,
            )
            assertTrue(sync2.syncNow())
            assertEquals(0, downloadCountAfterRestart.get(), "Cold-started synced client must download 0 remote files")

            val rt = Runtime.getRuntime()
            val usedMiB = (rt.totalMemory() - rt.freeMemory()) / (1024L * 1024L)
            val maxMiB = rt.maxMemory() / (1024L * 1024L)
            println(
                "[VaultOpsScaleTest] 120k nodes (20k snap + 1000x100 batches): " +
                    "syncMs=$syncElapsedMs, coldOpenMs=$coldElapsedMs, heap=${usedMiB}/${maxMiB}MiB",
            )

            repo2.durableStore?.close()
        } finally {
            workDir.deleteRecursively()
        }
    }

    @Test
    fun `streaming disk compaction uploads verified snapshot that a fresh device bootstraps cleanly`() = smoke { scope ->
        val workDirA = Files.createTempDirectory("piko-stream-compact-a").toFile()
        val workDirB = Files.createTempDirectory("piko-stream-compact-b").toFile()
        try {
            val acct = "compact-stream@piko.dev"
            val server = FakePikPakServer()
            val anchor = server.addFolder("Media")
            val http = server.httpClient()

            val providerA = server.provider(makeClient(http, acct))
            val snapUploadsA = AtomicInteger(0)
            val repoA = object : PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDirA)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }

                override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                    snapUploadsA.incrementAndGet()
                    val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                    assertEquals(size, bytes.size.toLong(), "Exported snapshot file size must match reported size")
                    server.addFile(name, parentId, content = bytes).id
                }
            }
            val ledgerA = repoA.vaultLedger!!

            // Generate 10 local batches (above compactionThreshold = 8)
            for (i in 1..10) {
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("cf_$i", anchor.id, "Series_$i", 1_000L + i),
                        VaultOp.UpsertFile("ce_${i}_1", "vdir:cf_$i", "ep1.mp4", 5_000L + i, "GCIDC${i}A", source = "https://mypikpak.com/s/VOSERIES$i", createdAt = 2_000L + i),
                        VaultOp.UpsertFile("ce_${i}_2", "vdir:cf_$i", "ep2.mp4", 6_000L + i, "GCIDC${i}B", source = "https://mypikpak.com/s/VOSERIES$i", createdAt = 3_000L + i),
                    ),
                    nowMs = 1_000L + i * 10L,
                ).getOrThrow()
            }

            val syncA = VaultOpsSync(
                clients = providerA,
                driveRepo = repoA,
                scope = scope,
                enabled = MutableStateFlow(true),
                pushDelayMs = 50_000L,
                compactionThreshold = 8,
            )
            assertTrue(syncA.syncNow(), "Device A must push and streaming-compact all 10 batches")
            assertEquals(1, snapUploadsA.get(), "Device A must upload compacted snapshot via streaming uploadFile")
            assertNotNull(ledgerA.checkpointMeta(acct), "Device A must record streaming checkpoint metadata")

            // Fresh Device B downloads the streaming snapshot directly to disk and bootstraps with 0 batch re-reads
            val providerB = server.provider(makeClient(http, acct))
            val batchDownloadsB = AtomicInteger(0)
            val snapDownloadsB = AtomicInteger(0)
            val repoB = object : PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDirB)) {
                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    snapDownloadsB.incrementAndGet()
                    return super.downloadToFile(fileId, destPath)
                }

                override suspend fun readBytes(fileId: String): Result<ByteArray> {
                    batchDownloadsB.incrementAndGet()
                    return super.readBytes(fileId)
                }
            }
            val syncB = VaultOpsSync(providerB, repoB, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100)
            assertTrue(syncB.syncNow())
            assertEquals(1, snapDownloadsB.get(), "Device B must stream-download the compacted snapshot once")
            assertEquals(0, batchDownloadsB.get(), "All 10 batches covered by snapshot; Device B must download 0 op files")

            val ledgerB = repoB.vaultLedger!!
            assertEquals(30, ledgerB.projection.value.activeNodeCount)
            assertEquals(10, ledgerB.projection.value.activeFolderCount)
            assertEquals(ledgerA.subtreeUsageOf(anchor.id), ledgerB.subtreeUsageOf(anchor.id))

            // Second sync on Device B must skip snapshot too
            assertTrue(syncB.syncNow())
            assertEquals(1, snapDownloadsB.get())

            repoA.durableStore?.close()
            repoB.durableStore?.close()
        } finally {
            workDirA.deleteRecursively()
            workDirB.deleteRecursively()
        }
    }

    @Test
    fun `VaultSourceOrganizer groups single-link folders, splits mixed multi-link folders, and replicates cleanly`() = smoke { scope ->
        val workDirA = Files.createTempDirectory("piko-src-org-a").toFile()
        val workDirB = Files.createTempDirectory("piko-src-org-b").toFile()
        try {
            val acct = "organize@piko.dev"
            val server = FakePikPakServer()
            val anchor = server.addFolder("Inbox")
            val http = server.httpClient()

            val providerA = server.provider(makeClient(http, acct))
            val repoA = object : PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDirA)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }
            }
            val ledgerA = repoA.vaultLedger!!

            val shareLink1 = "https://mypikpak.com/s/VOAlpha111"
            val shareLink2 = "https://mypikpak.com/s/VOBeta222"
            val magnetLink = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Anime+Pack+2026"

            ledgerA.applyLocalOps(
                acct,
                listOf(
                    // Homogeneous folder 1 (shareLink1)
                    VaultOp.UpsertFolder("fSolo1", anchor.id, "SoloPack1", 100L),
                    VaultOp.UpsertFile("eSolo1", "vdir:fSolo1", "s1.mp4", 1000L, "G1", source = shareLink1, createdAt = 101L),
                    // Homogeneous folder 2 (magnetLink)
                    VaultOp.UpsertFolder("fSolo2", anchor.id, "SoloPack2", 102L),
                    VaultOp.UpsertFile("eSolo2", "vdir:fSolo2", "m1.mp4", 2000L, "G2", source = magnetLink, createdAt = 103L),
                    // Mixed folder containing 2 homogeneous subtrees + 1 loose file from different links
                    VaultOp.UpsertFolder("fMixed", anchor.id, "SharedNameFolder", 104L),
                    VaultOp.UpsertFolder("fSubA", "vdir:fMixed", "SubFromAlpha", 105L),
                    VaultOp.UpsertFile("eSubA", "vdir:fSubA", "a1.mp4", 3000L, "G3", source = shareLink1, createdAt = 106L),
                    VaultOp.UpsertFolder("fSubB", "vdir:fMixed", "SubFromBeta", 107L),
                    VaultOp.UpsertFile("eSubB", "vdir:fSubB", "b1.mp4", 4000L, "G4", source = shareLink2, createdAt = 108L),
                    VaultOp.UpsertFile("eLooseB", "vdir:fMixed", "loose_beta.mp4", 500L, "G5", source = shareLink2, createdAt = 109L),
                    // Unsourced file directly under anchor must remain untouched
                    VaultOp.UpsertFile("eNoSrc", anchor.id, "manual.mp4", 100L, "G6", source = null, createdAt = 110L),
                ),
                nowMs = 100L,
            ).getOrThrow()

            val plan = VaultSourceOrganizer.planGroupBySource(ledgerA, anchor.id)
            assertTrue(plan.canExecute)
            assertEquals(3, plan.groups.size, "Should detect 3 distinct source links")
            assertEquals(4, plan.wholeFoldersToMove, "fSolo1, fSolo2, fSubA, fSubB move as whole subtrees")
            assertEquals(1, plan.mixedFoldersToSplit, "fMixed must be split recursively")
            assertEquals(1, plan.looseFilesToMove, "eLooseB inside fMixed moves individually")
            assertEquals(1, plan.unsourcedFileCount, "eNoSrc has no source link")

            val outcome = VaultSourceOrganizer.executeGroupBySource(ledgerA, acct, plan, pruneEmptyShells = true).getOrThrow()
            assertEquals(3, outcome.groupCount)
            assertEquals(4, outcome.foldersMoved)
            assertEquals(1, outcome.filesMoved)

            // Verify emptied mixed shell was pruned, unsourced file stayed at anchor, and 3 group folders exist!
            assertFalse(ledgerA.hasVirtualFolder("vdir:fMixed"), "Emptied mixed shell folder should be pruned")
            assertEquals(anchor.id, ledgerA.folderOfEntry("eNoSrc"), "Unsourced file must stay untouched")
            val topFolders = ledgerA.virtualFoldersIn(anchor.id) { "" }
            assertEquals(3, topFolders.size, "Anchor should now contain 3 link-grouped folders")
            assertTrue(topFolders.any { it.name.contains("VOAlpha111") })
            assertTrue(topFolders.any { it.name.contains("VOBeta222") })
            assertTrue(topFolders.any { it.name == "Anime Pack 2026" })

            // Verify total file count & bytes under anchor are 100% preserved!
            assertEquals(6 to 10_600L, ledgerA.subtreeUsageOf(anchor.id))

            // Idempotency: planning again must report nothing left to organize!
            val planAgain = VaultSourceOrganizer.planGroupBySource(ledgerA, anchor.id)
            assertFalse(planAgain.canExecute, "Second run must be a no-op")
            assertEquals(3, planAgain.alreadyOrganizedFolderCount)

            // Sync to Device B and confirm identical grouped hierarchy!
            val syncA = VaultOpsSync(providerA, repoA, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100)
            assertTrue(syncA.syncNow())
            val providerB = server.provider(makeClient(http, acct))
            val repoB = PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDirB))
            val syncB = VaultOpsSync(providerB, repoB, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100)
            assertTrue(syncB.syncNow())
            assertEquals(
                ledgerA.activeNodesSnapshot().mapValues { (_, n) -> Triple(n.name, n.parentFolderId, n.isFolder) },
                repoB.vaultLedger!!.activeNodesSnapshot().mapValues { (_, n) -> Triple(n.name, n.parentFolderId, n.isFolder) },
            )

            repoA.durableStore?.close()
            repoB.durableStore?.close()
        } finally {
            workDirA.deleteRecursively()
            workDirB.deleteRecursively()
        }
    }

    @Test
    fun `VaultShareIncrementalSync appends new share files, remembers passcode, preserves deleted old files, and replicates`() = smoke { scope ->
        val workDirA = Files.createTempDirectory("piko-share-inc-a").toFile()
        val workDirB = Files.createTempDirectory("piko-share-inc-b").toFile()
        try {
            val acct = "incsync@piko.dev"
            val server = FakePikPakServer()
            val anchor = server.addFolder("Updates")
            val http = server.httpClient()

            val providerA = server.provider(makeClient(http, acct))
            val repoA = object : PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDirA)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }
            }
            val ledgerA = repoA.vaultLedger!!
            val shareId = "VOUpdate999"
            val shareUrl = "https://mypikpak.com/s/$shareId"

            // Local already has SeriesRoot with Episode1 (later deleted remotely!) and Episode2 (renamed locally!).
            ledgerA.applyLocalOps(
                acct,
                listOf(
                    VaultOp.UpsertFolder("fRoot", anchor.id, "SeriesRoot", 100L),
                    VaultOp.UpsertFolder("fS1", "vdir:fRoot", "Season1", 101L),
                    VaultOp.UpsertFile("eOld1", "vdir:fS1", "ep01_deleted_remotely.mp4", 1_000L, "GCID_OLD1", source = shareUrl, createdAt = 102L),
                    VaultOp.UpsertFile("eRenamed2", "vdir:fS1", "ep02_my_custom_name.mp4", 2_000L, "GCID_EP2", source = shareUrl, createdAt = 103L),
                    // A magnet file in the same folder must be ignored by share discovery.
                    VaultOp.UpsertFile("eMag", "vdir:fRoot", "extra.mkv", 500L, "GCID_MAG", source = "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", createdAt = 104L),
                ),
                nowMs = 100L,
            ).getOrThrow()

            // Discover PikPak share link cleanly.
            val discovered = VaultShareIncrementalSync.discoverShareSources(ledgerA, "vdir:fRoot")
            assertEquals(1, discovered.size)
            assertEquals(shareId, discovered[0].shareId)
            assertEquals(2, discovered[0].existingFileCount)
            assertEquals("", discovered[0].savedPassCode)

            // Fake live share requiring passcode "8888", with single root folder "SeriesRoot":
            // - Season1 now has ep02 (same GCID_EP2 -> skip!) + ep03 (new!) (ep01 was removed remotely -> must NOT be deleted locally!)
            // - Season2 is a brand-new subfolder with ep04 (new!)
            // - EmptyNewDir has 0 files (must NOT be lazily created!)
            val fakeShare = object : ShareTreeDataSource {
                private val byParent = mapOf(
                    "" to listOf(
                        FileStat(kind = FileKind.FOLDER, id = "rRoot", parentId = "", name = "SeriesRoot"),
                    ),
                    "rRoot" to listOf(
                        FileStat(kind = FileKind.FOLDER, id = "rS1", parentId = "rRoot", name = "Season1"),
                        FileStat(kind = FileKind.FOLDER, id = "rS2", parentId = "rRoot", name = "Season2"),
                        FileStat(kind = FileKind.FOLDER, id = "rEmpty", parentId = "rRoot", name = "EmptyNewDir"),
                    ),
                    "rS1" to listOf(
                        FileStat(kind = FileKind.FILE, id = "rf2", parentId = "rS1", name = "ep02.mp4", size = "2000", hash = "GCID_EP2"),
                        FileStat(kind = FileKind.FILE, id = "rf3", parentId = "rS1", name = "ep03_new.mp4", size = "3000", hash = "GCID_EP3"),
                    ),
                    "rS2" to listOf(
                        FileStat(kind = FileKind.FILE, id = "rf4", parentId = "rS2", name = "ep04_new.mp4", size = "4000", hash = "GCID_EP4"),
                    ),
                    "rEmpty" to emptyList(),
                )

                override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> = runCatching {
                    if (passCode != "8888") {
                        throw ShareUnavailableException(shareId, ShareStatus.PASS_CODE_ERROR, "passcode required")
                    }
                    ShareInfo(
                        shareStatus = ShareStatus.OK,
                        passCodeToken = "TOK8888",
                        title = "SeriesRoot",
                        fileNum = "1",
                        files = byParent[""].orEmpty(),
                        nextPageToken = "",
                    )
                }

                override suspend fun shareFolderPage(
                    shareId: String,
                    passCodeToken: String,
                    parentId: String,
                    pageToken: String,
                ): Result<ShareFolderPage> = Result.success(ShareFolderPage(files = byParent[parentId].orEmpty(), nextPageToken = ""))

                override suspend fun restoreFromShare(shareId: String, passCodeToken: String, fileIds: List<String>, toParentId: String, ancestorIds: List<String>) =
                    Result.failure<Unit>(UnsupportedOperationException())

                override suspend fun createFolder(parentId: String, name: String) =
                    Result.failure<String>(UnsupportedOperationException())
            }

            // 1. Without passcode -> fails with ShareUnavailableException(needsPassCode = true).
            val missingCodeRes = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledgerA,
                account = acct,
                dataSource = fakeShare,
                targetFolderId = "vdir:fRoot",
                targetFolderName = "SeriesRoot",
                shareId = shareId,
                passCode = "",
            )
            assertTrue(missingCodeRes.isFailure)
            assertTrue((missingCodeRes.exceptionOrNull() as? ShareUnavailableException)?.needsPassCode == true)

            // 2. With passcode "8888" -> succeeds, remembers passcode, aligns single root without double nesting!
            val outcome1 = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledgerA,
                account = acct,
                dataSource = fakeShare,
                targetFolderId = "vdir:fRoot",
                targetFolderName = "SeriesRoot",
                shareId = shareId,
                passCode = "8888",
            ).getOrThrow()
            assertEquals(2, outcome1.addedFiles, "Only ep03 and ep04 are new")
            assertEquals(1, outcome1.addedFolders, "Only Season2 should be created (Season1 existed; EmptyNewDir skipped)")
            assertEquals(1, outcome1.skippedFiles, "ep02 matched by GCID+size despite local rename")
            assertEquals("8888", ledgerA.getSharePassCode(shareId), "Passcode must be persisted in SQLite")

            // Verify no double nesting, append-only preservation, and empty folder not created!
            val topSubfolders = ledgerA.virtualFoldersIn("vdir:fRoot") { "" }.map { it.name }.toSet()
            assertEquals(setOf("Season1", "Season2"), topSubfolders)
            assertEquals("vdir:fS1", ledgerA.folderOfEntry("eOld1"), "Old remotely-deleted file must stay preserved")
            assertEquals(5 to 10_500L, ledgerA.subtreeUsageOf("vdir:fRoot"))

            // 3. Second run with BLANK passCode automatically uses remembered "8888" and is a clean no-op!
            val outcome2 = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledgerA,
                account = acct,
                dataSource = fakeShare,
                targetFolderId = "vdir:fRoot",
                targetFolderName = "SeriesRoot",
                shareId = shareId,
                passCode = "",
            ).getOrThrow()
            assertEquals(0, outcome2.addedFiles)
            assertEquals(0, outcome2.addedFolders)
            assertEquals(3, outcome2.skippedFiles)

            // 4. Replicate to Device B via VaultOpsSync and confirm identical hierarchy!
            val syncA = VaultOpsSync(providerA, repoA, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100)
            assertTrue(syncA.syncNow())
            val providerB = server.provider(makeClient(http, acct))
            val repoB = PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDirB))
            val syncB = VaultOpsSync(providerB, repoB, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100)
            assertTrue(syncB.syncNow())
            assertEquals(
                ledgerA.activeNodesSnapshot().mapValues { (_, n) -> Triple(n.name, n.parentFolderId, n.isFolder) },
                repoB.vaultLedger!!.activeNodesSnapshot().mapValues { (_, n) -> Triple(n.name, n.parentFolderId, n.isFolder) },
            )

            repoA.durableStore?.close()
            repoB.durableStore?.close()
        } finally {
            workDirA.deleteRecursively()
            workDirB.deleteRecursively()
        }
    }

    @Test
    fun `VaultShareIncrementalSync fast updates jump directly to changed folders without crawling unchanged tree`() = smoke { scope ->
        val workDir = Files.createTempDirectory("piko-share-fast").toFile()
        try {
            val acct = "fastsync@piko.dev"
            val server = FakePikPakServer()
            val anchor = server.addFolder("FastRoot")
            val http = server.httpClient()
            val provider = server.provider(makeClient(http, acct))
            val repo = PikoDriveRepository(provider, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDir))
            val ledger = repo.vaultLedger!!
            val shareId = "VOFast100"
            val shareUrl = "https://mypikpak.com/s/$shareId"

            // Local already has 100 folders ("Dir_1".."Dir_100"), each with 1 old file.
            val initOps = ArrayList<VaultOp>()
            initOps += VaultOp.UpsertFolder("fShare", anchor.id, "BigShare", 10L)
            for (i in 1..100) {
                initOps += VaultOp.UpsertFolder("fDir$i", "vdir:fShare", "Dir_$i", 10L + i)
                initOps += VaultOp.UpsertFile("eOld$i", "vdir:fDir$i", "old_$i.mp4", 1_000L, "GCID_OLD_$i", source = shareUrl, createdAt = 200L + i)
            }
            ledger.applyLocalOps(acct, initOps, nowMs = 500L).getOrThrow()

            // Remote share has 100 folders, but ONLY Dir_42 was updated with 1 new file + 1 brand-new subfolder NewDrop/drop.mp4.
            val byParent = HashMap<String, MutableList<FileStat>>()
            val rootChildren = ArrayList<FileStat>()
            for (i in 1..100) {
                val id = "rDir$i"
                rootChildren += FileStat(kind = FileKind.FOLDER, id = id, parentId = "rShare", name = "Dir_$i")
                val files = mutableListOf(
                    FileStat(kind = FileKind.FILE, id = "rfOld$i", parentId = id, name = "old_$i.mp4", size = "1000", hash = "GCID_OLD_$i"),
                )
                if (i == 42) {
                    files += FileStat(kind = FileKind.FILE, id = "rfNew42", parentId = id, name = "new_42.mp4", size = "2000", hash = "GCID_NEW_42")
                    files += FileStat(kind = FileKind.FOLDER, id = "rNewDrop", parentId = id, name = "NewDrop")
                }
                if (i == 7) {
                    files += FileStat(kind = FileKind.FILE, id = "rfNew7", parentId = id, name = "scoped_7.mp4", size = "3000", hash = "GCID_NEW_7")
                }
                byParent[id] = files
            }
            byParent["rNewDrop"] = mutableListOf(
                FileStat(kind = FileKind.FILE, id = "rfDrop1", parentId = "rNewDrop", name = "drop.mp4", size = "4000", hash = "GCID_DROP_1"),
            )
            byParent[""] = mutableListOf(FileStat(kind = FileKind.FOLDER, id = "rShare", parentId = "", name = "BigShare"))
            byParent["rShare"] = rootChildren

            val listedFolderIds = Collections.synchronizedList(mutableListOf<String>())
            val fakeShare = object : ShareTreeDataSource {
                override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> = Result.success(
                    ShareInfo(
                        shareStatus = ShareStatus.OK,
                        passCodeToken = "TOK",
                        title = "BigShare",
                        fileNum = "1",
                        files = byParent[""].orEmpty(),
                        nextPageToken = "",
                        isFollow = true,
                    ),
                )

                override suspend fun shareFolderPage(
                    shareId: String,
                    passCodeToken: String,
                    parentId: String,
                    pageToken: String,
                ): Result<ShareFolderPage> {
                    listedFolderIds += parentId
                    return Result.success(ShareFolderPage(files = byParent[parentId].orEmpty(), nextPageToken = ""))
                }

                override suspend fun shareUpdatesForShare(
                    shareId: String,
                    pageToken: String,
                    pageSize: Int,
                ): Result<ShareUpdateListPage> = Result.success(
                    ShareUpdateListPage(
                        code = 0,
                        records = listOf(
                            ShareUpdateRecord(
                                autoId = 5001L,
                                shareId = shareId,
                                shareTitle = "BigShare",
                                fileCount = 2,
                                fileIds = "rfNew42,rNewDrop",
                                folderName = "Dir_42",
                                // Simulate PikPak including owner's private parent path + leaf file name!
                                folderPath = "/OwnerPrivateRoot/BigShare/Dir_42/new_42.mp4",
                            ),
                        ),
                        nextPageToken = "",
                    ),
                )

                override suspend fun restoreFromShare(shareId: String, passCodeToken: String, fileIds: List<String>, toParentId: String, ancestorIds: List<String>) =
                    Result.failure<Unit>(UnsupportedOperationException())

                override suspend fun createFolder(parentId: String, name: String) =
                    Result.failure<String>(UnsupportedOperationException())
            }

            // 1. FAST_UPDATES must jump directly to Dir_42 + NewDrop without listing the other 99 folders!
            val fastOutcome = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledger,
                account = acct,
                dataSource = fakeShare,
                targetFolderId = "vdir:fShare",
                targetFolderName = "BigShare",
                shareId = shareId,
                mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
            ).getOrThrow()

            assertEquals(VaultShareIncrementalSync.SyncMode.FAST_UPDATES, fastOutcome.usedMode)
            assertEquals(2, fastOutcome.addedFiles, "Should add new_42.mp4 and NewDrop/drop.mp4")
            assertEquals(1, fastOutcome.addedFolders, "Should lazily create NewDrop")
            assertTrue(fastOutcome.foldersScanned <= 3, "Must NOT crawl all 100 folders; scanned=${fastOutcome.foldersScanned}")
            assertTrue("rDir1" !in listedFolderIds && "rDir99" !in listedFolderIds, "Unchanged folders must never be listed")
            assertEquals(5001L, ledger.getShareSyncCursor(shareId, "vdir:fShare"))

            // 2. Second FAST_UPDATES run hits cursor 5001L and scans 0 folders!
            listedFolderIds.clear()
            val secondFast = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledger,
                account = acct,
                dataSource = fakeShare,
                targetFolderId = "vdir:fShare",
                targetFolderName = "BigShare",
                shareId = shareId,
                mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                fallbackToFullScanIfNoFeed = false,
            ).getOrThrow()
            assertEquals(0, secondFast.addedFiles)
            assertEquals(0, secondFast.foldersScanned)
            assertTrue(listedFolderIds.isEmpty(), "Cursor-caught-up fast sync should make zero folder listings")

            // 3. Scoped subfolder sync on Dir_7 only scans Dir_7!
            listedFolderIds.clear()
            val scoped = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledger,
                account = acct,
                dataSource = fakeShare,
                targetFolderId = "vdir:fShare",
                targetFolderName = "BigShare",
                shareId = shareId,
                selectedRootFolderIds = setOf("rDir7"),
            ).getOrThrow()
            assertEquals(1, scoped.addedFiles)
            assertEquals(1, scoped.foldersScanned)
            assertTrue("rDir7" in listedFolderIds && "rDir8" !in listedFolderIds)

            // 4. Verify timestamp parser covers ISO, space-separated, and Unix epoch seconds/millis.
            assertEquals(1735392000000L, VaultShareIncrementalSync.parseTimestampMillis("1735392000"))
            assertEquals(1735392000123L, VaultShareIncrementalSync.parseTimestampMillis("1735392000123"))
            assertNotNull(VaultShareIncrementalSync.parseTimestampMillis("2026-12-28 12:34:56"))
            assertNotNull(VaultShareIncrementalSync.parseTimestampMillis("2026-12-28T12:34:56Z"))

            // 5. Verify discoverShareSources returns latestLocalCreatedAtMs and dead-format breaker aborts early.
            val discovered = VaultShareIncrementalSync.discoverShareSources(ledger, "vdir:fShare")
            assertEquals(1, discovered.size)
            assertTrue((discovered[0].latestLocalCreatedAtMs ?: 0L) > 0L)

            val deadShareId = "DeadPrefixShare99"
            var deadRootListCalls = 0
            val deadSource = object : dev.piko.shared.state.ShareTreeDataSource {
                override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> =
                    Result.success(
                        ShareInfo(
                            shareStatus = ShareStatus.OK,
                            passCodeToken = "tok",
                            title = "DeadShare",
                            fileNum = "1",
                            files = listOf(FileStat(kind = FileKind.FOLDER, id = "rRoot", parentId = "", name = "RealFolder")),
                            nextPageToken = "",
                            isFollow = true,
                        ),
                    )

                override suspend fun shareFolderPage(
                    shareId: String,
                    passCodeToken: String,
                    parentId: String,
                    pageToken: String,
                ): Result<ShareFolderPage> {
                    deadRootListCalls++
                    return Result.success(ShareFolderPage(files = emptyList(), nextPageToken = ""))
                }

                override suspend fun shareUpdatesForShare(
                    shareId: String,
                    pageToken: String,
                    pageSize: Int,
                ): Result<ShareUpdateListPage> = Result.success(
                    ShareUpdateListPage(
                        code = 0,
                        records = (1..100).map { i ->
                            ShareUpdateRecord(
                                autoId = 1000L + i,
                                shareId = shareId,
                                shareTitle = "DeadShare",
                                folderPath = "/UnrelatedOwnerPrefix/MissingDir_$i",
                                folderName = "MissingDir_$i",
                            )
                        },
                        nextPageToken = "",
                    ),
                )

                override suspend fun restoreFromShare(
                    shareId: String,
                    passCodeToken: String,
                    fileIds: List<String>,
                    toParentId: String,
                    ancestorIds: List<String>,
                ): Result<Unit> = Result.success(Unit)

                override suspend fun createFolder(parentId: String, name: String): Result<String> =
                    Result.success("stub-$name")
            }
            val sharedSkeleton = VaultShareIncrementalSync.preloadFolderSkeleton(ledger, "vdir:fShare")
            val deadOutcome = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledger,
                account = acct,
                dataSource = deadSource,
                targetFolderId = "vdir:fShare",
                targetFolderName = "BigShare",
                shareId = deadShareId,
                mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                fallbackToFullScanIfNoFeed = false,
                preloadedFolderSkeleton = sharedSkeleton,
                preloadedLatestFileCreatedAtMs = null,
                usePreloadedLatestFileCreatedAt = true,
            ).getOrThrow()
            assertEquals(0, deadOutcome.foldersScanned)
            assertEquals(100, deadOutcome.fastPathUnresolvedCount)
            assertTrue(deadRootListCalls <= 2, "Dead-format circuit breaker should avoid extra API calls (got $deadRootListCalls)")

            // 6. Verify real PikPak ID-path format ("/<rootId>/<dirId>" + display folderName + empty record
            //    timestamps) resolves with 0 extra folder listings during resolution and prunes old unchanged
            //    historical folders on first run via FileStat.modifiedTime while keeping recent & brand-new folders!
            val idShareId = "IdPathRealShare77"
            val idRoot = "VN1234567890abcdef12345678"
            val idOldDir = "VN1111111111aaaaaa11111111"
            val idRecentDir = "VN2222222222bbbbbb22222222"
            val idBrandNewDir = "VN3333333333cccccc33333333"
            // Seed local existing folders (OldDir + RecentDir) with createdAt = 2026-12-20T00:00:00Z
            val localSaveMs = kotlin.time.Instant.parse("2026-12-20T00:00:00Z").toEpochMilliseconds()
            ledger.applyLocalOps(
                acct,
                listOf(
                    VaultOp.UpsertFolder("fOld", "vdir:fShare", "OldDir", localSaveMs),
                    VaultOp.UpsertFile("flOld", "vdir:fOld", "old.mp4", 100L, "GCID_OLD_1", "https://mypikpak.com/s/$idShareId", createdAt = localSaveMs),
                    VaultOp.UpsertFolder("fRec", "vdir:fShare", "RecentDir", localSaveMs),
                    VaultOp.UpsertFile("flRec", "vdir:fRec", "rec_old.mp4", 100L, "GCID_REC_OLD", "https://mypikpak.com/s/$idShareId", createdAt = localSaveMs),
                ),
                nowMs = localSaveMs,
            ).getOrThrow()

            val idListed = Collections.synchronizedList(mutableListOf<String>())
            val idSource = object : dev.piko.shared.state.ShareTreeDataSource {
                override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> =
                    Result.success(
                        ShareInfo(
                            shareStatus = ShareStatus.OK,
                            passCodeToken = "tok",
                            title = "BigShare",
                            fileNum = "1",
                            files = listOf(FileStat(kind = FileKind.FOLDER, id = idRoot, parentId = "", name = "BigShare")),
                            nextPageToken = "",
                            isFollow = true,
                        ),
                    )

                override suspend fun shareFolderPage(
                    shareId: String,
                    passCodeToken: String,
                    parentId: String,
                    pageToken: String,
                ): Result<ShareFolderPage> {
                    idListed += parentId
                    val files = when (parentId) {
                        idRoot -> listOf(
                            FileStat(kind = FileKind.FOLDER, id = idOldDir, parentId = idRoot, name = "OldDir", modifiedTime = "2026-11-01T00:00:00Z"),
                            FileStat(kind = FileKind.FOLDER, id = idRecentDir, parentId = idRoot, name = "RecentDir", modifiedTime = "2026-12-27T00:00:00Z"),
                            FileStat(kind = FileKind.FOLDER, id = idBrandNewDir, parentId = idRoot, name = "BrandNewDir", modifiedTime = "2026-10-01T00:00:00Z"),
                        )
                        idRecentDir -> listOf(
                            FileStat(kind = FileKind.FILE, id = "fRecNew", parentId = idRecentDir, name = "rec_new.mp4", size = "500", hash = "GCID_REC_NEW"),
                        )
                        idBrandNewDir -> listOf(
                            FileStat(kind = FileKind.FILE, id = "fBrandNew", parentId = idBrandNewDir, name = "brand_new.mp4", size = "600", hash = "GCID_BRAND_NEW"),
                        )
                        else -> emptyList()
                    }
                    return Result.success(ShareFolderPage(files = files, nextPageToken = ""))
                }

                override suspend fun shareUpdatesForShare(
                    shareId: String,
                    pageToken: String,
                    pageSize: Int,
                ): Result<ShareUpdateListPage> = Result.success(
                    ShareUpdateListPage(
                        code = 0,
                        records = listOf(
                            ShareUpdateRecord(autoId = 9003L, shareId = shareId, folderPath = "/$idRoot/$idBrandNewDir", folderName = "BrandNewDir display title"),
                            ShareUpdateRecord(autoId = 9002L, shareId = shareId, folderPath = "/$idRoot/$idRecentDir", folderName = "RecentDir display title"),
                            ShareUpdateRecord(autoId = 9001L, shareId = shareId, folderPath = "/$idRoot/$idOldDir", folderName = "OldDir display title"),
                        ),
                        nextPageToken = "",
                    ),
                )

                override suspend fun restoreFromShare(
                    shareId: String,
                    passCodeToken: String,
                    fileIds: List<String>,
                    toParentId: String,
                    ancestorIds: List<String>,
                ): Result<Unit> = Result.success(Unit)

                override suspend fun createFolder(parentId: String, name: String): Result<String> =
                    Result.success("stub-$name")
            }

            val idOutcome = VaultShareIncrementalSync.syncShareIntoFolder(
                ledger = ledger,
                account = acct,
                dataSource = idSource,
                targetFolderId = "vdir:fShare",
                targetFolderName = "BigShare",
                shareId = idShareId,
                mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                fallbackToFullScanIfNoFeed = false,
            ).getOrThrow()
            assertEquals(2, idOutcome.addedFiles, "Should add files from recent + brand-new folders")
            assertEquals(2, idOutcome.foldersScanned, "Should scan ONLY recent + brand-new folders, skipping old unchanged folder")
            assertTrue(idOldDir !in idListed, "Old unchanged folder should NOT be listed (got $idListed)")
            assertEquals(1, idListed.count { it == idRecentDir }, "Recent folder should be listed once (not twice during path resolution)")

            repo.durableStore?.close()
        } finally {
            workDir.deleteRecursively()
        }
    }

    @Test
    fun shareSyncCursorSyncReplicatesMonotonicallyAcrossDevices() = smoke { scope ->
        val workA = Files.createTempDirectory("piko-cursor-sync-a").toFile()
        val workB = Files.createTempDirectory("piko-cursor-sync-b").toFile()
        try {
            val server = FakePikPakServer()
            val acct = "cursor-sync@piko.dev"
            val http = server.httpClient()
            val providerA = server.provider(makeClient(http, acct))
            val providerB = server.provider(makeClient(http, acct))
            val repoA = PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workA))
            val repoB = PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workB))
            val ledgerA = requireNotNull(repoA.vaultLedger)
            val ledgerB = requireNotNull(repoB.vaultLedger)
            // Initialize both ledgers for `acct`.
            ledgerA.applyLocalOps(acct, emptyList(), nowMs = 1L).getOrThrow()
            ledgerB.applyLocalOps(acct, emptyList(), nowMs = 1L).getOrThrow()
            assertTrue(ledgerA.awaitReady(acct))
            assertTrue(ledgerB.awaitReady(acct))

            var cloudPayload: String? = null
            val fakeRemote = object : dev.piko.shared.sync.RemoteSettingsStore {
                override suspend fun read(account: String): String? = cloudPayload
                override suspend fun write(account: String, content: String, timestampMillis: Long) {
                    cloudPayload = content
                }
            }

            try {
                val syncA = dev.piko.shared.sync.ShareSyncCursorSync(providerA, repoA, fakeRemote, scope, MutableStateFlow(true))
                val syncB = dev.piko.shared.sync.ShareSyncCursorSync(providerB, repoB, fakeRemote, scope, MutableStateFlow(true))

                // Device A saves two cursors + updateTimes and pushes to cloud.
                ledgerA.saveShareSyncCursor("SH1", "vdir:f1", 100L)
                ledgerA.saveShareSyncCursor("SH2", "vdir:f1", 200L)
                ledgerA.saveShareSyncUpdateTime("SH1", "vdir:f1", "2026-12-28T10:00:00Z")
                // Monotonic guard: saving a lower autoId or older timestamp must not regress!
                ledgerA.saveShareSyncCursor("SH1", "vdir:f1", 50L)
                ledgerA.saveShareSyncUpdateTime("SH1", "vdir:f1", "2026-12-27T10:00:00Z")
                assertEquals(100L, ledgerA.getShareSyncCursor("SH1", "vdir:f1"))
                assertEquals("2026-12-28T10:00:00Z", ledgerA.getShareSyncUpdateTime("SH1", "vdir:f1"))

                assertTrue(syncA.syncNow())
                assertNotNull(cloudPayload)

                // Device B has a higher cursor & newer updateTime for SH1 and a brand-new SH3; syncing merges max(A, B) and pushes!
                ledgerB.saveShareSyncCursor("SH1", "vdir:f1", 150L)
                ledgerB.saveShareSyncUpdateTime("SH1", "vdir:f1", "2026-12-28T12:00:00Z")
                ledgerB.saveShareSyncCursor("SH3", "vdir:f2", 300L)
                ledgerB.saveShareSyncUpdateTime("SH3", "vdir:f2", "2026-12-28T09:00:00Z")
                assertTrue(syncB.syncNow())
                assertEquals(150L, ledgerB.getShareSyncCursor("SH1", "vdir:f1"))
                assertEquals(200L, ledgerB.getShareSyncCursor("SH2", "vdir:f1"))
                assertEquals(300L, ledgerB.getShareSyncCursor("SH3", "vdir:f2"))
                assertEquals("2026-12-28T12:00:00Z", ledgerB.getShareSyncUpdateTime("SH1", "vdir:f1"))

                // Device A pulls back the merged cloud state -> gets SH1=150, newer updateTime, and SH3=300!
                assertTrue(syncA.syncNow())
                assertEquals(150L, ledgerA.getShareSyncCursor("SH1", "vdir:f1"))
                assertEquals(200L, ledgerA.getShareSyncCursor("SH2", "vdir:f1"))
                assertEquals(300L, ledgerA.getShareSyncCursor("SH3", "vdir:f2"))
                assertEquals("2026-12-28T12:00:00Z", ledgerA.getShareSyncUpdateTime("SH1", "vdir:f1"))
                assertEquals("2026-12-28T09:00:00Z", ledgerA.getShareSyncUpdateTime("SH3", "vdir:f2"))

                // Future unsupported version in cloud must not be overwritten!
                cloudPayload = """{"version":99,"cursors":{"SH1:vdir:f1":999}}"""
                assertTrue(syncA.syncNow())
                assertTrue(cloudPayload!!.contains("\"version\":99"))

                // Verify empty virtual folders are NOT reported as gone, and VaultSourceOrganizer prunes
                // empty duplicate group shells while preserving the canonical non-empty sibling.
                val anchor = server.addFolder("PackFromShared")
                val shareIdDup = "VOH96DupTest01"
                val groupFolderName = VaultSourceOrganizer.normalizeSourceLink("https://mypikpak.com/s/$shareIdDup").baseName
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("dupEmpty", anchor.id, groupFolderName, 10L),
                        VaultOp.UpsertFolder("dupReal", anchor.id, groupFolderName, 20L),
                        VaultOp.UpsertFile("fReal1", "vdir:dupReal", "clip.mp4", 1024L, "GCID_DUP_1", "https://mypikpak.com/s/$shareIdDup", createdAt = 30L),
                    ),
                    nowMs = 40L,
                ).getOrThrow()
                assertFalse(repoA.isFolderGone("vdir:dupEmpty"), "Empty active virtual folder must not be reported as gone")
                val dupPlan = VaultSourceOrganizer.planGroupBySource(ledgerA, anchor.id)
                assertEquals(1, dupPlan.emptyDuplicateShellCount)
                assertTrue(dupPlan.canExecute)
                VaultSourceOrganizer.executeGroupBySource(ledgerA, acct, dupPlan, nowMs = 50L, pruneEmptyShells = true).getOrThrow()
                assertTrue(repoA.isFolderGone("vdir:dupEmpty"), "Deleted duplicate shell should now be reported as gone")
                assertFalse(repoA.isFolderGone("vdir:dupReal"), "Canonical non-empty group folder must remain active")

                // Verify ascending review/all catches trailing autoId > cursor, global shareUpdates()
                // fallback rescues timed-out review/all, and seen-newIds avoids re-scanning stale newIds.
                val ascShareId = "AscOrderShare88"
                val rRoot = "VN9999999999aaaaaa00000001"
                val rOld = "VN9999999999aaaaaa00000002"
                val rNew = "VN9999999999aaaaaa00000003"
                val rFallback = "VN9999999999aaaaaa00000004"
                ledgerA.saveShareSyncCursor(ascShareId, anchor.id, 600L)
                var failPerShareFeed = false
                val ascListed = Collections.synchronizedList(mutableListOf<String>())
                val ascSource = object : dev.piko.shared.state.ShareTreeDataSource {
                    override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> =
                        Result.success(
                            ShareInfo(
                                shareStatus = ShareStatus.OK,
                                passCodeToken = "tok",
                                title = "AscShare",
                                fileNum = "1",
                                files = listOf(FileStat(kind = FileKind.FOLDER, id = rRoot, parentId = "", name = "AscShare")),
                                nextPageToken = "",
                                isFollow = true,
                                newIds = listOf(rOld),
                            ),
                        )

                    override suspend fun shareFolderPage(
                        shareId: String,
                        passCodeToken: String,
                        parentId: String,
                        pageToken: String,
                    ): Result<ShareFolderPage> {
                        ascListed += parentId
                        val files = when (parentId) {
                            rRoot -> listOf(
                                FileStat(kind = FileKind.FOLDER, id = rOld, parentId = rRoot, name = "OldSub"),
                                FileStat(kind = FileKind.FOLDER, id = rNew, parentId = rRoot, name = "NewSub"),
                                FileStat(kind = FileKind.FOLDER, id = rFallback, parentId = rRoot, name = "FallbackSub"),
                            )
                            rNew -> listOf(
                                FileStat(kind = FileKind.FILE, id = "fAscNew", parentId = rNew, name = "asc_new.mp4", size = "777", hash = "GCID_ASC_NEW"),
                            )
                            rFallback -> listOf(
                                FileStat(kind = FileKind.FILE, id = "fFbNew", parentId = rFallback, name = "fb_new.mp4", size = "888", hash = "GCID_FB_NEW"),
                            )
                            else -> emptyList()
                        }
                        return Result.success(ShareFolderPage(files = files, nextPageToken = ""))
                    }

                    override suspend fun shareUpdatesForShare(
                        shareId: String,
                        pageToken: String,
                        pageSize: Int,
                    ): Result<ShareUpdateListPage> {
                        if (failPerShareFeed) return Result.failure(RuntimeException("Socket timeout"))
                        // Ascending order: oldest (500) -> cursor (600) -> brand-new trailing record (700)!
                        return Result.success(
                            ShareUpdateListPage(
                                code = 0,
                                records = listOf(
                                    ShareUpdateRecord(autoId = 500L, shareId = shareId, folderPath = "/$rRoot/$rOld", folderName = "OldSub"),
                                    ShareUpdateRecord(autoId = 600L, shareId = shareId, folderPath = "/$rRoot/$rOld", folderName = "OldSub"),
                                    ShareUpdateRecord(autoId = 700L, shareId = shareId, folderPath = "/$rRoot/$rNew", folderName = "NewSub"),
                                ),
                                nextPageToken = "",
                            ),
                        )
                    }

                    override suspend fun shareUpdates(pageToken: String, pageSize: Int): Result<ShareUpdateListPage> =
                        Result.success(
                            ShareUpdateListPage(
                                code = 0,
                                records = listOf(
                                    ShareUpdateRecord(autoId = 800L, shareId = ascShareId, folderPath = "/$rRoot/$rFallback", folderName = "FallbackSub"),
                                ),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun restoreFromShare(
                        shareId: String,
                        passCodeToken: String,
                        fileIds: List<String>,
                        toParentId: String,
                        ancestorIds: List<String>,
                    ): Result<Unit> = Result.success(Unit)

                    override suspend fun createFolder(parentId: String, name: String): Result<String> =
                        Result.success("stub-$name")
                }

                // 1) Ascending page catches trailing autoId=700 even though 500 <= cursor(600) came first!
                val ascOut1 = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = ascSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackFromShared",
                    shareId = ascShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                ).getOrThrow()
                assertEquals(1, ascOut1.addedFiles, "Ascending feed must capture trailing autoId=700")
                assertEquals(700L, ledgerA.getShareSyncCursor(ascShareId, anchor.id))

                // 2) Second run with same stale newIds=[rOld] and no new autoId -> 0 folders scanned!
                ascListed.clear()
                val ascOut2 = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = ascSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackFromShared",
                    shareId = ascShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                ).getOrThrow()
                assertEquals(0, ascOut2.foldersScanned, "Stale newIds should not trigger redundant re-scan")
                assertTrue(ascListed.isEmpty(), "Caught-up sync with stale newIds should make zero folder listings")

                // 3) Per-share review/all timeout -> global shareUpdates() fallback catches autoId=800!
                failPerShareFeed = true
                val ascOut3 = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = ascSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackFromShared",
                    shareId = ascShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                ).getOrThrow()
                assertEquals(1, ascOut3.addedFiles, "Global shareUpdates() fallback should rescue timed-out review/all")
                assertEquals(800L, ledgerA.getShareSyncCursor(ascShareId, anchor.id))

                // 4) FollowedShare.shareUpdateTime fast pre-check skips shareInfo + review/all completely
                //    when unchanged (0 API calls), wakes up when shareUpdateTime advances, and cuts off
                //    hanging review/all pages via feedPageTimeoutMs -> global fallback!
                val utShareId = "UpdateTimeSkipShare99"
                val utRoot = "VN8888888888bbbbbb00000001"
                val utDir1 = "VN8888888888bbbbbb00000002"
                val utDir2 = "VN8888888888bbbbbb00000003"
                var currentRemoteUpdateTime = "2026-12-28T10:00:00Z"
                var hangPerShareFeed = false
                val shareInfoCalls = AtomicInteger(0)
                val perShareFeedCalls = AtomicInteger(0)
                val utSource = object : dev.piko.shared.state.ShareTreeDataSource {
                    override suspend fun followedShares(pageToken: String, pageSize: Int): Result<FollowedShareListPage> =
                        Result.success(
                            FollowedShareListPage(
                                code = 0,
                                followCount = 1,
                                shares = listOf(
                                    FollowedShare(
                                        shareId = utShareId,
                                        shareName = "UTShare",
                                        shareUpdateTime = currentRemoteUpdateTime,
                                    ),
                                ),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> {
                        shareInfoCalls.incrementAndGet()
                        return Result.success(
                            ShareInfo(
                                shareStatus = ShareStatus.OK,
                                passCodeToken = "tok",
                                title = "UTShare",
                                fileNum = "1",
                                files = listOf(FileStat(kind = FileKind.FOLDER, id = utRoot, parentId = "", name = "UTShare")),
                                nextPageToken = "",
                                isFollow = true,
                            ),
                        )
                    }

                    override suspend fun shareFolderPage(
                        shareId: String,
                        passCodeToken: String,
                        parentId: String,
                        pageToken: String,
                    ): Result<ShareFolderPage> {
                        val files = when (parentId) {
                            utRoot -> listOf(
                                FileStat(kind = FileKind.FOLDER, id = utDir1, parentId = utRoot, name = "Dir1"),
                                FileStat(kind = FileKind.FOLDER, id = utDir2, parentId = utRoot, name = "Dir2"),
                            )
                            utDir1 -> listOf(
                                FileStat(kind = FileKind.FILE, id = "fUt1", parentId = utDir1, name = "ut1.mp4", size = "111", hash = "GCID_UT_1"),
                            )
                            utDir2 -> listOf(
                                FileStat(kind = FileKind.FILE, id = "fUt2", parentId = utDir2, name = "ut2.mp4", size = "222", hash = "GCID_UT_2"),
                            )
                            else -> emptyList()
                        }
                        return Result.success(ShareFolderPage(files = files, nextPageToken = ""))
                    }

                    override suspend fun shareUpdatesForShare(
                        shareId: String,
                        pageToken: String,
                        pageSize: Int,
                    ): Result<ShareUpdateListPage> {
                        perShareFeedCalls.incrementAndGet()
                        if (hangPerShareFeed) {
                            delay(5_000L)
                        }
                        return Result.success(
                            ShareUpdateListPage(
                                code = 0,
                                records = listOf(
                                    ShareUpdateRecord(autoId = 1001L, shareId = shareId, folderPath = "/$utRoot/$utDir1", folderName = "Dir1"),
                                ),
                                nextPageToken = "",
                            ),
                        )
                    }

                    override suspend fun shareUpdates(pageToken: String, pageSize: Int): Result<ShareUpdateListPage> =
                        Result.success(
                            ShareUpdateListPage(
                                code = 0,
                                records = listOf(
                                    ShareUpdateRecord(autoId = 1002L, shareId = utShareId, folderPath = "/$utRoot/$utDir2", folderName = "Dir2"),
                                ),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun restoreFromShare(
                        shareId: String,
                        passCodeToken: String,
                        fileIds: List<String>,
                        toParentId: String,
                        ancestorIds: List<String>,
                    ): Result<Unit> = Result.success(Unit)

                    override suspend fun createFolder(parentId: String, name: String): Result<String> =
                        Result.success("stub-$name")
                }

                // First run: populates file 1 + persists shareUpdateTime.
                val preloaded1 = VaultShareIncrementalSync.preloadFollowedShareUpdateTimes(utSource)
                assertEquals("2026-12-28T10:00:00Z", preloaded1[utShareId])
                val utOut1 = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = utSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackFromShared",
                    shareId = utShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                    preloadedFollowedUpdateTimes = preloaded1,
                ).getOrThrow()
                assertEquals(1, utOut1.addedFiles)
                assertEquals("2026-12-28T10:00:00Z", ledgerA.getShareSyncUpdateTime(utShareId, anchor.id))

                // Second run with unchanged shareUpdateTime: ZERO shareInfo & ZERO shareUpdatesForShare calls!
                shareInfoCalls.set(0)
                perShareFeedCalls.set(0)
                val utOut2 = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = utSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackFromShared",
                    shareId = utShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                    preloadedFollowedUpdateTimes = preloaded1,
                ).getOrThrow()
                assertTrue(utOut2.serverUpdatesAvailable)
                assertEquals(0, utOut2.foldersScanned)
                assertEquals(0, shareInfoCalls.get(), "Unchanged shareUpdateTime must skip shareInfo completely")
                assertEquals(0, perShareFeedCalls.get(), "Unchanged shareUpdateTime must skip review/all completely")

                // Third run: shareUpdateTime advances AND per-share review/all hangs -> feedPageTimeoutMs cuts off
                // fast (100ms instead of 5000ms) and global shareUpdates() fallback adds file 2 + updates watermark!
                currentRemoteUpdateTime = "2026-12-28T14:00:00Z"
                hangPerShareFeed = true
                val preloaded2 = VaultShareIncrementalSync.preloadFollowedShareUpdateTimes(utSource)
                val timeoutStart = TimeSource.Monotonic.markNow()
                val utOut3 = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = utSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackFromShared",
                    shareId = utShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                    preloadedFollowedUpdateTimes = preloaded2,
                    feedPageTimeoutMs = 150L,
                ).getOrThrow()
                val timeoutElapsedMs = timeoutStart.elapsedNow().inWholeMilliseconds
                assertEquals(1, utOut3.addedFiles, "Timeout fallback should add Dir2 file")
                assertEquals("2026-12-28T14:00:00Z", ledgerA.getShareSyncUpdateTime(utShareId, anchor.id))
                assertTrue(timeoutElapsedMs < 2_500L, "feedPageTimeoutMs should abort hanging feed fast (took ${timeoutElapsedMs}ms)")

                // 5) Timeout + pathless global `recType=follow` -> modifiedTime-guided fallback scans ONLY
                //    recently-modified existing folders + brand-new folders while pruning old unchanged ones!
                val mtShareId = "MtimeFallbackShare77"
                val mtRoot = "VN7777777777cccccc00000001"
                val mtOldDir = "VN7777777777cccccc00000002"
                val mtModDir = "VN7777777777cccccc00000003"
                val mtNewDir = "VN7777777777cccccc00000004"
                val mtNewNested = "VN7777777777cccccc00000005"
                val mtGroupName = VaultSourceOrganizer.normalizeSourceLink("https://mypikpak.com/s/$mtShareId").baseName
                val mtBaseMs = kotlin.time.Instant.parse("2026-12-28T10:00:00Z").toEpochMilliseconds()
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("mtGrp", anchor.id, mtGroupName, mtBaseMs),
                        VaultOp.UpsertFolder("mtOld", "vdir:mtGrp", "MtOldDir", mtBaseMs),
                        VaultOp.UpsertFile("mtOldF", "vdir:mtOld", "old.mp4", 10L, "GCID_MT_OLD", "https://mypikpak.com/s/$mtShareId", createdAt = mtBaseMs),
                        VaultOp.UpsertFolder("mtMod", "vdir:mtGrp", "MtModDir", mtBaseMs),
                        VaultOp.UpsertFile("mtModF", "vdir:mtMod", "existing.mp4", 20L, "GCID_MT_MOD_OLD", "https://mypikpak.com/s/$mtShareId", createdAt = mtBaseMs),
                    ),
                    nowMs = mtBaseMs,
                ).getOrThrow()
                // Previous sync saved shareUpdateTime = 10:00:00Z (with NO autoId cursor, just like VOzS!).
                ledgerA.saveShareSyncUpdateTime(mtShareId, anchor.id, "2026-12-28T10:00:00Z")

                val mtListed = Collections.synchronizedList(mutableListOf<String>())
                val mtSource = object : dev.piko.shared.state.ShareTreeDataSource {
                    override suspend fun followedShares(pageToken: String, pageSize: Int): Result<FollowedShareListPage> =
                        Result.success(
                            FollowedShareListPage(
                                code = 0,
                                followCount = 1,
                                shares = listOf(
                                    FollowedShare(
                                        shareId = mtShareId,
                                        shareName = "MtShare",
                                        shareUpdateTime = "2026-12-28T16:00:00Z",
                                    ),
                                ),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> =
                        Result.success(
                            ShareInfo(
                                shareStatus = ShareStatus.OK,
                                passCodeToken = "tok",
                                title = "MtShare",
                                fileNum = "1",
                                // Root modifiedTime is still old, simulating PikPak not bumping root mtime!
                                files = listOf(FileStat(kind = FileKind.FOLDER, id = mtRoot, parentId = "", name = "MtShare", modifiedTime = "2026-12-01T00:00:00Z")),
                                nextPageToken = "",
                                isFollow = true,
                            ),
                        )

                    override suspend fun shareFolderPage(
                        shareId: String,
                        passCodeToken: String,
                        parentId: String,
                        pageToken: String,
                    ): Result<ShareFolderPage> {
                        mtListed += parentId
                        val files = when (parentId) {
                            mtRoot -> listOf(
                                FileStat(kind = FileKind.FOLDER, id = mtOldDir, parentId = mtRoot, name = "MtOldDir", modifiedTime = "2026-12-01T00:00:00Z"),
                                FileStat(kind = FileKind.FOLDER, id = mtModDir, parentId = mtRoot, name = "MtModDir", modifiedTime = "2026-12-28T15:55:00Z"),
                                FileStat(kind = FileKind.FOLDER, id = mtNewDir, parentId = mtRoot, name = "MtNewDir", modifiedTime = "2026-11-01T00:00:00Z"),
                            )
                            mtModDir -> listOf(
                                FileStat(kind = FileKind.FILE, id = "fMtModOld", parentId = mtModDir, name = "existing.mp4", size = "20", hash = "GCID_MT_MOD_OLD"),
                                FileStat(kind = FileKind.FILE, id = "fMtModNew", parentId = mtModDir, name = "fresh_in_existing.mp4", size = "30", hash = "GCID_MT_MOD_NEW"),
                            )
                            mtNewDir -> listOf(
                                FileStat(kind = FileKind.FOLDER, id = mtNewNested, parentId = mtNewDir, name = "Nested"),
                            )
                            mtNewNested -> listOf(
                                FileStat(kind = FileKind.FILE, id = "fMtNewNested", parentId = mtNewNested, name = "fresh_nested.mp4", size = "40", hash = "GCID_MT_NEW_NESTED"),
                            )
                            else -> emptyList()
                        }
                        return Result.success(ShareFolderPage(files = files, nextPageToken = ""))
                    }

                    override suspend fun shareUpdatesForShare(
                        shareId: String,
                        pageToken: String,
                        pageSize: Int,
                    ): Result<ShareUpdateListPage> {
                        delay(5_000L) // hangs -> cut off by feedPageTimeoutMs
                        return Result.failure(RuntimeException("unreachable"))
                    }

                    override suspend fun shareUpdates(pageToken: String, pageSize: Int): Result<ShareUpdateListPage> =
                        Result.success(
                            ShareUpdateListPage(
                                code = 0,
                                records = listOf(
                                    // Pathless follow summary record (no folderPath / autoId=0), matching real PikPak VOzS!
                                    ShareUpdateRecord(
                                        autoId = 0L,
                                        shareId = mtShareId,
                                        recordType = "follow",
                                        folderPath = "",
                                        folderName = "",
                                        updatedAt = "2026-12-28T16:00:00Z",
                                    ),
                                ),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun restoreFromShare(
                        shareId: String,
                        passCodeToken: String,
                        fileIds: List<String>,
                        toParentId: String,
                        ancestorIds: List<String>,
                    ): Result<Unit> = Result.success(Unit)

                    override suspend fun createFolder(parentId: String, name: String): Result<String> =
                        Result.success("stub-$name")
                }

                val mtPreloaded = VaultShareIncrementalSync.preloadFollowedShareUpdateTimes(mtSource)
                val mtOut = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = mtSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackFromShared",
                    shareId = mtShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                    preloadedFollowedUpdateTimes = mtPreloaded,
                    feedPageTimeoutMs = 150L,
                ).getOrThrow()
                assertEquals(2, mtOut.addedFiles, "modifiedTime-guided fallback must catch both modified-existing and brand-new nested files")
                assertTrue(mtOut.serverUpdatesAvailable)
                assertTrue(mtOldDir !in mtListed, "Old unchanged folder must be pruned (listed=$mtListed)")
                assertTrue(mtModDir in mtListed && mtNewDir in mtListed && mtNewNested in mtListed)
                assertEquals("2026-12-28T16:00:00Z", ledgerA.getShareSyncUpdateTime(mtShareId, anchor.id))
            } finally {
                repoA.durableStore?.close()
                repoB.durableStore?.close()
            }
        } finally {
            workA.deleteRecursively()
            workB.deleteRecursively()
        }
    }

    @Test
    fun codexReviewRegressionSuiteCoversOrganizerSafetyConvergenceCursorCausalityAndIsolation() = smoke { scope ->
        val workA = Files.createTempDirectory("piko-codex-reg-a").toFile()
        val workB = Files.createTempDirectory("piko-codex-reg-b").toFile()
        try {
            val server = FakePikPakServer()
            val anchor = server.addFolder("PackRoot")
            val acct = "codex-reg@piko.dev"
            val http = server.httpClient()
            val providerA = server.provider(makeClient(http, acct))
            val providerB = server.provider(makeClient(http, acct))
            val repoA = PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workA))
            val repoB = PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workB))
            val ledgerA = requireNotNull(repoA.vaultLedger)
            val ledgerB = requireNotNull(repoB.vaultLedger)

            try {
                // --- P0-01: Canonical group folder mixed with foreign source must NOT delete itself or lose own files ---
                val shareA = "ShareOwnAAA01"
                val shareB = "ShareForBBB02"
                val urlA = "https://mypikpak.com/s/$shareA"
                val urlB = "https://mypikpak.com/s/$shareB"
                val groupAName = VaultSourceOrganizer.normalizeSourceLink(urlA).baseName
                val groupBName = VaultSourceOrganizer.normalizeSourceLink(urlB).baseName
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("grpA", anchor.id, groupAName, 10L),
                        VaultOp.UpsertFolder("subA", "vdir:grpA", "OwnSub", 11L),
                        VaultOp.UpsertFile("fA1", "vdir:grpA", "own_root.mp4", 100L, "GCID_A1", urlA, createdAt = 12L),
                        VaultOp.UpsertFile("fA2", "vdir:subA", "own_sub.mp4", 200L, "GCID_A2", urlA, createdAt = 13L),
                        VaultOp.UpsertFile("fB1", "vdir:grpA", "foreign.mp4", 300L, "GCID_B1", urlB, createdAt = 14L),
                    ),
                    nowMs = 15L,
                ).getOrThrow()

                val planP01 = VaultSourceOrganizer.planGroupBySource(ledgerA, anchor.id)
                assertTrue(planP01.canExecute)
                assertFalse("grpA" in planP01.mixedShellIdsToPrune, "Canonical target group folder must NEVER be scheduled for deletion")
                VaultSourceOrganizer.executeGroupBySource(ledgerA, acct, planP01, nowMs = 20L).getOrThrow()

                val snapAfterP01 = ledgerA.activeNodesSnapshot()
                assertTrue("grpA" in snapAfterP01, "Canonical group folder grpA must survive")
                assertEquals("vdir:grpA", snapAfterP01["fA1"]?.parentFolderId, "Own file must remain in grpA")
                assertEquals("vdir:subA", snapAfterP01["fA2"]?.parentFolderId, "Own subfolder file must remain intact")
                assertTrue("fB1" in snapAfterP01, "Foreign file must be moved, not deleted")
                val groupBFolder = snapAfterP01.values.firstOrNull { it.isFolder && it.parentFolderId == anchor.id && it.name == groupBName }
                assertNotNull(groupBFolder, "Foreign group folder should be created")
                assertEquals("vdir:${groupBFolder.nodeId}", snapAfterP01["fB1"]?.parentFolderId)
                // Re-running must be strictly idempotent!
                assertFalse(VaultSourceOrganizer.planGroupBySource(ledgerA, anchor.id).canExecute)

                // --- P0-02: Stale plan rejected when ledger changes after preview, and atomic empty-check spares non-empty folders ---
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("mixStale", anchor.id, "MixStale", 30L),
                        VaultOp.UpsertFile("m1", "vdir:mixStale", "a.mp4", 10L, "GCID_M1", urlA, createdAt = 31L),
                        VaultOp.UpsertFile("m2", "vdir:mixStale", "b.mp4", 10L, "GCID_M2", urlB, createdAt = 32L),
                    ),
                    nowMs = 33L,
                ).getOrThrow()
                val stalePlan = VaultSourceOrganizer.planGroupBySource(ledgerA, anchor.id)
                // Simulate concurrent background sync adding a new file before confirm!
                ledgerA.applyLocalOps(
                    acct,
                    listOf(VaultOp.UpsertFile("mLate", "vdir:mixStale", "late.mp4", 10L, "GCID_LATE", urlA, createdAt = 34L)),
                    nowMs = 35L,
                ).getOrThrow()
                val staleRes = VaultSourceOrganizer.executeGroupBySource(ledgerA, acct, stalePlan, nowMs = 36L)
                assertTrue(staleRes.isFailure, "Stale plan must be rejected when ledger revision advanced")

                // Atomic deleteVirtualFoldersIfStrictlyEmpty must spare non-empty folder and prune empty one!
                ledgerA.applyLocalOps(
                    acct,
                    listOf(VaultOp.UpsertFolder("emptyKill", anchor.id, "EmptyKill", 37L)),
                    nowMs = 38L,
                ).getOrThrow()
                ledgerA.deleteVirtualFoldersIfStrictlyEmpty(acct, listOf("mixStale", "emptyKill"), nowMs = 39L).getOrThrow()
                assertEquals(AccountVaultLedger.VirtualFolderPresence.EXISTS, ledgerA.virtualFolderPresence("vdir:mixStale"))
                assertEquals(AccountVaultLedger.VirtualFolderPresence.MISSING, ledgerA.virtualFolderPresence("vdir:emptyKill"))

                // --- P1-01 & P1-02: Snapshot merge preserves newer restore over older delete, and LWW blocks stale older op ---
                ledgerB.applyLocalOps(acct, emptyList(), nowMs = 1L).getOrThrow()
                val deletedAt100 = VaultCheckpointNode(
                    nodeId = "nRes",
                    isFolder = false,
                    parentFolderId = anchor.id,
                    name = "revived.mp4",
                    size = 500L,
                    gcid = "GCID_REV",
                    createdAt = 10L,
                    updatedAt = 50L,
                    updatedClock = 50L,
                    updatedActor = "actorA",
                    deletedAt = 100L,
                    deletedClock = 100L,
                    deletedActor = "actorA",
                )
                val restoredAt200 = deletedAt100.copy(
                    name = "revived_v2.mp4",
                    updatedAt = 200L,
                    updatedClock = 200L,
                    updatedActor = "actorB",
                    deletedAt = null,
                    deletedClock = null,
                    deletedActor = null,
                )
                val snapA = VaultCheckpointSnapshot(
                    logicalClock = 100L,
                    actorId = "actorA",
                    createdAt = 100L,
                    coveredBatchIds = listOf("batchA-1"),
                    leafBatchIds = listOf("batchA-1"),
                    nodes = listOf(deletedAt100),
                    digest = AccountVaultLedger.computeSnapshotDigest(100L, "actorA", listOf("batchA-1"), listOf("batchA-1"), listOf(deletedAt100)),
                )
                val snapB = VaultCheckpointSnapshot(
                    logicalClock = 200L,
                    actorId = "actorB",
                    createdAt = 200L,
                    coveredBatchIds = listOf("batchB-1"),
                    leafBatchIds = listOf("batchB-1"),
                    nodes = listOf(restoredAt200),
                    digest = AccountVaultLedger.computeSnapshotDigest(200L, "actorB", listOf("batchB-1"), listOf("batchB-1"), listOf(restoredAt200)),
                )
                ledgerB.applyCheckpointSnapshot(acct, snapA, remoteFileName = "snapA.json").getOrThrow()
                ledgerB.applyCheckpointSnapshot(acct, snapB, remoteFileName = "snapB.json").getOrThrow()
                val mergedNode = ledgerB.activeNodesSnapshot()["nRes"]
                assertNotNull(mergedNode, "Newer restore at clock 200 must NOT be re-deleted by older clock 100 tombstone")
                assertEquals("revived_v2.mp4", mergedNode.name)

                // Out-of-order older Rename (clock 150) arriving after clock 200 snapshot must NOT overwrite newer name!
                val staleRenameOps = listOf<VaultOp>(VaultOp.RenameNode("nRes", "stale_name_150.mp4", updatedAt = 150L))
                val staleBatch = VaultOpBatch(
                    batchId = "actorC-000001-deadbeef",
                    actorId = "actorC",
                    actorSeq = 1L,
                    logicalClock = 150L,
                    createdAt = 150L,
                    parents = emptyList(),
                    ops = staleRenameOps,
                    digest = AccountVaultLedger.computeBatchDigest("actorC", 1L, 150L, emptyList(), staleRenameOps),
                )
                ledgerB.applyRemoteBatchesWithStats(acct, listOf("rf-stale" to staleBatch)).getOrThrow()
                assertEquals("revived_v2.mp4", ledgerB.activeNodesSnapshot()["nRes"]?.name, "Stale clock 150 rename must not overwrite clock 200 state")

                // --- P1-04: retireCoveredSyncedBatchesFromCurrentNodes returns false on digest mismatch ---
                val bogusMeta = VaultCheckpointMeta(
                    schema = 1,
                    logicalClock = 200L,
                    actorId = "actorB",
                    createdAt = 200L,
                    coveredBatchIds = listOf("batchB-1"),
                    leafBatchIds = listOf("batchB-1"),
                    digest = "0000000000000000000000000000000000000000",
                )
                assertFalse(ledgerB.retireCoveredSyncedBatchesFromCurrentNodes(acct, bogusMeta), "Mismatched digest must return false")

                // --- P1-09 & P1-10: Partial unresolved feed paths must NOT advance cursor or shareUpdateTime ---
                val partShareId = "PartialUnresShare55"
                val pRoot = "VN5555555555dddddd00000001"
                val pGood = "VN5555555555dddddd00000002"
                val partialSource = object : dev.piko.shared.state.ShareTreeDataSource {
                    override suspend fun followedShares(pageToken: String, pageSize: Int): Result<FollowedShareListPage> =
                        Result.success(
                            FollowedShareListPage(
                                code = 0,
                                followCount = 1,
                                shares = listOf(FollowedShare(shareId = partShareId, shareName = "PartShare", shareUpdateTime = "2026-12-28T18:00:00Z")),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> =
                        Result.success(
                            ShareInfo(
                                shareStatus = ShareStatus.OK,
                                passCodeToken = "tok",
                                title = "PartShare",
                                fileNum = "1",
                                files = listOf(FileStat(kind = FileKind.FOLDER, id = pRoot, parentId = "", name = "PartShare")),
                                nextPageToken = "",
                                isFollow = true,
                            ),
                        )

                    override suspend fun shareFolderPage(shareId: String, passCodeToken: String, parentId: String, pageToken: String): Result<ShareFolderPage> =
                        Result.success(
                            ShareFolderPage(
                                files = when (parentId) {
                                    pRoot -> listOf(FileStat(kind = FileKind.FOLDER, id = pGood, parentId = pRoot, name = "GoodDir"))
                                    pGood -> listOf(FileStat(kind = FileKind.FILE, id = "fP1", parentId = pGood, name = "good.mp4", size = "50", hash = "GCID_PART_1"))
                                    else -> emptyList()
                                },
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun shareUpdatesForShare(shareId: String, pageToken: String, pageSize: Int): Result<ShareUpdateListPage> =
                        Result.success(
                            ShareUpdateListPage(
                                code = 0,
                                records = listOf(
                                    ShareUpdateRecord(autoId = 501L, shareId = shareId, folderPath = "/$pRoot/$pGood", folderName = "GoodDir"),
                                    ShareUpdateRecord(autoId = 502L, shareId = shareId, folderPath = "/NoSuchRoot/MissingDir", folderName = "MissingDir"),
                                ),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun restoreFromShare(shareId: String, passCodeToken: String, fileIds: List<String>, toParentId: String, ancestorIds: List<String>): Result<Unit> =
                        Result.success(Unit)

                    override suspend fun createFolder(parentId: String, name: String): Result<String> = Result.success("stub-$name")
                }
                val partOut = VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = partialSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackRoot",
                    shareId = partShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                ).getOrThrow()
                assertEquals(1, partOut.addedFiles)
                assertEquals(1, partOut.fastPathUnresolvedCount)
                assertEquals(null, ledgerA.getShareSyncCursor(partShareId, anchor.id, expectedAccount = acct), "Cursor must NOT advance when any path failed resolution")
                assertEquals(null, ledgerA.getShareSyncUpdateTime(partShareId, anchor.id, expectedAccount = acct), "shareUpdateTime must NOT save when any path failed resolution")

                // --- P1-11: ShareSyncCursorSync defers cloud push while local vault batches are unsynced ---
                var pushedCursorPayload: String? = null
                val fakeCursorRemote = object : dev.piko.shared.sync.RemoteSettingsStore {
                    override suspend fun read(account: String): String? = pushedCursorPayload
                    override suspend fun write(account: String, text: String, stamp: Long) {
                        pushedCursorPayload = text
                    }
                }
                val cursorSyncA = dev.piko.shared.sync.ShareSyncCursorSync(providerA, repoA, fakeCursorRemote, scope, MutableStateFlow(true))
                ledgerA.saveShareSyncCursor("SH_DEFER", anchor.id, 777L, expectedAccount = acct)
                assertTrue(ledgerA.hasUnsyncedBatches(acct), "ledgerA has unsynced local batches")
                assertTrue(cursorSyncA.syncNow())
                assertEquals(null, pushedCursorPayload, "Cursor push MUST be deferred while local vault outbox has unsynced batches")
                // Mark all local batches synced -> cursor push now proceeds!
                val unsyncedIds = ledgerA.listUnsyncedBatches(acct).map { it.batch.batchId to "rf-${it.batch.batchId}" }
                ledgerA.markBatchesSynced(acct, unsyncedIds)
                assertFalse(ledgerA.hasUnsyncedBatches(acct))
                assertTrue(cursorSyncA.syncNow())
                assertNotNull(pushedCursorPayload, "Cursor push should succeed once vault outbox is synced")

                // --- P1-12: Existing group folder strictly isolates subfolder matching from sibling shares ---
                val isoShareA = "IsoShareAAA11"
                val isoShareB = "IsoShareBBB22"
                val isoGrpA = VaultSourceOrganizer.normalizeSourceLink("https://mypikpak.com/s/$isoShareA").baseName
                val isoGrpB = VaultSourceOrganizer.normalizeSourceLink("https://mypikpak.com/s/$isoShareB").baseName
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("isoGA", anchor.id, isoGrpA, 60L),
                        VaultOp.UpsertFolder("isoGB", anchor.id, isoGrpB, 61L),
                        VaultOp.UpsertFolder("isoCommonInB", "vdir:isoGB", "CommonSub", 62L),
                    ),
                    nowMs = 63L,
                ).getOrThrow()
                val isoSource = object : dev.piko.shared.state.ShareTreeDataSource {
                    override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> =
                        Result.success(
                            ShareInfo(
                                shareStatus = ShareStatus.OK,
                                passCodeToken = "tok",
                                title = "IsoA",
                                fileNum = "1",
                                files = listOf(FileStat(kind = FileKind.FOLDER, id = "rIsoCommon", parentId = "", name = "CommonSub")),
                                nextPageToken = "",
                                isFollow = true,
                            ),
                        )

                    override suspend fun shareFolderPage(shareId: String, passCodeToken: String, parentId: String, pageToken: String): Result<ShareFolderPage> =
                        Result.success(
                            ShareFolderPage(
                                files = if (parentId == "rIsoCommon") {
                                    listOf(FileStat(kind = FileKind.FILE, id = "fIsoA", parentId = "rIsoCommon", name = "from_a.mp4", size = "99", hash = "GCID_ISO_A"))
                                } else {
                                    emptyList()
                                },
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun restoreFromShare(shareId: String, passCodeToken: String, fileIds: List<String>, toParentId: String, ancestorIds: List<String>): Result<Unit> =
                        Result.success(Unit)

                    override suspend fun createFolder(parentId: String, name: String): Result<String> = Result.success("stub-$name")
                }
                VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = isoSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackRoot",
                    shareId = isoShareA,
                    mode = VaultShareIncrementalSync.SyncMode.FULL_SCAN,
                ).getOrThrow()
                val isoSnap = ledgerA.activeNodesSnapshot()
                val syncedFileA = isoSnap.values.firstOrNull { !it.isFolder && it.name == "from_a.mp4" }
                assertNotNull(syncedFileA)
                assertFalse(syncedFileA.parentFolderId == "vdir:isoCommonInB", "Share A must NEVER sync into Share B's sibling CommonSub!")
                val syncedParentFolder = isoSnap[VirtualVaultLocation.nodeIdOf(syncedFileA.parentFolderId)!!]
                assertEquals("vdir:isoGA", syncedParentFolder?.parentFolderId, "Share A's CommonSub must be created inside Share A's own group folder")

                // --- Round-2 Codex Regressions ---
                // R2-1 (P0-01 residual): Canonical group folder containing ONLY foreign source B files + loose A file at root
                //       must NEVER be moved as WholeFolder into Share B!
                val swapAnchor = server.addFolder("SwapRoot")
                val swapShareA = "SwapOwnAAA01"
                val swapShareB = "SwapForBBB02"
                val swapUrlA = "https://mypikpak.com/s/$swapShareA"
                val swapUrlB = "https://mypikpak.com/s/$swapShareB"
                val swapGrpAName = VaultSourceOrganizer.normalizeSourceLink(swapUrlA).baseName
                val swapGrpBName = VaultSourceOrganizer.normalizeSourceLink(swapUrlB).baseName
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("swGrpA", swapAnchor.id, swapGrpAName, 70L),
                        VaultOp.UpsertFolder("swGrpB", swapAnchor.id, swapGrpBName, 71L),
                        VaultOp.UpsertFile("swLooseA", swapAnchor.id, "loose_a.mp4", 10L, "GCID_SWA", swapUrlA, createdAt = 72L),
                        VaultOp.UpsertFile("swForB", "vdir:swGrpA", "foreign_in_a.mp4", 20L, "GCID_SWB", swapUrlB, createdAt = 73L),
                        VaultOp.UpsertFile("swOwnB", "vdir:swGrpB", "own_b.mp4", 30L, "GCID_SWB2", swapUrlB, createdAt = 74L),
                    ),
                    nowMs = 75L,
                ).getOrThrow()
                val swapPlan = VaultSourceOrganizer.planGroupBySource(ledgerA, swapAnchor.id)
                VaultSourceOrganizer.executeGroupBySource(ledgerA, acct, swapPlan, nowMs = 76L).getOrThrow()
                val swapSnap = ledgerA.activeNodesSnapshot()
                assertEquals(swapAnchor.id, swapSnap["swGrpA"]?.parentFolderId, "Canonical swGrpA must remain directly under swapAnchor")
                assertEquals(swapAnchor.id, swapSnap["swGrpB"]?.parentFolderId, "Canonical swGrpB must remain directly under swapAnchor")
                assertEquals("vdir:swGrpA", swapSnap["swLooseA"]?.parentFolderId)
                assertEquals("vdir:swGrpB", swapSnap["swForB"]?.parentFolderId)

                // R2-2 (P1-01): Stale older UpsertFile (clock 200) must NOT resurrect a node deleted at clock 300!
                val delNodeOps = listOf<VaultOp>(VaultOp.DeleteNode("nRes", deletedAt = 300L))
                val delBatch300 = VaultOpBatch(
                    batchId = "actorD-000001-dddd0001",
                    actorId = "actorD",
                    actorSeq = 1L,
                    logicalClock = 300L,
                    createdAt = 300L,
                    parents = emptyList(),
                    ops = delNodeOps,
                    digest = AccountVaultLedger.computeBatchDigest("actorD", 1L, 300L, emptyList(), delNodeOps),
                )
                ledgerB.applyRemoteBatchesWithStats(acct, listOf("rf-del300" to delBatch300)).getOrThrow()
                assertEquals(null, ledgerB.activeNodesSnapshot()["nRes"], "nRes should be deleted at clock 300")
                val staleUpsertOps = listOf<VaultOp>(VaultOp.UpsertFile("nRes", anchor.id, "zombie.mp4", 1L, "GCID_Z", createdAt = 250L))
                val staleUpsert250 = VaultOpBatch(
                    batchId = "actorE-000001-eeee0001",
                    actorId = "actorE",
                    actorSeq = 1L,
                    logicalClock = 250L,
                    createdAt = 250L,
                    parents = emptyList(),
                    ops = staleUpsertOps,
                    digest = AccountVaultLedger.computeBatchDigest("actorE", 1L, 250L, emptyList(), staleUpsertOps),
                )
                ledgerB.applyRemoteBatchesWithStats(acct, listOf("rf-up250" to staleUpsert250)).getOrThrow()
                assertEquals(null, ledgerB.activeNodesSnapshot()["nRes"], "Older clock 250 upsert must NOT resurrect clock 300 tombstone")

                // R2-3 (P1-07): countUnicodeCodePoints handles non-BMP emoji & CJK Ext-B surrogates accurately!
                assertEquals(4L, AccountVaultLedger.countUnicodeCodePoints("a🎬𠮷b"))
                assertEquals(6, "a🎬𠮷b".length)

                // R2-4 (P1-10): Truncated 8-page ascending feed must NOT save shareUpdateTime even if skippedOldMod > 0!
                val truncShareId = "TruncFeedShare88"
                val tRoot = "VN4444444444eeeeee00000001"
                val tOld = "VN4444444444eeeeee00000002"
                val truncSaveMs = kotlin.time.Instant.parse("2026-12-20T00:00:00Z").toEpochMilliseconds()
                ledgerA.applyLocalOps(
                    acct,
                    listOf(
                        VaultOp.UpsertFolder("trOldF", anchor.id, "TruncOldDir", truncSaveMs),
                        VaultOp.UpsertFile("trOldFile", "vdir:trOldF", "t.mp4", 10L, "GCID_TR1", "https://mypikpak.com/s/$truncShareId", createdAt = truncSaveMs),
                    ),
                    nowMs = truncSaveMs,
                ).getOrThrow()
                var truncPageCounter = 0
                val truncSource = object : dev.piko.shared.state.ShareTreeDataSource {
                    override suspend fun followedShares(pageToken: String, pageSize: Int): Result<FollowedShareListPage> =
                        Result.success(
                            FollowedShareListPage(
                                code = 0,
                                followCount = 1,
                                shares = listOf(FollowedShare(shareId = truncShareId, shareName = "Trunc", shareUpdateTime = "2026-12-28T20:00:00Z")),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> =
                        Result.success(
                            ShareInfo(
                                shareStatus = ShareStatus.OK,
                                passCodeToken = "tok",
                                title = "Trunc",
                                fileNum = "1",
                                files = listOf(FileStat(kind = FileKind.FOLDER, id = tRoot, parentId = "", name = "Trunc")),
                                nextPageToken = "",
                                isFollow = true,
                            ),
                        )

                    override suspend fun shareFolderPage(shareId: String, passCodeToken: String, parentId: String, pageToken: String): Result<ShareFolderPage> =
                        Result.success(
                            ShareFolderPage(
                                files = if (parentId == tRoot) {
                                    listOf(FileStat(kind = FileKind.FOLDER, id = tOld, parentId = tRoot, name = "TruncOldDir", modifiedTime = "2026-11-01T00:00:00Z"))
                                } else {
                                    emptyList()
                                },
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun shareUpdatesForShare(shareId: String, pageToken: String, pageSize: Int): Result<ShareUpdateListPage> {
                        truncPageCounter++
                        return Result.success(
                            ShareUpdateListPage(
                                code = 0,
                                records = listOf(ShareUpdateRecord(autoId = truncPageCounter.toLong(), shareId = shareId, folderPath = "/$tRoot/$tOld", folderName = "TruncOldDir")),
                                nextPageToken = "next_$truncPageCounter", // always has more pages -> hits MAX_UPDATE_PAGES truncation!
                            ),
                        )
                    }

                    override suspend fun restoreFromShare(shareId: String, passCodeToken: String, fileIds: List<String>, toParentId: String, ancestorIds: List<String>): Result<Unit> =
                        Result.success(Unit)

                    override suspend fun createFolder(parentId: String, name: String): Result<String> = Result.success("stub-$name")
                }
                VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = truncSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackRoot",
                    shareId = truncShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                ).getOrThrow()
                assertEquals(null, ledgerA.getShareSyncUpdateTime(truncShareId, anchor.id, expectedAccount = acct), "Truncated 8-page feed must NOT persist shareUpdateTime")

                // R2-5 (P1-11 receiver causal gate + New P1 syncIfEnabled):
                // Receiver with updateClock > localVaultClock must NOT 0-ms skip!
                val causalShareId = "CausalGateShare66"
                val futureClock = ledgerA.currentLogicalClock(acct) + 10_000L
                ledgerA.saveShareSyncUpdateTime(causalShareId, anchor.id, "2026-12-28T21:00:00Z", expectedAccount = acct)
                ledgerA.saveShareSyncUpdateClock(causalShareId, anchor.id, futureClock, expectedAccount = acct)
                val causalShareInfoCalls = AtomicInteger(0)
                val causalSource = object : dev.piko.shared.state.ShareTreeDataSource {
                    override suspend fun followedShares(pageToken: String, pageSize: Int): Result<FollowedShareListPage> =
                        Result.success(
                            FollowedShareListPage(
                                code = 0,
                                followCount = 1,
                                shares = listOf(FollowedShare(shareId = causalShareId, shareName = "Causal", shareUpdateTime = "2026-12-28T21:00:00Z")),
                                nextPageToken = "",
                            ),
                        )

                    override suspend fun shareInfo(shareId: String, passCode: String): Result<ShareInfo> {
                        causalShareInfoCalls.incrementAndGet()
                        return Result.success(ShareInfo(shareStatus = ShareStatus.OK, passCodeToken = "tok", title = "Causal", fileNum = "0", files = emptyList(), nextPageToken = "", isFollow = true))
                    }

                    override suspend fun shareFolderPage(shareId: String, passCodeToken: String, parentId: String, pageToken: String): Result<ShareFolderPage> =
                        Result.success(ShareFolderPage(files = emptyList(), nextPageToken = ""))

                    override suspend fun shareUpdatesForShare(shareId: String, pageToken: String, pageSize: Int): Result<ShareUpdateListPage> =
                        Result.success(ShareUpdateListPage(code = 0, records = emptyList(), nextPageToken = ""))

                    override suspend fun restoreFromShare(shareId: String, passCodeToken: String, fileIds: List<String>, toParentId: String, ancestorIds: List<String>): Result<Unit> =
                        Result.success(Unit)

                    override suspend fun createFolder(parentId: String, name: String): Result<String> = Result.success("stub-$name")
                }
                VaultShareIncrementalSync.syncShareIntoFolder(
                    ledger = ledgerA,
                    account = acct,
                    dataSource = causalSource,
                    targetFolderId = anchor.id,
                    targetFolderName = "PackRoot",
                    shareId = causalShareId,
                    mode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                    fallbackToFullScanIfNoFeed = false,
                ).getOrThrow()
                assertEquals(1, causalShareInfoCalls.get(), "Receiver behind causal updateClock must NOT 0-ms skip!")

                // syncIfEnabled() must make ZERO remote calls when sync setting is disabled!
                val remoteReadsWhenDisabled = AtomicInteger(0)
                val disabledRemote = object : dev.piko.shared.sync.RemoteSettingsStore {
                    override suspend fun read(account: String): String? {
                        remoteReadsWhenDisabled.incrementAndGet()
                        return null
                    }
                    override suspend fun write(account: String, text: String, stamp: Long) {
                        remoteReadsWhenDisabled.incrementAndGet()
                    }
                }
                val disabledCursorSync = dev.piko.shared.sync.ShareSyncCursorSync(providerA, repoA, disabledRemote, scope, MutableStateFlow(false))
                assertFalse(disabledCursorSync.syncIfEnabled())
                assertEquals(0, remoteReadsWhenDisabled.get(), "syncIfEnabled must do zero remote I/O when disabled")
            } finally {
                repoA.durableStore?.close()
                repoB.durableStore?.close()
            }
            // --- P2-06: Closed/unavailable DB returns UNKNOWN (NOT MISSING) ---
            assertEquals(AccountVaultLedger.VirtualFolderPresence.UNKNOWN, ledgerA.virtualFolderPresence("vdir:grpA"))
        } finally {
            workA.deleteRecursively()
            workB.deleteRecursively()
        }
    }

    @Test
    fun healsCoveredUnmaterializedRowsAndIdempotentlyPrunesRedundantRemoteSnapshotsAndOps() = smoke { scope ->
        // Verify adaptive large-vault compaction threshold
        assertEquals(64, VaultOpsSync.effectiveCompactionThreshold(64, 10_000))
        assertEquals(128, VaultOpsSync.effectiveCompactionThreshold(64, 60_000))
        assertEquals(256, VaultOpsSync.effectiveCompactionThreshold(64, 300_000))
        assertEquals(512, VaultOpsSync.effectiveCompactionThreshold(64, 1_500_000))
        assertEquals(8, VaultOpsSync.effectiveCompactionThreshold(8, 1_500_000))

        val server = FakePikPakServer()
        val acct = "sync-heal@example.com"
        val anchor = server.addFolder("PackRoot")
        val workA = Files.createTempDirectory("piko-heal-a").toFile()
        val workB = Files.createTempDirectory("piko-heal-b").toFile()
        try {
            val http = server.httpClient()
            val providerA = server.provider(makeClient(http, acct))
            val providerB = server.provider(makeClient(http, acct))
            val repoA = object : PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workA)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }

                override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                    val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                    server.addFile(name, parentId, content = bytes).id
                }
            }
            val snapDownloadsB = AtomicInteger(0)
            val repoB = object : PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workB)) {
                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    snapDownloadsB.incrementAndGet()
                    return super.downloadToFile(fileId, destPath)
                }
            }
            val ledgerA = repoA.vaultLedger!!
            val ledgerB = repoB.vaultLedger!!
            try {
                val syncA = VaultOpsSync(providerA, repoA, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 2)
                val syncB = VaultOpsSync(providerB, repoB, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100)

                // Device A creates 2 batches -> triggers compaction -> uploads snapshot S1
                ledgerA.applyLocalOps(
                    acct,
                    listOf(VaultOp.UpsertFolder("f1", anchor.id, "Dir1", 1_000L)),
                    nowMs = 1_000L,
                ).getOrThrow()
                ledgerA.applyLocalOps(
                    acct,
                    listOf(VaultOp.UpsertFile("e1", "vdir:f1", "a.mp4", 100L, "GCID_A", source = "https://mypikpak.com/s/HEAL1", createdAt = 1_100L)),
                    nowMs = 1_100L,
                ).getOrThrow()
                assertTrue(syncA.syncNow())
                // Device B syncs S1 (download count = 1)
                assertTrue(syncB.syncNow())
                assertEquals(1, snapDownloadsB.get())

                val pikoDir = server.children("").first { it.name == ".piko" }
                val opsDir = server.children(pikoDir.id).first { it.name == VaultOpsSync.SUBFOLDER_NAME }
                val snapS1 = server.children(opsDir.id).single { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }
                val snapS1Bytes = repoA.readBytes(snapS1.id).getOrThrow()

                // Device A creates 2 more batches -> uploads superseding snapshot S2
                ledgerA.applyLocalOps(
                    acct,
                    listOf(VaultOp.UpsertFile("e2", "vdir:f1", "b.mp4", 200L, "GCID_B", source = "https://mypikpak.com/s/HEAL1", createdAt = 1_200L)),
                    nowMs = 1_200L,
                ).getOrThrow()
                ledgerA.applyLocalOps(
                    acct,
                    listOf(VaultOp.UpsertFile("e3", "vdir:f1", "c.mp4", 300L, "GCID_C", source = "https://mypikpak.com/s/HEAL1", createdAt = 1_300L)),
                    nowMs = 1_300L,
                ).getOrThrow()
                assertTrue(syncA.syncNow())

                val snapS2 = server.children(opsDir.id).single { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }
                assertTrue(snapS2.name != snapS1.name)

                // Simulate interrupted cleanup: re-add older snapshot S1 (with its ORIGINAL fileId? No, re-adding
                // gives a new fileId; also verify original S1 before pruning, plus test genuine vs spoofed (1) ops!).
                val readdedS1 = server.addFile(snapS1.name, opsDir.id, content = snapS1Bytes)
                val metaA = ledgerA.checkpointMeta(acct)!!
                val leafSetA = metaA.leafBatchIds.toHashSet()
                val coveredNonLeafId = metaA.coveredBatchIds.first { it !in leafSetA }

                // Find the genuine batch bytes for coveredNonLeafId by building a real content-consistent batch
                // or capturing it before compaction: let's test BOTH a genuine (1) copy and a spoofed (1) file!
                val genuineParent = "p-gen"
                val genuineOps = listOf(VaultOp.UpsertFolder("f_dup", anchor.id, "DupDir", 1_050L))
                val genuineActor = "actorDup"
                val genuineDigest = AccountVaultLedger.computeBatchDigest(genuineActor, 1L, 1_050L, emptyList(), genuineOps)
                val genuineBatchId = "$genuineActor-1-${genuineDigest.take(12)}"
                val genuineBatch = VaultOpBatch(
                    schema = 1,
                    batchId = genuineBatchId,
                    actorId = genuineActor,
                    actorSeq = 1L,
                    logicalClock = 1_050L,
                    createdAt = 1_050L,
                    parents = emptyList(),
                    ops = genuineOps,
                    digest = genuineDigest,
                )
                val genuineBytes = AccountVaultLedger.encodeBatch(genuineBatch).encodeToByteArray()
                // Apply genuineBatch + 1 more batch on A and compact to S3 so genuineBatchId is genuinely covered non-leaf!
                ledgerA.applyRemoteBatchesWithStats(acct, listOf("rf-gen" to genuineBatch)).getOrThrow()
                ledgerA.applyLocalOps(
                    acct,
                    listOf(VaultOp.UpsertFile("e4", "vdir:f1", "d.mp4", 400L, "GCID_D", source = "https://mypikpak.com/s/HEAL1", createdAt = 1_400L)),
                    nowMs = 1_400L,
                ).getOrThrow()
                assertTrue(syncA.syncNow())
                val snapS3 = server.children(opsDir.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }
                    .maxBy { it.name }

                // Re-add covered non-leaf genuine op + genuine "(1)" duplicate + SPOOFED "(2)" duplicate (wrong content for same batchId!)
                server.addFile("${VaultOpsSync.FILE_PREFIX}$genuineBatchId${VaultOpsSync.FILE_SUFFIX}", opsDir.id, content = genuineBytes)
                server.addFile("${VaultOpsSync.FILE_PREFIX}$genuineBatchId(1)${VaultOpsSync.FILE_SUFFIX}", opsDir.id, content = genuineBytes)
                val spoofedDigest = AccountVaultLedger.computeBatchDigest(genuineActor, 1L, 1_050L, listOf(genuineParent), emptyList())
                val spoofedBatch = VaultOpBatch(
                    schema = 1,
                    batchId = genuineBatchId, // reuses known batchId, but content digest doesn't match batchId suffix!
                    actorId = genuineActor,
                    actorSeq = 1L,
                    logicalClock = 1_050L,
                    createdAt = 1_050L,
                    parents = listOf(genuineParent),
                    ops = emptyList(),
                    digest = spoofedDigest,
                )
                server.addFile("${VaultOpsSync.FILE_PREFIX}$genuineBatchId(2)${VaultOpsSync.FILE_SUFFIX}", opsDir.id, content = AccountVaultLedger.encodeBatch(spoofedBatch).encodeToByteArray())

                // Sync Device B so it applies S3 + verifies readdedS1, then prunes readdedS1 + genuine ops (NOT spoofed!)
                assertTrue(syncB.syncNow())
                val remainingNames = server.children(opsDir.id).map { it.name }
                assertTrue(snapS3.name in remainingNames, "Canonical snapshot S3 must remain")
                assertFalse(readdedS1.name in remainingNames, "Physically verified superseded snapshot S1 must be pruned")
                assertFalse("${VaultOpsSync.FILE_PREFIX}$genuineBatchId${VaultOpsSync.FILE_SUFFIX}" in remainingNames, "Covered non-leaf op must be pruned")
                assertFalse("${VaultOpsSync.FILE_PREFIX}$genuineBatchId(1)${VaultOpsSync.FILE_SUFFIX}" in remainingNames, "Genuine (1) covered op must be pruned")
                assertTrue("${VaultOpsSync.FILE_PREFIX}$genuineBatchId(2)${VaultOpsSync.FILE_SUFFIX}" in remainingNames, "Spoofed (2) op whose content digest disagrees with batchId must NOT be deleted")

                // Standalone zombie self-heal test (P2-06): NO new snapshot and NO new ops on remote!
                val metaB = ledgerB.checkpointMeta(acct)!!
                val leafB = metaB.leafBatchIds.first()
                val dbB = repoB.durableStore!!.databaseFor(acct)!!
                // Inject BOTH a covered non-leaf zombie AND a covered leaf zombie at materialized=0
                dbB.execute(
                    """
                    INSERT OR REPLACE INTO vault_batches
                        (batch_id, actor_id, actor_seq, logical_clock, parents_json, ops_json, digest, synced, remote_file_id, sync_state, created_at, materialized)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, 'SYNCED', 1, 0)
                    """.trimIndent(),
                    listOf(coveredNonLeafId, "actZ", 1L, 1L, """["missing-p"]""", "[]", "0".repeat(40), "zombie-nonleaf"),
                )
                dbB.execute("UPDATE vault_batches SET materialized = 0 WHERE batch_id = ?", listOf(leafB))
                assertTrue(ledgerB.hasUnmaterializedBatches(acct), "Precondition: zombie rows stuck at materialized=0")

                val snapDownloadsBeforeHeal = snapDownloadsB.get()
                assertTrue(syncB.syncNow(), "syncNow must succeed after standalone self-healing with zero new remote snapshots")
                assertFalse(ledgerB.hasUnmaterializedBatches(acct), "All covered zombie rows must be healed")
                assertEquals(snapDownloadsBeforeHeal, snapDownloadsB.get(), "No snapshot should be downloaded during standalone self-heal")
                // Second sync must be idempotent
                assertTrue(syncB.syncNow())
                assertFalse(ledgerB.hasUnmaterializedBatches(acct))
            } finally {
                repoA.durableStore?.close()
                repoB.durableStore?.close()
            }
        } finally {
            workA.deleteRecursively()
            workB.deleteRecursively()
        }
    }

    @Test
    fun gzipSnapshotsShrinkSizeVerifyIntegrityMigrateLegacyPlaintextAndBootstrapNewDevices() = smoke { scope ->
        val server = FakePikPakServer()
        val acct = "gzip-snap@example.com"
        val anchor = server.addFolder("PackRoot")
        val workA = Files.createTempDirectory("piko-gz-a").toFile()
        val workB = Files.createTempDirectory("piko-gz-b").toFile()
        val workC = Files.createTempDirectory("piko-gz-c").toFile()
        val tempExportDir = Files.createTempDirectory("piko-gz-export").toFile()
        try {
            val http = server.httpClient()
            val providerA = server.provider(makeClient(http, acct))
            val providerB = server.provider(makeClient(http, acct))
            val providerC = server.provider(makeClient(http, acct))

            val snapDownloadsA = AtomicInteger(0)
            val repoA = object : PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workA)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }

                override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                    val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                    assertEquals(size, bytes.size.toLong(), "Uploaded GZIP/plain snapshot size must match on-disk bytes")
                    server.addFile(name, parentId, content = bytes).id
                }

                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    snapDownloadsA.incrementAndGet()
                    return super.downloadToFile(fileId, destPath)
                }
            }
            val snapDownloadsB = AtomicInteger(0)
            val repoB = object : PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workB)) {
                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    snapDownloadsB.incrementAndGet()
                    return super.downloadToFile(fileId, destPath)
                }
            }
            val snapDownloadsC = AtomicInteger(0)
            val repoC = object : PikoDriveRepository(providerC, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workC)) {
                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    snapDownloadsC.incrementAndGet()
                    return super.downloadToFile(fileId, destPath)
                }
            }
            val ledgerA = repoA.vaultLedger!!
            val ledgerB = repoB.vaultLedger!!
            val ledgerC = repoC.vaultLedger!!
            try {
                // Seed 300 nodes on Device A across 2 batches
                val ops1 = ArrayList<VaultOp>(151)
                ops1 += VaultOp.UpsertFolder("gz_dir", anchor.id, "BigFolder", 1_000L)
                for (i in 1..150) {
                    ops1 += VaultOp.UpsertFile("gz_f1_$i", "vdir:gz_dir", "video_series_episode_$i.mp4", 10_000L + i, "GCIDGZ1_$i", source = "https://mypikpak.com/s/VOGZIP01", createdAt = 1_000L + i)
                }
                val ops2 = ArrayList<VaultOp>(150)
                for (i in 151..300) {
                    ops2 += VaultOp.UpsertFile("gz_f2_$i", "vdir:gz_dir", "video_series_episode_$i.mp4", 10_000L + i, "GCIDGZ2_$i", source = "https://mypikpak.com/s/VOGZIP01", createdAt = 1_000L + i)
                }
                ledgerA.applyLocalOps(acct, ops1, nowMs = 2_000L).getOrThrow()
                ledgerA.applyLocalOps(acct, ops2, nowMs = 3_000L).getOrThrow()

                // 1. Legacy Device A creates an uncompressed .json snapshot
                val legacySyncA = VaultOpsSync(
                    providerA,
                    repoA,
                    scope,
                    MutableStateFlow(true),
                    pushDelayMs = 50_000L,
                    compactionThreshold = 2,
                    useGzipSnapshots = false,
                    autoMigrateUncompressedSnapshot = false,
                )
                assertTrue(legacySyncA.syncNow())
                val pikoDir = server.children("").first { it.name == ".piko" }
                val opsDir = server.children(pikoDir.id).first { it.name == VaultOpsSync.SUBFOLDER_NAME }
                val legacySnap = server.children(opsDir.id).single { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }
                assertTrue(legacySnap.name.endsWith(VaultOpsSync.FILE_SUFFIX) && !legacySnap.name.endsWith(VaultOpsSync.GZIP_SNAPSHOT_SUFFIX))
                val plainSize = repoA.readBytes(legacySnap.id).getOrThrow().size.toLong()

                // Compare direct plain vs gzip export digest parity & compression ratio
                val plainPath = kotlinx.io.files.Path(tempExportDir.resolve("cmp.json").absolutePath)
                val gzPath = kotlinx.io.files.Path(tempExportDir.resolve("cmp.json.gz").absolutePath)
                val (plainMeta, plainBytes) = ledgerA.exportCheckpointSnapshotToFile(acct, plainPath, minSyncedBatches = 0, compressGzip = false)!!
                val (gzMeta, gzBytes) = ledgerA.exportCheckpointSnapshotToFile(acct, gzPath, minSyncedBatches = 0, compressGzip = true)!!
                assertEquals(plainMeta.digest, gzMeta.digest, "GZIP and plain snapshots must share identical canonical digest")
                assertTrue(isGzipFile(gzPath), "GZIP snapshot must have RFC 1952 magic header")
                assertFalse(isGzipFile(plainPath), "Plain snapshot must not have GZIP header")
                assertTrue(gzBytes * 4L < plainBytes, "GZIP snapshot ($gzBytes B) must be >4x smaller than plain JSON ($plainBytes B)")

                // Corrupt/truncated GZIP and trailing-garbage plain JSON must both be rejected
                val truncPath = kotlinx.io.files.Path(tempExportDir.resolve("trunc.json.gz").absolutePath)
                val gzRaw = SystemFileSystem.source(gzPath).buffered().use { it.readByteArray() }
                SystemFileSystem.sink(truncPath).buffered().use { it.write(gzRaw, 0, gzRaw.size - 12) }
                assertTrue(ledgerC.applyCheckpointSnapshotFile(acct, truncPath).isFailure, "Truncated GZIP must fail CRC/EOF verification")

                val garbagePath = kotlinx.io.files.Path(tempExportDir.resolve("garbage.json").absolutePath)
                val plainRaw = SystemFileSystem.source(plainPath).buffered().use { it.readByteArray() }
                SystemFileSystem.sink(garbagePath).buffered().use {
                    it.write(plainRaw)
                    it.write("TRAILING_GARBAGE".encodeToByteArray())
                }
                assertTrue(ledgerC.applyCheckpointSnapshotFile(acct, garbagePath).isFailure, "Trailing garbage after JSON must be rejected")

                // 2. Device B syncs the legacy .json snapshot (1 download)
                val syncB = VaultOpsSync(providerB, repoB, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, autoMigrateUncompressedSnapshot = false)
                assertTrue(syncB.syncNow())
                assertEquals(1, snapDownloadsB.get())
                assertEquals(301, ledgerB.projection.value.activeNodeCount)

                // 3. Upgraded Device A auto-migrates legacy .json -> .json.gz (0 new batches, 0 re-downloads of legacy .json!)
                val upgradedSyncA = VaultOpsSync(
                    providerA,
                    repoA,
                    scope,
                    MutableStateFlow(true),
                    pushDelayMs = 50_000L,
                    compactionThreshold = 512,
                    useGzipSnapshots = true,
                    autoMigrateUncompressedSnapshot = true,
                )
                assertTrue(upgradedSyncA.syncNow())
                assertEquals(0, snapDownloadsA.get(), "Migrating device must NOT re-download already-applied legacy .json")
                val snapsAfterMigrate = server.children(opsDir.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }
                assertEquals(1, snapsAfterMigrate.size, "Legacy .json must be replaced by single .json.gz")
                val gzSnap = snapsAfterMigrate.single()
                assertTrue(gzSnap.name.endsWith(VaultOpsSync.GZIP_SNAPSHOT_SUFFIX))
                val gzRemoteSize = repoA.readBytes(gzSnap.id).getOrThrow().size.toLong()
                assertTrue(gzRemoteSize * 4L < plainSize, "Remote .json.gz (${gzRemoteSize}B) must be >4x smaller than legacy .json (${plainSize}B)")

                // 4. Device B syncs again: must recognize same (clock, actor, digest) and skip re-downloading .json.gz!
                assertTrue(syncB.syncNow())
                assertEquals(1, snapDownloadsB.get(), "Already-synced peer must skip migrated .json.gz with zero downloads")

                // 5. Brand-new Device C bootstraps directly from the compressed .json.gz!
                val syncC = VaultOpsSync(providerC, repoC, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512)
                assertTrue(syncC.syncNow())
                assertEquals(1, snapDownloadsC.get())
                assertEquals(301, ledgerC.projection.value.activeNodeCount)
                assertEquals(ledgerA.subtreeUsageOf(anchor.id), ledgerC.subtreeUsageOf(anchor.id))
            } finally {
                repoA.durableStore?.close()
                repoB.durableStore?.close()
                repoC.durableStore?.close()
            }
        } finally {
            workA.deleteRecursively()
            workB.deleteRecursively()
            workC.deleteRecursively()
            tempExportDir.deleteRecursively()
        }
    }

    @Test
    fun auditRound3GuardsPreventCrossDeletionCorruptMigrationAndReplacedFileTrust() = smoke { scope ->
        val server = FakePikPakServer()
        val acct = "audit-r3@example.com"
        val anchor = server.addFolder("PackRoot")
        val workA = Files.createTempDirectory("piko-r3-a").toFile()
        val workB = Files.createTempDirectory("piko-r3-b").toFile()
        val tmpDir = Files.createTempDirectory("piko-r3-tmp").toFile()
        try {
            val http = server.httpClient()
            val providerA = server.provider(makeClient(http, acct))
            val providerB = server.provider(makeClient(http, acct))
            val repoA = object : PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workA)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }

                override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                    val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                    server.addFile(name, parentId, content = bytes).id
                }
            }
            val repoB = object : PikoDriveRepository(providerB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workB)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }

                override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                    val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                    server.addFile(name, parentId, content = bytes).id
                }
            }
            val ledgerA = repoA.vaultLedger!!
            val ledgerB = repoB.vaultLedger!!
            try {
                // Seed 2 batches on A and replicate to B before any compaction
                ledgerA.applyLocalOps(acct, listOf(VaultOp.UpsertFolder("fR3", anchor.id, "R3Dir", 1_000L)), nowMs = 1_000L).getOrThrow()
                ledgerA.applyLocalOps(acct, listOf(VaultOp.UpsertFile("eR3", "vdir:fR3", "r3.mp4", 123L, "GCIDR3", source = "https://mypikpak.com/s/VOR3", createdAt = 1_100L)), nowMs = 1_100L).getOrThrow()

                val syncNoCompactA = VaultOpsSync(providerA, repoA, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100, autoMigrateUncompressedSnapshot = false)
                val syncNoCompactB = VaultOpsSync(providerB, repoB, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100, autoMigrateUncompressedSnapshot = false)
                assertTrue(syncNoCompactA.syncNow())
                assertTrue(syncNoCompactB.syncNow())

                val pikoDir = server.children("").first { it.name == ".piko" }
                val opsDir = server.children(pikoDir.id).first { it.name == VaultOpsSync.SUBFOLDER_NAME }

                // --- P0-01: Two peers independently compact identical covered batch sets -> SA and SB both uploaded ---
                val pathA = kotlinx.io.files.Path(tmpDir.resolve("sa.json.gz").absolutePath)
                val pathB = kotlinx.io.files.Path(tmpDir.resolve("sb.json.gz").absolutePath)
                val (metaA, sizeA) = ledgerA.exportCheckpointSnapshotToFile(acct, pathA, minSyncedBatches = 2, compressGzip = true)!!
                val (metaB, sizeB) = ledgerB.exportCheckpointSnapshotToFile(acct, pathB, minSyncedBatches = 2, compressGzip = true)!!
                assertTrue(metaA.actorId != metaB.actorId, "Two devices must have distinct actorIds")
                val nameA = "${VaultOpsSync.SNAPSHOT_PREFIX}${metaA.logicalClock.toString().padStart(16, '0')}-${metaA.actorId}-${metaA.digest.take(12)}${VaultOpsSync.GZIP_SNAPSHOT_SUFFIX}"
                val nameB = "${VaultOpsSync.SNAPSHOT_PREFIX}${metaB.logicalClock.toString().padStart(16, '0')}-${metaB.actorId}-${metaB.digest.take(12)}${VaultOpsSync.GZIP_SNAPSHOT_SUFFIX}"
                val nodeA = server.addFile(nameA, opsDir.id, content = SystemFileSystem.source(pathA).buffered().use { it.readByteArray() })
                val nodeB = server.addFile(nameB, opsDir.id, content = SystemFileSystem.source(pathB).buffered().use { it.readByteArray() })
                assertTrue(ledgerA.retireCoveredSyncedBatchesFromCurrentNodes(acct, metaA, remoteFileName = nameA, remoteFileId = nodeA.id, remoteSizeBytes = sizeA))
                assertTrue(ledgerB.retireCoveredSyncedBatchesFromCurrentNodes(acct, metaB, remoteFileName = nameB, remoteFileId = nodeB.id, remoteSizeBytes = sizeB))

                // Both devices sync: global canonical winner MUST survive (ZERO cross-deletion!)
                assertTrue(syncNoCompactA.syncNow())
                assertTrue(syncNoCompactB.syncNow())
                val survivingSnaps = server.children(opsDir.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }
                assertEquals(1, survivingSnaps.size, "Exactly ONE global canonical snapshot must survive (no cross-deletion!)")
                val winnerName = maxOf(nameA, nameB)
                assertEquals(winnerName, survivingSnaps.single().name, "Global lexicographical winner must survive")

                // --- P2-01: Compaction threshold counts ONLY uncovered materialized batches ---
                // After retirement, 1 covered leaf batch remains in vault_batches; adding 1 uncovered batch must NOT hit threshold=2!
                val winnerLedger = if (winnerName == nameA) ledgerA else ledgerB
                val winnerSync2 = if (winnerName == nameA) {
                    VaultOpsSync(providerA, repoA, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 2, autoMigrateUncompressedSnapshot = false)
                } else {
                    VaultOpsSync(providerB, repoB, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 2, autoMigrateUncompressedSnapshot = false)
                }
                winnerLedger.applyLocalOps(acct, listOf(VaultOp.UpsertFile("eR3_2", "vdir:fR3", "r3_2.mp4", 200L, "GCIDR3_2", source = "https://mypikpak.com/s/VOR3", createdAt = 1_200L)), nowMs = 1_200L).getOrThrow()
                assertTrue(winnerSync2.syncNow())
                assertEquals(
                    listOf(winnerName),
                    server.children(opsDir.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }.map { it.name },
                    "1 covered leaf + 1 uncovered batch must NOT trigger threshold=2 compaction",
                )

                // --- P0-02: Corrupted/unverified .json.gz sharing legacy .json's metadata must NEVER delete valid .json ---
                val winnerMeta = winnerLedger.checkpointMeta(acct)!!
                val plainPath = kotlinx.io.files.Path(tmpDir.resolve("plain.json").absolutePath)
                val (plainMeta, plainSize) = winnerLedger.exportCheckpointSnapshotToFile(acct, plainPath, minSyncedBatches = 0, compressGzip = false)!!
                val plainName = "${VaultOpsSync.SNAPSHOT_PREFIX}${plainMeta.logicalClock.toString().padStart(16, '0')}-${plainMeta.actorId}-${plainMeta.digest.take(12)}${VaultOpsSync.FILE_SUFFIX}"
                val bogusGzName = "${VaultOpsSync.SNAPSHOT_PREFIX}${plainMeta.logicalClock.toString().padStart(16, '0')}-${plainMeta.actorId}-${plainMeta.digest.take(12)}${VaultOpsSync.GZIP_SNAPSHOT_SUFFIX}"
                // Clear remote snapshots and put valid plain.json + corrupted non-zero bogus.json.gz
                val oldSnapIds = server.children(opsDir.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }.map { it.id }
                if (oldSnapIds.isNotEmpty()) providerA.currentClient.value!!.batchDelete(oldSnapIds)
                val validPlainNode = server.addFile(plainName, opsDir.id, content = SystemFileSystem.source(plainPath).buffered().use { it.readByteArray() })
                server.addFile(bogusGzName, opsDir.id, content = byteArrayOf(0x1F, 0x8B.toByte(), 0x08, 0x00, 0x01, 0x02, 0x03))
                assertTrue(winnerLedger.retireCoveredSyncedBatchesFromCurrentNodes(acct, plainMeta, remoteFileName = plainName, remoteFileId = validPlainNode.id, remoteSizeBytes = plainSize))

                val winnerNoCompact = if (winnerName == nameA) syncNoCompactA else syncNoCompactB
                // Run multiple sync cycles: bogusGzName is NOT physically verified -> validPlainNode MUST survive!
                winnerNoCompact.syncNow()
                winnerNoCompact.syncNow()
                val afterBogusGz = server.children(opsDir.id).map { it.name }
                assertTrue(plainName in afterBogusGz, "Valid legacy .json MUST NOT be deleted when .json.gz is unverified/corrupted!")

                // --- P1-01: Replacing a previously verified remote snapshot with a new fileId under same name must trigger re-verification ---
                val bogusIds = server.children(opsDir.id).filter { it.name == bogusGzName }.map { it.id }
                if (bogusIds.isNotEmpty()) providerA.currentClient.value!!.batchDelete(bogusIds)
                val extraNode = VaultCheckpointNode(
                    nodeId = "extra_divergent_node",
                    isFolder = false,
                    parentFolderId = "vdir:fR3",
                    name = "divergent.mp4",
                    size = 999L,
                    gcid = "GCID_DIV",
                    source = "https://mypikpak.com/s/VODIV",
                    meta = null,
                    restoredFileId = null,
                    createdAt = 5_000L,
                    updatedAt = 5_000L,
                    updatedClock = 5_000L,
                    updatedActor = "divActor",
                )
                val divBatchId = "divActor-1-aaaaaaaaaaaa"
                val divNodes = listOf(extraNode)
                val divDigest = AccountVaultLedger.computeSnapshotDigest(
                    logicalClock = 5_000L,
                    actorId = "divActor",
                    coveredBatchIds = listOf(divBatchId),
                    leafBatchIds = listOf(divBatchId),
                    nodes = divNodes,
                )
                val divSnap = VaultCheckpointSnapshot(
                    schema = 1,
                    logicalClock = 5_000L,
                    actorId = "divActor",
                    createdAt = 5_000L,
                    coveredBatchIds = listOf(divBatchId),
                    leafBatchIds = listOf(divBatchId),
                    nodes = divNodes,
                    digest = divDigest,
                )
                // Replace validPlainNode (old fileId) with a brand-new fileId keeping the SAME filename `plainName`!
                providerA.currentClient.value!!.batchDelete(listOf(validPlainNode.id))
                server.addFile(plainName, opsDir.id, content = AccountVaultLedger.encodeSnapshot(divSnap).encodeToByteArray())
                // SAME device (`winnerLedger`, which holds BOTH `checkpointMeta` matching `plainName`'s clock/actor/digest
                // AND `verified_remote_snapshots_v1` for `validPlainNode.id`) MUST detect changed fileId, refuse logical
                // skip, re-download `plainName`, and merge `extra_divergent_node`!
                assertTrue(winnerNoCompact.syncNow())
                assertTrue(
                    winnerLedger.activeNodesSnapshot().containsKey("extra_divergent_node"),
                    "Same device with verified old fileId MUST re-verify and merge replaced remote snapshot under same filename",
                )

                // --- P1-NEW-01: Interrupted .json -> .json.gz migration recovery ---
                // Simulate crash right after uploading valid .json.gz before recording physical verification:
                // BOTH valid plain.json (verified locally) and unverified valid .json.gz coexist on remote!
                val otherLedger = if (winnerName == nameA) ledgerB else ledgerA
                val otherRepo = if (winnerName == nameA) repoB else repoA
                val otherProvider = if (winnerName == nameA) providerB else providerA
                val recoveryPlainPath = kotlinx.io.files.Path(tmpDir.resolve("rec.json").absolutePath)
                val recoveryGzPath = kotlinx.io.files.Path(tmpDir.resolve("rec.json.gz").absolutePath)
                // Ensure otherLedger has a clean checkpoint with 0 uncovered batches
                otherLedger.applyLocalOps(acct, listOf(VaultOp.UpsertFile("eRec", "vdir:fR3", "rec.mp4", 55L, "GCIDREC", source = "https://mypikpak.com/s/VOR3", createdAt = 2_000L)), nowMs = 2_000L).getOrThrow()
                val recSyncBase = VaultOpsSync(otherProvider, otherRepo, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 100, autoMigrateUncompressedSnapshot = false)
                assertTrue(recSyncBase.syncNow())
                val (recMeta, recPlainSize) = otherLedger.exportCheckpointSnapshotToFile(acct, recoveryPlainPath, minSyncedBatches = 0, compressGzip = false)!!
                val recPlainName = "${VaultOpsSync.SNAPSHOT_PREFIX}${recMeta.logicalClock.toString().padStart(16, '0')}-${recMeta.actorId}-${recMeta.digest.take(12)}${VaultOpsSync.FILE_SUFFIX}"
                val recGzName = "${VaultOpsSync.SNAPSHOT_PREFIX}${recMeta.logicalClock.toString().padStart(16, '0')}-${recMeta.actorId}-${recMeta.digest.take(12)}${VaultOpsSync.GZIP_SNAPSHOT_SUFFIX}"
                // Clear remote snapshots and upload BOTH recPlainName and valid unverified recGzName
                val allSnapIds = server.children(opsDir.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }.map { it.id }
                if (allSnapIds.isNotEmpty()) providerA.currentClient.value!!.batchDelete(allSnapIds)
                val recPlainNode = server.addFile(recPlainName, opsDir.id, content = SystemFileSystem.source(recoveryPlainPath).buffered().use { it.readByteArray() })
                assertTrue(otherLedger.retireCoveredSyncedBatchesFromCurrentNodes(acct, recMeta, remoteFileName = recPlainName, remoteFileId = recPlainNode.id, remoteSizeBytes = recPlainSize))
                // Export valid .json.gz from clean checkpoint, upload to remote, WITHOUT recording it in otherLedger's verified_remote_snapshots_v1!
                otherLedger.exportCheckpointSnapshotToFile(acct, recoveryGzPath, minSyncedBatches = 0, compressGzip = true)!!
                server.addFile(recGzName, opsDir.id, content = SystemFileSystem.source(recoveryGzPath).buffered().use { it.readByteArray() })
                // Run upgraded sync with autoMigrateUncompressedSnapshot = true: must recover by verifying recGzName and pruning recPlainName!
                val recSyncUpgraded = VaultOpsSync(otherProvider, otherRepo, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = true)
                assertTrue(recSyncUpgraded.syncNow())
                val snapsAfterRecovery = server.children(opsDir.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }.map { it.name }
                assertEquals(listOf(recGzName), snapsAfterRecovery, "Interrupted migration recovery must verify .json.gz and prune legacy .json!")

                // --- P1-NEW-02: Equal coveredBatchIds with divergent node states MUST merge instead of skipping/pruning ---
                val workDiv = Files.createTempDirectory("piko-r3-div").toFile()
                try {
                    val repoDiv = PikoDriveRepository(providerA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workDiv))
                    val ledgerDiv = repoDiv.vaultLedger!!
                    try {
                        val sharedCovered = listOf("actX-1-111111111111", "actX-2-222222222222")
                        val sharedLeaves = listOf("actX-2-222222222222")
                        val nodeV1 = VaultCheckpointNode("nDiv", false, anchor.id, "orig_by_A.mp4", 10L, "G1", createdAt = 100L, updatedAt = 100L, updatedClock = 100L, updatedActor = "actA")
                        val nodeV2 = VaultCheckpointNode("nDiv", false, anchor.id, "renamed_by_B.mp4", 10L, "G1", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "actB")
                        val snapA = VaultCheckpointSnapshot(1, 300L, "actA", 300L, sharedCovered, sharedLeaves, listOf(nodeV1), AccountVaultLedger.computeSnapshotDigest(300L, "actA", sharedCovered, sharedLeaves, listOf(nodeV1)))
                        val snapB = VaultCheckpointSnapshot(1, 300L, "actB", 300L, sharedCovered, sharedLeaves, listOf(nodeV2), AccountVaultLedger.computeSnapshotDigest(300L, "actB", sharedCovered, sharedLeaves, listOf(nodeV2)))
                        val pA = kotlinx.io.files.Path(tmpDir.resolve("divA.json").absolutePath)
                        val pB = kotlinx.io.files.Path(tmpDir.resolve("divB.json").absolutePath)
                        val bA = AccountVaultLedger.encodeSnapshot(snapA).encodeToByteArray()
                        val bB = AccountVaultLedger.encodeSnapshot(snapB).encodeToByteArray()
                        SystemFileSystem.sink(pA).buffered().use { it.write(bA) }
                        SystemFileSystem.sink(pB).buffered().use { it.write(bB) }
                        ledgerDiv.applyCheckpointSnapshotFile(acct, pA, remoteFileName = "vault-snapshot-0000000000000300-actA-${snapA.digest.take(12)}.json", remoteFileId = "idA", remoteSizeBytes = bA.size.toLong()).getOrThrow()
                        val statsB = ledgerDiv.applyCheckpointSnapshotFile(acct, pB, remoteFileName = "vault-snapshot-0000000000000300-actB-${snapB.digest.take(12)}.json", remoteFileId = "idB", remoteSizeBytes = bB.size.toLong()).getOrThrow()
                        assertFalse(statsB.skippedAsCovered, "Divergent node state with equal coveredBatchIds MUST NOT skipAsCovered!")
                        assertEquals("renamed_by_B.mp4", ledgerDiv.activeNodesSnapshot()["nDiv"]?.name, "Divergent equal-covered snapshot must merge conflict-free")
                        assertFalse(
                            ledgerDiv.isSnapshotProvenCoveredByCurrentCheckpoint(acct, "idB", "vault-snapshot-0000000000000300-actB-${snapB.digest.take(12)}.json", bB.size.toLong()),
                            "Divergent equal-covered snapshot must NOT be authorized for pruning",
                        )
                    } finally {
                        repoDiv.durableStore?.close()
                    }
                } finally {
                    workDiv.deleteRecursively()
                }

                // --- P1-03: Pure format migration MUST abort if vault_nodes diverges from stored checkpoint digest ---
                val otherDb = otherRepo.durableStore!!.databaseFor(acct)!!
                // otherLedger already has recMeta cleanly retired with 0 uncovered batches; tamper vault_nodes directly!
                otherDb.execute("UPDATE vault_nodes SET name = 'TAMPERED' WHERE node_id = 'eRec'")
                val driftPath = kotlinx.io.files.Path(tmpDir.resolve("drift.json.gz").absolutePath)
                val driftExport = otherLedger.exportCheckpointSnapshotToFileDetailed(acct, driftPath, minSyncedBatches = 0, compressGzip = true)
                assertTrue(driftExport is CheckpointExportResult.IntegrityDrift, "Pure format migration MUST return IntegrityDrift when vault_nodes diverges from checkpoint digest")
            } finally {
                repoA.durableStore?.close()
                repoB.durableStore?.close()
            }
        } finally {
            workA.deleteRecursively()
            workB.deleteRecursively()
            tmpDir.deleteRecursively()
        }
    }

    @Test
    fun round22AuditRegressionFixes_concurrentDivergentPruneGuardCommutativeMergeAndLegacyRecovery() = smoke { scope ->
        val acct = "r22@example.com"

        // --- 1. P1-02 (algebraic): mergeCheckpointNodes MUST be commutative, associative, and idempotent on identical stamps ---
        val nA = VaultCheckpointNode("nTie", false, "real:p2", "original_state.mp4", 100L, "GCID1", createdAt = 10L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
        val nB = VaultCheckpointNode("nTie", false, "real:p2", "renamed_state.mp4", 100L, "GCID1", createdAt = 20L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
        val nC = VaultCheckpointNode("nTie", false, "real:p2", "middle_state.mp4", 100L, "GCID1", createdAt = 15L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X", deletedAt = 250L, deletedClock = 250L, deletedActor = "Y")
        assertEquals(AccountVaultLedger.mergeCheckpointNodes(nA, nB), AccountVaultLedger.mergeCheckpointNodes(nB, nA), "merge(A, B) must equal merge(B, A)")
        assertEquals(nA, AccountVaultLedger.mergeCheckpointNodes(nA, nA), "merge(A, A) must equal A")
        assertEquals(nC, AccountVaultLedger.mergeCheckpointNodes(nC, nC), "merge(C, C) must equal C")
        val perms = listOf(
            Triple(nA, nB, nC), Triple(nA, nC, nB),
            Triple(nB, nA, nC), Triple(nB, nC, nA),
            Triple(nC, nA, nB), Triple(nC, nB, nA),
        )
        val expectedTriple = AccountVaultLedger.mergeCheckpointNodes(AccountVaultLedger.mergeCheckpointNodes(nA, nB), nC)
        for ((x, y, z) in perms) {
            assertEquals(expectedTriple, AccountVaultLedger.mergeCheckpointNodes(AccountVaultLedger.mergeCheckpointNodes(x, y), z), "Left-associated merge must be order-independent")
            assertEquals(expectedTriple, AccountVaultLedger.mergeCheckpointNodes(x, AccountVaultLedger.mergeCheckpointNodes(y, z)), "Right-associated merge must be associative")
        }

        // --- 2. P1-02 (end-to-end ledger convergence) + P2-01 (no repeated full re-download across 3 syncs) ---
        val server = FakePikPakServer()
        val anchor = server.addFolder("VaultR22")
        val work1 = Files.createTempDirectory("piko-r22-1").toFile()
        val work2 = Files.createTempDirectory("piko-r22-2").toFile()
        val tmpDir = Files.createTempDirectory("piko-r22-tmp").toFile()
        try {
            val http = server.httpClient()
            val provider1 = server.provider(makeClient(http, acct))
            val provider2 = server.provider(makeClient(http, acct))
            val downloads1 = AtomicInteger(0)
            val repo1 = object : PikoDriveRepository(provider1, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(work1)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }
                override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                    val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                    server.addFile(name, parentId, content = bytes).id
                }
                override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                    downloads1.incrementAndGet()
                    return super.downloadToFile(fileId, destPath)
                }
            }
            val repo2 = object : PikoDriveRepository(provider2, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(work2)) {
                override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                    server.addFile(name, parentId, content = bytes).id
                }
                override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                    val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                    server.addFile(name, parentId, content = bytes).id
                }
            }
            val ledger1 = repo1.vaultLedger!!
            val ledger2 = repo2.vaultLedger!!
            try {
                val tieCovered = listOf("actX-1-111111111111", "actX-2-222222222222")
                val tieLeaves = listOf("actX-2-222222222222")
                val tieA = VaultCheckpointNode("nTie", false, anchor.id, "original_state.mp4", 10L, "GTIE", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                val tieB = VaultCheckpointNode("nTie", false, anchor.id, "renamed_state.mp4", 10L, "GTIE", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                val snapTieA = VaultCheckpointSnapshot(1, 300L, "actA", 300L, tieCovered, tieLeaves, listOf(tieA), AccountVaultLedger.computeSnapshotDigest(300L, "actA", tieCovered, tieLeaves, listOf(tieA)))
                val snapTieB = VaultCheckpointSnapshot(1, 300L, "actB", 300L, tieCovered, tieLeaves, listOf(tieB), AccountVaultLedger.computeSnapshotDigest(300L, "actB", tieCovered, tieLeaves, listOf(tieB)))
                val pTieA = kotlinx.io.files.Path(tmpDir.resolve("tieA.json").absolutePath)
                val pTieB = kotlinx.io.files.Path(tmpDir.resolve("tieB.json").absolutePath)
                val bTieA = AccountVaultLedger.encodeSnapshot(snapTieA).encodeToByteArray()
                val bTieB = AccountVaultLedger.encodeSnapshot(snapTieB).encodeToByteArray()
                SystemFileSystem.sink(pTieA).buffered().use { it.write(bTieA) }
                SystemFileSystem.sink(pTieB).buffered().use { it.write(bTieB) }
                val tieNameA = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000300-actA-${snapTieA.digest.take(12)}.json"
                val tieNameB = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000300-actB-${snapTieB.digest.take(12)}.json"

                // Device 1 applies A then B; Device 2 applies B then A -> MUST converge to identical node & digest!
                ledger1.applyCheckpointSnapshotFile(acct, pTieA, remoteFileName = tieNameA, remoteFileId = "tieIdA", remoteSizeBytes = bTieA.size.toLong()).getOrThrow()
                ledger1.applyCheckpointSnapshotFile(acct, pTieB, remoteFileName = tieNameB, remoteFileId = "tieIdB", remoteSizeBytes = bTieB.size.toLong()).getOrThrow()
                ledger2.applyCheckpointSnapshotFile(acct, pTieB, remoteFileName = tieNameB, remoteFileId = "tieIdB", remoteSizeBytes = bTieB.size.toLong()).getOrThrow()
                ledger2.applyCheckpointSnapshotFile(acct, pTieA, remoteFileName = tieNameA, remoteFileId = "tieIdA", remoteSizeBytes = bTieA.size.toLong()).getOrThrow()
                assertEquals(ledger1.activeNodesSnapshot()["nTie"]?.name, ledger2.activeNodesSnapshot()["nTie"]?.name, "Swapped merge order on identical (clock, actor) MUST converge to same node state")
                assertEquals("renamed_state.mp4", ledger1.activeNodesSnapshot()["nTie"]?.name)
                assertEquals(ledger1.checkpointMeta(acct)!!.digest, ledger2.checkpointMeta(acct)!!.digest, "Swapped merge order MUST converge to identical checkpoint digest")

                // P2-01: Put both divergent snapshots on remote, run 3 consecutive syncNow() rounds ->
                // divergent snapshot is downloaded ONCE, NEVER deleted, and NOT re-downloaded on rounds 2 & 3!
                val pikoDir = server.addFolder(".piko")
                val opsDir = server.addFolder(VaultOpsSync.SUBFOLDER_NAME, pikoDir.id)
                val remTieA = server.addFile(tieNameA, opsDir.id, content = bTieA)
                val remTieB = server.addFile(tieNameB, opsDir.id, content = bTieB)
                val syncP201 = VaultOpsSync(provider1, repo1, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = false)
                downloads1.set(0)
                assertTrue(syncP201.syncNow())
                val dlAfterRound1 = downloads1.get()
                assertTrue(dlAfterRound1 >= 1, "Round 1 must verify remote snapshots with actual server fileIds")
                assertTrue(syncP201.syncNow())
                assertTrue(syncP201.syncNow())
                assertEquals(dlAfterRound1, downloads1.get(), "Rounds 2 & 3 MUST NOT repeatedly re-download non-prunable divergent snapshots!")
                val remainingTieIds = server.children(opsDir.id).map { it.id }.toSet()
                assertTrue(remTieA.id in remainingTieIds && remTieB.id in remainingTieIds, "Divergent equal-covered snapshots must remain preserved on remote")
            } finally {
                repo1.durableStore?.close()
                repo2.durableStore?.close()
            }

            // --- 3. P1-01 (full syncNow integration): concurrent divergent equal-covered snapshot uploaded during compaction MUST NOT be deleted ---
            val serverConc = FakePikPakServer()
            val anchorConc = serverConc.addFolder("VaultConc")
            val workConc = Files.createTempDirectory("piko-r22-conc").toFile()
            try {
                val httpConc = serverConc.httpClient()
                val provConc = serverConc.provider(makeClient(httpConc, acct))
                val pikoConc = serverConc.addFolder(".piko")
                val opsConc = serverConc.addFolder(VaultOpsSync.SUBFOLDER_NAME, pikoConc.id)
                var injectConcurrentB: (() -> Unit)? = null
                val repoConc = object : PikoDriveRepository(provConc, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workConc)) {
                    override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                        serverConc.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                        // Peer B uploads divergent equal-covered snapshot right between A's first listFiles and post-upload listFiles!
                        injectConcurrentB?.invoke()
                        injectConcurrentB = null
                        val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                        serverConc.addFile(name, parentId, content = bytes).id
                    }
                }
                val ledgerConc = repoConc.vaultLedger!!
                try {
                    val cov = listOf("actZ-1-111111111111")
                    val nodeA = VaultCheckpointNode("nConc", false, anchorConc.id, "state_from_A.mp4", 10L, "GCONC", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val nodeB = VaultCheckpointNode("nConc", false, anchorConc.id, "zz_state_from_B.mp4", 10L, "GCONC", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    // Give A actorId "actZ" (higher canonical sort than B's "actA") so A's .json.gz wins global election!
                    val snapA = VaultCheckpointSnapshot(1, 500L, "actZ", 500L, cov, cov, listOf(nodeA), AccountVaultLedger.computeSnapshotDigest(500L, "actZ", cov, cov, listOf(nodeA)))
                    val snapB = VaultCheckpointSnapshot(1, 500L, "actA", 500L, cov, cov, listOf(nodeB), AccountVaultLedger.computeSnapshotDigest(500L, "actA", cov, cov, listOf(nodeB)))
                    val nameAPlain = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000500-actZ-${snapA.digest.take(12)}.json"
                    val nameBPlain = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000500-actA-${snapB.digest.take(12)}.json"
                    val bytesA = AccountVaultLedger.encodeSnapshot(snapA).encodeToByteArray()
                    val bytesB = AccountVaultLedger.encodeSnapshot(snapB).encodeToByteArray()
                    val remA = serverConc.addFile(nameAPlain, opsConc.id, content = bytesA)
                    val pA = kotlinx.io.files.Path(tmpDir.resolve("concA.json").absolutePath)
                    SystemFileSystem.sink(pA).buffered().use { it.write(bytesA) }
                    ledgerConc.applyCheckpointSnapshotFile(acct, pA, remoteFileName = nameAPlain, remoteFileId = remA.id, remoteSizeBytes = bytesA.size.toLong()).getOrThrow()

                    var concurrentBId = ""
                    injectConcurrentB = {
                        concurrentBId = serverConc.addFile(nameBPlain, opsConc.id, content = bytesB).id
                    }

                    val syncConc = VaultOpsSync(provConc, repoConc, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = true)
                    val concRound1 = syncConc.syncAccount(acct).getOrThrow()
                    assertEquals(
                        VaultOpsSyncOutcome.PENDING_RETRY,
                        concRound1,
                        "P2-01: compaction deferred by concurrent peer snapshot must signal PENDING_RETRY for automatic follow-up sync",
                    )
                    assertTrue(concurrentBId.isNotBlank(), "Concurrent peer B snapshot must have been uploaded mid-compaction")
                    val filesAfterRound1 = serverConc.children(opsConc.id).map { it.id }.toSet()
                    assertTrue(concurrentBId in filesAfterRound1, "P1-01: Compaction MUST NOT delete a concurrently uploaded divergent peer snapshot!")

                    // Next normal sync round pulls & merges peer B deterministically and STILL preserves peer B!
                    assertTrue(syncConc.syncNow())
                    assertEquals("zz_state_from_B.mp4", ledgerConc.activeNodesSnapshot()["nConc"]?.name, "Next sync must pull and deterministically merge concurrent peer B")
                    val filesAfterRound2 = serverConc.children(opsConc.id).map { it.id }.toSet()
                    assertTrue(concurrentBId in filesAfterRound2, "Divergent peer B snapshot must still be preserved after merge")
                } finally {
                    repoConc.durableStore?.close()
                }
            } finally {
                workConc.deleteRecursively()
            }

            // --- 4. P1-03 (full syncNow integration): legacy v1.8.2 upgrade (EMPTY verified_remote_snapshots_v1) + interrupted GZIP migration MUST recover and prune legacy .json ---
            // --- 5. P2-NEW-02: winner changes mid-flight before delete -> confirmCanonicalWinnerBeforeDelete aborts delete ---
            // --- 6. P2-NEW-01: default compactionThreshold=64 IntegrityDrift enforces 10-minute backoff ---
            val serverLeg = FakePikPakServer()
            val anchorLeg = serverLeg.addFolder("VaultLegacy")
            val workLeg = Files.createTempDirectory("piko-r22-leg").toFile()
            try {
                val httpLeg = serverLeg.httpClient()
                val provLeg = serverLeg.provider(makeClient(httpLeg, acct))
                val pikoLeg = serverLeg.addFolder(".piko")
                val opsLeg = serverLeg.addFolder(VaultOpsSync.SUBFOLDER_NAME, pikoLeg.id)
                var onNextDownload: (() -> Unit)? = null
                val uploadCountLeg = AtomicInteger(0)
                val repoLeg = object : PikoDriveRepository(provLeg, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workLeg)) {
                    override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                        serverLeg.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                        uploadCountLeg.incrementAndGet()
                        val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                        serverLeg.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                        val res = super.downloadToFile(fileId, destPath)
                        onNextDownload?.invoke()
                        onNextDownload = null
                        return res
                    }
                }
                val ledgerLeg = repoLeg.vaultLedger!!
                try {
                    val covLeg = listOf("actLeg-1-111111111111")
                    val nodeLeg = VaultCheckpointNode("nLeg", false, anchorLeg.id, "legacy.mp4", 42L, "GLEG", createdAt = 100L, updatedAt = 100L, updatedClock = 100L, updatedActor = "actLeg")
                    val snapLeg = VaultCheckpointSnapshot(1, 600L, "actLeg", 600L, covLeg, covLeg, listOf(nodeLeg), AccountVaultLedger.computeSnapshotDigest(600L, "actLeg", covLeg, covLeg, listOf(nodeLeg)))
                    val legPlainName = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000600-actLeg-${snapLeg.digest.take(12)}.json"
                    val legGzName = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000600-actLeg-${snapLeg.digest.take(12)}.json.gz"
                    // Simulate pre-v1.8.3 (a6f40f21) local state: checkpoint retired via legacy path with ZERO verified_remote_snapshots_v1!
                    ledgerLeg.applyCheckpointSnapshot(acct, snapLeg, remoteFileName = legPlainName).getOrThrow()
                    val dbLeg = repoLeg.durableStore!!.databaseFor(acct)!!
                    dbLeg.execute("DELETE FROM vault_ledger_meta WHERE key = 'verified_remote_snapshots_v1'")
                    assertEquals(
                        0L,
                        dbLeg.query("SELECT COUNT(*) FROM vault_ledger_meta WHERE key = 'verified_remote_snapshots_v1'").use { c -> if (c.next()) c.long(0) ?: 0L else 0L },
                        "Precondition: upgraded legacy DB must have zero verified_remote_snapshots_v1 records",
                    )

                    // Export valid .json.gz and put BOTH legacy .json and unverified .json.gz on remote (crashed migration)
                    val pLegGz = kotlinx.io.files.Path(tmpDir.resolve("leg.json.gz").absolutePath)
                    ledgerLeg.exportCheckpointSnapshotToFile(acct, pLegGz, minSyncedBatches = 0, compressGzip = true)!!
                    val legPlainBytes = AccountVaultLedger.encodeSnapshot(snapLeg).encodeToByteArray()
                    val legGzBytes = SystemFileSystem.source(pLegGz).buffered().use { it.readByteArray() }
                    val remLegPlain = serverLeg.addFile(legPlainName, opsLeg.id, content = legPlainBytes)
                    val remLegGz = serverLeg.addFile(legGzName, opsLeg.id, content = legGzBytes)

                    // First test P2-NEW-02: while recovering, a strictly higher-ordered canonical winner appears before delete -> MUST abort delete!
                    val snapHigher = VaultCheckpointSnapshot(1, 700L, "actLeg", 700L, covLeg, covLeg, listOf(nodeLeg), AccountVaultLedger.computeSnapshotDigest(700L, "actLeg", covLeg, covLeg, listOf(nodeLeg)))
                    val higherName = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000700-actLeg-${snapHigher.digest.take(12)}.json.gz"
                    var injectedHigherId = ""
                    onNextDownload = {
                        injectedHigherId = serverLeg.addFile(higherName, opsLeg.id, content = legGzBytes).id
                    }
                    val syncLeg = VaultOpsSync(provLeg, repoLeg, scope, MutableStateFlow(true), pushDelayMs = 50_000L, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = true)
                    assertTrue(syncLeg.syncNow())
                    assertTrue(injectedHigherId.isNotBlank())
                    val idsAfterWinnerShift = serverLeg.children(opsLeg.id).map { it.id }.toSet()
                    assertTrue(remLegPlain.id in idsAfterWinnerShift && remLegGz.id in idsAfterWinnerShift, "P2-NEW-02: winner change before batchDelete MUST abort remote deletion!")

                    // Now remove the injected higher placeholder and clear verified records to test clean P1-03 legacy recovery!
                    provLeg.currentClient.value!!.batchDelete(listOf(injectedHigherId))
                    dbLeg.execute("DELETE FROM vault_ledger_meta WHERE key = 'verified_remote_snapshots_v1'")
                    assertTrue(syncLeg.syncNow())
                    val snapsAfterLegRecovery = serverLeg.children(opsLeg.id).filter { it.name.startsWith(VaultOpsSync.SNAPSHOT_PREFIX) }.map { it.name }
                    assertEquals(listOf(legGzName), snapsAfterLegRecovery, "P1-03: legacy DB upgrade with interrupted GZIP migration MUST verify both files and prune legacy .json!")

                    // Finally test P2-NEW-01: default threshold (64) IntegrityDrift enforces 10-minute backoff!
                    provLeg.currentClient.value!!.batchDelete(listOf(remLegGz.id))
                    serverLeg.addFile(legPlainName, opsLeg.id, content = legPlainBytes)
                    dbLeg.execute("UPDATE vault_nodes SET name = 'DRIFTED' WHERE node_id = 'nLeg'")
                    uploadCountLeg.set(0)
                    assertTrue(syncLeg.syncNow()) // hits IntegrityDrift -> records 10-min backoff
                    assertEquals(0, uploadCountLeg.get(), "IntegrityDrift must abort before uploading")
                    // Fix vault_nodes immediately and re-run within 10 minutes: backoff MUST suppress re-export!
                    dbLeg.execute("UPDATE vault_nodes SET name = 'legacy.mp4' WHERE node_id = 'nLeg'")
                    assertTrue(syncLeg.syncNow())
                    assertEquals(0, uploadCountLeg.get(), "P2-NEW-01: consecutive sync within 10-min backoff MUST NOT re-run expensive compaction export")
                } finally {
                    repoLeg.durableStore?.close()
                }
            } finally {
                workLeg.deleteRecursively()
            }

            // --- 7. Round-23 P1-NEW-01: strict-subset divergent snapshot MUST merge & survive compaction/prune, and swapped pull order MUST converge ---
            val serverSub = FakePikPakServer()
            val anchorSub = serverSub.addFolder("VaultSub")
            val workSubA = Files.createTempDirectory("piko-r23-sub-a").toFile()
            val workSubB = Files.createTempDirectory("piko-r23-sub-b").toFile()
            try {
                val httpSub = serverSub.httpClient()
                val provSubA = serverSub.provider(makeClient(httpSub, acct))
                val provSubB = serverSub.provider(makeClient(httpSub, acct))
                val pikoSub = serverSub.addFolder(".piko")
                val opsSub = serverSub.addFolder(VaultOpsSync.SUBFOLDER_NAME, pikoSub.id)
                var injectStrictSubsetB: (() -> Unit)? = null
                val repoSubA = object : PikoDriveRepository(provSubA, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workSubA)) {
                    override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                        serverSub.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                        injectStrictSubsetB?.invoke()
                        injectStrictSubsetB = null
                        val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                        serverSub.addFile(name, parentId, content = bytes).id
                    }
                }
                val repoSubB = object : PikoDriveRepository(provSubB, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workSubB)) {
                    override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                        serverSub.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                        val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                        serverSub.addFile(name, parentId, content = bytes).id
                    }
                }
                val ledgerSubA = repoSubA.vaultLedger!!
                val ledgerSubB = repoSubB.vaultLedger!!
                try {
                    val covAB = listOf("actX-1-111111111111", "actX-2-222222222222")
                    val covAPlus3 = listOf("actX-1-111111111111", "actX-2-222222222222", "actZ-3-333333333333")
                    val nodeDisputedA = VaultCheckpointNode("nSub", false, anchorSub.id, "a_state.mp4", 10L, "GSUB", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val nodeDisputedB = VaultCheckpointNode("nSub", false, anchorSub.id, "zz_b_wins.mp4", 10L, "GSUB", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val nodeExtra3 = VaultCheckpointNode("nBatch3", false, anchorSub.id, "extra3.mp4", 20L, "GEX3", createdAt = 300L, updatedAt = 300L, updatedClock = 300L, updatedActor = "actZ")

                    // A has superset {1, 2, 3} with losing state on nSub + extra node nBatch3; B has strict subset {1, 2} with winning state on nSub!
                    val snapSubA = VaultCheckpointSnapshot(1, 500L, "actZ", 500L, covAPlus3, listOf("actZ-3-333333333333"), listOf(nodeDisputedA, nodeExtra3), AccountVaultLedger.computeSnapshotDigest(500L, "actZ", covAPlus3, listOf("actZ-3-333333333333"), listOf(nodeDisputedA, nodeExtra3)))
                    val snapSubB = VaultCheckpointSnapshot(1, 450L, "actA", 450L, covAB, listOf("actX-2-222222222222"), listOf(nodeDisputedB), AccountVaultLedger.computeSnapshotDigest(450L, "actA", covAB, listOf("actX-2-222222222222"), listOf(nodeDisputedB)))
                    val nameSubAPlain = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000500-actZ-${snapSubA.digest.take(12)}.json"
                    val nameSubBPlain = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000450-actA-${snapSubB.digest.take(12)}.json"
                    val bytesSubA = AccountVaultLedger.encodeSnapshot(snapSubA).encodeToByteArray()
                    val bytesSubB = AccountVaultLedger.encodeSnapshot(snapSubB).encodeToByteArray()

                    val remSubA = serverSub.addFile(nameSubAPlain, opsSub.id, content = bytesSubA)
                    val pSubA = kotlinx.io.files.Path(tmpDir.resolve("subA.json").absolutePath)
                    val pSubB = kotlinx.io.files.Path(tmpDir.resolve("subB.json").absolutePath)
                    SystemFileSystem.sink(pSubA).buffered().use { it.write(bytesSubA) }
                    SystemFileSystem.sink(pSubB).buffered().use { it.write(bytesSubB) }
                    ledgerSubA.applyCheckpointSnapshotFile(acct, pSubA, remoteFileName = nameSubAPlain, remoteFileId = remSubA.id, remoteSizeBytes = bytesSubA.size.toLong()).getOrThrow()

                    var strictSubBId = ""
                    injectStrictSubsetB = {
                        strictSubBId = serverSub.addFile(nameSubBPlain, opsSub.id, content = bytesSubB).id
                    }

                    val syncSubA = VaultOpsSync(provSubA, repoSubA, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = true)
                    // Round 1: A uploads {1,2,3} .json.gz, sees concurrent strict-subset B -> defers cleanup & returns PENDING_RETRY
                    assertEquals(VaultOpsSyncOutcome.PENDING_RETRY, syncSubA.syncAccount(acct).getOrThrow())
                    assertTrue(strictSubBId.isNotBlank())
                    assertTrue(strictSubBId in serverSub.children(opsSub.id).map { it.id }, "Round 1 must not delete concurrent strict-subset B")

                    // Round 2: A pulls strict-subset B -> MUST detect non-dominated node nSub, merge zz_b_wins.mp4, AND keep B preserved on remote!
                    assertTrue(syncSubA.syncNow())
                    assertEquals("zz_b_wins.mp4", ledgerSubA.activeNodesSnapshot()["nSub"]?.name, "P1-NEW-01: strict-subset divergent snapshot MUST merge winning state instead of being skipped!")
                    assertEquals("extra3.mp4", ledgerSubA.activeNodesSnapshot()["nBatch3"]?.name, "Superset batch-3 node must be preserved after merging strict-subset B")
                    assertTrue(strictSubBId in serverSub.children(opsSub.id).map { it.id }, "P1-NEW-01: unmerged/divergent strict-subset snapshot B MUST NOT be pruned!")

                    // Reverse pull order: Device B starts with {1, 2} (zz_b_wins.mp4) and pulls A's superset {1, 2, 3} (a_state.mp4) -> MUST merge (not clobber!) and converge to identical digest!
                    ledgerSubB.applyCheckpointSnapshotFile(acct, pSubB, remoteFileName = nameSubBPlain, remoteFileId = strictSubBId, remoteSizeBytes = bytesSubB.size.toLong()).getOrThrow()
                    ledgerSubB.applyCheckpointSnapshotFile(acct, pSubA, remoteFileName = nameSubAPlain, remoteFileId = remSubA.id, remoteSizeBytes = bytesSubA.size.toLong()).getOrThrow()
                    assertEquals("zz_b_wins.mp4", ledgerSubB.activeNodesSnapshot()["nSub"]?.name, "Reverse pull of superset A MUST NOT clobber local winning state on B!")
                    assertEquals("extra3.mp4", ledgerSubB.activeNodesSnapshot()["nBatch3"]?.name)
                    assertEquals(ledgerSubA.checkpointMeta(acct)!!.digest, ledgerSubB.checkpointMeta(acct)!!.digest, "Swapped pull order between superset A and strict-subset B MUST converge to identical digest!")
                } finally {
                    repoSubA.durableStore?.close()
                    repoSubB.durableStore?.close()
                }
            } finally {
                workSubA.deleteRecursively()
                workSubB.deleteRecursively()
            }

            // --- 8. Round-23 P1-NEW-02: non-prunable winning .json.gz MUST NOT be re-downloaded or promoted to prunable=true by recoverUnverifiedMigratedGzipSnapshot() ---
            val serverRecDiv = FakePikPakServer()
            val anchorRecDiv = serverRecDiv.addFolder("VaultRecDiv")
            val workRecDiv = Files.createTempDirectory("piko-r23-recdiv").toFile()
            try {
                val httpRecDiv = serverRecDiv.httpClient()
                val provRecDiv = serverRecDiv.provider(makeClient(httpRecDiv, acct))
                val pikoRecDiv = serverRecDiv.addFolder(".piko")
                val opsRecDiv = serverRecDiv.addFolder(VaultOpsSync.SUBFOLDER_NAME, pikoRecDiv.id)
                val downloadsRecDiv = AtomicInteger(0)
                val repoRecDiv = object : PikoDriveRepository(provRecDiv, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workRecDiv)) {
                    override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                        serverRecDiv.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                        val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                        serverRecDiv.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun downloadToFile(fileId: String, destPath: kotlinx.io.files.Path): Result<Long> {
                        downloadsRecDiv.incrementAndGet()
                        return super.downloadToFile(fileId, destPath)
                    }
                }
                val ledgerRecDiv = repoRecDiv.vaultLedger!!
                try {
                    val covRD = listOf("actRD-1-111111111111")
                    val nodePlainA = VaultCheckpointNode("nRD", false, anchorRecDiv.id, "a_old_plain.mp4", 10L, "GRD", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    // GZIP B wins EVERY tie-break field on nRD, so merge(A, B) produces the EXACT SAME checkpoint digest as B!
                    val nodeGzB = VaultCheckpointNode("nRD", false, anchorRecDiv.id, "zz_gz_winner.mp4", 10L, "GRD", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val snapPlainA = VaultCheckpointSnapshot(1, 800L, "actA", 800L, covRD, covRD, listOf(nodePlainA), AccountVaultLedger.computeSnapshotDigest(800L, "actA", covRD, covRD, listOf(nodePlainA)))
                    val snapGzB = VaultCheckpointSnapshot(1, 800L, "actZ", 800L, covRD, covRD, listOf(nodeGzB), AccountVaultLedger.computeSnapshotDigest(800L, "actZ", covRD, covRD, listOf(nodeGzB)))
                    val namePlainA = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000800-actA-${snapPlainA.digest.take(12)}.json"
                    val nameGzB = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000800-actZ-${snapGzB.digest.take(12)}.json.gz"
                    val bytesPlainA = AccountVaultLedger.encodeSnapshot(snapPlainA).encodeToByteArray()
                    val pPlainA = kotlinx.io.files.Path(tmpDir.resolve("rdA.json").absolutePath)
                    SystemFileSystem.sink(pPlainA).buffered().use { it.write(bytesPlainA) }
                    val pGzB = kotlinx.io.files.Path(tmpDir.resolve("rdB.json.gz").absolutePath)
                    openGzipFileSink(pGzB).buffered().use { it.write(AccountVaultLedger.encodeSnapshot(snapGzB).encodeToByteArray()) }
                    val bytesGzB = SystemFileSystem.source(pGzB).buffered().use { it.readByteArray() }

                    val remPlainA = serverRecDiv.addFile(namePlainA, opsRecDiv.id, content = bytesPlainA)
                    val remGzB = serverRecDiv.addFile(nameGzB, opsRecDiv.id, content = bytesGzB)
                    // Pre-verify plainA locally (matching step 1 of Codex P1-NEW-02 sequence)
                    ledgerRecDiv.applyCheckpointSnapshotFile(acct, pPlainA, remoteFileName = namePlainA, remoteFileId = remPlainA.id, remoteSizeBytes = bytesPlainA.size.toLong()).getOrThrow()

                    // Run 3 consecutive syncs WITH autoMigrateUncompressedSnapshot = true!
                    val syncRecDiv = VaultOpsSync(provRecDiv, repoRecDiv, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = true)
                    downloadsRecDiv.set(0)
                    assertTrue(syncRecDiv.syncNow())
                    assertEquals(1, downloadsRecDiv.get(), "P1-NEW-02: round 1 must download divergent gzB exactly ONCE (NOT re-download in recoverUnverifiedMigratedGzipSnapshot!)")
                    assertTrue(syncRecDiv.syncNow())
                    assertTrue(syncRecDiv.syncNow())
                    assertEquals(1, downloadsRecDiv.get(), "P1-NEW-02: rounds 2 & 3 must NOT re-download non-prunable winning gzB")
                    assertTrue(ledgerRecDiv.isSnapshotMarkedNonPrunable(acct, remGzB.id, nameGzB, bytesGzB.size.toLong()), "gzB must remain marked non-prunable")
                    assertFalse(ledgerRecDiv.isRemoteSnapshotPhysicallyVerified(acct, remGzB.id, nameGzB, bytesGzB.size.toLong()), "non-prunable gzB must NEVER be promoted to authorize pruning")
                    val remainingRdIds = serverRecDiv.children(opsRecDiv.id).map { it.id }.toSet()
                    assertTrue(remPlainA.id in remainingRdIds && remGzB.id in remainingRdIds, "P1-NEW-02: legacy plainA MUST NOT be pruned by a divergent non-prunable gzB!")
                } finally {
                    repoRecDiv.durableStore?.close()
                }
            } finally {
                workRecDiv.deleteRecursively()
            }

            // --- 9. Round-23 P3-01: anomalous null vs empty deletedActor tie-break is strictly commutative ---
            val tombNull = VaultCheckpointNode("nTomb", false, "real:p", "t.mp4", 1L, "GT", createdAt = 1L, updatedAt = 10L, updatedClock = 10L, updatedActor = "X", deletedAt = 20L, deletedClock = 20L, deletedActor = null)
            val tombEmpty = tombNull.copy(deletedActor = "")
            assertEquals(
                AccountVaultLedger.mergeCheckpointNodes(tombNull, tombEmpty),
                AccountVaultLedger.mergeCheckpointNodes(tombEmpty, tombNull),
                "P3-01: null vs empty deletedActor merge must be commutative",
            )

            // --- 10. Round-24 P1-01 Repro Path 1: pre-verified A.json + divergent winning B.json + auto GZIP migration MUST NOT delete A.json across 3 syncs ---
            val serverR24 = FakePikPakServer()
            val anchorR24 = serverR24.addFolder("VaultR24")
            val workR24 = Files.createTempDirectory("piko-r24-p1").toFile()
            try {
                val httpR24 = serverR24.httpClient()
                val provR24 = serverR24.provider(makeClient(httpR24, acct))
                val pikoR24 = serverR24.addFolder(".piko")
                val opsR24 = serverR24.addFolder(VaultOpsSync.SUBFOLDER_NAME, pikoR24.id)
                val repoR24 = object : PikoDriveRepository(provR24, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workR24)) {
                    override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                        serverR24.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                        val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                        serverR24.addFile(name, parentId, content = bytes).id
                    }
                }
                val ledgerR24 = repoR24.vaultLedger!!
                try {
                    val cov24 = listOf("act24-1-111111111111", "act24-2-222222222222")
                    val leaf24 = listOf("act24-2-222222222222")
                    val nodeA24 = VaultCheckpointNode("n24", false, anchorR24.id, "a_branch.mp4", 10L, "G24", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val nodeB24 = VaultCheckpointNode("n24", false, anchorR24.id, "zz_b_branch.mp4", 10L, "G24", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val snapA24 = VaultCheckpointSnapshot(1, 900L, "actA", 900L, cov24, leaf24, listOf(nodeA24), AccountVaultLedger.computeSnapshotDigest(900L, "actA", cov24, leaf24, listOf(nodeA24)))
                    val snapB24 = VaultCheckpointSnapshot(1, 900L, "actZ", 900L, cov24, leaf24, listOf(nodeB24), AccountVaultLedger.computeSnapshotDigest(900L, "actZ", cov24, leaf24, listOf(nodeB24)))
                    val nameA24 = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000900-actA-${snapA24.digest.take(12)}.json"
                    val nameB24 = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000900-actZ-${snapB24.digest.take(12)}.json"
                    val bytesA24 = AccountVaultLedger.encodeSnapshot(snapA24).encodeToByteArray()
                    val bytesB24 = AccountVaultLedger.encodeSnapshot(snapB24).encodeToByteArray()
                    val remA24 = serverR24.addFile(nameA24, opsR24.id, content = bytesA24)
                    val remB24 = serverR24.addFile(nameB24, opsR24.id, content = bytesB24)
                    val pA24 = kotlinx.io.files.Path(tmpDir.resolve("r24A.json").absolutePath)
                    SystemFileSystem.sink(pA24).buffered().use { it.write(bytesA24) }
                    // Step 1: A is applied & physically verified with prunable=true under digest(A)
                    ledgerR24.applyCheckpointSnapshotFile(acct, pA24, remoteFileName = nameA24, remoteFileId = remA24.id, remoteSizeBytes = bytesA24.size.toLong()).getOrThrow()
                    assertTrue(ledgerR24.isSnapshotProvenCoveredByCurrentCheckpoint(acct, remA24.id, nameA24, bytesA24.size.toLong()))

                    // Steps 2-10: Run 3 syncNow() rounds with autoMigrateUncompressedSnapshot=true (pulls B, merges, uploads GZIP C, recovers C)
                    val syncR24 = VaultOpsSync(provR24, repoR24, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = true)
                    assertTrue(syncR24.syncNow())
                    assertTrue(syncR24.syncNow())
                    assertTrue(syncR24.syncNow())
                    assertEquals("zz_b_branch.mp4", ledgerR24.activeNodesSnapshot()["n24"]?.name)
                    assertFalse(
                        ledgerR24.isSnapshotProvenCoveredByCurrentCheckpoint(acct, remA24.id, nameA24, bytesA24.size.toLong()),
                        "P1-01: A's old prunable proof bound to digest(A) MUST NOT authorize pruning under merged digest(B)!",
                    )
                    val remainingR24Ids = serverR24.children(opsR24.id).map { it.id }.toSet()
                    assertTrue(remA24.id in remainingR24Ids, "P1-01 Repro Path 1: original conflicting branch A.json MUST NOT be deleted after GZIP migration!")
                    assertTrue(remB24.id in remainingR24Ids, "Conflicting branch B.json must also remain preserved")

                    // --- 11. Round-24 P1-01 Repro Path 2: legacy verified_remote_snapshots_v1 without dominatedByCheckpointDigest MUST NOT authorize pruning on upgrade ---
                    val dbR24 = repoR24.durableStore!!.databaseFor(acct)!!
                    val legacyVerifiedJson = """[{"fileId":"${remA24.id}","fileName":"$nameA24","sizeBytes":${bytesA24.size},"contentHash":"","logicalDigest":"${snapA24.digest}","prunable":true}]"""
                    dbR24.execute(
                        "INSERT OR REPLACE INTO vault_ledger_meta(key, value) VALUES ('verified_remote_snapshots_v1', ?)",
                        listOf(legacyVerifiedJson),
                    )
                    assertFalse(
                        ledgerR24.isSnapshotProvenCoveredByCurrentCheckpoint(acct, remA24.id, nameA24, bytesA24.size.toLong()),
                        "P1-01 Repro Path 2: legacy verified_remote_snapshots_v1 without dominatedByCheckpointDigest MUST NOT bypass dominance check!",
                    )
                    assertTrue(syncR24.syncNow())
                    assertTrue(remA24.id in serverR24.children(opsR24.id).map { it.id }, "Legacy pre-upgrade record must not allow deleting conflicting A.json")
                } finally {
                    repoR24.durableStore?.close()
                }
            } finally {
                workR24.deleteRecursively()
            }

            // --- 12. Round-24 P2-01: higher-ordered concurrent peer snapshot during compaction MUST also trigger PENDING_RETRY ---
            val serverHi = FakePikPakServer()
            val anchorHi = serverHi.addFolder("VaultHi")
            val workHi = Files.createTempDirectory("piko-r24-hi").toFile()
            try {
                val httpHi = serverHi.httpClient()
                val provHi = serverHi.provider(makeClient(httpHi, acct))
                val pikoHi = serverHi.addFolder(".piko")
                val opsHi = serverHi.addFolder(VaultOpsSync.SUBFOLDER_NAME, pikoHi.id)
                var injectHigherPeer: (() -> Unit)? = null
                val repoHi = object : PikoDriveRepository(provHi, MemoryPreferences(), durableDatabaseFactory = DesktopPikoTreeDatabaseFactory(workHi)) {
                    override suspend fun uploadBytes(parentId: String, name: String, bytes: ByteArray): Result<String> = runCatching {
                        serverHi.addFile(name, parentId, content = bytes).id
                    }
                    override suspend fun uploadFile(parentId: String, name: String, sourcePath: kotlinx.io.files.Path, size: Long): Result<String> = runCatching {
                        injectHigherPeer?.invoke()
                        injectHigherPeer = null
                        val bytes = SystemFileSystem.source(sourcePath).buffered().use { it.readByteArray() }
                        serverHi.addFile(name, parentId, content = bytes).id
                    }
                }
                val ledgerHi = repoHi.vaultLedger!!
                try {
                    val covHi = listOf("actA-1-111111111111")
                    val nodeLo = VaultCheckpointNode("nHi", false, anchorHi.id, "lo.mp4", 10L, "GHI", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val nodeHi = VaultCheckpointNode("nHi", false, anchorHi.id, "zz_hi.mp4", 10L, "GHI", createdAt = 100L, updatedAt = 200L, updatedClock = 200L, updatedActor = "X")
                    val snapLo = VaultCheckpointSnapshot(1, 500L, "actA", 500L, covHi, covHi, listOf(nodeLo), AccountVaultLedger.computeSnapshotDigest(500L, "actA", covHi, covHi, listOf(nodeLo)))
                    val snapHi = VaultCheckpointSnapshot(1, 600L, "actZ", 600L, covHi, covHi, listOf(nodeHi), AccountVaultLedger.computeSnapshotDigest(600L, "actZ", covHi, covHi, listOf(nodeHi)))
                    val nameLo = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000500-actA-${snapLo.digest.take(12)}.json"
                    val nameHi = "${VaultOpsSync.SNAPSHOT_PREFIX}0000000000000600-actZ-${snapHi.digest.take(12)}.json.gz"
                    val bytesLo = AccountVaultLedger.encodeSnapshot(snapLo).encodeToByteArray()
                    val remLo = serverHi.addFile(nameLo, opsHi.id, content = bytesLo)
                    val pLo = kotlinx.io.files.Path(tmpDir.resolve("hiLo.json").absolutePath)
                    SystemFileSystem.sink(pLo).buffered().use { it.write(bytesLo) }
                    val pHiGz = kotlinx.io.files.Path(tmpDir.resolve("hiWin.json.gz").absolutePath)
                    openGzipFileSink(pHiGz).buffered().use { it.write(AccountVaultLedger.encodeSnapshot(snapHi).encodeToByteArray()) }
                    val bytesHiGz = SystemFileSystem.source(pHiGz).buffered().use { it.readByteArray() }
                    ledgerHi.applyCheckpointSnapshotFile(acct, pLo, remoteFileName = nameLo, remoteFileId = remLo.id, remoteSizeBytes = bytesLo.size.toLong()).getOrThrow()

                    injectHigherPeer = {
                        serverHi.addFile(nameHi, opsHi.id, content = bytesHiGz)
                    }
                    val syncHi = VaultOpsSync(provHi, repoHi, scope, MutableStateFlow(true), pushDelayMs = 50_000L, compactionThreshold = 512, useGzipSnapshots = true, autoMigrateUncompressedSnapshot = true)
                    assertEquals(
                        VaultOpsSyncOutcome.PENDING_RETRY,
                        syncHi.syncAccount(acct).getOrThrow(),
                        "P2-01: higher-ordered concurrent peer snapshot during compaction MUST also return PENDING_RETRY!",
                    )
                } finally {
                    repoHi.durableStore?.close()
                }
            } finally {
                workHi.deleteRecursively()
            }
        } finally {
            work1.deleteRecursively()
            work2.deleteRecursively()
            tmpDir.deleteRecursively()
        }
    }
}
