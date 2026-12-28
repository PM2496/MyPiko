package dev.piko.shared.data

import dev.piko.shared.i18n.tr
import dev.piko.shared.work.PikoDurableStore
import io.github.nihildigit.pikpak.shareIdFromUrl
import kotlin.time.Clock
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

/**
 * Organizes existing virtual reference folders and files inside a directory into separate virtual
 * subfolders grouped by their recorded `source` link (`magnet:` / PikPak share URL / generic link).
 *
 * All operations are pure metadata [VaultOp]s committed locally to [AccountVaultLedger] (zero cloud
 * file transfers, zero storage quota consumed) and automatically replicated via `VaultOpsSync`:
 * - Homogeneous subtrees (all descendant files share 1 link) move with a single [VaultOp.MoveNode].
 * - Mixed subtrees (files from 2+ distinct links sharing the same folder name) split recursively
 *   into per-link subtrees preserving relative subfolder paths, pruning emptied mixed shells.
 * - Already-grouped folders and files without a recorded source link are left untouched (idempotent).
 */
object VaultSourceOrganizer {

    private const val MAX_OPS_PER_BATCH = 2_000
    private const val MAX_GROUP_NAME_CHARS = 72

    data class SourceGroupPreview(
        val groupKey: String,
        val folderName: String,
        val sampleSource: String,
        val fileCount: Int,
        val wholeFoldersMoved: Int,
        val looseFilesMoved: Int,
        val alreadyExists: Boolean,
    )

    data class SourceGroupPlan internal constructor(
        val parentFolderId: String,
        val groups: List<SourceGroupPreview>,
        val wholeFoldersToMove: Int,
        val mixedFoldersToSplit: Int,
        val looseFilesToMove: Int,
        val totalFilesAffected: Int,
        val unsourcedFileCount: Int,
        val alreadyOrganizedFolderCount: Int,
        val emptyDuplicateShellCount: Int = 0,
        internal val moves: List<PlannedVaultMove>,
        internal val mixedShellIdsToPrune: List<String>,
        internal val existingDirectFolderByName: Map<String, String>, // name -> nodeId
        internal val planAccount: String? = null,
        internal val planLedgerRevision: Long = -1L,
    ) {
        val canExecute: Boolean get() = moves.isNotEmpty() || mixedShellIdsToPrune.isNotEmpty()
        val hasMoves: Boolean get() = moves.isNotEmpty()
        val prunableEmptyShellCount: Int get() = mixedShellIdsToPrune.size
    }

    data class SourceGroupOutcome(
        val groupCount: Int,
        val foldersMoved: Int,
        val mixedFoldersSplit: Int,
        val filesMoved: Int,
        val batchesCommitted: Int,
        val touchedFolders: Set<String>,
    )

    internal sealed interface PlannedVaultMove {
        val groupKey: String
        val groupFolderName: String
        val relativePathNames: List<String>

        data class WholeFolder(
            val folderNodeId: String,
            val folderName: String,
            override val groupKey: String,
            override val groupFolderName: String,
            override val relativePathNames: List<String>,
        ) : PlannedVaultMove

        data class SingleFile(
            val fileNodeId: String,
            val fileName: String,
            override val groupKey: String,
            override val groupFolderName: String,
            override val relativePathNames: List<String>,
        ) : PlannedVaultMove
    }

    internal data class NormalizedSource(
        val key: String,
        val baseName: String,
        val shortTag: String,
        val rawSource: String,
    )

    /**
     * Computes a dry-run grouping plan for all virtual references directly or recursively inside
     * [parentFolderId] using SQLite folder-level aggregates.
     */
    suspend fun planGroupBySource(
        ledger: AccountVaultLedger,
        parentFolderId: String,
    ): SourceGroupPlan = withContext(Dispatchers.Default) {
        val snapProj = ledger.projection.value
        val planAccount = snapProj.account
        val planLedgerRevision = snapProj.revision
        val (folders, directCountsByFolder) = ledger.readSubtreeFolderSkeletonAndSourceCounts(parentFolderId)
        val folderById = HashMap<String, AccountVaultLedger.FolderLightRow>(folders.size * 2)
        val childFoldersByParent = LinkedHashMap<String, MutableList<AccountVaultLedger.FolderLightRow>>()
        for (f in folders) {
            folderById[f.nodeId] = f
            childFoldersByParent.getOrPut(f.parentFolderId) { ArrayList() } += f
        }

        // Normalize all non-blank source strings discovered in this subtree.
        val normalizedByRaw = HashMap<String, NormalizedSource>()
        fun normOf(raw: String): NormalizedSource? {
            val trimmed = raw.trim()
            if (trimmed.isEmpty()) return null
            return normalizedByRaw.getOrPut(trimmed) { normalizeSourceLink(trimmed) }
        }

        // Compute per-folder normalized source -> file count (bottom-up across virtual folders).
        val directNormCounts = HashMap<String, MutableMap<String, Int>>()
        val directUnsourcedCounts = HashMap<String, Int>()
        val sourceInfoByKey = LinkedHashMap<String, NormalizedSource>()

        for ((folderId, rawMap) in directCountsByFolder) {
            for ((rawSrc, cnt) in rawMap) {
                val norm = normOf(rawSrc)
                if (norm == null) {
                    directUnsourcedCounts[folderId] = (directUnsourcedCounts[folderId] ?: 0) + cnt
                } else {
                    sourceInfoByKey.putIfAbsent(norm.key, norm)
                    val m = directNormCounts.getOrPut(folderId) { LinkedHashMap() }
                    m[norm.key] = (m[norm.key] ?: 0) + cnt
                }
            }
        }

        // Compute depth of each virtual folder from parentFolderId so we can aggregate bottom-up iteratively.
        val depthByNodeId = HashMap<String, Int>(folders.size * 2)
        val orderedByDepthDesc = ArrayList<AccountVaultLedger.FolderLightRow>(folders.size)
        run {
            val q = ArrayDeque<Pair<AccountVaultLedger.FolderLightRow, Int>>()
            childFoldersByParent[parentFolderId].orEmpty().forEach { q.addLast(it to 1) }
            while (q.isNotEmpty()) {
                val (f, d) = q.removeFirst()
                if (depthByNodeId.putIfAbsent(f.nodeId, d) != null) continue
                orderedByDepthDesc += f
                childFoldersByParent[VirtualVaultLocation.of(f.nodeId)].orEmpty().forEach { q.addLast(it to d + 1) }
            }
            orderedByDepthDesc.sortByDescending { depthByNodeId[it.nodeId] ?: 0 }
        }

        val subtreeNormCounts = HashMap<String, MutableMap<String, Int>>(folders.size * 2)
        val subtreeUnsourcedCounts = HashMap<String, Int>()

        for (f in orderedByDepthDesc) {
            val vId = VirtualVaultLocation.of(f.nodeId)
            val acc = LinkedHashMap<String, Int>()
            directNormCounts[vId]?.forEach { (k, c) -> acc[k] = (acc[k] ?: 0) + c }
            var unsourced = directUnsourcedCounts[vId] ?: 0
            for (child in childFoldersByParent[vId].orEmpty()) {
                val childVId = VirtualVaultLocation.of(child.nodeId)
                subtreeNormCounts[childVId]?.forEach { (k, c) -> acc[k] = (acc[k] ?: 0) + c }
                unsourced += subtreeUnsourcedCounts[childVId] ?: 0
            }
            subtreeNormCounts[vId] = acc
            if (unsourced > 0) subtreeUnsourcedCounts[vId] = unsourced
        }

        // Assign collision-free display folder names to each distinct normalized source key.
        val baseNameCounts = HashMap<String, Int>()
        for (info in sourceInfoByKey.values) {
            baseNameCounts[info.baseName] = (baseNameCounts[info.baseName] ?: 0) + 1
        }
        val groupNameByKey = LinkedHashMap<String, String>(sourceInfoByKey.size)
        val usedGroupNames = HashSet<String>()
        for ((key, info) in sourceInfoByKey) {
            val preferred = if ((baseNameCounts[info.baseName] ?: 0) > 1) {
                "${info.baseName} [${info.shortTag}]"
            } else {
                info.baseName
            }
            var candidate = preferred
            var suffix = 2
            while (!usedGroupNames.add(candidate)) {
                candidate = "$preferred ($suffix)"
                suffix++
            }
            groupNameByKey[key] = candidate
        }

        val directFolders = childFoldersByParent[parentFolderId].orEmpty()
        // When duplicate sibling folders share the same name (e.g. concurrent multi-device grouping),
        // prefer the non-empty folder as the canonical target instead of an empty duplicate shell.
        val existingDirectFolderByName = LinkedHashMap<String, String>()
        val existingDirectFolderHasContent = HashMap<String, Boolean>()
        for (df in directFolders) {
            val vId = VirtualVaultLocation.of(df.nodeId)
            val hasContent = subtreeNormCounts[vId].orEmpty().isNotEmpty() ||
                (subtreeUnsourcedCounts[vId] ?: 0) > 0 ||
                childFoldersByParent[vId].orEmpty().isNotEmpty()
            val prevHasContent = existingDirectFolderHasContent[df.name]
            if (prevHasContent == null || (!prevHasContent && hasContent)) {
                existingDirectFolderByName[df.name] = df.nodeId
                existingDirectFolderHasContent[df.name] = hasContent
            }
        }

        val groupKeyByCanonicalName = HashMap<String, String>(groupNameByKey.size)
        for ((key, gName) in groupNameByKey) {
            groupKeyByCanonicalName[gName] = key
        }
        val targetGroupNames = groupNameByKey.values.toHashSet()
        // Any existing direct folder reused as a destination group root MUST NEVER be pruned!
        val protectedFolderIds = HashSet<String>()
        for (gName in targetGroupNames) {
            existingDirectFolderByName[gName]?.let(protectedFolderIds::add)
        }

        val moves = ArrayList<PlannedVaultMove>()
        val mixedShellIds = ArrayList<String>()
        val mixedFoldersToSplit = HashSet<String>()
        var alreadyOrganizedFolderCount = 0
        val previewFileCounts = HashMap<String, Int>()
        val previewFolderMoves = HashMap<String, Int>()
        val previewFileMoves = HashMap<String, Int>()

        fun planMixedFolder(
            folder: AccountVaultLedger.FolderLightRow,
            relPath: List<String>,
            keepOwnGroupKey: String? = null,
            protectFolder: Boolean = false,
        ): Boolean {
            val vId = VirtualVaultLocation.of(folder.nodeId)
            mixedFoldersToSplit += folder.nodeId
            var hasRemainingUntouched = protectFolder || folder.nodeId in protectedFolderIds

            for (child in childFoldersByParent[vId].orEmpty()) {
                val childVId = VirtualVaultLocation.of(child.nodeId)
                val childSources = subtreeNormCounts[childVId].orEmpty()
                val childUnsourced = subtreeUnsourcedCounts[childVId] ?: 0
                when {
                    childSources.isEmpty() -> {
                        // Empty or unsourced-only folder: keep in place so nothing is ever lost.
                        hasRemainingUntouched = true
                    }
                    childSources.size == 1 && childUnsourced == 0 -> {
                        val key = childSources.keys.single()
                        if (keepOwnGroupKey != null && key == keepOwnGroupKey) {
                            // Belongs to this canonical group folder: keep in place!
                            hasRemainingUntouched = true
                        } else {
                            val fileCount = childSources.getValue(key)
                            val groupName = groupNameByKey.getValue(key)
                            moves += PlannedVaultMove.WholeFolder(
                                folderNodeId = child.nodeId,
                                folderName = child.name,
                                groupKey = key,
                                groupFolderName = groupName,
                                relativePathNames = relPath,
                            )
                            previewFileCounts[key] = (previewFileCounts[key] ?: 0) + fileCount
                            previewFolderMoves[key] = (previewFolderMoves[key] ?: 0) + 1
                        }
                    }
                    else -> {
                        val childKept = planMixedFolder(
                            folder = child,
                            relPath = relPath + child.name,
                            keepOwnGroupKey = keepOwnGroupKey,
                            protectFolder = false,
                        )
                        if (childKept) hasRemainingUntouched = true
                    }
                }
            }

            // Inspect direct files ONLY for this mixed folder (never scanning homogeneous subtrees!).
            val directFiles = ledger.directActiveFilesLightIn(vId)
            for (file in directFiles) {
                if (file.restoredFileId != null) {
                    hasRemainingUntouched = true
                    continue
                }
                val norm = file.source?.let(::normOf)
                if (norm == null || (keepOwnGroupKey != null && norm.key == keepOwnGroupKey)) {
                    hasRemainingUntouched = true
                } else {
                    val groupName = groupNameByKey.getValue(norm.key)
                    moves += PlannedVaultMove.SingleFile(
                        fileNodeId = file.nodeId,
                        fileName = file.name,
                        groupKey = norm.key,
                        groupFolderName = groupName,
                        relativePathNames = relPath,
                    )
                    previewFileCounts[norm.key] = (previewFileCounts[norm.key] ?: 0) + 1
                    previewFileMoves[norm.key] = (previewFileMoves[norm.key] ?: 0) + 1
                }
            }

            if (!hasRemainingUntouched && !protectFolder && folder.nodeId !in protectedFolderIds) {
                mixedShellIds += folder.nodeId
            }
            return hasRemainingUntouched
        }

        // Inspect direct virtual folders under parentFolderId.
        var emptyDuplicateShellCount = 0
        for (folder in directFolders) {
            val vId = VirtualVaultLocation.of(folder.nodeId)
            val sources = subtreeNormCounts[vId].orEmpty()
            val unsourced = subtreeUnsourcedCounts[vId] ?: 0
            val ownKey = groupKeyByCanonicalName[folder.name]
            val isCanonicalGroup = ownKey != null && existingDirectFolderByName[folder.name] == folder.nodeId
            when {
                sources.isEmpty() -> {
                    // Empty duplicate shell of an existing group folder (e.g. created concurrently on
                    // two devices before VaultOpsSync converged): prune only if strictly empty (0 files,
                    // 0 subfolders) and another canonical sibling with the exact same group name exists.
                    val isCompletelyEmpty = unsourced == 0 && childFoldersByParent[vId].orEmpty().isEmpty()
                    val canonicalId = existingDirectFolderByName[folder.name]
                    if (isCompletelyEmpty && folder.name in targetGroupNames && canonicalId != null && canonicalId != folder.nodeId) {
                        mixedShellIds += folder.nodeId
                        emptyDuplicateShellCount++
                    }
                }
                isCanonicalGroup -> {
                    if (sources.size == 1 && unsourced == 0 && sources.keys.single() == ownKey) {
                        // Already wrapped in the canonical target group folder — skip idempotently!
                        alreadyOrganizedFolderCount++
                    } else {
                        // Canonical target group folder containing foreign sources (either mixed with
                        // own source OR exclusively foreign sources): keep canonical folder in place
                        // under parentFolderId, keep own-source files untouched, move ONLY foreign
                        // items out, and NEVER move or delete this canonical folder itself!
                        planMixedFolder(folder, emptyList(), keepOwnGroupKey = ownKey, protectFolder = true)
                    }
                }
                sources.size == 1 && unsourced == 0 -> {
                    val key = sources.keys.single()
                    val groupName = groupNameByKey.getValue(key)
                    if (folder.name == groupName) {
                        // Non-empty duplicate with the exact same group name: merge its children into canonical folder.
                        planMixedFolder(folder, emptyList())
                    } else {
                        val fileCount = sources.getValue(key)
                        moves += PlannedVaultMove.WholeFolder(
                            folderNodeId = folder.nodeId,
                            folderName = folder.name,
                            groupKey = key,
                            groupFolderName = groupName,
                            relativePathNames = emptyList(),
                        )
                        previewFileCounts[key] = (previewFileCounts[key] ?: 0) + fileCount
                        previewFolderMoves[key] = (previewFolderMoves[key] ?: 0) + 1
                    }
                }
                else -> {
                    planMixedFolder(folder, listOf(folder.name))
                }
            }
        }

        // Inspect direct loose virtual files under parentFolderId.
        if (directNormCounts[parentFolderId].orEmpty().isNotEmpty()) {
            val directFiles = ledger.directActiveFilesLightIn(parentFolderId)
            for (file in directFiles) {
                if (file.restoredFileId != null) continue
                val norm = file.source?.let(::normOf) ?: continue
                val groupName = groupNameByKey.getValue(norm.key)
                moves += PlannedVaultMove.SingleFile(
                    fileNodeId = file.nodeId,
                    fileName = file.name,
                    groupKey = norm.key,
                    groupFolderName = groupName,
                    relativePathNames = emptyList(),
                )
                previewFileCounts[norm.key] = (previewFileCounts[norm.key] ?: 0) + 1
                previewFileMoves[norm.key] = (previewFileMoves[norm.key] ?: 0) + 1
            }
        }

        val totalUnsourced = (directUnsourcedCounts[parentFolderId] ?: 0) +
            directFolders.sumOf { subtreeUnsourcedCounts[VirtualVaultLocation.of(it.nodeId)] ?: 0 }

        val previews = previewFileCounts.keys
            .map { key ->
                val info = sourceInfoByKey.getValue(key)
                val folderName = groupNameByKey.getValue(key)
                SourceGroupPreview(
                    groupKey = key,
                    folderName = folderName,
                    sampleSource = info.rawSource,
                    fileCount = previewFileCounts[key] ?: 0,
                    wholeFoldersMoved = previewFolderMoves[key] ?: 0,
                    looseFilesMoved = previewFileMoves[key] ?: 0,
                    alreadyExists = folderName in existingDirectFolderByName,
                )
            }
            .sortedByDescending { it.fileCount }

        SourceGroupPlan(
            parentFolderId = parentFolderId,
            groups = previews,
            wholeFoldersToMove = moves.count { it is PlannedVaultMove.WholeFolder },
            mixedFoldersToSplit = mixedFoldersToSplit.size,
            looseFilesToMove = moves.count { it is PlannedVaultMove.SingleFile },
            totalFilesAffected = previewFileCounts.values.sum(),
            unsourcedFileCount = totalUnsourced,
            alreadyOrganizedFolderCount = alreadyOrganizedFolderCount,
            emptyDuplicateShellCount = emptyDuplicateShellCount,
            moves = moves,
            mixedShellIdsToPrune = mixedShellIds.filterNot { it in protectedFolderIds },
            existingDirectFolderByName = existingDirectFolderByName,
            planAccount = planAccount,
            planLedgerRevision = planLedgerRevision,
        )
    }

    /**
     * Executes [plan] by streaming minimal local [VaultOp] batches to [ledger], checking for plan
     * staleness before every batch, tracking skipped moves, and (ONLY when [pruneEmptyShells] is
     * explicitly enabled by the user) pruning shell folders after atomically verifying they remain
     * strictly empty under the ledger lock.
     *
     * [pruneEmptyShells] defaults to `false` so routine grouping emits ZERO `VaultOp.DeleteNode`
     * operations and can never recursively delete files added concurrently on an offline peer device.
     */
    suspend fun executeGroupBySource(
        ledger: AccountVaultLedger,
        account: String,
        plan: SourceGroupPlan,
        nowMs: Long = Clock.System.now().toEpochMilliseconds(),
        pruneEmptyShells: Boolean = false,
        onBatchTouched: (Set<String>) -> Unit = {},
    ): Result<SourceGroupOutcome> = withContext(Dispatchers.Default) {
        runCatching {
            if (!plan.canExecute) {
                return@runCatching SourceGroupOutcome(
                    groupCount = 0,
                    foldersMoved = 0,
                    mixedFoldersSplit = 0,
                    filesMoved = 0,
                    batchesCommitted = 0,
                    touchedFolders = emptySet(),
                )
            }

            val currentProj = ledger.projection.value
            if (plan.planAccount != null && plan.planAccount != account) {
                throw IllegalStateException("Active account changed since grouping preview; please reopen and retry.")
            }
            if (plan.planLedgerRevision >= 0L && currentProj.revision != plan.planLedgerRevision) {
                throw IllegalStateException("Directory contents changed since grouping preview; please refresh preview and retry.")
            }
            var expectedRevision = currentProj.revision

            val pendingOps = ArrayList<VaultOp>(MAX_OPS_PER_BATCH)
            // Cache of (parentVirtualOrRealFolderId, childFolderName) -> childVirtualFolderId
            val createdOrKnownFolderIds = HashMap<Pair<String, String>, String>()
            for ((name, nodeId) in plan.existingDirectFolderByName) {
                createdOrKnownFolderIds[plan.parentFolderId to name] = VirtualVaultLocation.of(nodeId)
            }
            var timestamp = nowMs
            val touched = LinkedHashSet<String>()
            var batchesCommitted = 0
            var anySkippedMoves = false

            suspend fun flushPendingOps() {
                if (pendingOps.isEmpty()) return
                if (plan.planLedgerRevision >= 0L && ledger.projection.value.revision != expectedRevision) {
                    throw IllegalStateException("Directory contents changed while grouping; stopping safely. Please refresh preview to finish.")
                }
                val chunk = pendingOps.toList()
                pendingOps.clear()
                val report = ledger.applyLocalOpsWithReport(account, chunk, nowMs = timestamp++).getOrThrow()
                expectedRevision = ledger.projection.value.revision
                if (report.skippedMoveIds.isNotEmpty()) {
                    anySkippedMoves = true
                }
                if (report.touchedFolders.isNotEmpty()) {
                    touched += report.touchedFolders
                    onBatchTouched(report.touchedFolders)
                }
                batchesCommitted++
            }

            fun ensureChildFolder(parentId: String, name: String): String {
                val cacheKey = parentId to name
                createdOrKnownFolderIds[cacheKey]?.let { return it }
                // Also check existing virtual subfolders in SQLite if parentId already existed.
                val existing = ledger.virtualFoldersIn(parentId) { "" }.firstOrNull { it.name == name }
                if (existing != null) {
                    createdOrKnownFolderIds[cacheKey] = existing.id
                    return existing.id
                }
                val newNodeId = PikoDurableStore.randomHexId(8)
                pendingOps += VaultOp.UpsertFolder(
                    nodeId = newNodeId,
                    parentFolderId = parentId,
                    name = name,
                    createdAt = timestamp++,
                )
                val vId = VirtualVaultLocation.of(newNodeId)
                createdOrKnownFolderIds[cacheKey] = vId
                return vId
            }

            fun resolveDestinationFolder(groupFolderName: String, relPathNames: List<String>): String {
                var cur = ensureChildFolder(plan.parentFolderId, groupFolderName)
                for (segment in relPathNames) {
                    cur = ensureChildFolder(cur, segment)
                }
                return cur
            }

            var foldersMoved = 0
            var filesMoved = 0
            for (move in plan.moves) {
                val destParent = resolveDestinationFolder(move.groupFolderName, move.relativePathNames)
                when (move) {
                    is PlannedVaultMove.WholeFolder -> {
                        pendingOps += VaultOp.MoveNode(
                            nodeId = move.folderNodeId,
                            newParentFolderId = destParent,
                            updatedAt = timestamp++,
                        )
                        foldersMoved++
                    }
                    is PlannedVaultMove.SingleFile -> {
                        pendingOps += VaultOp.MoveNode(
                            nodeId = move.fileNodeId,
                            newParentFolderId = destParent,
                            updatedAt = timestamp++,
                        )
                        filesMoved++
                    }
                }
                if (pendingOps.size >= MAX_OPS_PER_BATCH) {
                    flushPendingOps()
                }
            }
            flushPendingOps()

            // Atomically prune mixed/duplicate shell folders ONLY when explicitly opted in, zero
            // moves were skipped, and each candidate folder is verified to have 0 active children
            // inside the ledger write transaction!
            if (pruneEmptyShells && !anySkippedMoves && plan.mixedShellIdsToPrune.isNotEmpty()) {
                for (shellChunk in plan.mixedShellIdsToPrune.chunked(MAX_OPS_PER_BATCH)) {
                    val report = ledger.deleteVirtualFoldersIfStrictlyEmpty(
                        account = account,
                        folderNodeIds = shellChunk,
                        nowMs = timestamp++,
                    ).getOrThrow()
                    if (report.touchedFolders.isNotEmpty()) {
                        touched += report.touchedFolders
                        onBatchTouched(report.touchedFolders)
                        batchesCommitted++
                    }
                }
            }

            SourceGroupOutcome(
                groupCount = plan.groups.size,
                foldersMoved = foldersMoved,
                mixedFoldersSplit = plan.mixedFoldersToSplit,
                filesMoved = filesMoved,
                batchesCommitted = batchesCommitted,
                touchedFolders = touched,
            )
        }
    }

    internal fun normalizeSourceLink(rawSource: String): NormalizedSource {
        val trimmed = rawSource.trim()
        val shareId = shareIdFromUrl(trimmed)
        if (!shareId.isNullOrBlank()) {
            val label = tr("分享-$shareId", "Share-$shareId", "共有-$shareId", "공유-$shareId", "分享-$shareId")
            return NormalizedSource(
                key = "share:$shareId",
                baseName = sanitizeFolderName(label),
                shortTag = shareId.takeLast(6),
                rawSource = trimmed,
            )
        }

        if (trimmed.startsWith("magnet:", ignoreCase = true)) {
            val btih = extractMagnetBtih(trimmed)
            val dn = extractMagnetDisplayName(trimmed)?.let(::sanitizeFolderName)?.takeIf { it.isNotBlank() }
            val key = if (btih != null) "magnet:$btih" else "magnet:${fnv1a64Hex(trimmed)}"
            val shortTag = (btih ?: fnv1a64Hex(trimmed)).take(8)
            val baseName = dn ?: tr(
                "磁力-${shortTag}",
                "Magnet-${shortTag}",
                "マグネット-${shortTag}",
                "마그넷-${shortTag}",
                "磁力-${shortTag}",
            )
            return NormalizedSource(
                key = key,
                baseName = baseName,
                shortTag = shortTag,
                rawSource = trimmed,
            )
        }

        if (trimmed.startsWith("ed2k://", ignoreCase = true)) {
            val parts = trimmed.split('|')
            val name = parts.getOrNull(2)?.let(::percentDecodeUtf8)?.let(::sanitizeFolderName)?.takeIf { it.isNotBlank() }
            val hash = parts.getOrNull(4)?.lowercase()?.takeIf { it.isNotBlank() }
            val tag = (hash ?: fnv1a64Hex(trimmed)).take(8)
            val baseName = name ?: "eD2k-$tag"
            return NormalizedSource(
                key = "ed2k:${hash ?: fnv1a64Hex(trimmed)}",
                baseName = baseName,
                shortTag = tag,
                rawSource = trimmed,
            )
        }

        val hash = fnv1a64Hex(trimmed).take(8)
        val tail = trimmed.substringBefore('?').substringBefore('#').trimEnd('/').substringAfterLast('/')
            .let(::percentDecodeUtf8)
            .let(::sanitizeFolderName)
            .takeIf { it.isNotBlank() && it.length <= 40 }
        val baseName = if (tail != null) {
            tr("链接-$tail", "Link-$tail", "リンク-$tail", "링크-$tail", "連結-$tail")
        } else {
            tr("链接-$hash", "Link-$hash", "リンク-$hash", "링크-$hash", "連結-$hash")
        }
        return NormalizedSource(
            key = "url:$trimmed",
            baseName = sanitizeFolderName(baseName),
            shortTag = hash,
            rawSource = trimmed,
        )
    }

    private fun extractMagnetBtih(magnet: String): String? {
        val query = magnet.substringAfter('?', "")
        if (query.isEmpty()) return null
        for (part in query.split('&')) {
            val eq = part.indexOf('=')
            if (eq <= 0) continue
            val k = part.substring(0, eq)
            if (!k.equals("xt", ignoreCase = true)) continue
            val v = percentDecodeUtf8(part.substring(eq + 1))
            val idx = v.indexOf("urn:btih:", ignoreCase = true)
            if (idx >= 0) {
                val hash = v.substring(idx + 9).trim().lowercase()
                if (hash.isNotBlank()) return hash
            }
        }
        return null
    }

    private fun extractMagnetDisplayName(magnet: String): String? {
        val query = magnet.substringAfter('?', "")
        if (query.isEmpty()) return null
        for (part in query.split('&')) {
            val eq = part.indexOf('=')
            if (eq <= 0) continue
            if (!part.substring(0, eq).equals("dn", ignoreCase = true)) continue
            val raw = part.substring(eq + 1).replace('+', ' ')
            val decoded = percentDecodeUtf8(raw).trim()
            if (decoded.isNotBlank()) return decoded
        }
        return null
    }

    private fun percentDecodeUtf8(input: String): String {
        if ('%' !in input) return input
        val out = ByteArray(input.length * 3)
        var outPos = 0
        var i = 0
        while (i < input.length) {
            val ch = input[i]
            if (ch == '%' && i + 2 < input.length) {
                val hi = input[i + 1].digitToIntOrNull(16)
                val lo = input[i + 2].digitToIntOrNull(16)
                if (hi != null && lo != null) {
                    out[outPos++] = ((hi shl 4) or lo).toByte()
                    i += 3
                    continue
                }
            }
            val utf8 = ch.toString().encodeToByteArray()
            for (b in utf8) {
                out[outPos++] = b
            }
            i++
        }
        return out.decodeToString(0, outPos)
    }

    private fun sanitizeFolderName(name: String): String {
        val cleaned = buildString(name.length) {
            for (ch in name.trim()) {
                if (ch.code < 0x20 || ch in "/\\:*?\"<>|") {
                    append('_')
                } else {
                    append(ch)
                }
            }
        }.trim().trimEnd('.')
        return cleaned.take(MAX_GROUP_NAME_CHARS).trim().ifBlank { "Group" }
    }

    private fun fnv1a64Hex(text: String): String {
        var h = -0x340d631b7bdddcdbL
        for (b in text.encodeToByteArray()) {
            h = h xor (b.toLong() and 0xFFL)
            h *= 0x100000001b3L
        }
        return h.toULong().toString(16).padStart(16, '0')
    }
}
