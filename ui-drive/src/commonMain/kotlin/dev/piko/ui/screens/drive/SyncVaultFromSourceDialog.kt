package dev.piko.ui.screens.drive

import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Checkbox
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.FilterChip
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import dev.piko.shared.data.DriveChange
import dev.piko.shared.data.VaultShareIncrementalSync
import dev.piko.shared.i18n.tr
import dev.piko.shared.log.PikoLog
import dev.piko.shared.notice.PikoErrorMapper
import dev.piko.shared.state.asShareTreeDataSource
import dev.piko.ui.LocalPikoServices
import dev.piko.ui.components.PikoDialog
import dev.piko.ui.components.PikoDialogConfirm
import dev.piko.ui.i18n.stringResource
import dev.piko.ui.resources.Res
import dev.piko.ui.resources.common_cancel
import io.github.nihildigit.pikpak.ShareUnavailableException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch

@Composable
internal fun SyncVaultFromSourceDialog(
    folderId: String,
    folderName: String,
    onDismiss: () -> Unit,
    onFinished: (String) -> Unit,
) {
    val services = LocalPikoServices.current
    val driveRepo = services.driveRepository
    val ledger = driveRepo.vaultLedger
    val account = driveRepo.currentAccount
    val scope = rememberCoroutineScope()

    var discovering by remember(folderId, account) { mutableStateOf(true) }
    var sources by remember(folderId, account) { mutableStateOf<List<VaultShareIncrementalSync.DetectedShareSource>>(emptyList()) }
    var selectedShareIds by remember(folderId, account) { mutableStateOf<Set<String>>(emptySet()) }
    var passCode by remember(folderId, account) { mutableStateOf("") }
    var needsPassCodePrompt by remember(folderId, account) { mutableStateOf(false) }

    var syncMode by remember(folderId, account) { mutableStateOf(VaultShareIncrementalSync.SyncMode.FAST_UPDATES) }
    var autoFollow by remember(folderId, account) { mutableStateOf(true) }

    // Optional on-demand probe when exactly 1 share link is selected.
    var probing by remember(folderId, account) { mutableStateOf(false) }
    var probeResult by remember(folderId, account) { mutableStateOf<VaultShareIncrementalSync.ShareSyncProbe?>(null) }
    var selectedSubfolderIds by remember(folderId, account) { mutableStateOf<Set<String>>(emptySet()) }

    var syncing by remember(folderId, account) { mutableStateOf(false) }
    var syncJob by remember(folderId, account) { mutableStateOf<Job?>(null) }
    var batchStepLabel by remember(folderId, account) { mutableStateOf("") }
    var progress by remember(folderId, account) { mutableStateOf<VaultShareIncrementalSync.SyncProgress?>(null) }
    var errorMessage by remember(folderId, account) { mutableStateOf<String?>(null) }
    var infoNotice by remember(folderId, account) { mutableStateOf<String?>(null) }

    LaunchedEffect(folderId, account, ledger) {
        discovering = true
        errorMessage = null
        infoNotice = null
        needsPassCodePrompt = false
        probeResult = null
        selectedSubfolderIds = emptySet()
        if (ledger == null) {
            sources = emptyList()
            selectedShareIds = emptySet()
            discovering = false
        } else {
            // Pull latest cloud cursors in the background ONLY when cloud sync is enabled.
            scope.launch { services.shareSyncCursorSync.syncIfEnabled() }
            val found = VaultShareIncrementalSync.discoverShareSources(ledger, folderId)
            sources = found
            // Default: select all links when <= 10 (or first link if single); user can toggle any/all.
            selectedShareIds = found.mapTo(LinkedHashSet()) { it.shareId }
            passCode = found.singleOrNull()?.savedPassCode.orEmpty()
            discovering = false
        }
    }

    val selectedSources = sources.filter { it.shareId in selectedShareIds }
    val singleSelectedSource = selectedSources.singleOrNull()

    // Auto-probe when exactly 1 share link is selected to show update-feed status & selectable subfolders.
    LaunchedEffect(singleSelectedSource?.shareId, account, ledger) {
        val src = singleSelectedSource
        if (src == null || ledger == null) {
            probeResult = null
            selectedSubfolderIds = emptySet()
            probing = false
            return@LaunchedEffect
        }
        passCode = src.savedPassCode
        probing = true
        probeResult = null
        selectedSubfolderIds = emptySet()
        errorMessage = null
        infoNotice = null
        VaultShareIncrementalSync.probeShareForSync(
            ledger = ledger,
            dataSource = driveRepo.asShareTreeDataSource(),
            targetFolderId = folderId,
            targetFolderName = folderName,
            shareId = src.shareId,
            passCode = src.savedPassCode,
            sourceUrl = src.rawUrl,
            account = account,
            preloadedLatestFileCreatedAtMs = src.latestLocalCreatedAtMs,
            usePreloadedLatestFileCreatedAt = true,
        )
            .onSuccess { probed ->
                probeResult = probed
                needsPassCodePrompt = false
                if (!probed.fastFeedAvailable && syncMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES) {
                    infoNotice = if (!probed.isFollowed && !probed.forbidFollow) {
                        tr(
                            "服务端暂未返回该分享的历史更新动态；建议勾选「自动关注」或下方指定子目录后同步。",
                            "No server update feed yet; enable auto-follow or pick specific subfolders below.",
                            "サーバー更新履歴がありません。フォローまたはサブフォルダー指定をお試しください。",
                            "서버 업데이트 내역이 아직 없습니다. 자동 팔로우 또는 하위 폴더 선택을 권장합니다.",
                            "伺服器暫無此分享的更新動態；建議勾選「自動關注」或指定子目錄同步。",
                        )
                    } else {
                        tr(
                            "服务端暂无更新动态记录，可勾选下方指定子目录或切换到「全量核对（6 并发）」。",
                            "No server update records returned; pick specific subfolders or switch to 6-way full scan.",
                            "更新履歴がありません。サブフォルダー指定または全件確認をご利用ください。",
                            "업데이트 내역이 없습니다. 하위 폴더 선택 또는 전체 확인을 사용하세요.",
                            "伺服器暫無更新動態記錄，可勾選子目錄或切換「全量核對（6 並發）」。",
                        )
                    }
                }
            }
            .onFailure { err ->
                if ((err as? ShareUnavailableException)?.needsPassCode == true) {
                    needsPassCodePrompt = true
                }
            }
        probing = false
    }

    fun dismissDialog() {
        syncJob?.cancel()
        syncJob = null
        onDismiss()
    }

    PikoDialog(
        onDismissRequest = { if (!syncing) dismissDialog() },
        title = {
            Text(
                tr(
                    "从来源链接同步新增文件",
                    "Sync new files from source link",
                    "共有リンクから新規ファイルを同期",
                    "출처 링크에서 새 파일 동기화",
                    "從來源連結同步新增檔案",
                ),
            )
        },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .verticalScroll(rememberScrollState()),
                verticalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                Text(
                    tr(
                        "目标目录：$folderName（只增不删，已存在的引用保持不变）",
                        "Target folder: $folderName (append-only; existing references are never deleted)",
                        "対象フォルダー：$folderName（追加のみ、既存ファイルは削除されません）",
                        "대상 폴더: $folderName (추가 전용, 기존 참조 유지)",
                        "目標資料夾：$folderName（僅新增不刪除，既有引用保持不變）",
                    ),
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis,
                )

                when {
                    discovering -> {
                        Row(
                            modifier = Modifier.fillMaxWidth().padding(vertical = 12.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(12.dp),
                        ) {
                            CircularProgressIndicator(modifier = Modifier.size(20.dp), strokeWidth = 2.dp)
                            Text(
                                tr(
                                    "正在识别当前目录中的 PikPak 分享链接…",
                                    "Detecting PikPak share links in this folder…",
                                    "このフォルダーの PikPak 共有リンクを検出中…",
                                    "이 폴더의 PikPak 공유 링크 확인 중…",
                                    "正在辨識目前資料夾中的 PikPak 分享連結…",
                                ),
                                style = MaterialTheme.typography.bodyMedium,
                            )
                        }
                    }

                    sources.isEmpty() -> {
                        Text(
                            tr(
                                "当前目录未检测到可动态更新的 PikPak 分享链接（磁力 / eD2k 链接内容固定，不会新增文件）。",
                                "No updatable PikPak share link was found in this folder (magnet/eD2k links are static).",
                                "更新可能な PikPak 共有リンクが見つかりませんでした。",
                                "업데이트 가능한 PikPak 공유 링크가 없습니다.",
                                "目前資料夾未偵測到可動態更新的 PikPak 分享連結（磁力 / eD2k 連結內容固定）。",
                            ),
                            style = MaterialTheme.typography.bodyMedium,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }

                    else -> {
                        if (!syncing) {
                        if (sources.size > 1) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.SpaceBetween,
                            ) {
                                Text(
                                    tr(
                                        "已选 ${selectedSources.size} / ${sources.size} 个分享链接（支持多选）",
                                        "${selectedSources.size} / ${sources.size} share links selected",
                                        "${selectedSources.size} / ${sources.size} 件選択中",
                                        "${selectedSources.size} / ${sources.size}개 선택됨",
                                        "已選 ${selectedSources.size} / ${sources.size} 個分享連結（支援多選）",
                                    ),
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                                val allSelected = selectedSources.size == sources.size
                                TextButton(
                                    enabled = !syncing,
                                    onClick = {
                                        selectedShareIds = if (allSelected) {
                                            emptySet()
                                        } else {
                                            sources.mapTo(LinkedHashSet()) { it.shareId }
                                        }
                                        errorMessage = null
                                    },
                                ) {
                                    Text(
                                        if (allSelected) {
                                            tr("全不选", "Clear", "解除", "해제", "全不選")
                                        } else {
                                            tr("全选", "Select all", "すべて選択", "모두 선택", "全選")
                                        },
                                    )
                                }
                            }
                            LazyColumn(
                                modifier = Modifier.fillMaxWidth().heightIn(max = 150.dp),
                                verticalArrangement = Arrangement.spacedBy(2.dp),
                            ) {
                                items(sources, key = { it.shareId }) { src ->
                                    val checked = src.shareId in selectedShareIds
                                    Row(
                                        modifier = Modifier
                                            .fillMaxWidth()
                                            .clickable(enabled = !syncing) {
                                                selectedShareIds = if (checked) {
                                                    selectedShareIds - src.shareId
                                                } else {
                                                    selectedShareIds + src.shareId
                                                }
                                                needsPassCodePrompt = false
                                                errorMessage = null
                                            }
                                            .padding(vertical = 2.dp),
                                        verticalAlignment = Alignment.CenterVertically,
                                    ) {
                                        Checkbox(
                                            checked = checked,
                                            enabled = !syncing,
                                            onCheckedChange = { isChecked ->
                                                selectedShareIds = if (isChecked) {
                                                    selectedShareIds + src.shareId
                                                } else {
                                                    selectedShareIds - src.shareId
                                                }
                                                needsPassCodePrompt = false
                                                errorMessage = null
                                            },
                                        )
                                        Column(modifier = Modifier.weight(1f)) {
                                            Text(
                                                src.canonicalUrl,
                                                style = MaterialTheme.typography.bodyMedium,
                                                maxLines = 1,
                                                overflow = TextOverflow.Ellipsis,
                                            )
                                            Text(
                                                tr(
                                                    "本地已有 ${src.existingFileCount} 个文件",
                                                    "${src.existingFileCount} existing files locally",
                                                    "ローカルに ${src.existingFileCount} ファイル",
                                                    "로컬에 ${src.existingFileCount}개 파일",
                                                    "本機已有 ${src.existingFileCount} 個檔案",
                                                ),
                                                style = MaterialTheme.typography.labelSmall,
                                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            )
                                        }
                                    }
                                    HorizontalDivider(color = MaterialTheme.colorScheme.outlineVariant.copy(alpha = 0.4f))
                                }
                            }
                        } else if (singleSelectedSource != null) {
                            Text(
                                singleSelectedSource.canonicalUrl,
                                style = MaterialTheme.typography.bodyMedium,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis,
                            )
                            Text(
                                tr(
                                    "本地已有 ${singleSelectedSource.existingFileCount} 个引用文件",
                                    "${singleSelectedSource.existingFileCount} existing reference files locally",
                                    "ローカルに ${singleSelectedSource.existingFileCount} 件の参照ファイル",
                                    "로컬에 ${singleSelectedSource.existingFileCount}개의 참조 파일",
                                    "本機已有 ${singleSelectedSource.existingFileCount} 個引用檔案",
                                ),
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        }

                        // Sync mode selector: Fast Server Updates vs 6-way Full Scan
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(8.dp),
                        ) {
                            FilterChip(
                                selected = syncMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES && selectedSubfolderIds.isEmpty(),
                                enabled = !syncing,
                                onClick = {
                                    syncMode = VaultShareIncrementalSync.SyncMode.FAST_UPDATES
                                    selectedSubfolderIds = emptySet()
                                    errorMessage = null
                                },
                                label = {
                                    Text(
                                        tr("极速更新（动态）", "Fast updates", "高速更新", "빠른 업데이트", "極速更新（動態）"),
                                        maxLines = 1,
                                    )
                                },
                            )
                            FilterChip(
                                selected = syncMode == VaultShareIncrementalSync.SyncMode.FULL_SCAN || selectedSubfolderIds.isNotEmpty(),
                                enabled = !syncing,
                                onClick = {
                                    syncMode = VaultShareIncrementalSync.SyncMode.FULL_SCAN
                                    errorMessage = null
                                },
                                label = {
                                    Text(
                                        tr("全量核对（6 并发）", "Full scan (6x)", "全件確認 (6並列)", "전체 확인 (6병렬)", "全量核對（6 並發）"),
                                        maxLines = 1,
                                    )
                                },
                            )
                        }

                        if (selectedSources.size > 1) {
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clickable(enabled = !syncing) { autoFollow = !autoFollow },
                                verticalAlignment = Alignment.CenterVertically,
                            ) {
                                Checkbox(
                                    checked = autoFollow,
                                    enabled = !syncing,
                                    onCheckedChange = { autoFollow = it },
                                )
                                Text(
                                    tr(
                                        "自动关注未关注的分享（便于后续秒级接收更新动态）",
                                        "Auto-follow unfollowed shares for instant future update feeds",
                                        "未フォローの共有を自動フォロー",
                                        "팔로우하지 않은 공유 자동 팔로우",
                                        "自動關注未關注的分享",
                                    ),
                                    style = MaterialTheme.typography.bodySmall,
                                )
                            }
                        }

                        if (probing && singleSelectedSource != null) {
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(8.dp),
                            ) {
                                CircularProgressIndicator(modifier = Modifier.size(14.dp), strokeWidth = 2.dp)
                                Text(
                                    tr(
                                        "正在查询服务端更新动态与顶层目录…",
                                        "Checking server update feed and top folders…",
                                        "サーバーの更新履歴を確認中…",
                                        "서버 업데이트 내역 확인 중…",
                                        "正在查詢伺服器更新動態與頂層目錄…",
                                    ),
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                            }
                        }

                        val probed = if (singleSelectedSource != null) probeResult else null
                        if (probed != null) {
                            if (probed.fastFeedAvailable) {
                                Text(
                                    tr(
                                        "服务端检测到 ${probed.pendingUpdatesSinceCursor} 条近期更新动态" +
                                            (if (probed.newIdsCount > 0) " · ${probed.newIdsCount} 项新增标记" else "") +
                                            "，将直达变更目录（无需遍历全树）。",
                                        "Server reports ${probed.pendingUpdatesSinceCursor} recent update events" +
                                            (if (probed.newIdsCount > 0) " · ${probed.newIdsCount} new markers" else "") +
                                            "; will jump directly to changed folders.",
                                        "サーバーに ${probed.pendingUpdatesSinceCursor} 件の更新履歴があります。",
                                        "서버에 ${probed.pendingUpdatesSinceCursor}건의 업데이트 기록이 있습니다.",
                                        "伺服器偵測到 ${probed.pendingUpdatesSinceCursor} 筆近期更新動態，將直達變更目錄。",
                                    ),
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.primary,
                                )
                            }

                            if (!probed.isFollowed && !probed.forbidFollow) {
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .clickable(enabled = !syncing) { autoFollow = !autoFollow },
                                    verticalAlignment = Alignment.CenterVertically,
                                ) {
                                    Checkbox(
                                        checked = autoFollow,
                                        enabled = !syncing,
                                        onCheckedChange = { autoFollow = it },
                                    )
                                    Text(
                                        tr(
                                            "自动关注此分享（便于后续秒级接收更新动态）",
                                            "Auto-follow this share for instant future update feeds",
                                            "この共有を自動フォロー（次回から高速更新）",
                                            "이 공유 자동 팔로우(향후 빠른 업데이트 수신)",
                                            "自動關注此分享（便於後續秒級接收更新動態）",
                                        ),
                                        style = MaterialTheme.typography.bodySmall,
                                    )
                                }
                            }

                            if (probed.selectableSubfolders.size > 1) {
                                Text(
                                    tr(
                                        "可选：只同步指定子目录（已选 ${selectedSubfolderIds.size} 个，不选则按上方模式同步）",
                                        "Optional: sync only selected subfolders (${selectedSubfolderIds.size} picked)",
                                        "任意：特定のサブフォルダーのみ同期（${selectedSubfolderIds.size} 件選択）",
                                        "선택: 특정 하위 폴더만 동기화 (${selectedSubfolderIds.size}개 선택됨)",
                                        "可選：僅同步指定子目錄（已選 ${selectedSubfolderIds.size} 個）",
                                    ),
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                                LazyColumn(
                                    modifier = Modifier.fillMaxWidth().heightIn(max = 140.dp),
                                    verticalArrangement = Arrangement.spacedBy(1.dp),
                                ) {
                                    items(probed.selectableSubfolders, key = { it.remoteId }) { sub ->
                                        val checked = sub.remoteId in selectedSubfolderIds
                                        Row(
                                            modifier = Modifier
                                                .fillMaxWidth()
                                                .clickable(enabled = !syncing) {
                                                    selectedSubfolderIds = if (checked) {
                                                        selectedSubfolderIds - sub.remoteId
                                                    } else {
                                                        selectedSubfolderIds + sub.remoteId
                                                    }
                                                }
                                                .padding(vertical = 2.dp),
                                            verticalAlignment = Alignment.CenterVertically,
                                        ) {
                                            Checkbox(
                                                checked = checked,
                                                enabled = !syncing,
                                                onCheckedChange = { isChecked ->
                                                    selectedSubfolderIds = if (isChecked) {
                                                        selectedSubfolderIds + sub.remoteId
                                                    } else {
                                                        selectedSubfolderIds - sub.remoteId
                                                    }
                                                },
                                            )
                                            Text(
                                                text = if (sub.isNew) "${sub.name}  [新]" else sub.name,
                                                style = MaterialTheme.typography.bodySmall,
                                                maxLines = 1,
                                                overflow = TextOverflow.Ellipsis,
                                                modifier = Modifier.weight(1f),
                                            )
                                        }
                                    }
                                }
                            }
                        }

                        if (infoNotice != null && singleSelectedSource != null && selectedSubfolderIds.isEmpty() && syncMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES) {
                            Text(
                                infoNotice.orEmpty(),
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        }

                        if (singleSelectedSource != null && (needsPassCodePrompt || passCode.isNotEmpty())) {
                            OutlinedTextField(
                                value = passCode,
                                onValueChange = {
                                    passCode = it.trim()
                                    errorMessage = null
                                },
                                enabled = !syncing,
                                singleLine = true,
                                modifier = Modifier.fillMaxWidth(),
                                label = {
                                    Text(
                                        tr(
                                            "提取码（将自动记住）",
                                            "Passcode (remembered locally)",
                                            "パスコード（自動保存）",
                                            "비밀번호(자동 저장)",
                                            "提取碼（將自動記住）",
                                        ),
                                    )
                                },
                                supportingText = if (needsPassCodePrompt) {
                                    {
                                        Text(
                                            tr(
                                                "该分享链接需要提取码，请输入后重试",
                                                "This share requires a passcode; enter it and retry",
                                                "この共有にはパスコードが必要です",
                                                "이 공유 링크에는 비밀번호가 필요합니다",
                                                "此分享連結需要提取碼，請輸入後重試",
                                            ),
                                            color = MaterialTheme.colorScheme.error,
                                        )
                                    }
                                } else {
                                    null
                                },
                            )
                        }
                        }
                    }
                }

                if (syncing) {
                    Spacer(Modifier.height(4.dp))
                    LinearProgressIndicator(modifier = Modifier.fillMaxWidth())
                    if (batchStepLabel.isNotBlank()) {
                        Text(
                            batchStepLabel,
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.primary,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis,
                        )
                    }
                    val p = progress
                    if (p != null) {
                        val statusLine = when {
                            p.phaseLabel == "fast_probe" && p.foldersScanned == 0 -> tr(
                                "正在拉取服务端更新动态…",
                                "Fetching server update feed…",
                                "更新履歴を取得中…",
                                "업데이트 내역 조회 중…",
                                "正在拉取伺服器更新動態…",
                            )
                            p.phaseLabel == "resolve_paths" && p.foldersScanned == 0 -> tr(
                                "正在并发解析变更路径（${p.currentFolderName}）…",
                                "Resolving changed paths (${p.currentFolderName})…",
                                "変更パスを解析中（${p.currentFolderName}）…",
                                "변경 경로 확인 중 (${p.currentFolderName})…",
                                "正在並發解析變更路徑（${p.currentFolderName}）…",
                            )
                            else -> tr(
                                "已扫描 ${p.foldersScanned} 个目录 · ${p.filesScanned} 个文件 · 新增 ${p.addedFiles} · 跳过 ${p.skippedFiles}",
                                "Scanned ${p.foldersScanned} folders · ${p.filesScanned} files · +${p.addedFiles} new · ${p.skippedFiles} skipped",
                                "${p.foldersScanned} フォルダー・${p.filesScanned} ファイル確認（+${p.addedFiles} 新規 / ${p.skippedFiles} 済）",
                                "${p.foldersScanned}개 폴더 · ${p.filesScanned}개 파일 확인 (+${p.addedFiles} / 건너뜀 ${p.skippedFiles})",
                                "已掃描 ${p.foldersScanned} 個資料夾 · ${p.filesScanned} 個檔案 · 新增 ${p.addedFiles} · 略過 ${p.skippedFiles}",
                            )
                        }
                        Text(
                            statusLine,
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                        if (p.currentFolderName.isNotBlank() && p.phaseLabel != "resolve_paths") {
                            Text(
                                p.currentFolderName,
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis,
                            )
                        }
                    }
                }

                if (errorMessage != null) {
                    Text(
                        errorMessage.orEmpty(),
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.error,
                    )
                }
            }
        },
        confirmButton = {
            PikoDialogConfirm(
                label = when {
                    syncing -> tr("同步中…", "Syncing…", "同期中…", "동기화 중…", "同步中…")
                    selectedSources.size > 1 -> tr(
                        "同步所选 ${selectedSources.size} 个链接",
                        "Sync ${selectedSources.size} links",
                        "${selectedSources.size} 件を同期",
                        "${selectedSources.size}개 링크 동기화",
                        "同步所選 ${selectedSources.size} 個連結",
                    )
                    selectedSubfolderIds.isNotEmpty() -> tr("同步所选目录", "Sync selected", "選択を同期", "선택 동기화", "同步所選目錄")
                    syncMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES -> tr("极速同步更新", "Fast sync", "高速同期", "빠른 동기화", "極速同步更新")
                    else -> tr("全量核对补全", "Full sync", "全件同期", "전체 동기화", "全量核對補齊")
                },
                enabled = !discovering && !probing && !syncing && selectedSources.isNotEmpty() && ledger != null && account != null,
                onClick = {
                    val targets = selectedSources.toList()
                    if (targets.isEmpty()) return@PikoDialogConfirm
                    val targetLedger = ledger ?: return@PikoDialogConfirm
                    val targetAccount = account ?: return@PikoDialogConfirm
                    val isSingle = targets.size == 1
                    val chosenSubfolders = if (isSingle) selectedSubfolderIds.takeIf { it.isNotEmpty() } else null
                    val chosenMode = if (chosenSubfolders != null) {
                        VaultShareIncrementalSync.SyncMode.FULL_SCAN
                    } else {
                        syncMode
                    }
                    syncing = true
                    errorMessage = null
                    needsPassCodePrompt = false
                    progress = null
                    batchStepLabel = ""
                    syncJob = scope.launch {
                        val allTouched = LinkedHashSet<String>()
                        try {
                            // Ensure we have the freshest cloud share-sync cursors (only when cloud sync is enabled).
                            services.shareSyncCursorSync.syncIfEnabled()
                            var totalAdded = 0
                            var totalSkipped = 0
                            var totalFoldersScanned = 0
                            var unresolvedLinks = 0
                            var failedLinks = 0
                            var singleOutcome: VaultShareIncrementalSync.SyncOutcome? = null

                            // Preload the virtual folder skeleton once for the entire batch (saves N-1 SQLite queries)
                            // and fetch followed shares' `shareUpdateTime` once (~0.3s) so unchanged links skip `/review/all`!
                            val sharedDataSource = driveRepo.asShareTreeDataSource()
                            var sharedSkeleton = if (!isSingle) {
                                VaultShareIncrementalSync.preloadFolderSkeleton(targetLedger, folderId)
                            } else {
                                null
                            }
                            if (chosenSubfolders == null) {
                                batchStepLabel = tr(
                                    "正在检查已关注分享的最后更新时间…",
                                    "Checking followed shares update timestamps…",
                                    "フォロー済み共有の更新時刻を確認中…",
                                    "팔로우한 공유의 최근 업데이트 시간 확인 중…",
                                    "正在檢查已關注分享的最後更新時間…",
                                )
                            }
                            val followedUpdateTimes = if (chosenSubfolders == null) {
                                VaultShareIncrementalSync.preloadFollowedShareUpdateTimes(sharedDataSource)
                            } else {
                                null
                            }

                            for ((index, src) in targets.withIndex()) {
                                if (!isSingle) {
                                    batchStepLabel = tr(
                                        "正在同步第 ${index + 1} / ${targets.size} 个链接（${src.shareId}）",
                                        "Syncing link ${index + 1} / ${targets.size} (${src.shareId})",
                                        "${index + 1} / ${targets.size} 件目を同期中 (${src.shareId})",
                                        "${index + 1} / ${targets.size} 링크 동기화 중 (${src.shareId})",
                                        "正在同步第 ${index + 1} / ${targets.size} 個連結（${src.shareId}）",
                                    )
                                }
                                val effectiveCode = if (isSingle) passCode else src.savedPassCode
                                val revBeforeLink = targetLedger.projection.value.revision
                                val result = VaultShareIncrementalSync.syncShareIntoFolder(
                                    ledger = targetLedger,
                                    account = targetAccount,
                                    dataSource = sharedDataSource,
                                    targetFolderId = folderId,
                                    targetFolderName = folderName,
                                    shareId = src.shareId,
                                    passCode = effectiveCode,
                                    sourceUrl = src.rawUrl,
                                    mode = chosenMode,
                                    selectedRootFolderIds = chosenSubfolders,
                                    autoFollow = autoFollow,
                                    fallbackToFullScanIfNoFeed = chosenMode != VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                                    preloadedFolderSkeleton = sharedSkeleton,
                                    preloadedLatestFileCreatedAtMs = src.latestLocalCreatedAtMs,
                                    usePreloadedLatestFileCreatedAt = true,
                                    preloadedFollowedUpdateTimes = followedUpdateTimes,
                                    onBatchTouched = { allTouched += it },
                                    onProgress = { progress = it },
                                )
                                if (!isSingle && targetLedger.projection.value.revision != revBeforeLink) {
                                    // Refresh shared skeleton even if the link partially committed then failed!
                                    sharedSkeleton = VaultShareIncrementalSync.preloadFolderSkeleton(targetLedger, folderId)
                                }
                                result.onSuccess { outcome ->
                                    singleOutcome = outcome
                                    allTouched += outcome.touchedFolders
                                    totalAdded += outcome.addedFiles
                                    totalSkipped += outcome.skippedFiles
                                    totalFoldersScanned += outcome.foldersScanned
                                    if (chosenMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES &&
                                        outcome.foldersScanned == 0 &&
                                        !outcome.serverUpdatesAvailable
                                    ) {
                                        unresolvedLinks++
                                    }
                                }.onFailure { err ->
                                    if (err is CancellationException) throw err
                                    if (isSingle) {
                                        syncing = false
                                        if ((err as? ShareUnavailableException)?.needsPassCode == true) {
                                            needsPassCodePrompt = true
                                        } else {
                                            errorMessage = PikoErrorMapper.failure(
                                                tr("同步来源链接", "Sync source link", "リンク同期", "링크 동기화", "同步來源連結"),
                                                err,
                                            )
                                        }
                                        return@launch
                                    } else {
                                        val masked = if (src.shareId.length <= 6) "***" else "${src.shareId.take(4)}…"
                                        PikoLog.w(
                                            "VaultShareSync",
                                            "Batch link sync failed (${index + 1}/${targets.size}, share=$masked): ${err::class.simpleName}: ${err.message?.take(80)}",
                                        )
                                        failedLinks++
                                    }
                                }
                            }

                            // Push newly advanced cursors to cloud ONLY when cloud sync is enabled (deferred if outbox unsynced).
                            scope.launch { services.shareSyncCursorSync.syncIfEnabled() }

                            if (isSingle && singleOutcome != null) {
                                val outcome = singleOutcome
                                val modeTag = if (outcome.usedMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES) {
                                    tr("极速更新", "fast sync", "高速更新", "빠른 동기화", "極速更新")
                                } else {
                                    tr("并发扫描", "scan", "並列スキャン", "병렬 스캔", "並發掃描")
                                }
                                if (outcome.addedFiles == 0 &&
                                    chosenMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES &&
                                    !outcome.serverUpdatesAvailable
                                ) {
                                    syncing = false
                                    syncMode = VaultShareIncrementalSync.SyncMode.FULL_SCAN
                                    errorMessage = if (outcome.fastPathUnresolvedCount > 0) {
                                        tr(
                                            "服务端返回了 ${outcome.serverUpdatesChecked} 条动态但未能匹配目录路径（未推进游标）；已切至「全量核对（6 并发）」，或勾选指定子目录后点同步。",
                                            "Server returned ${outcome.serverUpdatesChecked} update records whose folder paths could not be matched; switched to 6-way full scan or pick specific subfolders.",
                                            "更新履歴のパスを解決できなかったため全件確認に切り替えました。",
                                            "업데이트 기록의 경로를 확인할 수 없어 전체 확인으로 전환했습니다.",
                                            "伺服器回傳 ${outcome.serverUpdatesChecked} 筆動態但路徑未能比對；已切至「全量核對（6 並發）」。",
                                        )
                                    } else {
                                        tr(
                                            "服务端暂无该分享的更新动态记录" +
                                                (if (outcome.followedNow) "（已为你自动关注，后续更新可秒级同步）" else "") +
                                                "；已为你切到「全量核对（6 并发）」，也可勾选指定子目录后再点同步。",
                                            "No server update feed yet; switched to 6-way full scan or pick specific subfolders.",
                                            "サーバー更新履歴がないため、全件確認に切り替えました。",
                                            "서버 업데이트 기록이 없어 전체 확인으로 전환했습니다.",
                                            "伺服器暫無更新動態記錄，已切至「全量核對（6 並發）」，或可勾選子目錄同步。",
                                        )
                                    }
                                    return@launch
                                }
                                val msg = if (outcome.addedFiles > 0) {
                                    tr(
                                        "[$modeTag] 新增 ${outcome.addedFiles} 个文件（核对 ${outcome.foldersScanned} 个目录，跳过 ${outcome.skippedFiles} 个已有）",
                                        "[$modeTag] Added ${outcome.addedFiles} files (${outcome.foldersScanned} folders, ${outcome.skippedFiles} skipped)",
                                        "[$modeTag] ${outcome.addedFiles} 件の新規ファイルを追加しました",
                                        "[$modeTag] 새 파일 ${outcome.addedFiles}개 추가 완료",
                                        "[$modeTag] 新增 ${outcome.addedFiles} 個檔案（核對 ${outcome.foldersScanned} 個目錄）",
                                    )
                                } else {
                                    tr(
                                        "[$modeTag] 暂无新增文件（核对 ${outcome.foldersScanned} 个目录 / ${outcome.skippedFiles} 个已有文件）",
                                        "[$modeTag] No new files (${outcome.foldersScanned} folders / ${outcome.skippedFiles} checked)",
                                        "[$modeTag] 新規ファイルはありませんでした",
                                        "[$modeTag] 새 파일이 없습니다",
                                        "[$modeTag] 暫無新增檔案（核對 ${outcome.foldersScanned} 個目錄）",
                                    )
                                }
                                onFinished(msg)
                            } else {
                                val extraNote = buildString {
                                    if (unresolvedLinks > 0) {
                                        append(tr("，其中 $unresolvedLinks 个链接无可用动态建议改用全量核对", ", $unresolvedLinks without usable feed", "", "", ""))
                                    }
                                    if (failedLinks > 0) {
                                        append(tr("，$failedLinks 个失败", ", $failedLinks failed", "", "", ""))
                                    }
                                }
                                val msg = if (totalAdded > 0) {
                                    tr(
                                        "已完成 ${targets.size} 个链接同步：共新增 $totalAdded 个文件（核对 $totalFoldersScanned 个目录，跳过 $totalSkipped 个已有）$extraNote",
                                        "Synced ${targets.size} links: +$totalAdded new files ($totalFoldersScanned folders, $totalSkipped skipped)$extraNote",
                                        "${targets.size} 件のリンク同期完了：+$totalAdded ファイル$extraNote",
                                        "${targets.size}개 링크 동기화 완료: 새 파일 ${totalAdded}개$extraNote",
                                        "已完成 ${targets.size} 個連結同步：共新增 $totalAdded 個檔案$extraNote",
                                    )
                                } else {
                                    tr(
                                        "已完成 ${targets.size} 个链接检查：暂无新增文件（核对 $totalFoldersScanned 个目录 / $totalSkipped 个已有）$extraNote",
                                        "Checked ${targets.size} links: no new files ($totalFoldersScanned folders / $totalSkipped checked)$extraNote",
                                        "${targets.size} 件確認：新規ファイルなし$extraNote",
                                        "${targets.size}개 링크 확인: 새 파일 없음$extraNote",
                                        "已完成 ${targets.size} 個連結檢查：暫無新增檔案$extraNote",
                                    )
                                }
                                onFinished(msg)
                            }
                        } catch (_: CancellationException) {
                            syncing = false
                        } finally {
                            if (allTouched.isNotEmpty()) {
                                driveRepo.applyChange(DriveChange.ContentsChanged(allTouched))
                            }
                            syncJob = null
                            batchStepLabel = ""
                        }
                    }
                },
            )
        },
        dismissButton = {
            TextButton(onClick = ::dismissDialog) {
                Text(
                    if (syncing) {
                        tr("取消同步", "Stop sync", "中止", "중지", "取消同步")
                    } else {
                        stringResource(Res.string.common_cancel)
                    },
                )
            }
        },
    )
}
