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
import androidx.compose.material3.Checkbox
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.FilterChip
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.RadioButton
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

    var discovering by remember(folderId) { mutableStateOf(true) }
    var sources by remember(folderId) { mutableStateOf<List<VaultShareIncrementalSync.DetectedShareSource>>(emptyList()) }
    var selectedShareId by remember(folderId) { mutableStateOf<String?>(null) }
    var passCode by remember(folderId) { mutableStateOf("") }
    var needsPassCodePrompt by remember(folderId) { mutableStateOf(false) }

    var syncMode by remember(folderId) { mutableStateOf(VaultShareIncrementalSync.SyncMode.FAST_UPDATES) }
    var autoFollow by remember(folderId) { mutableStateOf(true) }

    // Optional on-demand probe (returns live update-feed status + selectable top-level subfolders).
    var probing by remember(folderId) { mutableStateOf(false) }
    var probeResult by remember(folderId) { mutableStateOf<VaultShareIncrementalSync.ShareSyncProbe?>(null) }
    var selectedSubfolderIds by remember(folderId) { mutableStateOf<Set<String>>(emptySet()) }

    var syncing by remember(folderId) { mutableStateOf(false) }
    var syncJob by remember(folderId) { mutableStateOf<Job?>(null) }
    var progress by remember(folderId) { mutableStateOf<VaultShareIncrementalSync.SyncProgress?>(null) }
    var errorMessage by remember(folderId) { mutableStateOf<String?>(null) }
    var infoNotice by remember(folderId) { mutableStateOf<String?>(null) }

    LaunchedEffect(folderId, ledger) {
        discovering = true
        errorMessage = null
        infoNotice = null
        needsPassCodePrompt = false
        probeResult = null
        selectedSubfolderIds = emptySet()
        if (ledger == null) {
            sources = emptyList()
            selectedShareId = null
            discovering = false
        } else {
            val found = VaultShareIncrementalSync.discoverShareSources(ledger, folderId)
            sources = found
            val first = found.firstOrNull()
            selectedShareId = first?.shareId
            passCode = first?.savedPassCode.orEmpty()
            discovering = false
        }
    }

    val selectedSource = sources.firstOrNull { it.shareId == selectedShareId }

    // Auto-probe the selected share once to show update-feed availability & selectable subfolders.
    LaunchedEffect(selectedSource?.shareId, ledger) {
        val src = selectedSource
        if (src == null || ledger == null) {
            probeResult = null
            selectedSubfolderIds = emptySet()
            return@LaunchedEffect
        }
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
                modifier = Modifier.fillMaxWidth(),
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
                        if (sources.size > 1) {
                            LazyColumn(
                                modifier = Modifier.fillMaxWidth().heightIn(max = 130.dp),
                                verticalArrangement = Arrangement.spacedBy(2.dp),
                            ) {
                                items(sources, key = { it.shareId }) { src ->
                                    val selected = src.shareId == selectedShareId
                                    Row(
                                        modifier = Modifier
                                            .fillMaxWidth()
                                            .clickable(enabled = !syncing) {
                                                selectedShareId = src.shareId
                                                passCode = src.savedPassCode
                                                needsPassCodePrompt = false
                                                errorMessage = null
                                            }
                                            .padding(vertical = 2.dp),
                                        verticalAlignment = Alignment.CenterVertically,
                                    ) {
                                        RadioButton(
                                            selected = selected,
                                            enabled = !syncing,
                                            onClick = {
                                                selectedShareId = src.shareId
                                                passCode = src.savedPassCode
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
                        } else if (selectedSource != null) {
                            Text(
                                selectedSource.canonicalUrl,
                                style = MaterialTheme.typography.bodyMedium,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis,
                            )
                            Text(
                                tr(
                                    "本地已有 ${selectedSource.existingFileCount} 个引用文件",
                                    "${selectedSource.existingFileCount} existing reference files locally",
                                    "ローカルに ${selectedSource.existingFileCount} 件の参照ファイル",
                                    "로컬에 ${selectedSource.existingFileCount}개의 참조 파일",
                                    "本機已有 ${selectedSource.existingFileCount} 個引用檔案",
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

                        if (probing) {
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

                        val probed = probeResult
                        if (probed != null) {
                            if (probed.fastFeedAvailable) {
                                Text(
                                    tr(
                                        "服务端检测到 ${probed.pendingUpdatesSinceCursor} 条待同步更新动态" +
                                            (if (probed.newIdsCount > 0) " · ${probed.newIdsCount} 项新增标记" else "") +
                                            "，将直达变更目录（无需遍历全树）。",
                                        "Server reports ${probed.pendingUpdatesSinceCursor} update events" +
                                            (if (probed.newIdsCount > 0) " · ${probed.newIdsCount} new markers" else "") +
                                            "; will jump directly to changed folders.",
                                        "サーバーに ${probed.pendingUpdatesSinceCursor} 件の更新履歴があります。",
                                        "서버에 ${probed.pendingUpdatesSinceCursor}건의 업데이트 기록이 있습니다.",
                                        "伺服器偵測到 ${probed.pendingUpdatesSinceCursor} 筆待同步更新動態，將直達變更目錄。",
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
                                    modifier = Modifier.fillMaxWidth().heightIn(max = 150.dp),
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

                        if (infoNotice != null && selectedSubfolderIds.isEmpty() && syncMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES) {
                            Text(
                                infoNotice.orEmpty(),
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        }

                        if (needsPassCodePrompt || passCode.isNotEmpty()) {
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

                if (syncing) {
                    Spacer(Modifier.height(4.dp))
                    LinearProgressIndicator(modifier = Modifier.fillMaxWidth())
                    val p = progress
                    if (p != null) {
                        Text(
                            tr(
                                "已扫描 ${p.foldersScanned} 个目录 · ${p.filesScanned} 个文件 · 新增 ${p.addedFiles} · 跳过 ${p.skippedFiles}",
                                "Scanned ${p.foldersScanned} folders · ${p.filesScanned} files · +${p.addedFiles} new · ${p.skippedFiles} skipped",
                                "${p.foldersScanned} フォルダー・${p.filesScanned} ファイル確認（+${p.addedFiles} 新規 / ${p.skippedFiles} 済）",
                                "${p.foldersScanned}개 폴더 · ${p.filesScanned}개 파일 확인 (+${p.addedFiles} / 건너뜀 ${p.skippedFiles})",
                                "已掃描 ${p.foldersScanned} 個資料夾 · ${p.filesScanned} 個檔案 · 新增 ${p.addedFiles} · 略過 ${p.skippedFiles}",
                            ),
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                        if (p.currentFolderName.isNotBlank()) {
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
                label = if (syncing) {
                    tr("同步中…", "Syncing…", "同期中…", "동기화 중…", "同步中…")
                } else if (selectedSubfolderIds.isNotEmpty()) {
                    tr("同步所选目录", "Sync selected", "選択を同期", "선택 동기화", "同步所選目錄")
                } else if (syncMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES) {
                    tr("极速同步更新", "Fast sync", "高速同期", "빠른 동기화", "極速同步更新")
                } else {
                    tr("全量核对补全", "Full sync", "全件同期", "전체 동기화", "全量核對補齊")
                },
                enabled = !discovering && !syncing && selectedSource != null && ledger != null && account != null,
                onClick = {
                    val targetSource = selectedSource ?: return@PikoDialogConfirm
                    val targetLedger = ledger ?: return@PikoDialogConfirm
                    val targetAccount = account ?: return@PikoDialogConfirm
                    val chosenSubfolders = selectedSubfolderIds.takeIf { it.isNotEmpty() }
                    val chosenMode = if (chosenSubfolders != null) {
                        VaultShareIncrementalSync.SyncMode.FULL_SCAN
                    } else {
                        syncMode
                    }
                    syncing = true
                    errorMessage = null
                    needsPassCodePrompt = false
                    progress = null
                    syncJob = scope.launch {
                        try {
                            VaultShareIncrementalSync.syncShareIntoFolder(
                                ledger = targetLedger,
                                account = targetAccount,
                                dataSource = driveRepo.asShareTreeDataSource(),
                                targetFolderId = folderId,
                                targetFolderName = folderName,
                                shareId = targetSource.shareId,
                                passCode = passCode,
                                sourceUrl = targetSource.rawUrl,
                                mode = chosenMode,
                                selectedRootFolderIds = chosenSubfolders,
                                autoFollow = autoFollow,
                                // In explicit Fast mode, don't silently trigger a slow full-tree crawl when feed is absent;
                                // tell the user clearly so they can pick subfolders or switch to 6-way full scan.
                                fallbackToFullScanIfNoFeed = chosenMode != VaultShareIncrementalSync.SyncMode.FAST_UPDATES,
                                onProgress = { progress = it },
                            )
                                .onSuccess { outcome ->
                                    if (outcome.touchedFolders.isNotEmpty()) {
                                        driveRepo.applyChange(DriveChange.ContentsChanged(outcome.touchedFolders))
                                    }
                                    val modeTag = if (outcome.usedMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES) {
                                        tr("极速更新", "fast sync", "高速更新", "빠른 동기화", "極速更新")
                                    } else {
                                        tr("并发扫描", "scan", "並列スキャン", "병렬 스캔", "並發掃描")
                                    }
                                    val msg = when {
                                        outcome.addedFiles > 0 -> tr(
                                            "[$modeTag] 新增 ${outcome.addedFiles} 个文件（扫描 ${outcome.foldersScanned} 个目录，跳过 ${outcome.skippedFiles} 个已有）",
                                            "[$modeTag] Added ${outcome.addedFiles} files (${outcome.foldersScanned} folders, ${outcome.skippedFiles} skipped)",
                                            "[$modeTag] ${outcome.addedFiles} 件の新規ファイルを追加しました",
                                            "[$modeTag] 새 파일 ${outcome.addedFiles}개 추가 완료",
                                            "[$modeTag] 新增 ${outcome.addedFiles} 個檔案（掃描 ${outcome.foldersScanned} 個目錄）",
                                        )
                                        chosenMode == VaultShareIncrementalSync.SyncMode.FAST_UPDATES && !outcome.serverUpdatesAvailable -> {
                                            syncing = false
                                            syncMode = VaultShareIncrementalSync.SyncMode.FULL_SCAN
                                            errorMessage = tr(
                                                "服务端暂无该分享的更新动态记录" +
                                                    (if (outcome.followedNow) "（已为你自动关注，后续更新可秒级同步）" else "") +
                                                    "；已为你切到「全量核对（6 并发）」，也可勾选指定子目录后再点同步。",
                                                "No server update feed yet; switched to 6-way full scan or pick specific subfolders.",
                                                "サーバー更新履歴がないため、全件確認に切り替えました。",
                                                "서버 업데이트 기록이 없어 전체 확인으로 전환했습니다.",
                                                "伺服器暫無更新動態記錄，已切至「全量核對（6 並發）」，或可勾選子目錄同步。",
                                            )
                                            return@onSuccess
                                        }
                                        else -> tr(
                                            "[$modeTag] 暂无新增文件（核对 ${outcome.foldersScanned} 个目录 / ${outcome.skippedFiles} 个已有文件）",
                                            "[$modeTag] No new files (${outcome.foldersScanned} folders / ${outcome.skippedFiles} checked)",
                                            "[$modeTag] 新規ファイルはありませんでした",
                                            "[$modeTag] 새 파일이 없습니다",
                                            "[$modeTag] 暫無新增檔案（核對 ${outcome.foldersScanned} 個目錄）",
                                        )
                                    }
                                    onFinished(msg)
                                }
                                .onFailure { err ->
                                    if (err is CancellationException) throw err
                                    syncing = false
                                    if ((err as? ShareUnavailableException)?.needsPassCode == true) {
                                        needsPassCodePrompt = true
                                    } else {
                                        errorMessage = PikoErrorMapper.failure(
                                            tr("同步来源链接", "Sync source link", "リンク同期", "링크 동기화", "同步來源連結"),
                                            err,
                                        )
                                    }
                                }
                        } catch (_: CancellationException) {
                            syncing = false
                        } finally {
                            syncJob = null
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
