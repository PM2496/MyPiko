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
import androidx.compose.material3.CircularProgressIndicator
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

    var syncing by remember(folderId) { mutableStateOf(false) }
    var syncJob by remember(folderId) { mutableStateOf<Job?>(null) }
    var progress by remember(folderId) { mutableStateOf<VaultShareIncrementalSync.SyncProgress?>(null) }
    var errorMessage by remember(folderId) { mutableStateOf<String?>(null) }

    LaunchedEffect(folderId, ledger) {
        discovering = true
        errorMessage = null
        needsPassCodePrompt = false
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
                verticalArrangement = Arrangement.spacedBy(10.dp),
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
                            Text(
                                tr(
                                    "检测到 ${sources.size} 个分享链接，请选择要检查更新的链接：",
                                    "Found ${sources.size} share links; choose one to sync:",
                                    "${sources.size} 件の共有リンクを検出しました。同期するリンクを選択してください：",
                                    "${sources.size}개의 공유 링크를 찾았습니다. 동기화할 링크를 선택하세요:",
                                    "偵測到 ${sources.size} 個分享連結，請選擇要檢查更新的連結：",
                                ),
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                            LazyColumn(
                                modifier = Modifier.fillMaxWidth().heightIn(max = 180.dp),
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
                                            .padding(vertical = 4.dp),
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
                } else {
                    tr("检查并补全", "Sync new files", "新規同期", "새 파일 동기화", "檢查並補齊")
                },
                enabled = !discovering && !syncing && selectedSource != null && ledger != null && account != null,
                onClick = {
                    val targetSource = selectedSource ?: return@PikoDialogConfirm
                    val targetLedger = ledger ?: return@PikoDialogConfirm
                    val targetAccount = account ?: return@PikoDialogConfirm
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
                                onProgress = { progress = it },
                            )
                                .onSuccess { outcome ->
                                    if (outcome.touchedFolders.isNotEmpty()) {
                                        driveRepo.applyChange(DriveChange.ContentsChanged(outcome.touchedFolders))
                                    }
                                    val msg = if (outcome.addedFiles > 0) {
                                        tr(
                                            "已从来源链接新增 ${outcome.addedFiles} 个文件（跳过 ${outcome.skippedFiles} 个已有文件）",
                                            "Added ${outcome.addedFiles} new files from source (${outcome.skippedFiles} existing skipped)",
                                            "共有リンクから ${outcome.addedFiles} 件の新規ファイルを追加しました",
                                            "출처 링크에서 새 파일 ${outcome.addedFiles}개 추가 완료",
                                            "已從來源連結新增 ${outcome.addedFiles} 個檔案（略過 ${outcome.skippedFiles} 個既有檔案）",
                                        )
                                    } else {
                                        tr(
                                            "来源链接暂无新增文件（已核对 ${outcome.skippedFiles} 个文件）",
                                            "No new files in source link (${outcome.skippedFiles} checked)",
                                            "新規ファイルはありませんでした（${outcome.skippedFiles} 件確認）",
                                            "출처 링크에 새 파일이 없습니다 (${outcome.skippedFiles}개 확인)",
                                            "來源連結暫無新增檔案（已核對 ${outcome.skippedFiles} 個檔案）",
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
