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
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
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
import dev.piko.shared.data.VaultSourceOrganizer
import dev.piko.shared.i18n.tr
import dev.piko.ui.LocalPikoServices
import dev.piko.ui.components.PikoDialog
import dev.piko.ui.components.PikoDialogConfirm
import dev.piko.ui.i18n.stringResource
import dev.piko.ui.resources.Res
import dev.piko.ui.resources.common_cancel
import kotlinx.coroutines.launch

@Composable
internal fun GroupVaultBySourceDialog(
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

    var loading by remember(folderId, account) { mutableStateOf(true) }
    var executing by remember(folderId, account) { mutableStateOf(false) }
    var plan by remember(folderId, account) { mutableStateOf<VaultSourceOrganizer.SourceGroupPlan?>(null) }
    var pruneEmptyShells by remember(folderId, account) { mutableStateOf(false) }
    var errorMessage by remember(folderId, account) { mutableStateOf<String?>(null) }

    LaunchedEffect(folderId, account, ledger) {
        loading = true
        errorMessage = null
        plan = null
        if (ledger == null) {
            errorMessage = tr("当前账号暂不支持引用账本整理", "Reference ledger unavailable", "参照台帳が利用できません", "참조 원장을 사용할 수 없습니다", "目前帳號暫不支援引用帳本整理")
            loading = false
            return@LaunchedEffect
        }
        runCatching {
            VaultSourceOrganizer.planGroupBySource(ledger, folderId)
        }.onSuccess {
            plan = it
        }.onFailure { err ->
            errorMessage = err.message ?: err::class.simpleName
        }
        loading = false
    }

    val currentPlan = plan
    PikoDialog(
        onDismissRequest = { if (!executing) onDismiss() },
        title = {
            Text(
                tr("按来源链接分组引用", "Group references by source link", "参照をリンク別に整理", "출처 링크별 참조 정리", "按來源連結分組引用"),
                maxLines = 1,
                overflow = TextOverflow.Ellipsis,
            )
        },
        text = {
            Column(
                modifier = Modifier.fillMaxWidth(),
                verticalArrangement = Arrangement.spacedBy(10.dp),
            ) {
                Text(
                    tr(
                        "目标目录：$folderName",
                        "Target folder: $folderName",
                        "対象フォルダー：$folderName",
                        "대상 폴더: $folderName",
                        "目標資料夾：$folderName",
                    ),
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                )

                when {
                    loading -> {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(12.dp),
                            modifier = Modifier.padding(vertical = 12.dp),
                        ) {
                            CircularProgressIndicator(modifier = Modifier.size(20.dp), strokeWidth = 2.dp)
                            Text(
                                tr("正在扫描引用目录结构…", "Scanning reference folder tree…", "参照フォルダー構造をスキャン中…", "참조 폴더 구조 스캔 중…", "正在掃描引用目錄結構…"),
                                style = MaterialTheme.typography.bodyMedium,
                            )
                        }
                    }
                    errorMessage != null -> {
                        Text(
                            errorMessage.orEmpty(),
                            style = MaterialTheme.typography.bodyMedium,
                            color = MaterialTheme.colorScheme.error,
                        )
                    }
                    currentPlan == null || !currentPlan.canExecute -> {
                        val hint = if ((currentPlan?.alreadyOrganizedFolderCount ?: 0) > 0) {
                            tr(
                                "当前目录中的引用已按来源链接分组完毕，无需重复整理。",
                                "References in this folder are already grouped by source link.",
                                "このフォルダー内の参照はすでにリンク別に整理されています。",
                                "이 폴더의 참조는 이미 출처 링크별로 정리되어 있습니다.",
                                "目前目錄中的引用已按來源連結分組完畢，無需重複整理。",
                            )
                        } else {
                            tr(
                                "未发现可按来源链接分组的引用文件或目录。",
                                "No reference files with source links found to group.",
                                "リンク別に整理できる参照ファイルが見つかりませんでした。",
                                "출처 링크별로 정리할 참조 파일을 찾지 못했습니다.",
                                "未發現可按來源連結分組的引用檔案或目錄。",
                            )
                        }
                        Text(hint, style = MaterialTheme.typography.bodyMedium)
                    }
                    else -> {
                        if (currentPlan.groups.isEmpty() && currentPlan.emptyDuplicateShellCount > 0) {
                            Text(
                                tr(
                                    "检测到 ${currentPlan.emptyDuplicateShellCount} 个重复的空分组目录（不含任何文件），点击确定将自动清理并同步到其他设备。",
                                    "Found ${currentPlan.emptyDuplicateShellCount} empty duplicate group folder(s) containing no files; confirm to prune and sync.",
                                    "空の重複グループフォルダー ${currentPlan.emptyDuplicateShellCount} 件を検出しました。確定すると自動削除されます。",
                                    "파일이 없는 중복 빈 그룹 폴더 ${currentPlan.emptyDuplicateShellCount}개를 찾았습니다. 확인 시 정리됩니다.",
                                    "偵測到 ${currentPlan.emptyDuplicateShellCount} 個重複的空分組目錄（不含任何檔案），點擊確定將自動清理。",
                                ),
                                style = MaterialTheme.typography.bodySmall,
                            )
                        } else {
                            Text(
                                tr(
                                    "检测到 ${currentPlan.groups.size} 个不同来源链接（共 ${currentPlan.totalFilesAffected} 个引用文件）：" +
                                        "将整棵移动 ${currentPlan.wholeFoldersToMove} 个单源目录" +
                                        (if (currentPlan.mixedFoldersToSplit > 0) "、拆分 ${currentPlan.mixedFoldersToSplit} 个多链混合目录" else "") +
                                        (if (currentPlan.looseFilesToMove > 0) "、归类 ${currentPlan.looseFilesToMove} 个散落文件" else "") +
                                        (if (currentPlan.emptyDuplicateShellCount > 0) "、清理 ${currentPlan.emptyDuplicateShellCount} 个重复空目录" else "") +
                                        "。仅调整虚拟引用结构，不消耗云端空间，并自动跨端同步。",
                                    "Found ${currentPlan.groups.size} distinct source links (${currentPlan.totalFilesAffected} files): " +
                                        "${currentPlan.wholeFoldersToMove} folders to move" +
                                        (if (currentPlan.mixedFoldersToSplit > 0) ", ${currentPlan.mixedFoldersToSplit} mixed folders to split" else "") +
                                        (if (currentPlan.looseFilesToMove > 0) ", ${currentPlan.looseFilesToMove} loose files" else "") +
                                        (if (currentPlan.emptyDuplicateShellCount > 0) ", ${currentPlan.emptyDuplicateShellCount} empty duplicates to prune" else "") +
                                        ". Pure metadata operation; uses zero cloud quota and syncs across devices.",
                                    "${currentPlan.groups.size} 件の異なるリンク（計 ${currentPlan.totalFilesAffected} ファイル）を検出しました。",
                                    "서로 다른 출처 링크 ${currentPlan.groups.size}개(총 ${currentPlan.totalFilesAffected}개 파일)를 찾았습니다.",
                                    "偵測到 ${currentPlan.groups.size} 個不同來源連結（共 ${currentPlan.totalFilesAffected} 個引用檔案）：僅調整虛擬引用結構，不消耗雲端空間，並自動跨端同步。",
                                ),
                                style = MaterialTheme.typography.bodySmall,
                            )
                        }

                        if (currentPlan.unsourcedFileCount > 0) {
                            Text(
                                tr(
                                    "另有 ${currentPlan.unsourcedFileCount} 个未记录来源链接的引用将保持原位不动。",
                                    "${currentPlan.unsourcedFileCount} reference(s) without a recorded source link will remain untouched.",
                                    "リンク情報のない ${currentPlan.unsourcedFileCount} 件はそのまま保持されます。",
                                    "출처 링크가 없는 ${currentPlan.unsourcedFileCount}개 항목은 그대로 유지됩니다.",
                                    "另有 ${currentPlan.unsourcedFileCount} 個未記錄來源連結的引用將保持原位不動。",
                                ),
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        }

                        if (currentPlan.mixedShellIdsToPrune.isNotEmpty()) {
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clickable(enabled = !executing) { pruneEmptyShells = !pruneEmptyShells },
                                verticalAlignment = Alignment.CenterVertically,
                            ) {
                                Checkbox(
                                    checked = pruneEmptyShells,
                                    enabled = !executing,
                                    onCheckedChange = { pruneEmptyShells = it },
                                )
                                Text(
                                    tr(
                                        "同时清理已清空的空目录（共 ${currentPlan.mixedShellIdsToPrune.size} 个；请确保所有设备已同步完成再勾选）",
                                        "Also delete ${currentPlan.mixedShellIdsToPrune.size} emptied folder shell(s) (enable only after all devices are synced)",
                                        "空になったフォルダー ${currentPlan.mixedShellIdsToPrune.size} 件も削除する（全端末同期後のみ推奨）",
                                        "비워진 빈 폴더 ${currentPlan.mixedShellIdsToPrune.size}개 함께 삭제 (모든 기기 동기화 완료 후 권장)",
                                        "同時清理已清空的空目錄（共 ${currentPlan.mixedShellIdsToPrune.size} 個；請確保所有裝置已同步完成再勾選）",
                                    ),
                                    style = MaterialTheme.typography.bodySmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                            }
                        }

                        LazyColumn(
                            modifier = Modifier
                                .fillMaxWidth()
                                .heightIn(max = 240.dp),
                            verticalArrangement = Arrangement.spacedBy(6.dp),
                        ) {
                            items(currentPlan.groups, key = { it.groupKey }) { group ->
                                Surface(
                                    shape = MaterialTheme.shapes.small,
                                    color = MaterialTheme.colorScheme.surfaceContainerLow,
                                    modifier = Modifier.fillMaxWidth(),
                                ) {
                                    Column(modifier = Modifier.padding(horizontal = 10.dp, vertical = 8.dp)) {
                                        Text(
                                            group.folderName,
                                            style = MaterialTheme.typography.bodyMedium,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis,
                                        )
                                        Spacer(Modifier.height(2.dp))
                                        Text(
                                            tr(
                                                "${group.fileCount} 个文件" +
                                                    (if (group.wholeFoldersMoved > 0) " · ${group.wholeFoldersMoved} 个目录" else "") +
                                                    (if (group.alreadyExists) " · 并入已有分组目录" else ""),
                                                "${group.fileCount} files" +
                                                    (if (group.wholeFoldersMoved > 0) " · ${group.wholeFoldersMoved} folders" else "") +
                                                    (if (group.alreadyExists) " · existing group" else ""),
                                                "${group.fileCount} ファイル",
                                                "파일 ${group.fileCount}개",
                                                "${group.fileCount} 個檔案",
                                            ),
                                            style = MaterialTheme.typography.labelSmall,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis,
                                        )
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        confirmButton = {
            PikoDialogConfirm(
                label = if (executing) {
                    tr("正在分组…", "Grouping…", "整理中…", "정리 중…", "正在分組…")
                } else {
                    tr("开始分组", "Group now", "整理を実行", "정리 실행", "開始分組")
                },
                enabled = !loading && !executing && currentPlan != null &&
                    (currentPlan.moves.isNotEmpty() || (pruneEmptyShells && currentPlan.mixedShellIdsToPrune.isNotEmpty())) &&
                    ledger != null && account != null,
                onClick = {
                    val targetPlan = currentPlan ?: return@PikoDialogConfirm
                    val targetLedger = ledger ?: return@PikoDialogConfirm
                    val targetAccount = account ?: return@PikoDialogConfirm
                    executing = true
                    errorMessage = null
                    scope.launch {
                        val committedTouched = LinkedHashSet<String>()
                        try {
                            VaultSourceOrganizer.executeGroupBySource(
                                ledger = targetLedger,
                                account = targetAccount,
                                plan = targetPlan,
                                pruneEmptyShells = pruneEmptyShells,
                                onBatchTouched = { committedTouched += it },
                            )
                                .onSuccess { outcome ->
                                    committedTouched += outcome.touchedFolders
                                    onFinished(
                                        tr(
                                            "已按 ${outcome.groupCount} 个来源链接完成分组（移动 ${outcome.foldersMoved} 个目录、${outcome.filesMoved} 个文件）",
                                            "Grouped into ${outcome.groupCount} source folders (${outcome.foldersMoved} folders, ${outcome.filesMoved} files moved)",
                                            "${outcome.groupCount} 件のリンク別に整理しました",
                                            "${outcome.groupCount}개 출처 폴더로 정리 완료",
                                            "已按 ${outcome.groupCount} 個來源連結完成分組",
                                        ),
                                    )
                                }
                                .onFailure { err ->
                                    executing = false
                                    errorMessage = err.message ?: err::class.simpleName
                                }
                        } finally {
                            if (committedTouched.isNotEmpty()) {
                                driveRepo.applyChange(DriveChange.ContentsChanged(committedTouched))
                            }
                        }
                    }
                },
            )
        },
        dismissButton = {
            TextButton(onClick = onDismiss, enabled = !executing) {
                Text(stringResource(Res.string.common_cancel))
            }
        },
    )
}
