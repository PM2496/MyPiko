<p align="center">
<picture>
<source media="(prefers-color-scheme: dark)" type="image/avif" srcset="https://raw.githubusercontent.com/NihilDigit/piko/main/docs/banner-dark.avif">
<source type="image/avif" srcset="https://raw.githubusercontent.com/NihilDigit/piko/main/docs/banner.avif">
<source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/NihilDigit/piko/main/docs/banner-dark.jpg">
<img src="https://raw.githubusercontent.com/NihilDigit/piko/main/docs/banner.jpg" alt="MyPiko">
</picture>
</p>

<h1 align="center">MyPiko</h1>

<p align="center">
<b>基于 <a href="https://github.com/NihilDigit/piko">NihilDigit/piko</a> 二次开发的 PikPak 客户端</b><br>
<sub>面向百万级免空间引用库的低内存跨设备同步、流式 GZIP 快照压缩与分享链接增量更新</sub>
</p>

<p align="center">
<a href="https://github.com/PM2496/MyPiko/releases/latest"><img alt="Release" src="https://img.shields.io/github/v/release/PM2496/MyPiko?style=flat-square&color=306EFF&label=MyPiko&logo=github&logoColor=white"></a>
<a href="https://github.com/NihilDigit/piko"><img alt="Upstream" src="https://img.shields.io/badge/Upstream-NihilDigit%2Fpiko-2ea44f?style=flat-square&logo=github&logoColor=white"></a>
<a href="LICENSE"><img alt="License AGPL-3.0-or-later" src="https://img.shields.io/badge/License-AGPL--3.0-306EFF?style=flat-square"></a>
</p>

> [!NOTE]
> 本项目是基于上游开源项目 **[NihilDigit/piko](https://github.com/NihilDigit/piko)**（基于上游 `v1.8.0` / `0de3f0ce` 分叉）的个人定制增强版本，完整继承原版 Piko 的核心体验与 [AGPL-3.0-or-later](LICENSE) 开源协议，主要针对**超大规模免空间引用库（百万级文件/目录）**在 Android 与 Windows 桌面端之间的同步稳定性、云端空间占用与增量更新效率进行了深度重构与增强。

---

## 相比上游 Piko 的核心改动

### 1. 百万级引用库低内存同步架构（解决 Android 端 OOM）
- **SQLite 持久化投影账本**：将 `AccountVaultLedger` 节点状态、目录统计与检查点快照拆分落盘到 SQLite，目录浏览、搜索与冷启动不再将百万节点整棵树驻留 JVM 堆内存，可在 Android 512 MiB 堆限制下稳定同步与浏览。
- **流式分块拉取与磁盘流式快照**：`VaultOpsSync` 改为有界并发分块拉取（可断点续传）与磁盘流式快照解析/导出，全程 O(1) 堆内存；上传侧通过 `FileOffsetSource` 实现 O(1) 分片随机定位。
- **异常自愈与防误删机制**：自动修复已被快照覆盖但卡住的未物化批次；压实与历史清理引入全局确定性选举、物理文件完整性校验（大小 + PikPakHash）、因果节点支配判定与删除前远端复核，保障多端并发安全。

### 2. 流式 GZIP 云端快照压缩（`.json.gz`）与历史自动清理
- **云端空间大幅减负**：从 `v1.8.3` 起，`.piko/vault-ops/` 中的全量检查点快照改为流式 RFC 1952 GZIP 压缩（`.json.gz`），体积约为原版明文 JSON 的 **1/6 ~ 1/8**（例如 800+ MB 快照可压缩至约 110~140 MB），显著释放 PikPak 免费空间配额以支持在线播放更大体积的虚拟引用视频。
- **平滑迁移与自动清理**：兼容读取旧版 `.json` 与新版 `.json.gz`；升级后自动一次性将旧 `.json` 压缩迁移为 `.json.gz`，并在物理完整性校验确认后幂等清理冗余历史快照与已覆盖的增量批次文件；针对百万级节点库采用自适应压实阈值（512 批次），避免频繁重建大快照。

### 3. 分享链接批量增量同步与大树导入加速
- **按需批量同步更新**：支持在「从来源链接同步新增文件」中**多选**来源分享链接，仅追加新增文件（只增不删，保留已有引用）。
- **服务端动态直达 + 跨设备游标**：优先通过 PikPak 分享更新动态与 `shareUpdateTime` 预检直达变更目录，并将各链接的更新游标单调同步到云端，多端共享秒级增量进度；在服务端动态接口超时或无目录路径时自动回退至基于 `modifiedTime` 剪枝的扫描，避免无谓遍历全树。
- **并行扫描与流水线提交**：并发扫描分享目录树、批量预载 SQLite 骨架索引与流水线落盘，大幅缩短海量目录/文件的首次引用导入与全量核对耗时。

### 4. 按来源链接自动归类整理
- 内置来源链接整理器（`VaultSourceOrganizer`），可将早期混存在同一目录下的多个分享链接引用文件按来源链接自动划分到各自子目录，支持安全默认策略并自动清理重复的空壳目录，后续增量同步也会直接落入对应分组目录。

### 5. 播放画质修复与精简构建
- **竖屏转码清晰度匹配修复**：按视频短边（`min(width, height)`）匹配用户设定的播放画质偏好（如 `480P`），并精确路由至对应 `mediaId` 转码流，修复竖屏视频在存在 480P 转码时仍误播原画的问题。
- **按需 ABI 精简构建**：在 `app/build.gradle.kts` 中新增 `-Ppiko.abiFilters=...` 与 `-Ppiko.includeUniversalApk=...` 构建属性，默认兼容上游多架构构建，传入 `-Ppiko.abiFilters=arm64-v8a` 时仅构建 `arm64-v8a` 包。

---

## 原版核心特性（继承自 NihilDigit/piko）

- **跨平台工作区**：面向大目录浏览与多任务整理，支持多标签、固定目录、本地文件夹挂载、瀑布流与信息流浏览。
- **链接解析与免空间引用**：预解析磁力、种子与 PikPak 分享链接，支持预览挑选与免空间虚拟引用，支持云端压缩包免解压直览。
- **媒体播放与文件工具**：基于 mpv / MediaMP 播放，支持无损片段截取、批量重命名、跨目录查重、全盘秒搜与多连接加速。
- **账号与多端同步**：支持多账号切换，设置、星标、固定标签及引用账本均通过网盘跨设备同步。

更多原版界面截图与功能介绍，请参阅上游仓库 **[NihilDigit/piko](https://github.com/NihilDigit/piko)**。

---

## 下载与安装

前往本仓库的 **[Releases](https://github.com/PM2496/MyPiko/releases/latest)** 下载：

| 平台 | 发行产物 | 说明 |
| --- | --- | --- |
| **Windows (x64)** | `piko-windows-x64-<version>-portable.zip` | 绿色便携版（内置 `portable` 标记，数据存放于目录内 `data/`；覆盖升级时保留 `data/`、`backup/`、`portable` 即可） |
| **Android (`arm64-v8a`)** | `piko-<version>-arm64-v8a.apk` | 使用本仓库独立密钥签名（与原版 Piko 签名不同，首次从原版切换需先卸载原版；后续 MyPiko 版本可直接覆盖升级） |

> [!IMPORTANT]
> **从 `v1.8.2` 或更早版本升级到 `v1.8.3+` 时**：建议先将**所有设备（Windows 桌面端与 Android 手机端）都升级到 `v1.8.3+`**，再让客户端执行自动同步，以确保所有设备均支持读取新的 `.json.gz` 压缩快照。

---

## 从源码构建

### 1. 运行低内存核心测试套件

```bash
./gradlew :shared:desktopTest -PpikoTestLowHeap \
  --tests "dev.piko.shared.data.VaultOpsSyncResilienceAndScaleTest" \
  --tests "dev.piko.shared.data.AccountVaultLedgerSmokeTest"
```

### 2. 构建 Windows x64 便携版（需 JDK 25）

```powershell
$env:ORG_GRADLE_PROJECT_pikoDesktopVersion = "1.8.3"
.\gradlew.bat :desktopApp:createReleaseDistributable --no-daemon --no-configuration-cache --no-parallel
```

### 3. 构建 Android `arm64-v8a` 正式包（需 JDK 21 + Android SDK/NDK/CMake）

```powershell
$env:PIKO_VERSION_NAME = "1.8.3"
$env:PIKO_VERSION_CODE = "1008003"
# 如需正式签名，另行设置 ANDROID_KEYSTORE_PATH / ANDROID_KEYSTORE_PASSWORD / ANDROID_KEY_ALIAS / ANDROID_KEY_PASSWORD
.\gradlew.bat :app:assembleRelease `"-Ppiko.abiFilters=arm64-v8a`" --no-daemon --no-configuration-cache --no-parallel
```

---

## 上游项目、许可与致谢

- **上游项目**：本项目基于 **[NihilDigit/piko](https://github.com/NihilDigit/piko)** 修改，原版设计、UI 框架与绝大部分核心功能均归属上游作者与社区贡献者。
- **开源许可**：遵循上游 **[AGPL-3.0-or-later](LICENSE)** 许可证开源；Android 安装包内置以 GPLv3 构建的 mpv 与 FFmpeg。
- **社区致谢**：同样致谢原版 README 中提及的 [52funny/pikpakcli](https://github.com/52funny/pikpakcli)、[digbug82/PikPak_Enhancement_Master](https://github.com/digbug82/PikPak_Enhancement_Master)、[tonyflux/pkp](https://github.com/tonyflux/pkp) 以及 [open-ani](https://github.com/open-ani) 社区的 [Animeko](https://github.com/open-ani/animeko) 与 [MediaMP](https://github.com/open-ani/mediamp)。
