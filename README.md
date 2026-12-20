# 多轨快传 HybridFileXfer-RS

HybridFileXfer 的 PC 客户端，用 Rust 复刻原 Java 实现（`Main.java` 及其配套类）。
多轨（多通道）并行传输 PC 与 Android 之间的文件，协议与 Android 端互操作。

- 版本：`v3.0.1`（与 Java 版同版本号）
- 协议版本 `VERSION_CODE = 300`（与 Android 端 `HFXService.java` 一致，见下文「互操作」）
- 单二进制，无运行时依赖（Windows 上仅链接系统 API）

本项目主要为探索本地部署 LLM 模型的能力边界而进行；开发背景、开发方式、硬件与运行环境详见[开发者小记](doc/开发者小记.md)。

> **上游项目**：[weixiansen574/HybridFileXfer](https://github.com/weixiansen574/HybridFileXfer)（GPL-3.0）。本 Rust 版为其 PC 端（`Main.java` 及配套类）的重构；
> **Android 客户端直接使用上游项目发布的应用**（APK），从上游 [Releases 页面](https://github.com/weixiansen574/HybridFileXfer/releases) 下载（最新版 v3.0.0，含 `app-release.apk`）。

---

## 一、构建

需要 Rust 工具链（stable，edition 2024；本项目开发于 rustc 1.100.x）。

```powershell
# 在仓库根目录执行
cargo build --release
```

产物：`target\release\HybridFileXfer-RS.exe`。

质量门（全部通过）：

| 检查 | 命令 | 结果 |
| --- | --- | --- |
| 单元测试 | `cargo test` | 133 passed |
| Lint | `cargo clippy --all-targets -- -D warnings` | 无告警 |
| 发布构建 | `cargo build --release` | 通过 |

---

## 二、命令行用法

```
Usage: HybridFileXfer-RS [OPTION]...
```

| 选项 | 长选项 | 说明 |
| --- | --- | --- |
| `-c` | `--connect` | 连接方式：`adb`（USB）或服务器地址（如 `192.168.1.114`） |
| `-s` | `--switch-device` | adb 模式下指定设备序列号 |
| `-d` | `--dir` | 本地目录 |
| `-h` | `--help` | 显示帮助 |
| `-v` | `--version` | 显示版本信息 |

判定顺序：`-v` → 版本；`-h` 或无参数 → 帮助；`-c` 缺失或为空 → 报错并提示帮助；
`-c` 值为 `adb` → adb 模式；否则视为直连地址。

示例：

```powershell
HybridFileXfer-RS -c adb
HybridFileXfer-RS -c adb -s 2dd16815 -d C:\Users\Downloads
HybridFileXfer-RS -c 192.168.1.114 -d D:\Transfer\Files
```

退出码：绝大多数失败路径返回 `0`；仅「未知选项」与「adb 找不到」返回 `1`（见规格 §4.11）。

---

## 三、分发须知：需自备 adb platform-tools

本程序 **不内嵌** adb，也 **不自动下载**。`-c adb`（USB 连接）模式依赖外部 adb。

adb 查找顺序：

1. 系统 `PATH` 中的 `adb`；
2. 当前工作目录下的 `adb.exe`（Windows）/ `adb`；
3. 都找不到 → 打印提示并给出官方下载链接，退出码 `1`。

官方下载（platform-tools，含 adb）：
<https://developer.android.com/studio/releases/platform-tools>

> 直连地址模式（`-c <IP>`）不需要 adb，仅需网络可达。

---

## 四、多语言文案（5 语言）

界面文案随系统区域设置自动切换，内置 5 种语言包：

| 语言 | 代码 |
| --- | --- |
| 简体中文 | `zh_CN` |
| 繁體中文 | `zh_TW` |
| English | `en` |
| 日本語 | `ja` |
| 한국어 | `ko` |

语言选择优先级：环境变量 `LC_ALL` > `LANGUAGE` > `LANG`（取第一个非空变量；
`LANGUAGE` 允许冒号分隔列表，取首个）。例如 `LC_ALL=ja_JP.UTF-8` 强制日文。
未匹配到上述语言时回退为英文。

文案以 `.properties` 资源文件内嵌进二进制（`src/lang/messages_*.properties`），
共 30 个键（zh_CN 基准 29 键 + Rust 版新增 `adb_not_found`），5 语言键集一致。

---

## 五、与 Android 端互操作（VERSION_CODE=300）

握手时本端发送 `VERSION_CODE = 300`，与 Android 端 `HFXService.VERSION_CODE`（同为 300）
比对一致方可继续传输。若不一致，触发 `on_version_mismatch`，提示「协议版本不一致，
你的版本：%d，对方版本：%d」。

含义：**升级协议版本时，PC 端与 Android 端必须同步升级**，否则无法互连。
当前两端均为 `300`，可直接互通。

Android 客户端 APK 取自上游项目发布页：<https://github.com/weixiansen574/HybridFileXfer/releases>

---

## 六、项目结构

```
src/
  main.rs        主流程接线与退出码
  cli.rs         命令行解析（复刻 Main.parseArguments）
  adb.rs         adb 三级回退查找
  codec.rs       帧编解码原语
  i18n.rs        5 语言文案加载
  protocol.rs    握手、命令循环、收发编排（含集成测试）
  console.rs     终端渲染
  format.rs      数据格式化
  platform/      目录与文件操作（Windows/Linux）
  engine/        传输引擎（block/read/send/receive/write/speed/mod）
  lang/          5 语言文案资源
```

---

## 七、参考

- 原 Java 仓库：<https://github.com/weixiansen574/HybridFileXfer>
- [开发实施规格书](doc/开发实施规格书.md)
- [可行性分析报告](doc/可行性分析报告.md)
- [核心算法与设计讲解](doc/核心算法与设计讲解.md)
- [任务看板](doc/任务看板.md)

---

## 八、许可

以 **GPL-3.0-or-later** 授权，全文见仓库根目录 `LICENSE`。

原 Java 版以 **GPLv3+** 发布；本 Rust 版是其 `Main.java` 及配套类的忠实复刻（衍生作品），
依 GPL 的 copyleft 要求沿用同一许可。第三方依赖 `windows-sys`（MIT OR Apache-2.0）与 GPL 兼容。