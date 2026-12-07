# agy-sync

[English](README.md) | **简体中文**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-green.svg)](https://www.python.org/)
[![Platform: macOS & Linux](https://img.shields.io/badge/Platform-macOS%20%7C%20Linux-lightgrey.svg)]()
[![Zero Dependencies](https://img.shields.io/badge/Dependencies-Stdlib%20Only-brightgreen.svg)]()

**事件驱动、SQLite WAL 安全、零冗余落盘的 [Google Antigravity](https://antigravity.google/)（AGY）多设备同步、对话记录迁移与 3-2-1 冷备份工具。**

解决 Google Antigravity 换电脑同步对话记录、MacBook / Mac Studio / Linux 多端实时同步与本地历史备份痛点：通过你自己的 SSH / Tailscale 私有网络实现亚秒级对话、标题、`brain` 产物及 `GEMINI.md` 全局规则同步——无第三方云锁定、无双倍磁盘镜像开销、不损坏 SQLite WAL、不弹出假未读提醒，同时提供独立后台守护进程与 Antigravity 原生插件两种形态。

---

## 为什么需要 `agy-sync`？

Google Antigravity 目前将对话状态完全存储在本地 `~/.gemini/antigravity/` 中（包括 `conversation_summaries.db`、每个会话独立的 SQLite WAL 数据库 `conversations/*.db`、注解文件 `annotations/*.pbtxt` 以及 `brain/` 产物），尚未提供官方云端会话同步。

直接使用通用网盘/文件同步工具（如 iCloud、Dropbox、Syncthing 或粗暴 `rsync` 直写实时目录）会破坏 Antigravity：
1. **SQLite WAL 损坏**：未做在线快照直接拷贝正在写入的 `.db` / `-wal` / `-shm`，极易导致数据库损坏或丢步数。
2. **假未读弹窗轰炸**：直接替换 `.db` 而不提前推进 `annotations/*.pbtxt` 中的 `last_user_view_time`，会触发大量“未读”提示。
3. **覆盖内存中的活跃对话**：在 `language_server` 仍持有文件句柄（FD）和内存态时强行覆盖 `.db`，会导致当前会话状态回滚。
4. **侧边栏排序错乱**：用同步时刻覆盖 `.db` 的 `mtime`，会把历史对话顶到侧边栏最上方并引发两端来回回声同步。

`agy-sync` 使用原生 SQLite Online Backup API、macOS `kqueue` 内核事件监听、SSH `ControlMaster` 长连接复用以及 `language_server` 活跃感知避让，彻底解决以上四个问题。

---

## 系统架构

```mermaid
flowchart LR
    subgraph A["设备 A（如台式工作站）"]
        LS_A["Antigravity language_server"]
        D_A["agy-sync 守护进程 (kqueue / poll)"]
        LS_A -->|"WAL / 文件系统事件"| D_A
    end

    subgraph H["可选 24×7 中继 Hub（常驻 Linux / NAS）"]
        HUB["~/.gemini/agy-hub\n(manifest + 增量仓库)"]
    end

    subgraph B["设备 B（如随身笔记本）"]
        D_B["agy-sync 守护进程"]
        LS_B["Antigravity language_server"]
        D_B -->|"打开中进 pending/\n空闲时 pbtxt -> 原子替换 .db"| LS_B
    end

    subgraph C["冷备份目标（可选 3-2-1 归档）"]
        EXT["本地外置硬盘 / 局域网 NAS"]
    end

    D_A <-->|"直连 SSH 增量推送 + poke 唤醒\n(ControlMaster 复用 <1s)"| D_B
    D_A <-->|"离线补偿拉取 / 推送"| HUB
    HUB <-->|"开盖唤醒 / 45s 轻量轮询"| D_B
    D_A -->|"24h 自动快照"| EXT
    D_B -->|"挂载时自动 24h 快照"| EXT
```

### 核心工程特性

- **零双倍磁盘空间（Zero-Staging）**：取消常驻 `stage/` 与 `peer_stage/` 全量镜像目录；仅针对发生变更的对话，在系统临时目录中通过 `sqlite3.Connection.backup()` 导出脱 WAL（`PRAGMA journal_mode=DELETE`）干净快照，传输后立即销毁。
- **亚秒级事件驱动同步**：在 macOS 上通过 `select.kqueue()` 监听本地文件变化（`2s` 防抖 / `12s` 最长聚合），配合 SSH `ControlMaster`（`ControlPersist=600`）免握手直推对端 `inbox/`，并用 `poke.trigger` 瞬时唤醒对端导入。
- **可选 24×7 常驻中继 Hub**：支持配置任意 Linux/SSH 主机作为离线中继（支持局域网优先 + Tailscale 回退），两台电脑无需同时开机即可自动接力；将 `hub` 设为 `null` 即可退化为纯点对点（P2P）直连模式。
- **无弹窗实时侧边栏刷新**：严格按照“先写 `annotations/<cid>.pbtxt`（确保 `last_user_view_time >= last_modified_time`），再原子替换 `conversations/<cid>.db`”的顺序落盘，并在 `language_server` 运行时通知 `ConversationService/UpdateConversation` 刷新来源前缀。
- **活跃会话与内存句柄保护（`pending/` 三策略）**：同时保护运行中会话（官方 `ConversationService/ListConversations`）与已被 `language_server` 锁进内存的 SQLite 句柄（`lsof` / `/proc/<pid>/fd`），彻底杜绝旧 inode 写黑洞。新对话与未点开过的历史对话 **1~2 秒实时热出现、无需重启**；已缓存老对话安全暂存至 `pending/`，支持三种可配策略（`pending_strategy`）：
  - `"notify"` *（开源默认，适合双机并排桌面）*：发系统轻量提醒，绝不打断工作；需要时在聊天框直接点 **`/sync-apply`** 或运行 `--apply-pending` 一键平滑重载。
  - `"idle_auto_refresh"` *（适合家 + 工作室两地 24×7 常开）*：检测到键鼠空闲 ≥ `idle_refresh_sec`（默认 `300s`）且 0 任务运行时，后台静默“优雅退出 → 落盘 → 重新拉起”，人到即用、全程零手动重启。
  - `"manual"`：静默暂存，等手动重启或执行 `/sync-apply` 时落盘。
- **冲突自动留档防丢**：覆盖任何体量不同的本地 `.db` 前，自动将旧版备份至 `~/.gemini/agy-sync/conflict-backups/`（保留 7 天），杜绝双端分叉导致消息丢失。
- **内存与解析安全防线**：
  - 线性复杂度 $O(N)$ 的 `extract_pbtxt_title_span()` 解析器，彻底杜绝引号/反斜杠指数级膨胀及正则灾难性回溯（ReDoS）。
  - `safe_read_small_text()` 强制限制元数据读取上限为 `256 KB`。
  - 进程自检 RSS 内存熔断（默认 `200 MB` 上限自动重启保护，常态运行约 `~25 MB`）。
  - **死循环熔断器（Loop Guard）**：同一个 `(cid, steps, mtime)` 版本若在 10 分钟内被重复导入 ≥ 3 次，自动对该版本熔断冷却 1 小时并记录 `LOOP_GUARD_TRIPPED` 告警，从物理上杜绝未知边界导致的无限拉取。
  - 纯 Python 3.9+ 标准库实现，零第三方依赖。

---

## 快速开始

### 前置条件

- **Python 3.9+**（直接兼容 macOS 自带 `/usr/bin/python3`）
- **`rsync` 与 OpenSSH**：各设备之间已配置 SSH 公钥免密登录（建议搭配 Tailscale 或局域网）
- 可选：一台 24 小时在线的 Linux SSH 主机作为中继 Hub

### 1. 克隆并安装

```bash
git clone https://github.com/Fywzero/agy-sync.git
cd agy-sync

# 安装后台守护进程 + Antigravity 原生插件（~/.gemini/config/plugins/agy-sync）
./install.sh --with-plugin
```

`install.sh` 会自动完成以下操作：
- 安装主程序到 `~/.gemini/agy-sync/agy_sync.py`
- 若 `~/.gemini/agy-sync/config.json` 不存在，从模板生成初始配置
- 在 macOS 上注册并启动 `LaunchAgent`（`~/Library/LaunchAgents/com.agy-sync.daemon.plist`），或在 Linux 上注册 `systemd --user` 服务（`agy-sync.service`）

### 2. 初始化本机配置

运行交互式配置向导：

```bash
python3 ~/.gemini/agy-sync/agy_sync.py --init
```

或使用命令行参数非交互生成：

```bash
python3 ~/.gemini/agy-sync/agy_sync.py --init \
  --machine Workstation \
  --peer-name Laptop \
  --peer-ssh alice@100.64.0.2 \
  --hub-ssh hubuser@192.168.1.50 \
  --hub-ssh hubuser@100.64.0.10 \
  --yes
```

重启后台服务并查看拓扑状态：

```bash
# macOS
launchctl kickstart -k "gui/$(id -u)/com.agy-sync.daemon"
python3 ~/.gemini/agy-sync/agy_sync.py --status

# Linux
systemctl --user restart agy-sync.service
python3 ~/.gemini/agy-sync/agy_sync.py --status
```

---

## 配置文件说明（`~/.gemini/agy-sync/config.json`）

完整示例见 [`config.example.json`](config.example.json)。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `machine_name` | `string` | 当前机器短名称（例如 `"Workstation"`、`"Laptop"`）。 |
| `known_machines` | `string[]` | 所有参与同步的机器名列表，用于识别并规范 `[来源]` 标题前缀（不会误伤 `[BUG]` 等业务标签）。 |
| `title_prefix_enabled` | `bool` | 是否为来自其他机器的对话自动加上 `[来源] ` 前缀，默认 `true`。 |
| `peers` | `object[]` | 对端列表：`[{"name": "...", "ssh_targets": ["user@lan", "user@tailscale"]}]`，支持 0、1 或多个对端。 |
| `hub` | `object \| null` | 可选 24×7 中继：`{"ssh_targets": [...], "remote_dir": "~/.gemini/agy-hub"}`；设为 `null` 即纯 P2P 模式。 |
| `sync` | `object` | 同步参数（`debounce_sec`、`hub_poll_interval_sec`、`max_self_rss_mb`、`sync_gemini_md`、`sync_config_projects`、`remote_python`、`use_local_rpc`）。 |
| `cold_backup` | `object` | 每日冷备份规则：`enabled`、`interval_sec`、固定路径 `target_dir`、本地磁盘匹配规则 `local_mount_rules` 与 NAS 挂载规则 `network_mount_rules`。 |
| `seed_origins` | `object` | 可选历史对话归属映射 `{conversation_id: machine_name}`。 |

---

## 常用 CLI 命令

```text
python3 ~/.gemini/agy-sync/agy_sync.py [OPTIONS]

  --config PATH       指定自定义 config.json 路径（默认 ~/.gemini/agy-sync/config.json）
  --init              生成 config.json（支持 --yes / --machine / --peer-name / --peer-ssh / --hub-ssh / --backup-dir）
  --daemon            启动常驻事件驱动后台进程（macOS kqueue / Linux 轻量轮询）
  --once              立即执行一次完整双向增量同步
  --import-inbox      仅消费本地 inbox/ 与 pending/ 队列
  --force             强制向 Hub 与在线对端全量校准推送
  --include-running   包含当前正处于 RUNNING 状态的对话
  --backup-now        忽略 24 小时冷却，立即向已挂载的目标执行一次冷备份
  --status            查看本机、Language Server、对端连通性、Hub 与队列状态
  --doctor            一键健康体检（检查守护进程 RSS、三端收敛、熔断器与近 10 分钟日志异常）
  --apply-pending     平滑重载 Antigravity 以应用 pending/ 中暂存的已缓存老对话更新
  --verbose           打印详细调试日志
  --version           输出版本号
```

### 卸载后台服务

```bash
./install.sh --uninstall
```

*(仅卸载后台守护服务，完整保留 `~/.gemini/antigravity/` 对话数据与 `config.json`。)*

---

## Antigravity 原生插件、斜杠指令与防分叉 Hook

安装时附加 `--with-plugin`（或将插件文件放入 `~/.gemini/config/plugins/agy-sync/`），Antigravity 会加载 `AGY Sync` 插件（`plugin.json`、`hooks.json` 与 3 个斜杠技能）：

- **`/sync`** — 聊天框输入 `/` 点选，一键触发双向增量同步并展示实时 `--doctor` 收敛体检报告。
- **`/sync-apply`** — 一键平滑重载 Antigravity 并应用 `pending/` 队列中的已缓存对话更新，全程无需打开终端。
- **`/agy-sync`** — 完整运维技能（向导配置、状态诊断、立即冷备份等）。
- **`PreInvocation` 防分叉 Hook（`hooks.json`）**：在你发消息、模型启动前自动检测 `pending/`（零 Token 消耗）：
  - 若**其他对话**有待刷新更新：不打断聊天，在界面内联显示一行轻提示条；
  - 若**当前对话本身**有对端新记录待刷新：在模型运行前直接拦停防止分叉，并按 `sync.on_pending_send` 偏好处理（首次 `"ask"` 询问一次，可记住 `"auto"` 以后自动刷新或 `"manual"` 每次手动确认）。

---

## 安全与 Antigravity 使用合规说明

`agy-sync` 严格定位于个人本地历史归档与私有设备间同步工具，不触碰任何官方使用红线：

1. **严禁同步身份凭证**：绝不读取、拷贝或传输 `~/.gemini/oauth_creds.json`、Google 登录 Cookie、OAuth Token、`installation_id` 或任何 API Key；每台设备各自通过官方 Google OAuth 流程独立登录。
2. **仅使用官方本地接口（支持纯文件系统模式）**：仅调用官方公开文档化的本地 `product.v1.ConversationService` 接口（`ListConversations`、`UpdateConversation`）；也可在 `config.json` 中设置 `"use_local_rpc": false` 切换为 100% 纯文件系统模式。
3. **不干涉云端、配额与二进制文件**：零请求 Google 云端接口，绝不绕过或干预速率限制、配额策略，也不修改或逆向篡改 Antigravity 客户端二进制。
4. **仅限单用户个人备份与私有同步**：仅用于单一用户通过自有 SSH / Tailscale 私有网络同步本人的本地对话记录与冷备份，绝不用于账号共享或凭证聚合。
5. **零外部依赖与严格 Git 隔离**：纯 Python 标准库无遥测，`.gitignore` 默认忽略 `config.json`、`local_state.json`、`origins.json`、日志与临时队列。

---

## 已知工程边界

1. 接收端当前在 `language_server` 中打开的对话会被自动暂存到 `pending/` 队列，待该标签页空闲或关闭 Antigravity 后自动应用，避免覆写内存中未刷盘的内容。
2. 不反向传播删除操作：在某台设备删除单条历史记录不会触发其他设备或冷备份的级联删除。
3. 通过 `BRAIN_EXCLUDES` 自动跳过临时产物目录（`scratch/`、`transcript_full.jsonl`、`.system_generated/steps/` 等），以保持同步轻量高效。

---

## 开源协议

[MIT License](LICENSE)
