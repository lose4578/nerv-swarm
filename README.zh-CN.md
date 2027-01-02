<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/hero-light.svg">
  <img alt="nerv-swarm" src="assets/hero-light.svg" width="480">
</picture>

<p>
  <strong>只与一个干净的主 Agent 对话，后台自动调度异构多机蜂群并行交付。</strong>
</p>

<p>
  <img alt="Go 1.27+" src="https://img.shields.io/badge/Go-1.27%2B-0969da?style=flat-square&logo=go&logoColor=white">
  <img alt="Apache 2.0" src="https://img.shields.io/badge/License-Apache--2.0-24292f?style=flat-square">
  <img alt="8 套原生驱动" src="https://img.shields.io/badge/Harnesses-8%20Native-1a7f37?style=flat-square">
  <img alt="纯 Go 双二进制" src="https://img.shields.io/badge/Runtime-Pure%20Go-6e40c9?style=flat-square">
</p>

<p>
  <a href="README.md">English</a> · <strong>简体中文</strong>
</p>

<p>
  <a href="#为什么是-nerv-swarm">核心特性</a> ·
  <a href="#架构概览">架构概览</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#渐进式-mcp-原语">MCP 原语</a> ·
  <a href="#支持的-harness-后端">Harness 后端</a>
</p>

</div>

---

## 为什么是 nerv-swarm

- **单窗口干净对话，零轮询事件唤醒蜂群** — 人类只需在一个窗口下达目标与验收结果；后台由模型通过极简 MCP 原语（`1 → 9/7/2`）动态派活与合议，发完活直接 `wait` 零消耗休眠（默认 5m + MCP `notifications/progress` 协议保活，遇 `@` 或任意成员结单秒级唤醒），彻底杜绝轮询烧 Token。
- **8 套原生 Harness × 跨机协作，零行为干预** — 原生驱动 `claude`、`codex`、`antigravity`、`opencode`、`acp`、`pi`、`dsh` 与 `sdk`，多机靠嵌入式 NATS LeafNode 一行入网。**绝不劫持个人 MCP、记忆、工具发现与原生 Auto-Compact**。
- **Clean Context Economy（干净上下文经济）** — 每位 Worker 拥有隔离 Git Worktree 与仅其所需的干净上下文；超 `4 KB` 产物自动溢出为 SHA-256 归档按需召回，跨会话经验沉淀在 CJK FTS5 项目活记忆中。
- **Fresh Arbiter 自监督 + 逐级管理升格** — 遇到异常退出、空转或上下文腐化时，按需拉起空白上下文的独立只读裁判，基于 Git 客观真相裁决（继续 / 纠偏 / 带快照换人 / 按 `Helper → Parent → Coordinator` 逐级向上升格，不写死人工阻塞卡点）。
- **异步会议室、论坛与 3D 终端玻璃窗** — 内置零阻塞开放讨论/盲评对抗会议室（`room`）与支持 CJK FTS5 检索的项目/全局论坛（`forum`），人类可在 TUI 中随时异步发帖、回帖与关房；默认无头运行，附零内核耦合 `nerv-board` 观察窗实时透视全局。

---

## 架构概览

<div align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/arch-zh-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/arch-zh-light.svg">
  <img alt="nerv-swarm 架构图" src="assets/arch-zh-light.svg" width="840">
</picture>
</div>

---

## 快速开始

### 1. 一键安装（含 MCP 与 `/nerv` 快捷命令自动配置）

```bash
curl -fsSL https://raw.githubusercontent.com/lose4578/nerv-swarm/main/install.sh | sh
```

自动下载并校验 Linux / macOS 预编译的 `nerv-swarm` 与 `nerv-board`，安装完成后**自动检测本机已安装的 Agent 后端**（`Claude Code`、`Codex`、`Antigravity`、`OpenCode`、`Pi`），弹出原生方向键多选界面（`↑/↓` 移动 · `Space` 勾选/取消 · `Enter` 确认，**默认全选已检测项**），同时无损写入 MCP 与 `/nerv` 快捷启动指令、绝不破坏原有个人配置。

- 随时重新配置或卸载：`nerv-swarm setup`（支持 `--yes`、`--agents claude,codex`、`--dry-run`、`--uninstall`）
- 无交互全自动 / 仅装基础组件：追加 `| sh -s -- --yes` 或 `| sh -s -- --no-mcp`

### 2. 在各 Agent 中一键启动蜂群

```bash
nerv-swarm serve                # 可选：常驻共享无头内核（127.0.0.1:7620）
nerv-board                      # 可选：打开 3D 分层终端观察窗（--demo 可离线预览）
```

随后直接在你的 Agent 对话框中输入（统一命名 `/nerv`，避免与 Antigravity 内置 `/swarm` 冲突）：

| Agent | 启动命令 |
| :--- | :--- |
| **Claude Code · Antigravity · OpenCode** | `/nerv <你的任务>` |
| **Codex** | `$nerv <你的任务>` |
| **Pi** | `/skill:nerv <你的任务>` |
| **任意 MCP 宿主** | MCP Prompt `/mcp__nerv-swarm__nerv` 或直接自然语言（"用 nerv-swarm ..."） |

> **常用键位：** `1`~`4` 成员 / 聊天 / 裁决与交付 / 会议室（自由讨论与盲评） · `v` 归档原文 · `d` Diff · `F` 论坛与记忆 · `M` 全局拓扑 · `I` 升级队列 · `m` 主对话 · `Space` 菜单

<details>
<summary><strong>更多用法：通用 MCP JSON · 环境体检 · 多机一键入网 · 源码构建</strong></summary>

**任意 MCP 宿主配置（`mcpServers` JSON）** — 亦可直连 HTTP `http://127.0.0.1:7620/mcp/coordinator`：

```json
{
  "mcpServers": {
    "nerv-swarm": {
      "command": "nerv-swarm",
      "args": ["mcp"]
    }
  }
}
```

**环境体检与状态查询：**

```bash
nerv-swarm doctor          # 探测本机 Harness、RLIMIT_AS、代理冲突与陈旧套接字（支持 --json）
nerv-swarm status          # 查看运行中的蜂群、成员与算力节点
```

**多机算力池**（单机默认零 NATS 开销；推荐外层配合 Tailscale / WireGuard）：

```bash
# Hub 节点
nerv-swarm serve --mode hub --leaf-listen 0.0.0.0:7422 --pool-token <token>

# Worker 节点一行接入
nerv-swarm join --hub nats-leaf://<hub>:7422 --pool-token <token>
```

**源码构建**（纯 Go，零前端 / Node / Rust 依赖）：

```bash
git clone https://github.com/lose4578/nerv-swarm.git && cd nerv-swarm
make build && make install
```

</details>

---

## 渐进式 MCP 原语

按阶段与角色暴露最小工具面，由 CI Token 硬预算、工具数与确定性序列化守卫。

| 阶段 / 角色 | 工具数 | 暴露原语 | L1 硬预算 |
| :--- | :---: | :--- | :---: |
| **未启群** (`pre_swarm`) | `1` | `nerv` | ≤ 250 tok |
| **Coordinator** | `9` | `nerv` · `agent` · `post` · `read` · `wait` · `recall` · `room` · `forum` · `debate` | ≤ 2050 tok |
| **Worker / Verifier** | `7` | `agent` · `post` · `read` · `wait` · `recall` · `room` · `forum` | ≤ 1850 tok |
| **Fresh Arbiter** | `2` | `recall` · `verdict` | ≤ 450 tok |

动态主控初始仅暴露 `nerv`，启群后解锁全部 9 个工具，保留 `nerv` 用于状态查询与停止蜂群；静态主控模式从一开始即暴露 9 个工具。

> **零轮询长休眠唤醒：** `wait` 默认 5 分钟零消耗休眠（支持 `timeout_sec` 1–1800 与环境变量 `NERV_SWARM_WAIT_TIMEOUT_SEC`），阻塞期间每 15 秒推送标准 MCP `notifications/progress` 协议保活，遇 `@name` 或任意 Worker 结单（`done=true`）即刻唤醒。

---

## 支持的 Harness 后端

| Harness | 协议 / 形态 | 关键能力 |
| :--- | :--- | :--- |
| **`claude`** | `claude` (`stream-json`) | 原生会话分叉（`--resume --fork-session`）、推理强度与细粒度权限 |
| **`codex`** | `codex exec --json` | 原生会话分叉（`exec fork`）、恢复（`exec resume`），自动检测并按需抬升 `RLIMIT_AS` 软限 |
| **`antigravity`** | `agy acp --stdio` | 隔离 `--gemini-dir` 零改动宿主配置、`session/new` 原生透传 MCP |
| **`opencode`** | `opencode run --format json` | 会话恢复（`--session`）与多模型切换；分叉使用新会话上下文交接 |
| **`acp`** | 通用 Zed ACP (`--stdio`) | 适配任意标准 ACP 服务端 |
| **`pi`** | `pi --mode rpc` | NDJSON RPC 与宿主扩展双形态，支持原生 `steer` / `abort` |
| **`dsh`** | `dsh --profile acp` | ACP 托管与插件桥接双形态 |
| **`sdk`** | 自定义 Worker 二进制 | 标准协议接口，便于接入自研或脚本化 Agent |

**会话分叉：** `agent(spawn, fork_from=...)` 仅在同后端（`claude` 或 `codex`）且源 Session ID 可用时使用 `native_session`，否则新建会话并注入 `ground_truth_handoff`。以回包 `fork_mode` 为准；上下文交接不会继承原生会话历史。

**Codex 权限：** 托管的 Codex 启动器使用 `--dangerously-bypass-approvals-and-sandbox`。Git Worktree 用于隔离并发编辑，并非 Codex 文件系统沙箱，也不会提供 Codex 审批提示；请在受信任且适当隔离的环境中运行托管 Agent。

> **v0.1.5 文档勘误：** 原始发布包附带的 README 尚未包含这些更正。以上工具数、启动协议与分叉行为均对应已发布的 v0.1.5 代码，二进制文件未变更。

---

<details>
<summary><strong>仓库结构与开发验证</strong></summary>

```text
cmd/
  nerv-swarm/              # 无头协作内核入口（serve | join | mcp | status | doctor | holder | version）
  nerv-board/              # 零内核耦合 3D 分层终端观察窗入口
vnext/
  core/ worktree/ skills/  # 100% 纯 Go 标准库核心与唯一 Skill/角色卡真源
  driverbridge/ storage/ transport/  # 严格三窄桥（8 驱动 / SQLite+FTS5 / 嵌入式 NATS）
  mcp/ arbiter/ api/ app/  # 渐进式 MCP 内核、Fresh Arbiter、Headless REST+SSE 与组合根
clients/cli-tui/           # 严格无头隔离的 3D 分层玻璃 TUI 实现（仅依赖 HTTP/JSON + SSE）
internal/
  drivers/                 # 8 套原生 Harness 驱动与跨重启保活 OS holder
  platform/localstore/     # 零业务双 SQLite 底座
  archtest/                # 静态架构守卫（纯标准库、三窄桥、无环 DAG、依赖闭包与反僵尸）
```

```bash
make test-arch    # 静态架构守卫（go test -v ./internal/archtest/...）
make test         # 全仓竞态测试（go test -race -count=1 ./...）
make build        # 构建 bin/nerv-swarm 与 bin/nerv-board
```

仓库分层规范与设计铁尺见 [AGENTS.md](AGENTS.md)。

</details>

---

## 开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源。
