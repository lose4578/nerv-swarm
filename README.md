# nerv-swarm

> **纯 Go 双二进制** ｜ **Apache 2.0** ｜ **Go 1.27+**

**面向异构编码 Agent 的轻量级多机蜂群协作内核**——你只需与一个干净的主 Agent 对话，后台自动按需编排异构模型与多台机器并行拆解、盲评辩论、自监督交付。

---

## 核心特性

- **单窗口干净对话，后台自主蜂群**：不靠写死状态机，模型通过极简渐进式 MCP 原语（`1 → 6/5/2`）动态拉人、分工、并行与收口，主对话窗口始终清爽聚焦。
- **异构多 Harness × 跨机协作，零行为干预**：原生驱动 8 套编码 Agent（`claude`、`codex`、`antigravity`、`opencode`、`acp`、`pi`、`dsh`、`sdk`），**尊重原生行为（绝不劫持个人 MCP、记忆、工具发现与原生 Auto-Compact）**；单机零额外开销，多机靠嵌入式 NATS LeafNode 一行 `join` 透明池化调度。
- **Clean Context Economy（干净上下文经济）**：隔离 Git Worktree、超 4KB 自动 Spill-to-Artifact CAS 按需读取、项目级 CJK FTS5 活记忆与客观 `ContextFootprint` 画像，从源头保持每个 Agent 上下文干净低噪。
- **Fresh Arbiter 自监督 + 逐级管理升格**：检测到异常退出、空转或上下文腐化时，按需拉起空白上下文的独立只读 `Fresh Arbiter`，基于 Git 客观快照裁决（继续 / 纠偏 / 带快照换人 / 按 `Helper → Parent → Coordinator` 逐级向上升格，不写死人工阻塞卡点）。
- **异构盲评辩论（Blind Debate）+ 可选 3D 终端观察窗**：一键发起多模型/多 Harness 隔离上下文独立盲评对抗，打破单模型盲区；默认无头运行（可选轻鉴权，外层可配 Tailscale / WireGuard），附零内核耦合的 3D 分层终端玻璃窗 `nerv-board` 随时透视全局。

---

## 架构概览

```text
你 (单窗口主对话) ──▶ 主 Agent
                         │ MCP (stdio: nerv-swarm mcp / HTTP: /mcp/coordinator)
                         ▼
             ┌───────────────────────────────────────────────┐
             │            nerv-swarm 无头协作内核            │
             │  Board · Spill CAS (>4KB) · CJK FTS5 活记忆   │
             │  Git Worktree · Blind Debate · Fresh Arbiter  │
             └────────┬─────────────────────────────┬────────┘
       HTTP + SSE     │                             │ 驱动桥 / NATS LeafNode
       (/v1/*)        ▼                             ▼
          ┌──────────────────────┐     ┌────────────────────────────────┐
          │  nerv-board (可选)   │     │   本地 & 跨机 8 套 Harness 池  │
          │ 零耦合 3D 终端观察窗 │     │ claude · codex · antigravity   │
          └──────────────────────┘     │ opencode · acp · pi · dsh · sdk│
                                       └────────────────────────────────┘
```

---

## 3 分钟快速开始

### 1. 构建二进制（纯 Go，零前端 / Node / Rust 依赖）

```bash
make build        # 编译 bin/nerv-swarm 与 bin/nerv-board
make install      # 可选：安装到 ~/.local/bin（可通过 PREFIX 覆写）
```

### 2. 环境体检与启动无头内核

```bash
./bin/nerv-swarm doctor    # 探测本机 Harness、RLIMIT_AS、代理与 holder 套接字（支持 --json）
./bin/nerv-swarm serve     # 默认监听 127.0.0.1:7620，并写入 ~/.nerv-swarm/serve.addr（可选 --auth-token）
./bin/nerv-swarm status    # 查看当前运行中的蜂群、成员与节点状态快照
```

### 3. 接入你的主 Agent（标准 MCP）

在支持 MCP 的主 Agent 中配置 `nerv-swarm mcp`（自动探测 `~/.nerv-swarm/serve.addr` 共享运行中控制面；未启动 `serve` 时自动回退为进程内独立运行时；亦可直连 HTTP `http://127.0.0.1:7620/mcp/coordinator`）：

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

### 4. 多机一键入网（可选，单机默认零 NATS 开销）

```bash
# Hub 节点（开启嵌入式 NATS LeafNode，推荐配合 Tailscale / WireGuard 组网）
./bin/nerv-swarm serve --mode hub --leaf-listen 0.0.0.0:7422 --pool-token <token>

# Worker 节点一行接入异构算力池
./bin/nerv-swarm join --hub nats-leaf://<hub>:7422 --pool-token <token>
```

### 5. 可选 3D 终端观察窗 `nerv-board`

```bash
./bin/nerv-board                # 自动发现 ~/.nerv-swarm/serve.addr 并接入实时 SSE
./bin/nerv-board --demo         # 零服务离线一键预览 3D 分层玻璃观察窗
./bin/nerv-board --json --watch # 非交互管道模式：按周期输出 NDJSON 快照
```

常用键位：
- `1`~`4`：切换 成员画像 / 聊天 / 裁决与交付 / 盲评辩论
- `v` / `d`：展开 `artifact://` 归档原文 / 查看成员 Worktree Unified Diff
- `F` / `M` / `I`：项目 CJK FTS5 活记忆 / 全局拓扑与节点能力矩阵 / 待人工介入队列
- `m` / `Space`：主对话直达 `@coordinator` / 打开中文操作菜单

---

## 核心速查

### 渐进式 MCP 原语（`1 → 6 / 5 / 2`）

| 阶段 / 角色 | 工具数 | 暴露原语 | 职责与 L1 Schema 硬预算 |
| :--- | :---: | :--- | :--- |
| **未启群** (`pre_swarm`) | 1 | `nerv` | 启停/附着蜂群，`start`/`attach` 后动态解锁（≤ 250 tok） |
| **Coordinator** | 6 | `agent` · `post` · `read` · `wait` · `recall` · `debate` | 动态拉人、发帖唤醒、游标读板、静默阻塞、召回与盲评（≤ 1200 tok） |
| **Worker / Verifier** | 5 | `agent` · `post` · `read` · `wait` · `recall` | 专注交付，可拉 Helper（`depth < 2`），免疫编排重 Schema（≤ 900 tok） |
| **Fresh Arbiter** | 2 | `recall` · `verdict` | 空白上下文只读裁判，基于客观快照提交四选一裁决（≤ 350 tok） |

### 支持的 8 套原生 Harness 后端

| Harness | 默认二进制 / 协议 | 关键能力 |
| :--- | :--- | :--- |
| `claude` | `claude` (`stream-json`) | 支持原生会话分叉（`--resume --fork-session`）、推理强度与细粒度权限 |
| `codex` | `codex` (`app-server`) | Worktree 沙箱隔离、自动检测并按需提升 `RLIMIT_AS` |
| `antigravity` | `agy acp --stdio` | 隔离 `--gemini-dir` 零修改宿主配置、`session/new` 原生透传 MCP |
| `opencode` | `opencode` (HTTP + SSE) | 支持原生会话分叉（`POST /session/{id}/fork`）与多模型切换 |
| `acp` | 通用 Zed ACP (`--stdio`) | 适配任意标准 ACP 服务端 |
| `pi` | `pi --mode rpc` | NDJSON RPC 与宿主扩展双形态，支持原生 `steer` / `abort` |
| `dsh` | `dsh --profile acp` | ACP 托管与插件桥接双形态 |
| `sdk` | 自定义 Worker 二进制 | 标准协议接口，便于接入自研或脚本化 Agent |

---

## 仓库结构与开发测试

```text
cmd/
  nerv-swarm/              # Headless 协作内核入口（serve | join | mcp | status | doctor | holder | version）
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

常用验证命令（协作铁尺与架构分层细则见 [AGENTS.md](AGENTS.md)）：

```bash
make test-arch    # 静态架构守卫（go test -v ./internal/archtest/...）
make test         # 全仓竞态测试（go test -race -count=1 ./...）
make build        # 构建 bin/nerv-swarm 与 bin/nerv-board
```

---

## 开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源。
