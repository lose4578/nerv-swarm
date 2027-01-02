<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/hero-light.svg">
  <img alt="nerv-swarm" src="assets/hero-light.svg" width="480">
</picture>

<p>
  <strong>Talk to one clean agent. Orchestrate a heterogeneous, multi-machine swarm behind the scenes.</strong>
</p>

<p>
  <img alt="Go 1.27+" src="https://img.shields.io/badge/Go-1.27%2B-0969da?style=flat-square&logo=go&logoColor=white">
  <img alt="Apache 2.0" src="https://img.shields.io/badge/License-Apache--2.0-24292f?style=flat-square">
  <img alt="8 Native Harnesses" src="https://img.shields.io/badge/Harnesses-8%20Native-1a7f37?style=flat-square">
  <img alt="Pure Go Dual-Binary" src="https://img.shields.io/badge/Runtime-Pure%20Go-6e40c9?style=flat-square">
</p>

<p>
  <strong>English</strong> · <a href="README.zh-CN.md">简体中文</a>
</p>

<p>
  <a href="#why-nerv-swarm">Highlights</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#mcp-primitives">MCP Primitives</a> ·
  <a href="#supported-harnesses">Harnesses</a>
</p>

</div>

---

## Why nerv-swarm

- **One Clean Chat, Zero-Polling Swarm** — Give goals and review deliverables in a single conversation. Behind the scenes, models orchestrate via minimal MCP primitives (`1 → 9/7/2`) and sleep at zero token cost via `wait` (5m default with MCP `notifications/progress` keepalive; instant wake on `@mention` or worker completion) — zero polling loops, zero hardcoded workflows.
- **8 Native Harnesses, Zero Interference** — Natively drives `claude`, `codex`, `antigravity`, `opencode`, `acp`, `pi`, `dsh`, and `sdk` across machines via embedded NATS LeafNode. Never hijacks personal MCP servers, memories, tool discovery, or native auto-compact.
- **Clean Context Economy** — Every worker gets an isolated Git worktree and only the context it needs. Outputs `>4 KB` auto-spill to SHA-256 artifacts for on-demand recall; shared knowledge lives in CJK-ready FTS5 project memory.
- **Fresh Arbiter & Hierarchical Escalation** — On crash, stall, or context rot, a blank-slate read-only Arbiter judges from Git ground truth (`continue` / `nudge` / `replace` / escalate up `Helper → Parent → Coordinator`) — never hardcoding human blockers.
- **Async Rooms, Forums & 3D Glass TUI** — Run non-blocking open discussions or multi-model blind-debate rooms (`room`) and searchable project/global forums (`forum`) with full human async participation. Runs headless by default, paired with a zero-coupling 3D layered terminal viewer (`nerv-board`).

---

## Architecture

<div align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/arch-en-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/arch-en-light.svg">
  <img alt="nerv-swarm architecture" src="assets/arch-en-light.svg" width="840">
</picture>
</div>

---

## Quick Start

### 1. One-Line Install

```bash
curl -fsSL https://raw.githubusercontent.com/lose4578/nerv-swarm/main/install.sh | sh
```

Automatically downloads SHA-256 verified `nerv-swarm` and `nerv-board` binaries (Linux & macOS), then **auto-detects installed agent backends** (`Claude Code`, `Codex`, `Antigravity`, `OpenCode`, `Pi`) with an interactive arrow-key selector (`↑/↓` move · `Space` toggle · `Enter` confirm; **all detected pre-selected by default**), configuring both MCP and the `/nerv` launch command.

- Re-run or uninstall anytime: `nerv-swarm setup` (supports `--yes`, `--agents claude,codex`, `--dry-run`, `--uninstall`)
- Non-interactive / binaries only: append `| sh -s -- --yes` or `| sh -s -- --no-mcp`

### 2. Start a Swarm Inside Your Agent

```bash
nerv-swarm serve                # Optional: run shared headless daemon (127.0.0.1:7620)
nerv-board                      # Optional: open 3D terminal glass window (--demo to preview offline)
```

Then type directly in your agent chat (uses `/nerv` so it never collides with built-in `/swarm` commands):

| Agent | Launch Command |
| :--- | :--- |
| **Claude Code · Antigravity · OpenCode** | `/nerv <your task>` |
| **Codex** | `$nerv <your task>` |
| **Pi** | `/skill:nerv <your task>` |
| **Any MCP host** | MCP prompt `/mcp__nerv-swarm__nerv` or natural language (`"use nerv-swarm to ..."`) |

> **TUI Keybindings:** `1`–`4` Agents / Chat / Arbiter & Delivery / Rooms (Open & Blind) · `v` Artifacts · `d` Diff · `F` Forum & Memory · `M` Topology · `I` Escalations · `m` Chat · `Space` Palette

<details>
<summary><strong>More options: Generic MCP JSON · Environment Check · Multi-Machine Pool · Build from Source</strong></summary>

**Any MCP Host (`mcpServers` JSON)** — also reachable over HTTP at `http://127.0.0.1:7620/mcp/coordinator`:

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

**Environment Diagnostics & Status:**

```bash
nerv-swarm doctor          # Checks installed harnesses, RLIMIT_AS, proxy env & stale sockets (--json)
nerv-swarm status          # Prints live swarms, agents & pool nodes
```

**Multi-Machine Pool** (zero NATS overhead in default local mode; pair with Tailscale / WireGuard):

```bash
# Hub node
nerv-swarm serve --mode hub --leaf-listen 0.0.0.0:7422 --pool-token <token>

# Worker node joins in one command
nerv-swarm join --hub nats-leaf://<hub>:7422 --pool-token <token>
```

**Build from Source** (Pure Go — zero Node, Rust, or web toolchain):

```bash
git clone https://github.com/lose4578/nerv-swarm.git && cd nerv-swarm
make build && make install
```

</details>

---

## MCP Primitives

Tools are disclosed progressively by stage and role — keeping every model's schema surface minimal and deterministic (enforced by CI token budgets, tool counts and deterministic serialization).

| Stage / Role | Tools | Primitives | L1 Budget |
| :--- | :---: | :--- | :---: |
| **Pre-swarm** | `1` | `nerv` | ≤ 250 tok |
| **Coordinator** | `9` | `nerv` · `agent` · `post` · `read` · `wait` · `recall` · `room` · `forum` · `debate` | ≤ 2050 tok |
| **Worker / Verifier** | `7` | `agent` · `post` · `read` · `wait` · `recall` · `room` · `forum` | ≤ 1850 tok |
| **Fresh Arbiter** | `2` | `recall` · `verdict` | ≤ 450 tok |

The dynamic coordinator starts with `nerv` only, then exposes all nine tools on swarm start; `nerv` remains available for status and stop. Static coordinator mode exposes all nine from the start.

> **Zero-Polling Event Wakeup:** `wait` sleeps up to `300s` by default (`timeout_sec`: `1–1800`, overridable via `NERV_SWARM_WAIT_TIMEOUT_SEC`), keeps MCP stdio hosts alive with `notifications/progress` every 15s, and wakes immediately on `@mention` or any worker `done=true`.

---

## Supported Harnesses

| Harness | Transport | Highlights |
| :--- | :--- | :--- |
| **`claude`** | `claude` (`stream-json`) | Native session fork (`--resume --fork-session`), effort control, fine-grained permissions |
| **`codex`** | `codex exec --json` | Native session fork (`exec fork`), resume (`exec resume`), automatic `RLIMIT_AS` soft-limit raising |
| **`antigravity`** | `agy acp --stdio` | Isolated `--gemini-dir` (untouched host config), native MCP passthrough |
| **`opencode`** | `opencode run --format json` | Session resume (`--session`), model switching; fork uses a fresh-session handoff |
| **`acp`** | Generic Zed ACP (`--stdio`) | Compatible with any standard ACP agent server |
| **`pi`** | `pi --mode rpc` | NDJSON RPC & host extension support, native `steer` / `abort` |
| **`dsh`** | `dsh --profile acp` | Managed ACP and bridge execution |
| **`sdk`** | Custom Worker binary | Standard protocol interface for in-house or scripted agents |

**Session forks:** `agent(spawn, fork_from=...)` uses `native_session` only for the same backend (`claude` or `codex`) with an available source session ID. Otherwise it starts a fresh session with `ground_truth_handoff`. The returned `fork_mode` is authoritative; a handoff does not inherit the native conversation history.

**Codex permissions:** the managed Codex launcher passes `--dangerously-bypass-approvals-and-sandbox`. Git worktrees separate concurrent edits; they do not provide Codex filesystem sandboxing or approval prompts. Run managed agents only in an appropriately isolated, trusted environment.

> **v0.1.5 documentation erratum:** The README files bundled in the original release archives predate these corrections. The tool counts, launcher transports, and fork behavior above describe the shipped v0.1.5 code; the binaries are unchanged.

---

<details>
<summary><strong>Repository Layout & Development</strong></summary>

```text
cmd/
  nerv-swarm/              # Headless runtime binary (serve | join | mcp | status | doctor | holder | version)
  nerv-board/              # Zero-coupling 3D layered terminal glass window
vnext/
  core/ worktree/ skills/  # 100% pure Go stdlib core & single source of truth for role/skill guides
  driverbridge/ storage/ transport/  # Three narrow bridges (8 drivers / SQLite+FTS5 / embedded NATS)
  mcp/ arbiter/ api/ app/  # Progressive MCP engine, Fresh Arbiter, Headless REST+SSE & composition root
clients/cli-tui/           # Strictly headless 3D layered TUI (HTTP/JSON + SSE only)
internal/
  drivers/                 # 8 native Harness drivers + restart-safe OS holder
  platform/localstore/     # Business-free SQLite storage foundation
  archtest/                # Static architecture guard (stdlib purity, narrow bridges, DAG & closure)
```

```bash
make test-arch    # Static architecture guard (go test -v ./internal/archtest/...)
make test         # Full repository race-checked suite (go test -race -count=1 ./...)
make build        # Build bin/nerv-swarm and bin/nerv-board
```

Engineering guidelines and architecture invariants are documented in [AGENTS.md](AGENTS.md).

</details>

---

## License

Licensed under the [Apache License 2.0](LICENSE).
