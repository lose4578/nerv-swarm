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

- **One Clean Chat, Autonomous Swarm** — Give goals and review deliverables in a single conversation. Behind the scenes, models dynamically spawn workers, parallelize, debate, and finish via minimal MCP primitives (`1 → 6/5/2`) — zero hardcoded workflows.
- **8 Native Harnesses, Zero Interference** — Natively drives `claude`, `codex`, `antigravity`, `opencode`, `acp`, `pi`, `dsh`, and `sdk` across machines via embedded NATS LeafNode. Never hijacks personal MCP servers, memories, tool discovery, or native auto-compact.
- **Clean Context Economy** — Every worker gets an isolated Git worktree and only the context it needs. Outputs `>4 KB` auto-spill to SHA-256 artifacts for on-demand recall; shared knowledge lives in CJK-ready FTS5 project memory.
- **Fresh Arbiter & Hierarchical Escalation** — On crash, stall, or context rot, a blank-slate read-only Arbiter judges from Git ground truth (`continue` / `nudge` / `replace` / escalate up `Helper → Parent → Coordinator`) — never hardcoding human blockers.
- **Blind Debate & Optional 3D Glass TUI** — Break single-model blind spots with isolated multi-model blind debates. Runs headless by default (lightweight optional auth), paired with a zero-coupling 3D layered terminal viewer (`nerv-board`) whenever you want to look inside.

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

### 1. Build (Pure Go — zero Node, Rust, or web toolchain)

```bash
make build          # Builds bin/nerv-swarm (kernel) and bin/nerv-board (optional 3D TUI)
make install        # Optional: installs to ~/.local/bin (override with PREFIX=...)
```

### 2. Inspect Environment & Start Headless Kernel

```bash
./bin/nerv-swarm doctor    # Checks installed harnesses, RLIMIT_AS, proxy env & stale sockets (--json)
./bin/nerv-swarm serve     # Listens on 127.0.0.1:7620, writes ~/.nerv-swarm/serve.addr (optional --auth-token)
./bin/nerv-swarm status    # Prints live swarms, agents & pool nodes
```

### 3. Connect Your Primary Agent (MCP)

Point any MCP-capable host to `nerv-swarm mcp`. It auto-discovers `~/.nerv-swarm/serve.addr` to share the running daemon (or falls back to an in-process runtime when `serve` is not running). Direct HTTP is also available at `http://127.0.0.1:7620/mcp/coordinator`.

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

### 4. Observe with the Optional 3D Terminal Glass Window

```bash
./bin/nerv-board                # Auto-discovers ~/.nerv-swarm/serve.addr and streams dual SSE
./bin/nerv-board --demo         # Instant zero-backend interactive preview of the 3D layered TUI
./bin/nerv-board --json --watch # Scriptable NDJSON stream for CI or piping
```

> **Keybindings:** `1`–`4` Agents / Chat / Arbiter & Delivery / Blind Debates · `v` Artifacts & Spills · `d` Unified Diff · `F` Project Memory · `M` Node Topology · `I` Escalations · `m` Chat `@coordinator` · `Space` Palette

### 5. Multi-Machine Pool (Optional — zero NATS overhead in local mode)

```bash
# Hub node (pair with Tailscale / WireGuard for private mesh networking)
./bin/nerv-swarm serve --mode hub --leaf-listen 0.0.0.0:7422 --pool-token <token>

# Worker node joins the heterogeneous compute pool in one command
./bin/nerv-swarm join --hub nats-leaf://<hub>:7422 --pool-token <token>
```

---

## MCP Primitives

Tools are disclosed progressively by stage and role — keeping every model's schema surface minimal and deterministic (enforced by CI token budgets and Golden SHA-256).

| Stage / Role | Tools | Primitives | L1 Budget |
| :--- | :---: | :--- | :---: |
| **Pre-swarm** | `1` | `nerv` | ≤ 250 tok |
| **Coordinator** | `6` | `agent` · `post` · `read` · `wait` · `recall` · `debate` | ≤ 1200 tok |
| **Worker / Verifier** | `5` | `agent` · `post` · `read` · `wait` · `recall` | ≤ 900 tok |
| **Fresh Arbiter** | `2` | `recall` · `verdict` | ≤ 350 tok |

---

## Supported Harnesses

| Harness | Transport | Highlights |
| :--- | :--- | :--- |
| **`claude`** | `claude` (`stream-json`) | Native session fork (`--resume --fork-session`), effort control, fine-grained permissions |
| **`codex`** | `codex` (`app-server`) | Linked worktree sandbox roots, automatic `RLIMIT_AS` soft-limit raising |
| **`antigravity`** | `agy acp --stdio` | Isolated `--gemini-dir` (untouched host config), native MCP passthrough |
| **`opencode`** | `opencode` (HTTP + SSE) | Native session fork (`POST /session/{id}/fork`), multi-model switching |
| **`acp`** | Generic Zed ACP (`--stdio`) | Compatible with any standard ACP agent server |
| **`pi`** | `pi --mode rpc` | NDJSON RPC & host extension support, native `steer` / `abort` |
| **`dsh`** | `dsh --profile acp` | Managed ACP and bridge execution |
| **`sdk`** | Custom Worker binary | Standard protocol interface for in-house or scripted agents |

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
