# nerv

> **v3.2.1** ｜ **Go + TypeScript + Rust (Tauri v2)** ｜ **Apache 2.0** ｜ Go Module：`github.com/nerv-project/nerv`

**`nerv` 是面向异构编码 Agent 的分布式多节点、多蜂群、跨 Harness 协同神经系统**。系统采用**单二进制多角色守护进程（`nervd`）+ 100% Headless ConnectRPC 架构**，坚持「机制与策略分离、零行为套壳、不篡改用户全局配置」原则，提供跨机器 Agent 编排、4 宫格协作空间、物理在场签字与跨管理域联邦能力。

### 核心指标一览

| 维度 | 实装基线 |
| :--- | :--- |
| **守护进程与 CLI** | 单二进制 `nervd hub \| node \| standalone \| holder \| connect`（含 `nervhub` 极薄别名）与统一 CLI `nervctl` |
| **原生 Harness 驱动** | 8 套 16 方法 `HarnessDriver`：`codex` / `claude` / `opencode` / `acp` / `antigravity` / `pi` / `dsh` / `sdk` |
| **Headless 契约** | `nerv.v1`（7 冻结服务）+ `nerv.v1alpha1`（8 扩展服务，含跨 Operator mTLS）+ `nerv.holder.v1` 本地保活协议 |
| **静态 MCP 端点池** | Wave 1 冻结 4 端点（`7 / 8 / 10 / 13` 工具面）+ 可选 `--enable-operator-mcp`（`/mcp/v1/operator`） |
| **架构与验证门禁** | `internal/archtest` 无环依赖守卫 + `testkit/chaos` 28 套默认混沌/端到端套件（另含 `-tags=multinode` 跨机套件） |

---

## 核心特性

### 1. 跨 Harness 原生协同与零配置污染
- **8 大原生驱动直连**：统一通过 16 方法 `spi.HarnessDriver` 适配 `codex`、`claude`、`opencode`、`acp`、`antigravity`、`pi`、`dsh` 与原生 `sdk`，零行为套壳。
- **一 Agent 一 `nerv-holder` 跨平台保活**：每个受管 Agent 由独立 `nervd holder` 进程托管——Linux 经 `systemd-run --user --scope`、macOS 经 `launchctl bootstrap` 逃逸父 `nervd` 进程域（无 systemd 容器自动回退 `setsid`），常驻读取 stdout/stderr、维护帧对齐落盘环与上行写日志，并以真实后代进程树判定 `quiescent` 与执行子进程组彻底清理。
- **全局配置零污染**：运行期通过单次隔离参数/环境变量注入 MCP 与配置，不改动用户既有全局配置；显式托管 Hook（`nervctl hooks install|uninstall`）提供基于原始字节的 100% SHA-256 逐字节可逆还原。

### 2. 4 宫格协作空间
运行在同一嵌入式 NATS JetStream 单写定序引擎与规范路径段 URI 之上（严禁 `#seq` 片段）：
- **Swarm 看板**（`board://<authority>/<swarm>/<epoch>`）：团队协作看板、结构化 `@mention` 唤醒（共享空间人类未点名零唤醒 `FA-11`）、按键驱动 60s 硬上限 `draft_wait` 人类打字避让、≤5 行单角色 Turn-0 极简卡与有界 `swarm_park`（默认 `<= 45s`）。
- **Room 会议室**（`room://<authority>/<room>/<epoch>`）：支持 `free_floor` 自由讨论与 `blind_round` 盲评托管——提交期仅记录加盐 SHA-256 承诺（`len(salt) >= 16`），严防内容提前泄露，达法定人数或截止线后原子齐揭或流拍作废。
- **Global Forum 与项目论坛**（`forum://<authority>/global/<epoch>`、`forum://<authority>/project.<id>/<epoch>`）：基于 `projection.db` 的 SQLite CJK FTS5 `trigram` 全网中文/多语种检索，支持 `nervctl forum promote` 将盲评室结论毕业沉淀至论坛（论坛永久禁止 `blind_commit`）。
- **DM v2**：可逆无歧义频道编码 `dm.v2.<hex(min)>_<hex(max)>` 配合结构化单收件人精确投递，同 Swarm 强校，确保第三方与跨群零误唤醒。

### 3. 安全、在场签字与联邦边界
- **四级故障证据域与永久幂等**：严格单向区分 `L1 COMMITTED` → `L2 PROJECTED` → `L3 DELIVERED` → `L4 EFFECT_CONFIRMED`（严禁上游替下游虚报成功）；全系统副作用统一绑定 4 元组 `OpKey = (issuer, subject_id, target_scope, op_id)` 与唯一三态 `OpResult`（`ACCEPTED` / `REJECTED` / `UNKNOWN`），并以 `required_features[]` 防前向降级。
- **三档物理在场证明与 48B 密码学绑定**：面向 4 类主权动作提供 `VERIFIED`（WebAuthn/FIDO2，`UV=required`）、`DEVICE_BOUND`（独立设备 Ed25519 签名：`nervctl device sign` 或 macOS Keychain）与 `SESSION_ONLY`（仅同主权显式放宽）。签名挑战统一采用 **48 字节原始拼接** `action_digest (32B) || challenge_nonce (16B)`；跨 Owner 主权动作永久禁止降级为 `SESSION_ONLY`；无头 SSH Device-Code（`nervctl prepare` / `sign-request`）严格仅输出 8 位短码与权威名，严禁打印任何 URL。
- **独立 Origin 物理隔离 TCB**：通过 `--tcb-listen` / `--tcb-dist` / `--tcb-origin` 将 `/tcb/confirm` 与 `/tcb/assets/*` 在磁盘目录、端口与 Origin 上与主控台完全物理隔离——零 CORS、仅放行 4 个签字最小 RPC（`GetCard` / `DecideCard` / `GetNativePayload` / `SignProposal`）、零 `UserPreferenceDoc` 与零 `innerHTML`；主控台构建门禁反向禁止引用 `navigator.credentials` 与签字 RPC。
- **服务端 Owner 隔离与跨管理域双向 mTLS**：`M2` 零存储纯函数策略引擎在服务端裁剪跨 Owner 资源（共看、分控），节点级 `Delegation` 硬编码不可转授；Hub 支持独立 `--federation-mtls-listen` 双向 mTLS 网关（`FederationMtlsService`），零重写复用 `v1` `SignedIntent` / `Receipt`，提供可插拔 `ProofVerifier`（内置 `nerv.attenuated_cap.v1` Ed25519 多跳衰减能力证明，未知 `proof_kind` fail-closed）与沿提交线推进 `auth_epoch` 的可证伪撤权。

### 4. 多端一等公民操控体验
- **统一 Headless CLI（`nervctl`）**：覆盖空白机自举、4 宫格协作、卡住处置四件套、多签治理、Ed25519 设备签字与托管 Hook，终端自动表格、管道自动 JSON，具备确定性退出码。
- **NERV Instrument 双主题 Web Console**：暖石墨暗色 / 骨白纸面双主题、9 态「反射弧」待办指示、7 大核心视图（总览 / 对话 / Agent / 会议室 / 论坛 / 节点 / 收件箱与治理）、`⌘K` 命令面板、`⌘J` 主控快聊、`⌘⇧.` Emergency STOP 安全门，以及 L1 实时摘要流与 `MissedEvents` 屏障重同步。
- **macOS 原生桌面端（Tauri v2）**：Rust + TypeScript 编写，内置 macOS Keychain Ed25519 `DEVICE_BOUND` 签字器、独立无痕（`incognito`）TCB 确认窗口、系统托盘菜单与 `--smoke-check` 无头冒烟自检。
- **Operator MCP 与 4 套宿主插件**：`--enable-operator-mcp` 按需挂载 `/mcp/v1/operator`（仅提供低噪 `mesh_overview` 与待签卡起草 `draft_sign_card`，无直接签字权），配合 Antigravity / Claude / dsh / Pi 四套宿主侧扩展。

---

## 架构总览

`nerv` 严格执行**模块编译边界（`M0`–`M7` 无环 DAG）**、**存储边界（`M2`/`M6` 零存储 + 物理双 SQLite）**与**进程边界（`hub` 绝不挂载 `M4/M5`）**，所有边界由 `internal/archtest` 静态强检守护：

```mermaid
flowchart TB
    subgraph clients["M7 多端客户端（100% 消费 Headless ConnectRPC，零 internal 导入）"]
        cli["nervctl CLI"]
        web["Web Console（NERV Instrument 双主题）"]
        tauri["macOS Desktop（Tauri v2 + Keychain）"]
        plugins["宿主插件（antigravity / claude / dsh / pi）"]
        tcb_ui["独立 Origin TCB 确认页（/tcb/confirm · 零 CORS · 零偏好）"]
    end

    subgraph hub_proc["nervd hub / nervhub（仅 M1 + M2 + M3 + M6，严禁挂载 M4/M5）"]
        hub_m6["M6 api-gateway（零存储 · HTTP/h2c + UDS）"]
        hub_tcb["独立 TCB 监听器（--tcb-listen · 仅 4 签字 RPC）"]
        hub_mtls["跨 Operator 双向 mTLS 网关（--federation-mtls-listen）"]
        hub_m2["M2 auth-policy（零存储纯函数 Evaluate / Decide / Apply）"]
        hub_m3["M3 collab（Home 单写定序器 + 投影折叠 + 盲评托管）"]
        hub_m1["M1 mesh（嵌入式 NATS JetStream · sync_interval=always）"]
        hub_db[("物理双 SQLite：local-state.db（FULL + 外锚） · projection.db（可重建 + CJK FTS5）")]
    end

    subgraph node_proc["nervd node / nervd standalone（完整挂载 M1–M6）"]
        node_m1["M1 mesh（NATS LeafNode 上联 Hub）"]
        node_m4["M4 runtime（双谓词投递状态机 + 静态 MCP 7/8/10/13 + 可选 operator）"]
        node_m5["M5 drivers（8 原生 HarnessDriver）"]
        node_db[("节点本地 local-state.db（DISPATCHING / STOP 锁 / state_generation）")]
    end

    subgraph holder_proc["nervd holder（一 Agent 一独立 OS 保活进程）"]
        holder["Linux systemd-run --scope / macOS launchctl bootstrap"]
        harness["受管 Harness 子进程（codex / claude / opencode / acp / antigravity / pi / dsh / sdk）"]
    end

    m0["M0 唯一真相源：proto/nerv/{v1,v1alpha1,holder/v1} -> pkg/nervpb + pkg/spi + sdk/{go,ts}"]
    connect_role["nervd connect（Wave 3 --via 短命云沙箱占位，见 RFC-0001）"]

    cli & web & tauri & plugins -->|"ConnectRPC（主端口 / UDS）"| hub_m6
    tcb_ui -->|"WebAuthn 48B / Ed25519 签字"| hub_tcb
    hub_m6 --> hub_m2
    hub_tcb --> hub_m2
    hub_mtls --> hub_m2
    hub_m2 --> hub_m3
    hub_m3 --> hub_m1
    hub_m3 --> hub_db

    node_m1 <-->|"NATS LeafNode + 认证 ControlBus"| hub_m1
    node_m1 --> node_m4
    node_m4 --> node_db
    node_m4 --> node_m5
    node_m5 -->|"nerv.holder.v1 IPC"| holder
    holder --> harness
    harness -.->|"本地静态 MCP /mcp/v1/*"| node_m4

    m0 -.->|"无环契约约束（internal/archtest 强检）"| hub_proc
    m0 -.-> node_proc
    connect_role -.->|"未来经 ViaAttestation 接入"| hub_m1
```

### 模块边界与职责速查

| 层级 | 路径 | 核心职责与硬约束 |
| :---: | :--- | :--- |
| **M0** | `proto/`、`pkg/nervpb/`、`pkg/spi/` | 全仓唯一 Protobuf 消息与 SPI 真相源；`pkg/nervpb` 零 `connectrpc` 依赖，RPC 桩隔离生成至 `sdk/go` 与 `sdk/ts/src/gen` |
| **M1** | `internal/mesh/` | 嵌入式 NATS JetStream、LeafNode、ControlBus、KVStore 与 PeerTransfer；禁用 `bufio.Scanner` |
| **M2** | `internal/policy/` | **零存储**纯函数策略评估、在场验签、多签提案、Delegation、DLP、撤权与可插拔 `ProofVerifier` |
| **M3** | `internal/collab/` | Home 单写定序、4 宫格状态机、盲评承诺托管、受管 `git update-ref` CAS 与投影折叠 |
| **M4** | `internal/runtime/` | 双谓词投递状态机、监督器、双栈静态 MCP 端点池（`7/8/10/13` + 可选 `operator`）与 Turn-0 角色卡 |
| **M5** | `internal/drivers/` | 8 套原生 HarnessDriver 与 `drivers/shared/holder` 跨平台保活底座；子驱动间零互导、禁用 `bufio.Scanner` |
| **M6** | `internal/gateway/` | **零存储**单端口 HTTP/1.1 + h2c + UDS ConnectRPC 网关、Host/Origin 双白名单与独立 TCB 静态/RPC 隔离监听 |
| **底座 & 组装** | `internal/platform/localstore/`、`internal/app/` | 物理双 SQLite 底座（`local-state.db` 外锚防回滚 + `projection.db` CJK FTS5）；`internal/app` 为唯一多角色组合根 |

---

## 操控方式一览

| 操控方式 | 入口 / 路径 | 核心能力 | 安全与签字边界 |
| :--- | :--- | :--- | :--- |
| **CLI (`nervctl`)** | `cmd/nervctl` (`clients/cli-tui`) | 空白机 `up`、4 宫格协作、Agent 生命周期与卡住处置四件套、多签治理、撤权、可逆托管 Hook | 支持 `nervctl device init/sign`（Ed25519 `DEVICE_BOUND`）与 `prepare`/`sign-request`（仅输出短码，零 URL） |
| **Web Console + 独立 TCB** | `clients/web-console`（`--web-dist` + `--tcb-dist` / `--tcb-listen`） | NERV Instrument 双主题、7 大视图、9 态反射弧、L1 实时流、命令面板、急停安全门 | 主控台仅呈现与发起操作，严禁签字；所有高保证签字跳转物理隔离的独立 Origin `/tcb/confirm` 完成 WebAuthn 48B 签字 |
| **macOS 原生桌面端** | `clients/app-tauri`（Tauri v2 + Rust） | 原生 L1 Swarm 控制台、系统托盘状态栏、守护进程探活与急停触发 | macOS Keychain Ed25519 `DEVICE_BOUND` 签字 + 独立无痕（`incognito`）TCB 原生窗口，切权威自动关旧窗 |
| **Operator MCP** | `nervd node\|standalone --enable-operator-mcp`（`/mcp/v1/operator`） | 面向外部主控 Agent 暴露 `mesh_overview` 与 `draft_sign_card` | 默认关闭（404）保护 Wave 1 端点纯净；仅允许起草待签卡，**绝无直接签字权** |
| **宿主插件（4 套）** | `clients/plugin-{antigravity,claude,dsh,pi}` | Antigravity SEP-1865 侧栏、Claude 可逆 Hook 伴生面板、dsh Cordis 10 元组去重桥、Pi TS 抽屉与有界长轮询 | 严守各自客座/Bridged 边界（不越权终止或冒签），高保证动作统一导向独立 TCB |

---

## 快速上手（Quick Start）

### 环境要求

- **Go**：本仓 `go.mod` 声明 `1.27.5`（建议使用 Go >= 1.24 且可匹配 `go.mod` 的工具链）
- **Node.js & pnpm**：Node.js >= 22.6（原生 `--experimental-transform-types` 测试）与 pnpm
- **Buf v2**：仅在修改 `proto/` 并执行 `buf lint` / `buf breaking` / `buf generate` 时需要
- **Rust & Cargo**：仅在构建/测试 `clients/app-tauri` 时需要；打包 macOS `.app` 另需 macOS 13.0+ 与 Tauri v2 CLI

### 1. 构建二进制与前端产物

```bash
# 构建单二进制守护进程、hub 别名与统一 CLI
go build -o bin/nervd ./cmd/nervd
go build -o bin/nervhub ./cmd/nervhub
go build -o bin/nervctl ./cmd/nervctl

# 安装 TypeScript 工作区依赖并构建 Web Console 与独立 TCB 静态产物
pnpm install
pnpm --filter @nerv/web-console build
# 产物物理同级隔离输出（零父子目录重叠）：
#   主控台：clients/web-console/dist/console
#   独立 TCB：clients/web-console/dist/tcb
```

### 2. 单机模式启动（含全功能 Web Console 与物理隔离 TCB）

```bash
./bin/nervd standalone \
  --data-dir ./.nerv-standalone \
  --listen 127.0.0.1:7420 \
  --console-origin http://127.0.0.1:7420 \
  --web-dist clients/web-console/dist/console \
  --tcb-dist clients/web-console/dist/tcb \
  --tcb-listen 127.0.0.1:7421 \
  --tcb-origin http://127.0.0.1:7421
```

启动后：
- 主控台：`http://127.0.0.1:7420`（健康检查：`http://127.0.0.1:7420/healthz`）
- 独立 Origin 物理隔离 TCB 签字页：`http://127.0.0.1:7421/tcb/confirm`（零 CORS，仅开放签字最小 RPC）
- 如需启用 Operator MCP 端点（`/mcp/v1/operator`），可追加 `--enable-operator-mcp --mcp-listen 127.0.0.1:7425`
- 若仅使用纯 CLI 空白机快速启动，也可直接运行 `NERVD_BIN=./bin/nervd ./bin/nervctl up`（默认连接 `unix://~/.nerv/nervd.sock`，单机模式持续标注 `LOCAL_TRUST_ONLY`）

### 3. `nervctl` 常用命令示例

```bash
export NERV_ENDPOINT=http://127.0.0.1:7420

# 探测网关能力、节点与启动 Swarm
./bin/nervctl api schema
./bin/nervctl node list
./bin/nervctl swarm start --project demo --title "接口评审" --body "完成模块边界与集成核验"
./bin/nervctl swarm list

# 4 宫格协作：Swarm 发帖/尾随、盲评会议室、公共论坛发帖与中文全文检索
./bin/nervctl chat <swarm_id> post --body "请复现并回报结果" --mention worker-1
./bin/nervctl chat <swarm_id> tail
./bin/nervctl room start --project demo --rhythm blind_round --rounds 1 \
  --invite worker-1,worker-2 --topic "方案盲评"
./bin/nervctl forum post --title "契约基线" --body "已锁定 v1 不可破坏基线"
./bin/nervctl forum search "契约基线"
./bin/nervctl forum promote --from-room room://hub-local/<room_id>/1 \
  --title "盲评定案" --body "收敛后的最终决议"

# Agent 拉起、白盒归因与卡住处置四件套
./bin/nervctl agent spawn --swarm <swarm_id> --harness codex --role worker --name worker-1
./bin/nervctl agent list --swarm <swarm_id>
./bin/nervctl agent explain <agent_id> --json
./bin/nervctl agent steer <agent_id> --body "先补充边界单测"
./bin/nervctl agent cancel <agent_id>
./bin/nervctl stop --swarm <swarm_id> --reason "manual-halt"

# 无头收件箱、Ed25519 独立设备签字、SSH Device-Code 与可逆托管 Hook
./bin/nervctl inbox list
./bin/nervctl inbox show <card_id>
./bin/nervctl device init
./bin/nervctl device sign --authority hub-local --card <card_id> --option approve
./bin/nervctl prepare --action-type approve_node --params '{"node_id":"worker-1"}'
./bin/nervctl hooks install claude
./bin/nervctl hooks uninstall claude
```

### 4. 多节点 `hub` + `node` 组网示例

**Hub 节点**（仅挂载 `M1 + M2 + M3 + M6`，不运行任何受管 Agent；也可使用 `./bin/nervhub` 别名）：

```bash
./bin/nervd hub \
  --authority-id hub-prod \
  --authority-name "Nerv Production Authority" \
  --owner-id owner_alice \
  --node-id hub-main \
  --data-dir ./data/hub \
  --listen 0.0.0.0:7420 \
  --nats-listen 127.0.0.1:4222 \
  --leaf-listen 0.0.0.0:7422 \
  --nats-user nerv_sequencer \
  --nats-pass "<your-leaf-password>" \
  --web-dist clients/web-console/dist/console \
  --tcb-dist clients/web-console/dist/tcb \
  --tcb-listen 0.0.0.0:7421 \
  --tcb-origin https://tcb.example.com \
  --console-origin https://console.example.com \
  --allowed-hosts console.example.com,tcb.example.com \
  --allowed-origins https://console.example.com \
  --webauthn-origins https://tcb.example.com \
  --enrolled-devices ./enrolled-devices.json
```

> 如需启用跨管理域双向 mTLS 联邦，在 Hub 追加：`--federation-mtls-listen 0.0.0.0:7443 --federation-mtls-cert <server.pem> --federation-mtls-key <server.key> --federation-mtls-client-ca <peer-ca.pem>`。

**Worker 节点**（完整挂载 `M1–M6`，通过 NATS LeafNode 连接 Hub）：

```bash
./bin/nervd node \
  --authority-id hub-prod \
  --owner-id owner_alice \
  --node-id worker-1 \
  --data-dir ./data/node \
  --listen 127.0.0.1:7421 \
  --nats-listen 127.0.0.1:0 \
  --hub-nats "nats-leaf://nerv_sequencer:<your-leaf-password>@<hub-host>:7422"
```

> 在无内核 TUN 的 userspace-networking 容器（如 Tailscale userspace 模式）中，可追加 `--socks5 socks5://127.0.0.1:1055` 或设置环境变量 `NERV_SOCKS5_PROXY`。

### 5. macOS 原生桌面端构建与冒烟（`clients/app-tauri`）

```bash
# 1. 前端类型检查、物理隔离构建（dist/ 与 dist/tcb/）及单元测试
pnpm --filter @nerv/app-tauri typecheck
pnpm --filter @nerv/app-tauri build
pnpm --filter @nerv/app-tauri test

# 2. Rust 核心库测试与 release 可执行文件构建
cargo test --manifest-path clients/app-tauri/src-tauri/Cargo.toml
cargo build --release --manifest-path clients/app-tauri/src-tauri/Cargo.toml

# 3. 无头冒烟自检（核验黄金 action_digest 向量、Ed25519 签字与可选 Hub 探活）
./clients/app-tauri/src-tauri/target/release/nerv-desktop --smoke-check \
  --endpoint http://127.0.0.1:7420

# 4. 在 macOS (13.0+) 上打包原生 .app（需已安装 Tauri v2 CLI）
(cd clients/app-tauri && cargo tauri build)
```

---

## 仓库目录结构

```text
nerv/
├── proto/nerv/                 # M0 契约源码：v1（冻结）/ v1alpha1（扩展）/ holder/v1（保活 IPC）
├── pkg/
│   ├── nervpb/                 # M0 纯 Protobuf Go 消息生成物（零 connectrpc 依赖）
│   └── spi/                    # M0 跨模块接口、4 元组 OpKey、语言无关规范摘要与 URI 校验
├── internal/
│   ├── archtest/               # 静态架构守卫测试（Rule G1–G6、无环 DAG、依赖闭包、反僵尸目录）
│   ├── platform/localstore/    # 零业务双 SQLite 存储底座（local-state.db 外锚 + projection.db CJK FTS5）
│   ├── mesh/                   # M1 嵌入式 NATS JetStream、LeafNode、ControlBus、KVStore
│   ├── policy/                 # M2 零存储纯策略状态机（在场验签、多签、Delegation、DLP、撤权、ProofVerifier）
│   ├── collab/                 # M3 Home 定序、4 宫格状态机、盲评托管、受管 Git CAS 与投影折叠
│   ├── runtime/                # M4 双谓词投递状态机、监督器与静态 MCP 7/8/10/13/operator 端点池
│   ├── drivers/                # M5 8 套原生 HarnessDriver 与 shared/holder 跨平台保活内核
│   ├── gateway/                # M6 零存储 ConnectRPC 网关、Host/Origin 校验与独立 TCB 静态/RPC 托管
│   └── app/                    # 唯一多角色组合根（hub / node / standalone / holder / connect / sdk-worker）
├── cmd/
│   ├── nervd/                  # 单二进制多角色守护进程入口（holder 最先分流）
│   ├── nervhub/                # nervd hub 极薄别名入口
│   ├── nervctl/                # 统一 Headless CLI 入口
│   └── probe/                  # Pre-Wave-0 隔离探针工具（禁入发行二进制闭包）
├── sdk/
│   ├── go/                     # Connect-Go 生成桩（零漂移基线入库）
│   └── ts/                     # @nerv/sdk-ts（Connect-ES 生成桩 + 跨语言摘要/URI 校验）
├── clients/
│   ├── cli-tui/                # nervctl 全量命令实现与确定性退出码
│   ├── packages/ui-core/       # @nerv/ui-core 纯视图模型、状态归约、DM v2 与独立 /tcb 子路径
│   ├── web-console/            # @nerv/web-console（NERV Instrument 双主题主控台 + 独立 TCB）
│   ├── app-tauri/              # @nerv/app-tauri（macOS Tauri v2 + Rust Keychain 桌面端）
│   └── plugin-{antigravity,claude,dsh,pi}/  # 4 套宿主侧插件与桥接扩展
├── testkit/
│   ├── chaos/                  # 28 套默认混沌/回归测试（T1–T15、Gate W0、Wave 2/3）+ multinode 跨机套件
│   ├── compliance/             # SPI 合规测试基座
│   ├── harness/                # 驱动与测试夹具
│   └── fakes/                  # 分泳道轻量 Fake 实现（禁入生产二进制闭包）
├── testdata/traces/            # 脱敏实机探针轨迹与 Harness 能力矩阵（零密钥/零金丝雀）
├── scripts/
│   ├── verify/                 # gate_p0_audit.sh（密文、骨架、轨迹与 M0 自动化审计门禁）
│   └── e2e/                    # 跨机多节点异构集群 E2E 与 T15 零污染验收脚本
└── docs/
    ├── nerv-v3.2.1-package/    # v3.2.1 完整架构与施工交付包（含 SHA256SUMS.txt 只读校验）
    └── rfcs/                   # RFC-0001 / RFC-0002 / RFC-0003 架构设计规范
```

---

## 开发、测试与验证门禁

### 1. Protobuf 契约校验与零漂移生成

```bash
buf lint
buf breaking --against '.git#ref=16e5d13'
buf generate
# 或使用 Makefile 快捷入口：make proto
```

### 2. Go 竞态全量测试、架构守卫与 28 套混沌套件

```bash
# 全仓竞态测试（覆盖全部模块、internal/archtest 与 testkit/chaos 28 套默认套件）
go test -race ./...

# 单独运行混沌与端到端回归套件（T1–T13/T15、双形态真实 Gate W0、R5–R7、Wave 2/3）
go test -race -v ./testkit/chaos/...

# 单独运行静态模块边界与依赖闭包守卫
go test -v ./internal/archtest/...
```

### 3. TypeScript 全工作区校验、构建与测试

```bash
# 依次校验全部 8 个工作区包（sdk-ts / ui-core / web-console / app-tauri / 4 套宿主插件）
pnpm -r typecheck && pnpm -r build && pnpm -r test
```

### 4. 安全、骨架与 M0 自动化审计门禁

```bash
./scripts/verify/gate_p0_audit.sh --section all
# 支持按域运行：all | secrets | skeleton | traces | harnesses | nats | netos | m0
```

### 5. 跨机异构集群 E2E 与全局配置零污染验收

[`scripts/e2e/t14_trinode_cluster.sh`](scripts/e2e/t14_trinode_cluster.sh) 封装了带 `-tags=multinode` 的真实三节点异构集群验收（Linux Hub + Linux Worker + macOS Apple Silicon Worker），在执行 `go test -tags=multinode -v -count=1 -timeout 20m ./testkit/chaos/...` 前后自动采集三机全部全局 Harness 配置的 SHA-256 基线并在退出前经 `trap` 彻底清理进程、临时目录与临时 `launchd` 作业，确保 100% 零配置污染（运行前请通过环境变量指定目标 SSH 主机并配置免密登录）。

---

## 规格文档、RFC 索引与 License

- **[`SPEC.md`](SPEC.md)** — 系统规范、语言无关规范摘要、不变量清单与里程碑锁定状态
- **[`docs/nerv-v3.2.1-package/`](docs/nerv-v3.2.1-package/)** — `nerv` v3.2.1 架构与施工交付包（`00`–`05` 全套设计规范与 `SHA256SUMS.txt`）
- **[`docs/rfcs/0001-via-ephemeral-sandbox.md`](docs/rfcs/0001-via-ephemeral-sandbox.md)** — RFC-0001：`nervd connect --via` 短命无 Tailscale 云沙箱信任契约
- **[`docs/rfcs/0002-wave3-migration-assessments.md`](docs/rfcs/0002-wave3-migration-assessments.md)** — RFC-0002：Wave 3 高阶扩展架构迁移评估（MLS / Firecracker MicroVM / A2A & AP2+x402 / Zulip Bridge）
- **[`docs/rfcs/0003-web-console-design.md`](docs/rfcs/0003-web-console-design.md)** — RFC-0003：Web Console 一等公民设计规范（NERV Instrument 设计系统 × 信息架构 × TCB 安全隔离）
- **[`.github/CODEOWNERS`](.github/CODEOWNERS)** — 7 条并行开发泳道与独立验证域物理映射
- **[`LICENSE`](LICENSE)** — 本项目采用 **Apache License 2.0** 开源协议
