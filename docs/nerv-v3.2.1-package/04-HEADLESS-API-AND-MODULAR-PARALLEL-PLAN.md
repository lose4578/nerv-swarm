# `nerv` v3.2.1：100% Headless 北向 API、多端插件矩阵与 8 大无环并行工程规划

> **文档编号**：`04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md`（`nerv` v3.2.1 Architecture Delivery Package）  
> **项目与授权**：**`nerv`**（单二进制多角色：`nervd hub | node | standalone | holder | connect`，保留 `nervhub` 作为 `nervd hub` 别名；命令行：`nervctl`；配置：`nerv.toml`） ｜ **Go + TypeScript** ｜ **Apache 2.0**  
> **架构基线**：整合 Codex (`GPT-6.3 Astra xhigh`) × Claude Code (`Fable 5.2`) 两轮独立盲评与交叉反驳终审定案（`A1`–`A4`、`B1`–`B9`、代码架构 `CA-1`–`CA-10`、功能架构 `FA-1`–`FA-11` 及用户拍板 `T-1`–`T-4`）、`herdr` 流控与 CLI 工学精华以及 Wave 1 最小可信确认页（TCB Web SPA）安全红线。  
> **关联文档**：总览见 [00-INDEX-AND-OVERVIEW.md](./00-INDEX-AND-OVERVIEW.md)；存储与协议内核见 [01-CORE-STORAGE-AND-PROTOCOL.md](./01-CORE-STORAGE-AND-PROTOCOL.md)；驱动与 MCP 运行时见 [02-HARNESS-RUNTIME-AND-MCP.md](./02-HARNESS-RUNTIME-AND-MCP.md)；安全联邦与人机交互见 [03-SECURITY-FEDERATION-AND-HUMAN-UX.md](./03-SECURITY-FEDERATION-AND-HUMAN-UX.md)；Pre-Wave-0 探针与可证伪门禁见 [05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md](./05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md)。

---

## 一、100% Headless-First 北向 API 契约（Protobuf + ConnectRPC）

为确保 `nerv` 在长期演进中不被任何单一前端技术栈绑死，并让所有人类操作界面（独立 Web、桌面/移动端、CLI/TUI、原生 Coding Harness 宿主插件乃至第三方外部壳）平等消费同一套强类型能力，后端强制执行 **100% Headless-First** 契约。

### 1.1 单端口多形态协议栈与分波次 SDK 产线

北向 API 全部由 `M0: core-protocol` 的 `.proto` 契约唯一定义，经 `buf` 校验与代码生成；`M6: api-gateway` 基于 **`connect-go`** 直接挂载在 Go 标准 `net/http`（支持 Tailscale `tsnet` / TLS listener 与本机 Unix Domain Socket）上，**零 Envoy / Nginx Sidecar**，在单一端口上承载 ConnectRPC 原生协议族，并在必要时挂载独立的流式协议适配层：

| 协议形态 | 典型消费者 | 协议归属与工程边界 |
| :--- | :--- | :--- |
| **原生 gRPC（HTTP/2）** | `nervctl`（Go）、移动原生壳、高性能服务集成 | **`connect-go` 原生提供**：二进制强类型编码、原生多路复用与流控。 |
| **gRPC-Web** | 常规 HTTP/1.1 反向代理（如 Nginx/Caddy/Tailscale Serve）后的浏览器控制台 | **`connect-go` 原生提供**：无需额外转码网关即可穿透标准 HTTP/1.1 代理。 |
| **Connect HTTP/JSON + Server-Streaming** | 浏览器 `fetch()`、脚本、`curl` 运维排障、`nervctl top` | **`connect-go` 原生提供**：人眼可读 JSON 排障零门槛，一元调用与服务端流式推送直接复用同一处理器。 |
| **WebSocket / SSE（独立适配层）** | 仅限不支持 HTTP/2 Server-Streaming 的受限浏览器/代理环境 | **明确澄清：`connect-go` 不原生提供 WebSocket 或 SSE**。如需支持，必须在 `M6` 同一 `net/http` mux 上作为**独立协议适配器（dedicated adapter）**单独实现并经专门的探针、重连与背压验证；未经实测不宣称与原生 Server-Streaming 等价。 |

**契约演进、单一数据模型与 SDK 分波次生成纪律**：
1. **单一数据模型与生成物分层（`CA-1`）**：
   - 纯 Protobuf 消息（零 Connect 依赖）生成至 **`pkg/nervpb/**`**（归属 `M0`，可供 `M0`–`M6` 全仓直接导入，彻底消灭重复手抄结构）；
   - ConnectRPC 客户端/服务端桩留在 **`sdk/go`**（依赖 `connectrpc`，仅限 `M6` 与 `clients/cli-tui` 消费）。
2. **Wave 0 / Wave 1 → Wave 2 分波次产线与零冲突入库纪律（`CA-8`）**：
   - **Wave 0 / Wave 1**：自动生成 **`sdk/go`（`connect-go` 桩）** 与 **`sdk/ts`（`connect-es`）**，解锁 `nervctl` 与 Wave 1 最小 TCB Web 确认/总览页；**在 Wave 0–1 契约高频演进期内，`sdk/go` 与 `sdk/ts` 作为构建期产物（不提交入 Git）**，彻底消除多并行泳道在生成文件上的合并冲突；自 **Gate W1** 冻结起正式入库并启用 CI `git diff sdk/` 零漂移校验；
   - **Wave 2**：跟进生成 **`sdk/py`（`connect-py`）** 与 **OpenAPI v3 Spec**，服务 Python 自定义 Worker、自动化脚本与外部 Webhook 集成。
3. **前向安全兼容铁律（`required_features[]`）**：所有北向与跨节点信封自 Day 1 携带 `required_features[]` 字段；任何客户端或服务端遇到自身不支持的必选安全特性必须**显式拒收**，严禁依赖 Protobuf 默认“静默忽略未知字段”造成多版本混跑下的安全降级。
4. **写后读一致性与四级证据对齐**：
   - 所有北向读响应必须附带按作用域标注的 **`applied_through[]`（`EventRef` 向量，按 `StreamKey + seq` 标识，而非单一全局标量）**，读请求支持传入 `min_event_ref` 形成写后读屏障；
   - 所有北向副作用变更调用统一使用规范幂等键 **`OpKey = (issuer, subject_id, target_scope, op_id)`** 与覆盖全部规范语义字段（含 `to`/`channel`/`mentions`/`parents`/`expected_rev`/`required_features`）的 **`intent_digest`**（杜绝同 `op_id` + 同文换目标静默丢信），返回全仓唯一的 **`OpResult`**（`Accepted(evidence) | Rejected(reason) | Unknown(op_key)`），并经统一鉴权的 **`DiagnosticService.LookupOperation(OpKey)`** 查账；绝不把本地入队（`LOCAL_QUEUED`）、Broker 确认、投影可见与远端执行折叠为单一布尔成功码。

### 1.2 核心北向 ConnectRPC 服务划分（`proto/nerv/v1/` 与 `proto/nerv/v1alpha1/`）

> **两级契约冻结规则（`A2`）**：外部适配契约（`HarnessDriver`、`MeshTransport`）凭 **Pre-Wave-0** 真实协议轨迹晋升锁定；`nerv` 原生契约（`envelope.proto`、`nerv.holder.v1` 及下表核心北向服务）在 **Gate W0** 凭真实双进程 `skeleton-e2e` 轨迹锁定 `buf breaking`。未获实机验证或推迟至 Wave 2/3 的扩展服务统一置于 **`proto/nerv/v1alpha1/`**（配合 `buf.yaml` 的 `breaking.ignore_unstable_packages: true`）。

| ConnectRPC Service | Proto 文件归属 | 核心职责与典型 RPC | 交付波次与冻结分级 |
| :--- | :--- | :--- | :---: |
| **`MeshService`** | `proto/nerv/v1/mesh.proto` | 节点注册发现（`ListNodes` / `WatchNodeBeacons`）、`NodeBeacon` 状态流转（`PENDING/ACTIVE/QUARANTINED/REVOKED`）、拓扑与延迟观测（含 Linux `keeps_running_after_logout` 保活提示）。 | Wave 0/1；Gate W0 轨迹验证后锁定 |
| **`SwarmService`** | `proto/nerv/v1/swarm.proto` | `Project`/`Swarm`/`Agent` 编排（`StartSwarm` / `ControlAgent` / `CancelTurn` / `EmergencyStop`）、**`nervctl promote`**（默认 `ForkFromHandoff + Link` / 显式 `--adopt`）、Owner 级 Profile 拉起（含 `prompt_mode`/`role`/`baseline_rev`，仓库 `nerv.toml` 严禁覆写提示词）、分层摘要 `GetMeshOverview` 与 `GetSwarmSnapshot`、本机受限 `NotifySelf`。完整双向 `Human Takeover`（`Takeover`/`ReturnControl`）标 **Wave 2**。 | Wave 0/1；Gate W0 轨迹验证后锁定 |
| **`CollabService`** | `proto/nerv/v1/collab.proto` | 4 宫格信息空间读写（Board+Channels / 群内 DM / Private Meeting Room [`free_floor`（含跨群 `grant_direct_link` 两人预设）与 `blind_round`（Home 私有托管 + 加盐承诺 + 先写 `room.reveal_body` 后写原子 `ctl.room_round_revealed`）；`moderated` 仅留枚举推 Wave 2+] / Project Forum [Wave 1 含 `promote_to_forum`，**删除论坛 `blind_commit`**]）、规范 URI `ref_get(uri)`（带权威段 `board://<authority>/<swarm>/<epoch>[/<seq>]`）、Artifact CAS、`WorkspaceBinding` & `PublishRef`、`trace_id` 因果链路查询。Global Forum 置 `v1alpha1/global_forum.proto`（Wave 2）。 | Wave 0/1；核心 Gate W0 锁定，Global Forum 归 `v1alpha1` |
| **`InboxService`** | `proto/nerv/v1/inbox.proto` | 归口 `M2` 领域权威的 `Attention Inbox` 无状态投递门面：分类待办聚合（`blocked.kind` 含 `loop_interlock`/`runtime_blocked` + 每客户端独立 `seen` 经 `spi.KVStore`）、4 类主权确认卡拉取（后端确定性渲染绑定 `action_digest`）、WebAuthn / `DEVICE_BOUND`（Wave 1 含异机 `nervctl device sign`）物理签字、SSH Device-Code 轮询（`nervctl prepare`/`sign-request`）、原生权限审批提交（写 Home 控制事件 `card.decided` → 节点 `M4` 消费 → `M5` 回送）及源节点 `GetNativePayload`。 | Wave 0/1；Gate W0 轨迹验证后锁定 |
| **`StreamService`** | `proto/nerv/v1/stream.proto`（L1）；`proto/nerv/v1alpha1/surface_detail.proto`（L2） | **Wave 1**：`WatchMeshSummary`（L1 全局轻量元数据流）、按 `after EventRef` 的有界看板/收件箱尾随、`MissedEvents`（分作用域 `EventRef` 屏障失效帧）与 `UpdateDraft`（`draft_wait` 60 秒非续期硬上限）；**Wave 2**：`WatchSurfaceDetail` + `UpdateSurfaceInterest(subscription_id, interest_rev, ...)`（L2 按需详细流）。 | L1 Wave 1（Gate W0 锁定）；L2 **Wave 2**（`v1alpha1`） |
| **`DiagnosticService`** | `proto/nerv/v1/diagnostic.proto` | **`LookupOperation(OpKey)`**（跨作用域/跨权威统一鉴权查账，替代模糊单键查询）、`ExplainAgent`（支撑 `nervctl agent explain --json` 白盒归因）、分桶 Prompt Cache（冷/热/空闲）与 USD 遥测查询、`GetCapabilities`（版本与 `supported_features` 协商）。 | Wave 0/1；Gate W0 轨迹验证后锁定 |
| **`FederationService`** | `proto/nerv/v1/federation.proto`（核心与消息体）；`proto/nerv/v1alpha1/federation_mtls.proto`（监听服务） | 统一多签 `Propose` / `SignProposal`（绑定独立 `signer_set_rev`，承接 `SwarmBrief{rev}`、两人 Room 预设 `grant_direct_link`、联邦配对与治理规则）、`Delegation`（拆分 `origin_nodes[]`/`target_nodes[]` 与展开后 `effective_plan` 摘要）、`RevokePeer`（`ACTIVE(e)→DENIED(e+1)`，跨主体新准入在线过权威点）；`SignedIntent`/`Receipt` 消息体固化在 `v1/federation.proto`，Wave 3 跨 Operator mTLS 监听服务置 `v1alpha1`。 | 同 Hub 双主体 Wave 1/2 锁定；跨 Operator mTLS 监听归 `v1alpha1`（Wave 3） |
| **`PreferenceService`** | `proto/nerv/v1alpha1/preference.proto` | `GetUserPreferenceDoc` / `PutUserPreferenceDoc`（按 `owner_id` 隔离，由 `M6` 经 `spi.KVStore` 修订号实现 CAS，零 `M6` 存储）。严禁被 TCB 确认页消费。 | **Wave 2**（`v1alpha1`） |

### 1.3 关键架构澄清：Wave 1 最小可信确认页（TCB Web SPA）例外原则与安全红线

在默认 `preset: open` 模式下，本机同 UID 的 CLI 与运行中的 Agent 处于同一操作系统信任域，仅靠命令行无法形成对 4 类主权动作的物理在场确认；同时，若将原生权限请求通过本机 UDS 默认开放给同 UID 进程应答，将导致 Agent 借助自身 Shell 批准自己的弹窗（弱于原生 TUI 按键确认）。因此，v3.2.1 确立 **「后端零 UI 铁律 + Wave 1 最小 TCB 前端前移 + 四条硬安全红线」** 原则：

1. **后端 100% UI-Logic-Free 永不妥协**：`nervd`（含 `nervhub` 别名）二进制内绝不含任何 HTML 模板渲染引擎、前端编译依赖、页面路由假设或 UI 视图状态机；后端永远可脱离前端独立编译、测试与 Headless 部署。
2. **Wave 1 最小可信确认与总览页作为独立 `M7` TCB 客户端提前交付**：`clients/web-console` 的最小形态（Minimal Trusted Confirmation & Overview SPA）在 **Wave 1 随 `M2` 物理签字门同步交付**，核心承担四项 TCB 职责：
   - 经 Tailscale HTTPS（或 Headscale HTTPS）向权威 `M6`/`M2` 直接拉取由后端确定性渲染的 `PendingConfirmationCard`，核对 `action_digest` 后执行 `VERIFIED`（WebAuthn）物理签字（无公网 HTTPS 证书的 Wave 1 Headscale 部署使用另一台已登记设备上的 **`nervctl device sign`** 承载 `DEVICE_BOUND`，绝不静默降级至 `SESSION_ONLY`）；
   - 作为无头 SSH 终端 **`nervctl prepare` / `nervctl sign-request`** Device-Code 流程的可信落点页面（用户自行打开已绑定权威入口并输入短码，绝不点击 CLI 打印的 URL）；
   - 展示最小 `Attention Inbox`（原生 Harness 权限审批：个人单主权 Hub 允许原文经带 TTL 的非流存储中继以消除 Wave 1 手机跨源证书/CORS 死锁；共享 Hub 严格直连源节点或退回 `LOCAL_ONLY`）、极简 Swarm 红绿灯总览与绕过一切 LLM 的确定性 `Emergency STOP` 按钮；
   - **完全消费同一份自动生成的 `sdk/ts`（ConnectRPC）契约**，不享有任何后端私密后门接口。
3. **TCB Web SPA 四条不可逾越的安全红线（`B8`）**：
   - **独立可信路由与交付边界（Isolated Route）**：确认签字页必须部署在独立的受控路由与构建入口下，与 Wave 2 完整控制台视图、第三方宿主插件、命令总线及可变 `--web-dist` UI 外壳物理隔离；
   - **严禁消费任何 `UserPreferenceDoc` 与展示元数据**：TCB 确认页在编译与审计层面**严格禁止**读取、解析或渲染任何 `UserPreferenceDoc`、用户/Agent 自定义展示元数据（包括 `` `$token` `` 展示键值、`display_title`、富文本备注或作为签字依据的 Personal Operator 摘要）——从源头彻底阻断存储型 XSS 与视觉伪装（spoofing）；签字区只允许渲染后端从 `typed_params` 确定性生成的纯文本字段与绑定 `action_digest`；
   - **严格 CSP（Content-Security-Policy）**：强制实施零内联脚本（无 `'unsafe-inline'`/`'unsafe-eval'`）、`default-src 'self'`、`frame-ancestors 'none'`、`object-src 'none'`，并将 `connect-src` 严格锁死在已绑定权威源（及经核验的直连源节点）；
   - **`localhost` 同机访问显式标注 `LOCAL_TRUST_ONLY`**：通过 `localhost`（含 `nervctl up` 单机 `standalone` 模式）在同机浏览器打开确认页时，浏览器与本机 Agent 共享操作系统信任域，页眉、签字按钮与审计事件**必须持续醒目标注 `LOCAL_TRUST_ONLY`**，绝不得宣称具备独立物理设备的 `VERIFIED` / `DEVICE_BOUND` 保证。

### 1.4 `herdr` H4 流控、分作用域屏障重同步与状态解耦（分波次收口）

将 `herdr` 在高并发多机场景下验证过的北向流式契约重构并按波次收口进 `M0` 与 `M6`：

1. **分层流式订阅（L1 归 Wave 1，L2 `SurfaceInterest` 推至 Wave 2）**：
   - **L1 全局轻量元数据流（`WatchMeshSummary`，Wave 1）**：长连接、低带宽，仅推送节点在线态、各 Swarm 聚合红绿灯、`Attention Inbox` 按 `blocked.kind`（`permission | question | auth | sovereign_signoff | budget_cap | loop_interlock | runtime_blocked`）的未处理计数、每客户端独立 `seen`（存 `spi.KVStore`，**彻底移出调度状态机，绝不驱动唤醒、回收或待办消除**），以及实时 USD 汇总；同时 Wave 1 提供按 `after EventRef` 过滤的有界看板与收件箱尾随流。
   - **L2 按需聚焦详细流（`WatchSurfaceDetail` + `UpdateSurfaceInterest`，标为 Wave 2）**：客户端通过携带显式 **`subscription_id`** 与单调 **`interest_rev`** 的 `UpdateSurfaceInterest` 声明当前前台聚焦的 Swarm / Agent / Meeting Room（防止多标签重连竞态与旧兴趣覆写）；服务端仅在已授权范围内缩窄推送流式 Token、工具调用 Diff 或可选 PTY 视口，切焦或撤权即刻使旧缓冲失效；**跨 Owner 时他人 Agent 的 L2 详细流一律不可见**（严禁绕过 `blind_round` 盲期遮蔽）。
2. **诚实过载恢复契约（`MissedEvents` — 删除标量 `current_applied_seq`，改用分作用域 `EventRef` 屏障 + 快照重同步协议）**：
   - 彻底**删除**单调标量 `MissedEvents.current_applied_seq`（在多流并存架构下，不同流均各自拥有 `#42`，单标量无法唯一表示重同步水位）。
   - `M6` 为每条订阅维护有界缓冲；一旦慢消费者溢窗、切焦或权限收窄，服务端立即发送显式失效帧 **`MissedEvents{subscription_id, scope_barriers: []EventRef, control_revs, reason}`** 并终止该流；客户端必须将任何异常断流同样视为失效信号（绝不假定队满后服务端必能送出最后一帧）。
   - **确定性三步分作用域屏障重同步协议**：
     ① 客户端重开新订阅，先记录服务端下发的各作用域起始 **`EventRef` 屏障向量**（按 `StreamKey` 分作用域标记），并在内存暂存后续到达的增量事件；
     ② 拉取附带各作用域 **`applied_through[]`（`EventRef` 向量）** 的权威快照；若快照中某作用域水位落后于新流屏障（如快照到 `#105` 而新流从 `#110` 起始），按该作用域 `EventRef` 补拉缺失区间（`#106`–`#110`）；
     ③ 按 `StreamKey + seq` 与控制版本号去重回放暂存增量，对齐全部作用域屏障后切入实时态（重同步期间再次溢窗则整轮重来；瞬态 Token/PTY 缺口显式标缺失）。彻底杜绝静默状态漂移与假重放。
3. **不透明 CAS 偏好文档（`UserPreferenceDoc` — 标为 Wave 2，经 `spi.KVStore` 零存储实现）**：
   - **推至 Wave 2**（Wave 1 最小确认页无需保存复杂布局）；由 `M6` 经 `M1` 实现的 **`spi.KVStore`**（JetStream KV 修订号天然充当 CAS）无状态读写，按 `owner_id` 严格隔离，确保 **`M6` 零本地数据库**且 **`M0`–`M6` 领域模型零 UI 字段污染**；
   - 沿用**语义状态与展示元数据物理分槽**原则：`AgentState`（驱动唤醒、回收与联锁的硬语义）与可选展示元数据（`display_title`、带独立 TTL 的 `` `$token` `` 展示键值）严格隔离；前端装饰永不反向干扰调度状态机，且**严禁被 TCB 确认页读取**。

### 1.5 AI-First CLI 工学、Wave 1 黄金四命令与单命令总线（`herdr` H5）

全平台所有命令行入口统一收敛于 **`nervctl`**（全包 CLI 子命令统一以 `nervctl` 为唯一前缀，无历史漂移别名），并把空白机首启、协调、盲评与审批全部打通为确定性 CLI 路径：

- **Wave 1 黄金四命令（空白机零仪式闭环，`FA-2`）**：
  ```bash
  nervctl up                         # 幂等启停/复用本机 standalone 守护进程，零 Tailscale/Hub/TOML 仪式，持续标 LOCAL_TRUST_ONLY
  nervctl swarm start [--profile P]  # 缺省启用内置 local 预设（本机已装 Harness + open 档），一键开群
  nervctl chat <swarm>               # 确定性 L1 群主直聊 + 看板尾随 + 60s 硬上限 draft_wait（非交互形态：post / read / tail）
  nervctl room start --rhythm blind_round --rounds 2 --invite codex,opencode --topic-file q.md
                                     # 一键发起跨模型盲评室（无现成群时在当前 Project 下自动创建无仓库短期执行群）
  ```
- **高频运维、审批与显式扩展子命令**：
  - **升格与卡住处置四件套（Wave 1，`FA-7`）**：`nervctl promote`（默认 `ForkFromHandoff + Link` / 显式 `--adopt`）、`nervctl agent explain <agent_ref> --json`、`nervctl agent cancel`、`nervctl agent steer`、`nervctl agent kill` + `respawn --from-handoff`（完整双向原生 TUI `Human Takeover` 推至 Wave 2）；
  - **无头审批、设备签字与查账**：`nervctl inbox show` / `nervctl inbox answer`（无头 `Spawned` 会话本机确定性入口；本机 UDS 原生权限应答默认关闭，须显式开启 `SESSION_ONLY` 才可用）、`nervctl device sign`（Wave 1 异机 `DEVICE_BOUND` 签字载体）、`nervctl prepare` / `nervctl sign-request`（**取代易误导的 `approve`**，仅在无头 SSH 终端申请与轮询 Device-Code，绝不在非可信终端假装完成签字）、`nervctl operation get <op_ref>`（直调 `DiagnosticService.LookupOperation(OpKey)`）；
  - **显式可逆 Hook 安装**：`nervctl hooks install`（严格 opt-in，零隐式改写用户全局配置，受 `T15` 零套壳配置差分门禁约束）；以及 `nervctl stop`、`nervctl notify self`、`nervctl top`。
- **单源二进制自述契约（`T-3`）**：
  - **`nervctl --skill`**、仓库根目录 **`llms.txt`** 与 **`agent-guide.md`** 与内置 4–5 行单角色卡（role cards）及工具描述卫生句**从同一份结构化描述源自动生成**，确保版本与行为 100% 同步；Wave 1 的 Personal Operator 直接采用「任意带 Shell 的 Harness + `nervctl --skill`」（`/mcp/v1/operator` 推至 Wave 2）；
  - `nervctl api schema --json`：输出当前网关支持的服务清单与 `supported_features`，供脚本与插件做能力协商。
- **白盒状态诊断（`nervctl agent explain <agent_ref> --json`）**：
  - 一键输出某 Agent 处于当前状态或未唤醒/被拦截的完整证据链：会话所有权（`Spawned` / `Adopted` / `Bridged`）、`nerv-holder` 进程组状态与 `conn_epoch`、双谓词（`turn_open` / `quiescent`）与扩展态（`SUBMITTING`/`RECONCILING`/`BLOCKED(...)`）、`acknowledged_coverage` 游标区间、待投递队列、`draft_wait` 60 秒硬上限倒计时、命中的 ACL / `Delegation` / 回路联锁 / 预算硬顶规则及关联 `EventRef`。
- **管道自适应输出与结构化退出码**：
  - `nervctl` 自动探测 stdout：TTY 终端默认输出紧凑人类可读表格（`--table` 强制），管道或重定向**自动切换标准 JSON（`--json` 强制）**；
  - 错误统一返回结构化负载 `{"error": {"kind": "...", "message": "...", "hint": "...", "action_ref": "..."}}`，并绑定确定性非零退出码：

| 退出码 | 错误类别（`error.kind`） | 典型触发场景与恢复提示（`hint`） |
| :---: | :--- | :--- |
| `0` | `ok` | 指令已完成并获得对应故障证据域确认。 |
| `2` | `invalid_argument` / `unsupported_feature` | 参数非法、作用域或轮次不匹配，或对端要求不支持的 `required_features`。 |
| `3` | `not_found` | 目标 `Node` / `Swarm` / `Agent` / `URI` 不存在或无权可见。 |
| `4` | `precondition_failed` / `blocked` | CAS 版本冲突、目标处于 `blocked` 或 `draft_wait` 60 秒避让期（**严禁提供 `--force` 绕过安全门或避让锁**，仅给出等待、取消或重同步提示）。 |
| `5` | `sovereign_signoff_required` | 命中 4 类主权动作；**仅输出短码（Device-Code）、`action_digest` 与权威名称（authority name），严禁输出任何可伪造的确认 URL**，引导用户在已绑定可信端手动打开并核对签字。 |
| `6` | `policy_denied` / `budget_exceeded` / `circuit_open` | 命中 Plumbing ACL、`Delegation` 边界、USD 硬顶、仓库 `nerv.toml` 提示注入拦截或回路联锁。 |
| `7` | `idempotency_conflict` | 同 `OpKey = (issuer, subject_id, target_scope, op_id)` 但规范语义 `intent_digest` 不一致。 |
| `8` | `recovery_required` / `local_state_lost` | 检测到存储尾部分叉、旧备份回滚（外锚 `state_generation` 失配）或 `local-state.db` 损坏，副作用已冻结，提示人工恢复路径。 |
| `9` | `local_queued` | **`LOCAL_QUEUED`**：意图仅安全落入本机作者 Outbox，尚未收到 Home 定序器回执；附带 `op_key` 供后续 `nervctl operation get` 追踪，绝不混同为退出码 `0`。 |
| `10` | `unknown` | **`UNKNOWN`**：请求已跨越可能执行边界后断连/超时或缺失终点证据；附带 `op_key` 要求先 `LookupOperation` 核查，严禁自动盲重试。 |

- **单命令总线（Single Command Bus，贯通 TS 前端交互面）**：
  - 在共享前端包 `@nerv/ui-core` 中维护唯一强类型声明式命令注册表（`CommandRegistry`），服务 Wave 2 完整 Web 控制台与各宿主 UI 插件（不强绑 Go `cli-tui`，且 **Wave 1 TCB 确认页签字面板严禁消费命令总线或 `UserPreferenceDoc`**）；
  - 键盘快捷键、命令面板、工具栏点击以及后续 Operator UI 引导动作通过同一套强类型命令 ID 与校验参数派发，确保交互一致且可审计回放。

---

## 二、多端与宿主内嵌插件矩阵（`M7: clients/*`）

`M7: clients/*` 严格遵守**“零后端 Go `internal/*` 实现导入”**红线：除极薄的 `clients/cli-tui`（仅消费 `pkg/nervpb` + `sdk/go`）外，全部客户端与宿主 UI 插件仅消费 `M6` 自动生成的 `sdk/ts`（`connect-es`）及共享无头状态库 `@nerv/ui-core`。

> **关键接缝划分（`S5`）**：针对 **Pi** 与 **DeepSeek Harness (`dsh`)** 两类兼具“Agent 扩展”与“UI 宿主”双重身份的生态，严格物理拆开两层职责——**上行工具桥接层**（向 Agent 推理回路暴露 `7 / 8 / 10 / 13` 静态工具面、对接本地 `nervd` 运行时）归属 **`M5: harness-drivers`**（`internal/drivers/pi/uplink/` 与 `internal/drivers/dsh/uplink/`）；**面向人类操作者的可视化面板/抽屉**（消费 `M6` ConnectRPC、呈现看板与 `Attention Inbox`）归属 **`M7: clients/*`**（`clients/plugin-pi` / `clients/plugin-dsh`）。两层物理分包，互不缠绕。

### 2.1 全量客户端与宿主插件矩阵

| 客户端 / 插件包 | 消费契约与核心技术 | 交付波次 | 认证与接入路径 | 核心定位、职责与差异化能力 |
| :--- | :--- | :---: | :--- | :--- |
| **`clients/cli-tui`**（`nervctl` + Bubble Tea） | `pkg/nervpb` + `sdk/go`（`connect-go`） | **Wave 1** | 本机 UDS 或 Tailscale MagicDNS | 脚本化运维与终端控制面：**Wave 1 黄金四命令**（`nervctl up` / `swarm start` / `chat` / `room start`）、`nervctl inbox show / answer`、`nervctl hooks install`、`nervctl device sign`、`nervctl prepare / sign-request`（只打短码+权威名）、`nervctl promote`、卡住四件套（`agent explain / cancel / steer / kill + respawn --from-handoff`）、`nervctl operation get`、`nervctl --skill`（单源含角色卡）、`nervctl stop`、`nervctl top`。 |
| **`clients/web-console`**（React / TS SPA） | `sdk/ts`（`connect-es`）+ `@nerv/ui-core`（仅 Wave 2 控制台） | **Wave 1（最小 TCB）→ Wave 2（完整版）** | `https://nerv-hub.<tailnet>.ts.net`（`WhoIs`/`tsidp`）或 Headscale HTTPS / `localhost`（标 `LOCAL_TRUST_ONLY`） | **Wave 1 最小可信确认页 & 总览（TCB）**：独立路由、严格 CSP、**严禁消费任何 `UserPreferenceDoc` 与展示元数据**；4 类主权动作 WebAuthn 物理签字、SSH Device-Code（`nervctl prepare/sign-request`）落点、`action_digest` 校验、`Attention Inbox`（个人 Hub 允许 TTL 非流原文中继，共享 Hub 直连/`LOCAL_ONLY`）与确定性 `Emergency STOP`；**Wave 2 完整控制台**：全网拓扑图、L2 `WatchSurfaceDetail`、`UserPreferenceDoc`、4 宫格空间（含 Private Meeting Room 辩论室）、`trace_id` 因果图、分桶 Cache/USD 曲线与单命令总线。 |
| **`clients/plugin-antigravity`**（SEP-1865 MCP App） | `@modelcontextprotocol/ext-apps` + `sdk/ts` + `@nerv/ui-core` | **Wave 2（Batch 1）** | Antigravity 宿主挂载 `ui://` 资源 + 本机 UDS / Tailscale | 声明 `com.google.antigravity/ui` 的 **`aux_pane`（右侧辅助栏）** 与 **`global`（左侧全页视图）**；所有纯 UI 工具强制标注 `visibility: ["app"]` 防止污染模型上下文；支持在 Antigravity 内零切换发起 `nervctl promote`、监控蜂群与响应 `Attention Inbox`。 |
| **`clients/plugin-pi`**（Pi Native TS Extension UI） | `sdk/ts` + Pi Extension UI API（上行工具桥归 `M5/driver-pi`） | **Wave 2（Batch 1）** | `pi install` 安装，直连本机 `nervd` UDS / Hub | 在 Pi 极简终端内绘制轻量 Swarm 状态抽屉、展示 `Attention Inbox` 提示、支持快捷 `nervctl promote` 与单命令总线操作；严守在场等级规则（高保障跨主权签字引导至独立可信确认端）。 |
| **`clients/plugin-dsh`**（DeepSeek Harness Cordis UI） | `sdk/ts` + Cordis UI Plugin + `@nerv/ui-core`（上行工具桥归 `M5/driver-dsh`） | **Wave 2（Batch 1）** | `@nerv/dsh-ui` 原生 Cordis 插件接入 `dsh` Web UI | 原生融入 DeepSeek Harness 的 Cordis 插件面板，内嵌全局 Swarm 看板、Private Meeting Room 视图、`Attention Inbox` 与一键就地升格。 |
| **`clients/plugin-claude`**（Claude Code / IDE 扩展） | `sdk/ts` + `@nerv/ui-core` | **Wave 2（Batch 2）** | VS Code / Zed / Claude Code 扩展宿主连本机 UDS / Hub | 复用 `@nerv/ui-core` 状态与命令总线，为 IDE 开发者提供轻量侧边栏、状态栏红绿灯、`trace_id` 跳转代码行与一键升格。 |
| **`clients/app-tauri`**（跨平台桌面 / 移动端壳） | `sdk/ts`（Tauri）或原生 gRPC | **Wave 2（Batch 2）** | Tailscale MagicDNS 直连 Hub + OS 钥匙串 | 离座移动端/桌面审批首选；利用系统原生安全密钥库承载 **`DEVICE_BOUND`** 硬件绑定密钥（补齐 Wave 2 移动端体验；Wave 1 的 `DEVICE_BOUND` 载体为异机 `nervctl device sign`），支持系统通知、快速审批与急停。 |
| **`plugin-herdr-app`**（**移出核心仓**：可选外部伴生扩展） | ConnectRPC HTTP/JSON + `gpui-kit` | **Wave 2/3（仓外可选）** | 独立外部仓库扩展，零硬依赖核心仓库 | **Day-1 核心仓库不保留其目录**；Wave 2/3 作为外部可选伴生扩展与外部可选 `driver-herdr-core` 配合使用，且带内 OSC 仅作未验证展示，严禁驱动审批、调度或执行自报恢复命令。 |

### 2.2 Headless 网关 → SDK → 多端插件拓扑图

```mermaid
flowchart LR
    subgraph Core["100% Headless Backend (Zero UI Logic)"]
        Engine["M1-M5 Core Engine (nervd hub / node / standalone; nervhub alias)"]
        M6["M6: ConnectRPC Gateway (Zero Storage; gRPC, gRPC-Web, HTTP-JSON + Streaming)"]
        WS["Dedicated WS / SSE Adapters (Probe-Verified, Not Native to connect-go)"]
        H4["H4 Streaming: W1 WatchMeshSummary + EventRef MissedEvents / W2 SurfaceDetail + KVStore Prefs"]
        Auth["Auth Middleware: Tailscale WhoIs / tsidp / Local UDS + M2 Presence Gate"]
        Engine --- M6
        WS --- M6
        H4 --- M6
        Auth --- M6
    end

    subgraph Contracts["Single Data Model and Generated SDKs"]
        PB["pkg/nervpb (M0 Pure Protobuf Messages, Zero Connect Deps)"]
        SdkGo["sdk/go (connect-go Stubs - W0-W1 Build Output, W1+ Committed)"]
        SdkTS["sdk/ts (connect-es - W0-W1 Build Output, W1+ Committed)"]
        SdkPy["sdk/py (connect-py) + OpenAPI v3 - Wave 2"]
        PB --> SdkGo
        PB --> SdkTS
    end

    M6 ==> SdkGo
    M6 ==> SdkTS
    M6 ==> SdkPy

    subgraph M7["M7: Decoupled Multi-Surface Clients (Zero Go Internal Imports)"]
        CLI["clients/cli-tui (nervctl + Golden 4 + Bubble Tea) - Wave 1"]
        WebTCB["clients/web-console TCB Route (Isolated, Strict CSP, Zero Prefs/Metadata) - Wave 1"]
        UICore["@nerv/ui-core (Single Command Bus + EventRef Barrier Resync) - Wave 2"]
        WebFull["clients/web-console Full SPA - Wave 2"]
        subgraph HostPlugins["Host-Embedded UI Plugins (Wave 2)"]
            Agy["clients/plugin-antigravity (SEP-1865 aux_pane + global)"]
            Pi["clients/plugin-pi (Pi TUI Drawer, Uplink in M5)"]
            Dsh["clients/plugin-dsh (Cordis UI Panel, Uplink in M5)"]
            Claude["clients/plugin-claude (Claude / IDE Extension)"]
        end
        Tauri["clients/app-tauri (Desktop / Mobile + DEVICE_BOUND) - Wave 2"]
        ExtPy["External Python Automation / Optional Out-of-Repo Extensions - Wave 2/3"]
    end

    SdkGo --> CLI
    SdkTS --> WebTCB
    SdkTS --> UICore
    UICore --> WebFull
    UICore --> Agy
    UICore --> Pi
    UICore --> Dsh
    UICore --> Claude
    UICore --> Tauri
    SdkPy -.-> ExtPy
```

---

## 三、8 大无环解耦模块（`M0`–`M7`）+ 薄存储与组合根接缝重构

v3.2 的八域模块职责切分（`M0`–`M7` + 独立 `testkit/`）与单 `go.mod` 边界在两轮交叉辩论中全部站稳（不合并 `M1`/`M3`，不拆多微服务）；真正的病根在于把 **「模块边界 / 存储边界 / 进程边界」** 三条本不重合的线硬捏成了一条。v3.2.1 通过 **`CA-1`–`CA-10`** 彻底重切这三条接缝，使编译期、存储事务期与跨进程运行期全部诚实闭合。

### 3.1 代码架构接缝修正总账（`S1`–`S8` / `CA-1`–`CA-10`）

| 序号 | 旧版隐患 / 架构断层 | v3.2.1 精确接缝修正方案（`CA-1`–`CA-10`） | 架构收益 |
| :---: | :--- | :--- | :--- |
| **S1** | **`M2` 重入环与持久化孤儿（`T-1` / `CA-4`）**：`M2` 被禁碰 `M3` SQLite 却要存 `Card`/`Proposal`/`Delegation`/撤权，导致跨模块写撕裂。 | **`M2` 升级为全域零存储纯状态机**：不仅 `PolicyEngine.Evaluate` 纯函数化，全部领域转换（Card/Proposal/Delegation/Revocation）均写成纯 **`Decide(state, intent) -> events \| reject` + `Apply(state, event) -> state`**，由 Home 定序器统一写入 Home 流；节点本地 `DISPATCHING` 与 `STOP` 落节点 `local-state.db`（经 `localstore`）。 | 彻底消灭 `M2` 存储 SPI 样板与 `Proposal READY→COMMITTED` 双写竞态，同时保住节点离线可控与毫秒级纯内存单测。 |
| **S2** | **假装进程内 DI 的 `spi.ApprovalRouter`（`CA-3` / `CA-10`）**：`nervd hub`（`nervhub`）根本不挂载 `M4`/`M5`，审批跨机却画成进程内 DI。 | **彻底删除 `spi.ApprovalRouter`**！`pkg/spi` 显式将所有端口标注为 **`inproc` / `submit` / `consume`** 三类；Hub↔Node 之间的审批（`card.open` / `card.decided` / `card.result`）、放置、`STOP` 与 `Fire` 一律走已认证控制事件/消息，并由 **Gate W0 真实双进程（Hub + Node）`skeleton-e2e`** 强制验真。 | 进程边界 100% 诚实；断联、重试与跨机回包语义从 Wave 0 首日即在真实双进程间闭环。 |
| **S3** | **`M0` 数据模型重复手抄与 `envelope.proto` 单点合并瓶颈（`CA-1` / `CA-2`）**：按旧 G1/G2 除 `M6` 外谁都不能导入生成的 Protobuf 类型。 | 纯 Protobuf 消息生成至 **`pkg/nervpb/**`**（归属 `M0`，零 Connect 依赖，`M0`–`M6` 均可导入），Connect 桩留在 `sdk/go`；全仓共用唯一 `OpResult`；信封采用 **`payload_type` 开放注册**，领域事件按泳道分文件；新增 **`proto/nerv/holder/v1/`** 独立锁定最严 holder IPC。 | 根除三种手抄结果类型与字段遗漏；并行泳道新增领域事件无需争抢修改 `envelope.proto`。 |
| **S4** | **`M4` 热事务跨模块撕裂、`M3` 过重与 `cmd/` 膨胀（`CA-5` / `CA-7` / `CA-9`）**：`M4` 借 `M3` 的 `local-state.db` 落盘；`M3` 兼管 Profile 校验；双二进制漂移。 | ① 抽出零业务逻辑的薄适配层 **`internal/platform/localstore`**（统一管连接/WAL/`synchronous=FULL`/迁移/`state_generation`/损坏门禁/热备；各模块在各自包内独占表与受限事务，禁止通用 `*sql.Tx` 越界）；② **Profile 白名单加载器从 `M3` 移入 `M2`**（仓库 `nerv.toml` 严禁提示词键）；③ 新增组合根 **`internal/app`**，统一单二进制多角色 **`nervd hub \| node \| standalone \| holder \| connect`**（`cmd/nervhub` 保留为 `nervd hub` ≤30 行薄别名）。 | `M4` 的「入箱 + 判空 + `ARMED`/`STOP`」成为单库单写者本地原子事务；消除双二进制版本漂移与 `cmd/` 合并冲突。 |
| **S5** | **不诚实的 `spi.EventStream` 与 `M6` 存储孤儿（`CA-6`）**：通用流接口表达不了 JetStream 条件写；`M6` 没有存储却要存 `seen` 与偏好。 | 删除 `spi.EventStream`，拆分为定序器真正需要的 **`spi.AuthorityLog{Append(expectedLast, msg), Read, Tail}`** 与 **`spi.KVStore{Get, Create, Update(rev), Watch}`**（由 `M1` 基于 JetStream KV 实现，统一承载 `seen`、`grant_epoch`、节点登记与 Wave 2 `UserPreferenceDoc`）。 | **`M6` 实现严格零本地存储**；单写者发布 ACL 与条件追加在 SPI 层清晰落地。 |
| **S6** | **`testkit/` 与 Fake 漂移（`CA-8`）**：集中由契约组维护全部 Fake 会导致真机行为发现后跨泳道排队与 Fake 失真。 | 保留 `testkit/` 彻底独立于 `M0`（仅 `*_test.go` 导入），同时将 **Fake 维护权归属各真实实现泳道**（`fakes/transport` 归 B1、`fakes/driver` 归 D2 等），Lane A 只管合规套件框架与混沌编排器。 | 守住「Fake 通过而 Real 失败 = 0」硬门禁，消除跨泳道排队瓶颈。 |
| **S7** | **Pi / `dsh` 插件双职责缠绕**：同一生态同时承载 Agent 工具桥与人类 UI 面板。 | **数据面 vs 呈现面双侧切分**：上行工具桥归 **`M5`**（`internal/drivers/{pi,dsh}/uplink/`），人类 UI 面板归 **`M7`**（`clients/plugin-{pi,dsh}`）。 | `M5` 驱动合规门禁覆盖工具桥，`M7` 保持纯 Headless 消费者定位。 |
| **S8** | **投递状态机与驱动能力缺口（`B2` / `B3` / `T-2`）**：旧版 `M5` 少 `CancelTurn` 与无 `Handle` 查账；`M4` 缺排他提交态与协调/房管工具。 | `M5` 仅发射客观事实并将能力目录同步为 **16 项**（新增 `CancelTurn` + `Lookup(ctx, OpKey)`）；`M4` 独占双谓词状态机（补 `SUBMITTING`/`RECONCILING`/`BLOCKED(turn_state_unknown)`/`BLOCKED(redelivery_pending)`），静态端点同步为 **`7 / 8 / 10 / 13`**（`/mcp/v1/operator` 标 Wave 2）。 | 6 大驱动共享 100% 一致的停等、唤醒、截断保护、撤回与协调/盲评工具边界。 |

### 3.2 8 大核心模块（`M0`–`M7`）+ 基础设施层与测试基座精确边界规格

| 模块 / 层 | 独占职责与核心交付件 | 公开契约 / SPI（含端口分类） | 允许依赖 / 严禁越界 |
| :--- | :--- | :--- | :--- |
| **`M0: core-protocol`** | 全平台唯一契约真相源：① `proto/nerv/v1/*.proto`（信封开放 `payload_type` 注册、北向服务、`federation.proto` 含 `SignedIntent`/`Receipt`、`swarm.proto` 含 `prompt_mode`/`role`/`baseline_rev`）、`proto/nerv/v1alpha1/*.proto`、`proto/nerv/holder/v1/*.proto`；② 纯 Protobuf 生成包 **`pkg/nervpb/**`**（零 Connect 依赖，含全仓唯一 `OpResult`、`Principal` 超集、`OpKey`、链式 `event_digest`、带权威段规范 URI）；③ 纯 Go SPI 接口 `pkg/spi/*`（显式标 **`inproc` / `submit` / `consume`**；手写类型仅限 `Handle`/迭代器/回调）；④ `SPEC.md`。Day-1 仅在信封保留 `proof_kind`/`proof_bytes` 占位，不建空壳 `hooks.go` / `biscuit.proto`。 | `proto/nerv/{v1,v1alpha1,holder/v1}`、`pkg/nervpb/**`、`pkg/spi/*`、`SPEC.md` | **严格零重型运行时依赖**（仅 Go stdlib + `google.golang.org/protobuf`）；**严禁**导入 `connectrpc`、`internal/**`、`testkit/**`、NATS 或 SQLite。 |
| **`internal/platform/localstore`**（薄存储适配层） | **零业务逻辑**基础设施层：统一管理 `local-state.db` 生命周期（打开、WAL、`synchronous=FULL`、按模块注册的 Schema 迁移、受限事务调度器、外锚 **`state_generation`** 防旧备份回滚复活已停任务、损坏门禁 `LOCAL_STATE_LOST` 与热备/恢复闸门）。各业务模块在各自包内独占自身表定义与查询，禁止暴露通用 `*sql.Tx` 给业务层越界读写他表。 | `localstore.DB`、受限作用域事务句柄、迁移与恢复闸门接口 | 仅依赖 Go stdlib、SQLite 驱动与 `M0` 错误类型；**严禁导入任何业务模块（`M1`–`M6` / `internal/app`）**。 |
| **`testkit/`**（独立测试基座） | 彻底拆出 `M0` 的跨模块验证与实机仿真基座：① 各实现泳道自维护的确定性 Fakes；② 黑盒合规套件（Driver / Transport / Collab / MCP Tools Golden）；③ 消费脱敏 `testdata/traces/*.jsonl` 的回放器；④ 真实嵌入式 `nats-server` 2.12、双 SQLite、`nerv-holder` 子进程与 **`T1`–`T15`** 混沌/配置差分验收套件 + 单进程与**真实双进程（Hub+Node）`skeleton-e2e`**。 | `testkit/fakes/*`、`testkit/compliance`、`testkit/harness`、`testkit/chaos` | 仅允许在 `*_test.go` 中导入；**严禁**进入任何生产二进制（`cmd/{nervd,nervhub,nervctl}`）依赖闭包。 |
| **`M1: mesh-transport`** | Tailscale 双轨（个人 `User-Owned` / 共享 `Tagged`）+ Headscale HuJSON 生成器（`group:admins`）；嵌入式 **NATS 2.12 JetStream**（Hub Server / Leaf 每节点 subject 过滤持久消费者 / 同 Hub 每 Owner Account；ingress subject 与流 subject 发布 ACL 严格分离；Home 默认 `sync_interval: always`）；`NodeBeacon` 与 P2P 准入校验；定向认证控制消息传输。`--via` 与跨 Operator mTLS 推至 Wave 2/3（Day-1 不建 `via/`、`mtls/` 目录）。 | 实现 `spi.MeshTransport`、`spi.AuthorityLog`（`Append(expectedLast, msg) / Read / Tail`）、`spi.KVStore`、`spi.PeerTransfer`、`spi.ControlBus`（`submit`/`consume`） | 仅依赖 `M0`（`pkg/spi` + `pkg/nervpb`）及自身网络/NATS 三方库；**严禁**横向导入 `M2`–`M6` 或含业务规则。 |
| **`M2: auth-policy`**（**零存储**纯状态机） | **全域零存储纯函数引擎**：`PolicyEngine.Evaluate(snapshot, intent) -> Decision` 与 **`Decide(state, intent) -> events \| reject` / `Apply(state, event) -> state`**（全部 Card / Proposal [绑独立 `signer_set_rev`] / Delegation [`origin_nodes[]`+`target_nodes[]`+展开后 `effective_plan` 摘要] / Revocation [`ACTIVE(e)→DENIED(e+1)`，跨主体新准入在线过权威点] 变更均落 Home 流）；**接收自 `M3` 移入的 `ProfileLoader`**（Owner Profile 白名单含 `prompt_mode`/`role_overrides`/`prompt_append` 并入摘要；**仓库 `nerv.toml` 严禁任何提示词键或路径**）；Plumbing ACL、`envoy` 标志、三档在场等级（Wave 1 `DEVICE_BOUND` 含异机 `nervctl device sign`；本机 UDS 原生权限应答默认关闭，显式 `SESSION_ONLY` 才开）、Egress DLP、`TAINTED` 遥测与预算护栏。 | 实现 `spi.PolicyEngine`（`inproc`）、`spi.ProfileLoader`（`inproc`）、`spi.BudgetGuard`（`inproc`） | 仅依赖 `M0`（`pkg/spi` + `pkg/nervpb`）；**严禁导入 `localstore` 或 SQLite**，严禁反向 I/O 回调或横向导入 `M1`/`M3`–`M6`。 |
| **`M3: collab-engine`** | Single-Writer Home 定序器（基于 `spi.AuthorityLog` 条件写 + ingress subject 隔离 + 永久 `OpKey` 索引与规范 `intent_digest` + 链式 `event_digest` + 内存权威折叠与可重建 `authority-snap.db` + Home 流不变量 `DenyDelete`/`DenyPurge`/无 `MaxAge`/禁 Rollup）；双库收口：**`projection.db`**（零副作用纯投影，水位按 `StreamKey + seq`）+ 经 **`localstore`** 独占 `collab_outbox`（按 `(author_agent, target_scope)` FIFO，`Rejected` 不阻断无依赖后续项）与 `trigger_checkpoint`；**4 宫格信息空间**（Board+Channels / 群内 DM / Private Meeting Room [`free_floor`（含跨群 `grant_direct_link` 两人预设）+ `blind_round`（首交即定 + 失败关闭 `VOID` + 扇出流仅含 `commitment=H(salt\|\|body)` + 正文入 Home 私有非导出托管流 + 揭晓时先写 `room.reveal_body` 再写单条原子 `ctl.room_round_revealed`）；`moderated` 仅留枚举推 Wave 2+] / Project Forum [Wave 1 含 `promote_to_forum`，删除 `blind_commit`；Global Forum 推 Wave 2] + CJK FTS5）；`WorkspaceBinding` & `git update-ref` CAS + Artifact CAS + 一等触发引擎（`Fire` 唯一键 `(Home, rule_id, rule_rev, source_ref \| scheduled_slot)`，`on_stall` 排除 `BLOCKED(awaiting_human)`）。Profile 加载器已移归 `M2`。 | 实现 `spi.CollabEngine`（`submit`/`inproc` 读）、`spi.RefResolver`、`spi.WorkspaceManager`、`spi.TriggerScheduler` | 仅依赖 `M0` 与 `internal/platform/localstore`（经 DI 注入 `M1`/`M2` SPI）；**严禁**耦合 MCP、Harness 进程或 UI。 |
| **`M4: runtime-mcp`** | 适配 MCP `2026-07-28`（默认双栈兼容旧 `initialize`；必填 `ttlMs`/`cacheScope`；路径版本号 `/mcp/v1/...` 冻结字节保旧活会话跨越升级不击穿缓存）的**按角色静态 URL 端点池**：**`/mcp/v1/worker`（7 工具，含 `monitor`）**、**`/mcp/v1/worker-search`（8 工具）**、**`/mcp/v1/gardener`（10 工具，`doc-gardener` 与隔离 `envoy` 绑定此处）**、**`/mcp/v1/gatekeeper`（13 工具：新增 `swarm_ctl` 与 `room_ctl`，保留落两人 `free_floor` Room 预设的 `grant_direct_link`）**；**`/mcp/v1/operator` 推至 Wave 2**（Wave 1 = 任意 Harness + `nervctl --skill`）。极简模型 schema（服务端管覆盖、桥派 `op_id`）+ ≤6 句卫生规则进工具描述 + Turn-0 静态头仅 4–5 行单角色卡（`DeliveryFrame.authority_class: platform \| owner \| peer`）；独占双谓词投递状态机（补 `SUBMITTING`/`RECONCILING`/`BLOCKED(turn_state_unknown)`/`BLOCKED(redelivery_pending)`、唯一 `wait_generation`、`ARMED` 启动先核对原回合、`Bridged` `swarm_park` 有界长轮询）；内置 `Supervisor`、60 秒非续期 `draft_wait` 与单 Agent 窗联锁；经 **`localstore`** 独占 `runtime_delivery` / `runtime_inbox` 及节点本地 **`DISPATCHING` 与 `STOP`** 事务；经 `consume`/`submit` 接发跨进程控制事件（**已删 `spi.ApprovalRouter`**）。 | 实现 `spi.AgentRunner`（`inproc`）、`spi.Supervisor`（`inproc`/`consume`）+ 本地 MCP HTTP/UDS 端点池 | 仅依赖 `M0` 与 `internal/platform/localstore`（经 DI 注入 `M1`/`M2`/`M3`/`M5` SPI）；**严禁**硬编码特定 Harness 参数或读 UI 偏好。 |
| **`M5: harness-drivers`** | 同二进制微型 **`nerv-holder`**（`nervd holder`，**一 Agent 一 holder**，受 `proto/nerv/holder/v1/` 锁定，**5 项极窄职责**：永不停读 stdout/stderr、下行按 `ndjson\|content-length\|raw` 帧对齐落盘淘汰与 `Gap` 报告、上行长度前缀完整帧与写日志 `Lookup(op_key)`、`control_rev` 单附着抢占、启动自检 `setsid`/stdio/忽略 `SIGPIPE`/脱离 cgroup；明确 `conn_epoch` 为 Harness 原生连接代）；**`spi.HarnessDriver` 16 项能力目录**（可按能力组拆小接口，含新增 **`CancelTurn`** 与不依赖 `Handle` 的 **`Lookup(ctx, OpKey)`**，全部副作用方法传 `OpKey` 并返回唯一 `OpResult`；`RequestKey` 绑 `request_digest` 与 `card_rev`）；8 个零互赖驱动子包（Wave 1: `codex`/`opencode`/`acp`/`sdk`；Wave 2: `claude`/`antigravity`/`pi`[含上行桥]/`dsh`[含上行桥]）；显式 `nervctl hooks install`；共用 `srt` / `handoff.json` / 非阻塞 `streamread`。**`driver-herdr-core` 移出核心仓作 Wave 2/3 可选外部驱动**。 | 各子驱动独立注册至 `spi.DriverRegistry`（`inproc`） | 仅依赖 `M0` 与 `internal/drivers/shared/*`；**子驱动间零互相依赖**，严禁导入 `localstore`、NATS、SQLite 或 UI。 |
| **`M6: api-gateway`**（**零存储**） | 100% Headless ConnectRPC 网关（原生 gRPC / gRPC-Web / Connect HTTP-JSON + Server-Streaming，以及独立挂载的 WS/SSE 适配层）；`WhoIs`/`tsidp`/UDS 认证与 `M2` 在场中间件；**零本地存储**（每客户端独立 `seen` 与 Wave 2 `UserPreferenceDoc` 全部经 **`spi.KVStore`** 无状态门面读写）；Wave 1 提供 `WatchMeshSummary` + 分作用域 `EventRef` 屏障 `MissedEvents` 重同步协议；Wave 2 启用 L2 `WatchSurfaceDetail`（`UpdateSurfaceInterest{subscription_id, interest_rev}`）与 `UserPreferenceDoc`；负责 `sdk/{go,ts}`（Wave 0–1 构建产物，Gate W1 起入库）→ `sdk/py`/OpenAPI v3（Wave 2）与独立 `mockserver`。 | 北向 ConnectRPC 服务、`sdk/{go,ts,py}`、Mock Server | 仅依赖 `M0`、`sdk/go` 与 DI 注入的 SPI（含 `spi.KVStore`）；**严禁导入 `localstore`/SQLite**，严禁直操 `M5` 或耦合前端构建链。 |
| **`internal/app`**（组合根） | 承接全部角色进程装配、依赖注入与有序关停：`hub`（`M1+M2+M3+M6`）、`node`（`M1`–`M6` + `localstore`）、`standalone`（单机零仪式自激活，标 `LOCAL_TRUST_ONLY`）、`holder`（在配置/网络/DB 初始化之前最先分流直入 `M5` 受限入口）。使 `cmd/` 全部保持 ≤30 行极薄入口。 | `app.RunHub`、`app.RunNode`、`app.RunStandalone`、`app.RunHolder` | 仅允许 `internal/app` 集中装配 `internal/*`；自身不含业务领域规则。 |
| **`M7: clients/*`** | 7 个仓内物理隔离的多端与宿主插件消费者（`cli-tui`、`web-console` [Wave 1 最小 TCB 确认页 → Wave 2 完整版]、`plugin-antigravity`、`plugin-pi`、`plugin-dsh`、`plugin-claude`、`app-tauri`）与 `@nerv/ui-core`；**`plugin-herdr-app` 移出核心仓作 Wave 2/3 可选伴生**。 | 各端独立构建与分发包 | **零 Go 后端 `internal/*` 导入**；仅消费 `pkg/nervpb` + `sdk/go` 或 `sdk/ts`（及 Wave 2 `sdk/py`）。 |

### 3.3 无环编译依赖与真实跨进程边界 DAG

```mermaid
flowchart TD
    subgraph Base["Contract, Data Model and Verification Base"]
        M0["M0: core-protocol (proto/nerv/{v1,v1alpha1,holder/v1} + pkg/nervpb + pkg/spi [inproc/submit/consume])"]
        LS["internal/platform/localstore (Zero Business Logic: WAL, FULL, Migrations, state_generation, Gate)"]
        TK["testkit/ (Per-Lane Fakes + Compliance Suites + Embedded NATS/SQLite/Holder + T1-T15)"]
        M0 -->|"Test-Only Fixture Base"| TK
    end

    subgraph ParallelCore["Independent Go Core Modules (Zero Cross-Module Lateral Imports)"]
        M1["M1: mesh-transport (Tailscale + Headscale + NATS 2.12 + AuthorityLog + KVStore + ControlBus)"]
        M2["M2: auth-policy (Zero Storage: Pure Evaluate + Decide/Apply + ProfileLoader + Presence/Revoke)"]
        M3["M3: collab-engine (Home Sequencer + authority-snap/projection DB + 4 Spaces + Blind Escrow + Git CAS)"]
        M4["M4: runtime-mcp (MCP 7/8/10/13 + Dual-Predicate FSM + Supervisor + Local DISPATCHING/STOP + draft_wait)"]
        subgraph M5["M5: harness-drivers (1-Agent-1-Holder 5 Duties + 16-Cap SPI + Non-Blocking Read + srt)"]
            D1["Wave 1: driver-codex / driver-opencode / driver-acp / driver-sdk"]
            D2["Wave 2: driver-claude / driver-antigravity / driver-pi (incl. Uplink) / driver-dsh (incl. Uplink)"]
        end
        M6["M6: api-gateway (Zero Storage via KVStore + ConnectRPC + EventRef MissedEvents + Mock Server)"]
    end

    M0 ==> M1
    M0 ==> M2
    M0 ==> M3
    M0 ==> M4
    M0 ==> M5
    M0 ==> M6
    LS ==>|"Scoped Tables Only"| M3
    LS ==>|"Scoped Tables Only"| M4

    subgraph Assembly["Composition Root (internal/app) and Thin Multi-Role Entrypoints (max 30 LOC)"]
        HubProc["nervd hub (alias: nervhub) — Mounts M1 + M2 + M3 + M6 (NO M4/M5)"]
        NodeProc["nervd node / standalone — Mounts M1-M6 + localstore (nervd holder branches first)"]
        HubProc ==>|"M1 Control Events: card.decided, STOP, Fire"| NodeProc
        NodeProc ==>|"M1 submit: card.open, card.result"| HubProc
    end

    M1 ==> HubProc
    M2 ==> HubProc
    M3 ==> HubProc
    M6 ==> HubProc

    M1 ==> NodeProc
    M2 ==> NodeProc
    M3 ==> NodeProc
    M4 ==> NodeProc
    M5 ==> NodeProc
    M6 ==> NodeProc
    LS ==> NodeProc

    subgraph Clients["M7: Decoupled Multi-Surface Clients (Zero internal/* Imports)"]
        W1C["Wave 1: cli-tui (nervctl Golden 4) + web-console (Isolated TCB Confirmation SPA)"]
        W2C["Wave 2: Full web-console + plugin-antigravity + plugin-pi + plugin-dsh + plugin-claude + app-tauri"]
    end

    M6 ==>|"pkg/nervpb + sdk/go + sdk/ts"| W1C
    M6 ==>|"sdk/ts + @nerv/ui-core"| W2C
```

> **架构诚实性读法**：上图清晰分开三条边界——① **编译边界**：`M1`–`M6` 互相零导入，统一共享 `M0`（`pkg/nervpb` + `pkg/spi`）；② **存储边界**：`M2` 与 `M6` 编译期锁定零本地数据库，仅 `M3`/`M4` 经 `internal/platform/localstore` 拥有各自受限表与事务；③ **进程边界**：Hub 进程永不挂载 `M4`/`M5`，Hub↔Node 之间的审批、放置、`STOP` 与 `Fire` 全部经 `M1` 认证控制事件跨进程传递（绝不伪造进程内 DI），并由 Gate W0 双进程 `skeleton-e2e` 实测证真。

---

## 四、Go + TS 模块化 Monorepo 目录结构草案（v3.2.1 目标节点可直接初始化）

以下仓库骨架已清除全部 Day-1 僵尸目录（`via`、`mtls`、`herdr`、`hooks.go`、`biscuit.proto`、`plugin-herdr-app`），统一了 `buf` v2 路径与单一数据模型 `pkg/nervpb`，可直接配合 [05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md](./05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md) 的初始化脚本在目标节点零报错落地。

### 4.1 完整目录树

```text
nerv/
├── LICENSE                                 # Apache License 2.0
├── README.md
├── SPEC.md                                 # 语言无关系统规范与不变量真相源（轨迹驱动更新）
├── Makefile / Taskfile.yml                 # 统一构建、buf 校验、depguard G1-G6、T1-T15 混沌测试入口
├── go.mod                                  # Go 单一主模块（由显式必填 NERV_GO_MODULE 初始化）
├── go.sum
├── buf.yaml                                # Buf v2：lint STANDARD + breaking.ignore_unstable_packages: true
├── buf.gen.yaml                            # 纯消息生成至 pkg/nervpb/**；Connect 桩至 sdk/go；TS 至 sdk/ts
├── pnpm-workspace.yaml                     # M7 前端与 TS SDK/Uplink 独立 workspace
├── .golangci.yml                           # 强制 depguard G1-G6 无环边界 + 协议读禁用 bufio.Scanner
├── .github/
│   ├── CODEOWNERS                          # 7 条并行开发泳道 + 独立 V 验证 1:1 映射
│   └── workflows/                          # 分模块矩阵 CI（buf / depguard G1-G6 / skeleton-e2e / T1-T15）
│
├── docs/
│   └── rfcs/                               # Wave 2/3 前置设计 RFC（如 --via 信任契约、跨 Operator mTLS、Biscuit）
│
├── proto/                                  # [M0] 唯一北向、跨进程控制与 holder IPC Protobuf 契约源码
│   └── nerv/
│       ├── v1/                             # 稳定核心契约（Gate W0 / Pre 证据后锁定 buf breaking）
│       │   ├── envelope.proto              # 开放 payload_type 注册、StreamKey、EventRef、Principal、OpKey、OpResult、event_digest、required_features[]、proof_kind/proof_bytes
│       │   ├── mesh.proto                  # Node, NodeBeacon, PresenceTier, Delegation (origin_nodes[]/target_nodes[])
│       │   ├── swarm.proto                 # Project, Swarm, Agent (prompt_mode/role/baseline_rev), WorkspaceBinding, EmergencyStop
│       │   ├── collab.proto                # Board, Channel, DM, MeetingRoom (free_floor/blind_round; moderated enum), ProjectForum, Artifact, Lease, PublishRef
│       │   ├── collab_events.proto         # M3 协作领域事件（经开放 payload_type 注册，避免单文件瓶颈）
│       │   ├── policy_events.proto         # M2 零存储纯状态机领域事件（Card/Proposal/Delegation/Revocation）
│       │   ├── inbox.proto                 # AttentionInbox, PendingConfirmationCard, NativePermissionCard, RequestKey
│       │   ├── stream.proto                # L1 WatchMeshSummary, MissedEvents (per-scope EventRef barriers), UpdateDraft
│       │   ├── diagnostic.proto            # LookupOperation(OpKey), ExplainAgent, BucketedCacheMetrics, Capabilities
│       │   └── federation.proto            # FederationService (Propose/SignProposal/Delegation/RevokePeer) + SignedIntent/Receipt 消息体
│       ├── v1alpha1/                       # 未晋升/Wave 2-3 演进契约（ignore_unstable_packages: true；无 biscuit.proto）
│       │   ├── preference.proto            # Wave 2 UserPreferenceDoc (via spi.KVStore)
│       │   ├── surface_detail.proto        # Wave 2 L2 WatchSurfaceDetail + UpdateSurfaceInterest(subscription_id, interest_rev)
│       │   ├── global_forum.proto          # Wave 2 Global Forum（已删除 blind_commit）
│       │   └── federation_mtls.proto       # Wave 3 跨 Operator App-Gateway mTLS 监听服务
│       └── holder/
│           └── v1/
│               └── holder.proto            # 独立最严锁定：nerv-holder 长度前缀 IPC 帧（上行写日志 + 下行帧环与 Gap）
│
├── pkg/                                    # [M0] 零重型运行时依赖公开 Go 契约包
│   ├── nervpb/                             # buf 自动生成的纯 Protobuf 消息（out: pkg/nervpb + paths=source_relative，零 Connect 依赖，M0-M6 均可导入）
│   │   └── nerv/
│   │       ├── v1/
│   │       ├── v1alpha1/
│   │       └── holder/v1/
│   └── spi/                                # 纯 Go SPI 接口（显式标注 inproc / submit / consume；无 ApprovalRouter/EventStream/hooks.go）
│       ├── types.go                        # 规范 URI 解析、不可变键、Handle、迭代器、回调（直接复用 *nervpb.OpResult/Envelope）
│       ├── transport.go                    # MeshTransport, AuthorityLog{Append(expectedLast, msg), Read, Tail}, KVStore, PeerTransfer, ControlBus
│       ├── policy.go                       # PolicyEngine (inproc: Evaluate + Decide/Apply), ProfileLoader (inproc), BudgetGuard
│       ├── collab.go                       # CollabEngine, RefResolver, WorkspaceManager, TriggerScheduler
│       ├── runtime.go                      # AgentRunner, Supervisor, DeliveryFrame (authority_class: platform|owner|peer)
│       └── driver.go                       # HarnessDriver 16 项能力目录（可组合子接口，含 CancelTurn 与 Lookup(ctx, OpKey)）
│
├── sdk/                                    # [M6 产线自动生成；Wave 0-1 构建期产出不入库，Gate W1 起入库并验零漂移]
│   ├── go/                                 # connect-go 客户端/服务端桩（仅 M6 与 clients/cli-tui 导入）[Wave 0-1]
│   ├── ts/                                 # @nerv/sdk-ts (connect-es)（供全部 TS 客户端与插件消费）[Wave 0-1]
│   └── py/                                 # nerv-sdk (connect-py) + openapi/v3.yaml [Wave 2]
│
├── testkit/                                # [独立测试基座 — 仅 *_test.go 引用，严禁进生产闭包]
│   ├── fakes/                              # 按真实实现泳道归属维护（transport/ 归 B1、collab/ 归 B2、policy/ 归 C、runtime/ 归 D1、driver/ 归 D2）
│   ├── compliance/                         # 黑盒契约合规套件（Driver / Transport / Collab / MCP 7-8-10-13 Golden）
│   ├── harness/                            # 真实嵌入式 nats-server 2.12、双 SQLite、nerv-holder 子进程夹具
│   └── chaos/                              # T1-T15 故障注入、配置差分与单/双进程 skeleton-e2e 套件
│
├── testdata/
│   └── traces/                             # 仅存脱敏后 Golden 样本（原权限帧留仓外受限区；路径含 OS/模式/运行号 + CI 脱敏扫描）
│       ├── harnesses/                      # codex / opencode / acp / claude / agy / pi / dsh / mcp-client / srt-nesting *.jsonl
│       ├── nats/                           # sync_interval: always / Expected-Last-Seq / Mirror 实测轨迹
│       └── mcp/                            # 7/8/10/13 端点 tools/list 与角色卡 Golden SHA-256 基线
│
├── internal/                               # [私有 Go 实现，M1-M6 间零横向 import！]
│   ├── platform/
│   │   └── localstore/                     # [零业务薄存储适配层] 连接、WAL、FULL、迁移注册、受限事务、state_generation、损坏与恢复闸门
│   ├── app/                                # [组合根] 多角色装配（hub / node / standalone / holder）与有序关停
│   ├── mesh/                               # [M1: mesh-transport]（已清 Day-1 空壳 via/ 与 mtls/）
│   │   ├── tailscale/                      # 双轨 User-Owned/Tagged、LocalAPI、tsnet、WatchIPNBus
│   │   ├── headscale/                      # Deny-by-Default HuJSON 策略生成器（group:admins）
│   │   ├── nats/                           # 嵌入式 NATS 2.12 JetStream、AuthorityLog、KVStore、ControlBus、ingress ACL
│   │   └── beacon/                         # NodeBeacon 发现、状态代与 P2P 准入校验
│   ├── policy/                             # [M2: auth-policy — 零存储纯状态机]（已接收 profile/，已清 hooks/ 空壳）
│   │   ├── evaluator/                      # 纯函数 PolicyEngine.Evaluate(snapshot, intent)
│   │   ├── acl/                            # Plumbing ACL、envoy 标志、两人 Room 预设 grant_direct_link
│   │   ├── proposal/                       # 纯 Decide/Apply 多签引擎（独立 signer_set_rev）
│   │   ├── inbox/                          # 纯 Decide/Apply Attention Inbox、后端确定性渲染 action_digest、Card 状态机
│   │   ├── presence/                       # VERIFIED / DEVICE_BOUND / SESSION_ONLY + SSH Device-Code + Delegation
│   │   ├── revoke/                         # 纯 Decide/Apply ACTIVE(e)->DENIED(e+1) 提交线与可重试清理
│   │   ├── profile/                        # [自 M3 移入] Owner Profile 白名单解析与摘要钉扎（仓库 nerv.toml 禁提示词键）
│   │   └── dlp/                            # Egress DLP、TAINTED 遥测与预算护栏
│   ├── collab/                             # [M3: collab-engine]
│   │   ├── authority/                      # Home 单写定序循环、永久 OpKey 账本、内存权威折叠 + 可重建 authority-snap.db、Lookup
│   │   ├── store/                          # projection.db（零副作用投影，StreamKey+seq）+ localstore 受限表（collab_outbox / trigger_checkpoint）
│   │   ├── spaces/                         # 4 宫格：board / dm / room (free_floor + blind_round 私有托管与原子揭晓) / forum (CJK FTS5)
│   │   ├── workspace/                      # WorkspaceBinding 元数据 & 受管集成点 git update-ref CAS 租约
│   │   ├── artifact/                       # Artifact CAS + 触发器字节可达门禁 + git bundle / Scoped Snapshot
│   │   └── trigger/                        # 一等 cron / on_event / on_artifact / on_idle / on_stall（排除 awaiting_human）
│   ├── runtime/                            # [M4: runtime-mcp]
│   │   ├── mcp/                            # MCP 2026-07-28 双栈分角色静态 URL 端点池（7/8/10/13；/mcp/v1/operator 推 Wave 2）
│   │   ├── refget/                         # 统一只读 ref_get(uri) 解析与边界校验
│   │   ├── delivery/                       # 双谓词状态机（含 SUBMITTING/RECONCILING）、swarm_park、DeliveryFrame、60s draft_wait、localstore 受限表
│   │   ├── supervisor/                     # Supervisor 子模块：生命周期、放置、desired_state、本地 DISPATCHING/STOP、ControlBus 消费
│   │   └── interlock/                      # Layer A 单 Agent 窗回路联锁与因果深度限流
│   ├── drivers/                            # [M5: harness-drivers]（已清 Day-1 空壳 herdr/ 与 osc7501/）
│   │   ├── shared/                         # 驱动私有共用层：holder/（5 项职责）、srt/、handoff/、streamread/、hooks/（显式 opt-in）
│   │   ├── codex/                          # driver-codex (codex app-server + codex-acp) [Wave 0/1 Ref]
│   │   ├── opencode/                       # driver-opencode (opencode serve + Adopt Exclusive) [Wave 1 Ref]
│   │   ├── acp/                            # driver-acp (通用 Zed ACP + acpx 队列) [Wave 1 Generic]
│   │   ├── sdk/                            # driver-sdk (Py/TS Worker SDK + tmux 兜底) [Wave 1/2]
│   │   ├── claude/                         # driver-claude (stream-json + claude-agent-acp) [Wave 2]
│   │   ├── antigravity/                    # driver-antigravity (agy acp + ConversationService) [Wave 2]
│   │   ├── pi/                             # driver-pi (pi --mode rpc + uplink/ Native TS 工具桥) [Wave 2]
│   │   └── dsh/                            # driver-dsh (dsh --profile acp + uplink/ Cordis 工具桥) [Wave 2]
│   └── gateway/                            # [M6: api-gateway — 零存储]
│       ├── server/                         # ConnectRPC net/http 服务、独立 WS/SSE 适配层、WhoIs/tsidp/UDS 认证中间件
│       ├── handlers/                       # Mesh/Swarm/Collab/Inbox/Diagnostic(LookupOperation)/Federation RPC 处理器
│       ├── streaming/                      # L1 WatchMeshSummary + EventRef 屏障 MissedEvents（L2 WatchSurfaceDetail Wave 2）
│       ├── prefs/                          # 经 spi.KVStore 的极薄无状态门面（每端 seen + Wave 2 UserPreferenceDoc）
│       └── mockserver/                     # 基于 M0 契约的独立 Mock Server（供 M7 零等待并行开发）
│
├── cmd/                                    # [极薄入口层 — 每个 main.go <=30 行，严禁业务逻辑]
│   ├── nervd/                              # 单二进制多角色入口（hub | node | standalone | holder | connect；holder 最先分流）
│   ├── nervhub/                            # 极薄别名入口（直接委托 internal/app.RunHub，等同 nervd hub）
│   ├── nervctl/                            # 极薄 CLI 入口（仅调用 clients/cli-tui，严禁 import internal/*）
│   └── probe/                              # 非发行隔离探针运行器（供 Pre-Wave-0 与诊断使用，排除出生产构建闭包）
│
└── clients/                                # [M7: 100% 解耦多端与宿主插件消费者，零 Go internal/* 依赖；已清 plugin-herdr-app/]
    ├── cli-tui/                            # Go CLI + Bubble Tea TUI（仅 import pkg/nervpb + sdk/go；黄金四命令 + --skill）
    ├── packages/
    │   └── ui-core/                        # @nerv/ui-core：单命令总线、EventRef 屏障 MissedEvents 重同步机、Inbox 视图模型
    ├── web-console/                        # React/TS SPA（Wave 1 独立路由最小 TCB 确认页 -> Wave 2 完整控制台）
    ├── plugin-antigravity/                 # Antigravity SEP-1865 MCP App（aux_pane + global）
    ├── plugin-pi/                          # Pi Native TS Extension UI 抽屉（工具桥在 internal/drivers/pi/uplink/）
    ├── plugin-dsh/                         # DeepSeek Harness Cordis UI 面板（工具桥在 internal/drivers/dsh/uplink/）
    ├── plugin-claude/                      # Claude Code / VS Code / Zed 扩展
    └── app-tauri/                          # 桌面 / 移动端原生壳（含 DEVICE_BOUND 安全密钥库）[Wave 2]
```

### 4.2 `go.mod` / `depguard`（G1–G6）与 `pnpm-workspace.yaml` 刚性边界规则

仓库初始化首日即通过 `.golangci.yml` 与 CI 静态门禁将模块、存储与进程三条边界焊死。所有 Go `depguard` 规则均**限定约束仓内横向依赖与显式按域禁用列表**（精准拦截越层导入，绝不误伤各模块合法的第三方依赖，如 `M1` 嵌入式 `nats-server`/Tailscale 或 `M6` `connectrpc`）：

1. **Go `depguard` 静态架构门禁（Rule G1–G6，写入 `.golangci.yml`）**：
   - **Rule G1（`M0` 绝对纯净 + 放行纯 Protobuf 单一模型）**：
     - `pkg/nervpb/**` 仅允许导入 Go 标准库与 `google.golang.org/protobuf/**`（严禁导入 `connectrpc.com/connect` 或任何 `internal/**`）；
     - `pkg/spi/**` 仅允许导入 Go 标准库、`google.golang.org/protobuf/**` 与 **`pkg/nervpb/**`**；任何对 `internal/**`、`sdk/**`、`testkit/**`、`nats-server` 或 SQLite 的导入直接阻断 CI。
   - **Rule G2（`M1`–`M6` 零仓内横向耦合 + 全域放行 `pkg/nervpb/**`）**：
     - `internal/{mesh,policy,collab,runtime,drivers,gateway}` 之间**严禁任何仓内互相导入**；
     - `M1`–`M6` 均可导入 `pkg/spi/**`、**`pkg/nervpb/**`**、自身子包及该域获准的第三方库（`internal/gateway` 额外允许导入 `sdk/go/**` 的 Connect 桩；`M5` 显式禁用 NATS 与 SQLite）；
     - `testkit/**` 仅允许出现在 `*_test.go` 文件中，严禁进入任何生产二进制依赖闭包。
   - **Rule G3（`M5` 驱动子包零串扰）**：
     - `internal/drivers/<name>/**` 仓内仅允许导入 `pkg/spi/**`、`pkg/nervpb/**` 与 `internal/drivers/shared/**`；严禁导入任何兄弟驱动目录、`internal/platform/localstore`、NATS 或 SQLite。
   - **Rule G4（Headless 铁律与极薄组合根自证）**：
     - `clients/cli-tui/**` 与 `cmd/nervctl/**` **严禁导入任何 `internal/**` 包**，强制 100% 经 `pkg/nervpb/**` + `sdk/go/**` 走北向契约；
     - 唯有 **`internal/app/**`** 可按角色跨模块装配 `internal/*`；`cmd/nervd/**` 与 `cmd/nervhub/**` 仅允许导入 `internal/app/**`（保持 ≤30 行极薄入口）；`cmd/probe/**` 严禁被任何发行二进制导入。
   - **Rule G5（协议读循环与 SQLite 底层隔离）**：
     - `internal/drivers/**` 与 `internal/mesh/**` 严禁在协议帧读取路径使用存在 64KB 截断陷阱的 `bufio.Scanner`（通过专用 `internal/drivers/shared/streamread` 包 + AST 静态规则 + 大帧单测联合检验）；
     - SQLite 底层驱动（`modernc.org/sqlite` 或 CGO CJK FTS5 适配器）仅允许在 `internal/platform/localstore/**` 与 `internal/collab/store/**`（`projection.db`）导入，对外严禁泄露通用 `*sql.Tx` 或原始驱动符号。
   - **Rule G6（`internal/platform/localstore` 放行与 `M2`/`M6` 零存储编译期锁死）**：
     - 放行 `internal/collab/**`（`M3`）、`internal/runtime/**`（`M4`）与 `internal/app/**` 导入 **`internal/platform/localstore`**；
     - 反向隔离：**`internal/platform/localstore` 严禁导入任何业务模块**（`internal/{mesh,policy,collab,runtime,drivers,gateway,app}`），确保 100% 零业务逻辑；
     - 零存储编译期强制：**`internal/policy/**`（`M2`）与 `internal/gateway/**`（`M6`）严禁导入 `internal/platform/localstore` 或任何 SQLite 驱动**。

2. **TypeScript `pnpm-workspace.yaml` 边界与生成物策略**：

```yaml
packages:
  - "sdk/ts"
  - "clients/packages/*"
  - "clients/web-console"
  - "clients/plugin-*"
  - "clients/app-tauri"
  # Wave 2 启用 Pi / dsh 上行桥后纳入：
  # - "internal/drivers/pi/uplink"
  # - "internal/drivers/dsh/uplink"
```

   - 所有 `clients/*` 子包通过 workspace 协议仅声明依赖 `"@nerv/sdk-ts": "workspace:*"`（Wave 2 控制台及插件另依 `"@nerv/ui-core": "workspace:*"`；Wave 1 TCB 确认页路由不依赖 UI 偏好或命令总线）；
   - 严禁任何 `clients/*` 包以相对路径引用 `internal/*` 或绕过 `sdk/ts` 直碰后端实现；
   - **Wave 0–1 构建产物策略**：在 Wave 0–1 期间，`sdk/go` 与 `sdk/ts` 由 `buf generate` 在构建/CI 期自动生成（不提交入库，消除 7 泳道合并冲突）；自 **Gate W1** 冻结起正式提交入库并启用 CI `git diff sdk/` 零手工漂移检查；
   - 每个客户端包拥有独立 `build` / `typecheck` / `test` 脚本（`pnpm --filter <pkg> test`），互不拖慢。

### 4.3 7 条并行泳道 + 独立 V 验证与 `CODEOWNERS` 施工指南

为彻底消除旧版 Lane B（混杂组网与定序）与 Lane D（压满 holder、运行时、MCP 与多驱动）的串行过载，v3.2.1 将并行研发精准拆分为 **7 条并行开发泳道（`A / B1 / B2 / C / D1 / D2 / E`）+ 独立 `V` 验证泳道**，与 [05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md](./05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md) 100% 对齐：

| 泳道代号 | 独占代码目录与所有权 | 自维护 Fake / 关键交付边界 |
| :---: | :--- | :--- |
| **Lane A**（Contract & Anchor） | `SPEC.md`、`proto/nerv/{v1/envelope.proto,holder/v1/*}`、`pkg/nervpb/`、`pkg/spi/`、`buf*.yaml`、`testkit/compliance/`、`testkit/chaos/`、`cmd/probe/` 框架、`docs/rfcs/` | 维护合规套件框架与混沌编排器（不替其他泳道写 Fake）；领域事件文件（`collab_events.proto`/`policy_events.proto`）允许对应领域 owner 与 `@nerv-lane-a` 任一审批。 |
| **Lane B1**（Mesh & Transport） | `internal/mesh/` | **自维护 `testkit/fakes/transport/`**；交付嵌入式 NATS 2.12、`AuthorityLog`、`KVStore`、`ControlBus`、ingress ACL、Tailscale/Headscale 与 `NodeBeacon`。 |
| **Lane B2**（Collab & Localstore） | `internal/collab/`、`internal/platform/localstore/` | **自维护 `testkit/fakes/collab/`**；交付 `localstore` 基础设施与迁移底座、Home 定序器、`authority-snap.db`/`projection.db`、4 宫格（含 `blind_round` 私有托管与原子揭晓）、Git CAS、Artifact 与触发器。 |
| **Lane C**（Policy Pure Engine） | `internal/policy/` | **自维护 `testkit/fakes/policy/`**；交付零存储纯 `Evaluate`/`Decide`/`Apply`、Card/Proposal/Delegation/Revocation、移入的 `ProfileLoader`、DLP 与在场验证。 |
| **Lane D1**（Runtime & MCP） | `internal/runtime/` | **自维护 `testkit/fakes/runtime/`**；交付 `7 / 8 / 10 / 13` 静态分角色 MCP 端点池（含工具描述卫生句与 Turn-0 角色卡）、双谓词状态机、`swarm_park`、`Supervisor`、60 秒 `draft_wait`、本地 `DISPATCHING`/`STOP` 事务与回路联锁。 |
| **Lane D2**（Drivers & Holder） | `internal/drivers/shared/`、`internal/drivers/{codex,opencode,acp,sdk}/`（Wave 2 按 `claude`/`antigravity`/`pi`/`dsh` 子目录进一步并行） | **自维护 `testkit/fakes/driver/`**；交付 5 项职责 `nerv-holder`、16 项能力 `HarnessDriver`（含 `CancelTurn` + `Lookup(ctx, OpKey)`）、`streamread` 与 Wave 0/1 参考驱动。 |
| **Lane E**（Gateway, App & Clients） | `internal/gateway/`、`internal/app/`、`cmd/{nervd,nervhub,nervctl}/`、`sdk/` 生成产线、`clients/*` | 交付零存储 ConnectRPC 网关（经 `KVStore`）、`EventRef` 屏障重同步、独立 `mockserver`、多角色组合根、Wave 1 `nervctl` 黄金四命令与隔离路由 TCB Web 确认页 → Wave 2 完整端矩阵。 |
| **Lane V**（Independent Verify） | 只读产品代码；独占独立端到端验收与负测场景（`testkit/chaos/acceptance_*`、`testdata/traces/` 审查） | 独立运行 `depguard` G1–G6 越界反例、`buf breaking`、单进程 `standalone` + **真实双进程（Hub+Node）`skeleton-e2e`**、`T1`–`T15` 混沌与配置差分门禁，核验「Fake 通过而 Real 失败 = 0」。 |

```text
# .github/CODEOWNERS — 7 条并行泳道 + 独立 V 验证 1:1 物理映射
/SPEC.md                                @nerv-lane-a
/buf.yaml                               @nerv-lane-a
/buf.gen.yaml                           @nerv-lane-a
/docs/rfcs/                             @nerv-lane-a
/proto/nerv/v1/envelope.proto           @nerv-lane-a
/proto/nerv/holder/v1/                  @nerv-lane-a @nerv-lane-d2
/proto/nerv/v1/collab*.proto            @nerv-lane-a @nerv-lane-b2
/proto/nerv/v1/policy*.proto            @nerv-lane-a @nerv-lane-c
/proto/nerv/                            @nerv-lane-a
/pkg/nervpb/                            @nerv-lane-a
/pkg/spi/                               @nerv-lane-a
/cmd/probe/                             @nerv-lane-a

/testkit/compliance/                    @nerv-lane-a
/testkit/harness/                       @nerv-lane-a
/testkit/chaos/                         @nerv-lane-a @nerv-lane-v
/testdata/traces/                       @nerv-lane-v

/internal/mesh/                         @nerv-lane-b1
/testkit/fakes/transport/               @nerv-lane-b1

/internal/collab/                       @nerv-lane-b2
/internal/platform/localstore/          @nerv-lane-b2
/testkit/fakes/collab/                  @nerv-lane-b2

/internal/policy/                       @nerv-lane-c
/testkit/fakes/policy/                  @nerv-lane-c

/internal/runtime/                      @nerv-lane-d1
/testkit/fakes/runtime/                 @nerv-lane-d1

/internal/drivers/shared/               @nerv-lane-d2
/internal/drivers/codex/                @nerv-lane-d2
/internal/drivers/opencode/             @nerv-lane-d2
/internal/drivers/acp/                  @nerv-lane-d2
/internal/drivers/sdk/                  @nerv-lane-d2
/internal/drivers/claude/               @nerv-driver-claude
/internal/drivers/antigravity/          @nerv-driver-antigravity
/internal/drivers/pi/                   @nerv-driver-pi
/internal/drivers/dsh/                  @nerv-driver-dsh
/testkit/fakes/driver/                  @nerv-lane-d2

/internal/gateway/                      @nerv-lane-e
/internal/app/                          @nerv-lane-e
/cmd/nervd/                             @nerv-lane-e
/cmd/nervhub/                           @nerv-lane-e
/cmd/nervctl/                           @nerv-lane-e
/sdk/                                   @nerv-lane-e @nerv-lane-a
/clients/cli-tui/                       @nerv-lane-e
/clients/packages/ui-core/              @nerv-lane-e
/clients/web-console/                   @nerv-lane-e
/clients/plugin-antigravity/            @nerv-plugin-antigravity
/clients/plugin-pi/                     @nerv-plugin-pi
/clients/plugin-dsh/                    @nerv-plugin-dsh
/clients/plugin-claude/                 @nerv-plugin-claude
/clients/app-tauri/                     @nerv-client-tauri
```

**面向 Coding Swarm 的并行协作四条纪律**：
1. **单泳道独占目录与独立 Worktree**：每名编码 Agent 仅认领一个独占目录泳道（例如 `B1` 独占 `internal/mesh/` + `testkit/fakes/transport/`，`D1` 独占 `internal/runtime/` + `testkit/fakes/runtime/`），配合受管 `git update-ref` 或独立分支合入，从物理上消灭编辑冲突。
2. **契约分级演进与生成物零冲突**：
   - 外部适配契约（`HarnessDriver`、`MeshTransport`）变更须附带 Pre-Wave-0 脱敏探针轨迹；`nerv` 原生契约在 Gate W0 锁定前允许领域 owner 经开放 `payload_type` 事件文件增量演进，Gate W0 锁定后统一经 `buf lint` + `buf breaking`（豁免 `v1alpha1`）合入；
   - **Wave 0–1 期间 `sdk/go` 与 `sdk/ts` 为构建期产出（不入 Git）**，避免多泳道争抢生成文件；自 **Gate W1** 起入库并由 CI 强制 `git diff sdk/` 零漂移。
3. **实现泳道自维护 Fake + 双进程 `skeleton-e2e` 验真**：各实现泳道以通过 `testkit/compliance/` 黑盒套件、本模块 `go test -race` 及「Fake 通过而 Real 失败 = 0」为交付门槛；Wave 0 收官门 **Gate W0** 强制运行单进程 `standalone` 与**真实双进程（Hub + Node）`skeleton-e2e`**（含至少一张跨进程权限卡决定与回送，严禁进程内直调替身）；前端与插件泳道可提前针对 `internal/gateway/mockserver` 完成 `EventRef` 屏障重同步与 TCB 隔离单测。
4. **独立 Verifier（Lane V）守住架构与安全红线**：装配与合并前，由独立异构验证泳道 `Lane V` 统一执行 `golangci-lint`（核验 `depguard` G1–G6 与越界反例）、`buf breaking`、双进程 `skeleton-e2e` 以及 `T1`–`T15` 混沌故障注入与零套壳配置差分门禁（详细步骤与判据见 [05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md](./05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md)）。
