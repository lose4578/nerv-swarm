# 01 — `nerv` v3.2.1 核心实体、协议契约、Zero-Split-Brain 存储与 4 宫格通信体系

> **文档角色**：`nerv` v3.2.1 终版架构交付包 — Document 01（覆盖 `M0: core-protocol` 协议底座、`M1: mesh-transport` 存储/域契约与 `M3: collab-engine` 权威定序与协作引擎）  
> **项目 / 技术栈 / 许可**：**`nerv`**（单二进制多角色 `nervd`：`hub | node | standalone | holder | connect`，保留 `nervhub` 为 `nervd hub` 别名；独立客户端 `nervctl`；配置：`nerv.toml`） ｜ **Go（`M1`–`M6`）+ TypeScript（`M7`）** ｜ **Apache 2.0**  
> **配套交付文档**：
> - [00-INDEX-AND-OVERVIEW.md](./00-INDEX-AND-OVERVIEW.md)（架构总览、D1–D12 决策总账、四级波次边界与 v3.2.1 锁定契约索引）
> - [02-HARNESS-RUNTIME-AND-MCP.md](./02-HARNESS-RUNTIME-AND-MCP.md)（零行为套壳 × 5 职责 `nerv-holder`、16 项能力原生驱动、MCP `2026-07-28` 分角色端点 `7/8/10/13` 与双谓词唤醒状态机）
> - [03-SECURITY-FEDERATION-AND-HUMAN-UX.md](./03-SECURITY-FEDERATION-AND-HUMAN-UX.md)（本地信任边界、节点级 `Delegation`、三档物理在场签字、应用网关 mTLS 联邦与双轨人机交互）
> - [04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md](./04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md)（Headless ConnectRPC 北向网关、`M0`–`M7` + `internal/platform/localstore` + `testkit/` 无环模块边界与 7 泳道并行计划）
> - [05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md](./05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md)（Pre-Wave-0 实机探针手册、分波次交付计划与 `T1`–`T15` 可证伪混沌验收矩阵）
>
> **v3.2 → v3.2.1 终版收敛变更摘要**：在 v3.2 五大稳态主干（四级故障证据域、物理双 SQLite、双谓词投递机、单向审批语义、单写定序与撤权提交线）基础上，本版完整合入双模型两轮交叉辩论全部 `01` 补丁（`[A3]` / `[B1]` / `[B9]` / `[C-8]` / `[B5]` / `[C-9 & FA-11]`）与用户拍板裁决（`T-1`–`T-4`）：① 统一 `proto/nerv/v1/envelope.proto`（另配 `proto/nerv/v1alpha1/` 与 `proto/nerv/holder/v1/`），冻结唯一超集 `Principal`、`OpKey`、全语义 `intent_digest`、链式 `event_digest = H(prev_digest || canonical(event))`、带权威段的 `scope_ref` / `event_ref` URI 及文末唯一规范枚举与错误码附录；② 落定 `M2` 零存储纯 `Decide/Apply` 状态机（控制决定统一写入 Home 流，节点侧 `DISPATCHING` / `STOP` 经 `internal/platform/localstore` 写 `local-state.db`）与 `M6` 零存储经 `spi.KVStore`；③ 补全单写者流入口 ACL、Leaf per-node subject 过滤持久消费者、Home 默认 `sync_interval: always`、流防裁切不变量、`authority-snap.db`、`(author_agent, target_scope)` 窄 FIFO Outbox、`local-state.db` 外锚 `state_generation` 及迁移封存序号 `120/121/122`；④ 特性化 `ScopeConfig` 与 v1 白名单预设，将跨群 `grant_direct_link` 统一为 2 人 `free_floor` Room 预设，删除论坛 `blind_commit`，`promote_to_forum` 纳入 Wave 1，重写 `blind_round` 私有托管 + 原子两步揭晓契约与三句诚实安全边界；⑤ 结构化 `on_stall` 判据（排除 `BLOCKED(awaiting_human)` 与进行中盲评轮）、固定 `Fire` 四元组唯一键与先落 `Fire` 再推位点，并明确无 `@mention` 的人类共享聊天绝不触发 Agent 唤醒；⑥ 同步锁定 Wave 2/3 延后项（`--via`、`driver-herdr-core`/`plugin-herdr-app`、`moderated` 持麦、`UserPreferenceDoc`、L2 `SurfaceInterest`、完整 `Human Takeover`、`/mcp/v1/operator`）。

---

## 1. 4 粒度正交实体与统一寻址（`Project → Swarm → Agent` × `Owner → Node` + `WorkspaceBinding`）

为防止实体膨胀与“逻辑项目 / 物理机器相互嵌套”的结构性悖论，`nerv` 内核（`M0`–`M6`）永久锁定 **4 个核心一等层级实体 + 2 条正交轴**，严禁引入 `Workspace` / `Pod` / `Cell` / `Cluster` / `Tab` / `Pane` 等额外组织层或 UI 呈现概念（将全部布局概念逐出内核；外部客户端布局偏好 `UserPreferenceDoc` 延至 Wave 2 经 `spi.KVStore` 自治，见 `04`）。

### 1.1 双正交实体契约表

| 正交轴 | 实体 | 权威定位与唯一边界 | 生命周期与关键属性 | 明确边界（不是什么） |
| :--- | :--- | :--- | :--- | :--- |
| **逻辑协作轴（3 级树）** | **`Project`** | 最高层逻辑协作域与知识边界；可单人私有，亦可双边联邦共建。 | 拥有唯一 `project_id`、项目级公共论坛作用域（`FORUM_PROJECT`）、下属多个 `Swarm` 与关联仓库目录。 | 不是物理机器集合；一个 `Project` 常横跨笔记本、Linux GPU 机与联邦伙伴节点。 |
| **逻辑协作轴（3 级树）** | **`Swarm`** | 隶属单个 `Project` 的自治任务执行群。 | 1:1 绑定唯一 Home JetStream Stream（承载 Board、Channels、群内 DM 与群控决定）、可配多签的 `SwarmBrief{rev}`、以及 `envoy` 门禁角色标志。 | 不承载跨项目杂音；不做无边界自由圆桌（`shared_roundtable` 产品模式已删除，由多签 `Propose` + 自由 `@mention` / `Room` 替代）。 |
| **逻辑协作轴（3 级树）** | **`Agent`** | `Swarm` 内的具体执行单元（6 大一等原生 Harness 或自定义 Worker）。 | 携带不可变出生属性 `trust_tier`（不可运行时升级）、静态角色工具面（`7 / 8 / 10 / 13`：Focus Worker 与 `monitor` 7 工具 / Worker-Search 8 工具 / `doc-gardener` 与独立隔离 `envoy` 10 工具 / Gatekeeper 13 工具含 `swarm_ctl` 与 `room_ctl`；`/mcp/v1/operator` 推至 Wave 2）、运行时 `(owner_id, node_id)` 与可选 `WorkspaceBinding`。 | 语义运行态（`turn_open` / `quiescent` / `offline` 等）与展示元数据（label、TTL `$token`）严格分离，展示字段永不反向触发调度状态机（`seen` 亦移出调度状态机）。 |
| **物理主权轴（2 级树）** | **`Owner`** | 具备独立主权、凭据与算力账单的人类主体。 | 以密码学不可变 `Principal` 标识（不把可变 Tailscale LoginName 当永久主键）；拥有独立 `Attention Inbox`、Personal Operator 委托与节点主权。 | `Owner` 的设备网络身份（`WhoIs`）不等于物理人类实时在场（详见 `03`）。 |
| **物理主权轴（2 级树）** | **`Node`** | 运行单二进制多角色 `nervd`（`hub \| node \| standalone \| holder \| connect`，`nervhub` 为 `nervd hub` 别名）、承载本地 Harness 进程、嵌入式 NATS Leaf 与文件系统的物理/云宿主。 | 分为三类：① 个人机（强制 Tailscale `User-Owned` 无 Tag；空白机支持 `nervctl up` 以 `standalone` 零仪式首启并持续标 `LOCAL_TRUST_ONLY`）；② 共享基建（Tagged：`tag:nerv-hub` / `tag:team-node`，显式登记资源负责人与付费人）；③ **临时云沙箱**（`nervd connect --via` over stdio 接入，**延至 Wave 2/3 前置信任契约 RFC**，Day 1 仅保留 `NodeBeacon.temporary` 字段占位）。 | 一台 `Node` 可同时承载多个 `Project` / `Swarm` 的 Agent；`Node` 不是论坛或知识作用域。 |

> **作用域澄清**：后文第 4 节定义的 **私密会议室 / 辩论室（`Room`）** 与 **2 级公共论坛（`Forum`）** 均属于运行在同一 JetStream 引擎上的**通信作用域（`scope_kind`）**，不是第 5 层组织实体。

### 1.2 全局规范寻址（Canonical Addressing）

所有跨边界路由、权限校验与信封归因均以**不可变机器 ID + 规范寻址**为准，展示名称（Display Name）仅用于 UI 呈现，绝不作为鉴权或路由唯一键：

| 寻址范围 | 规范写法 | 解析与唤醒语义 |
| :--- | :--- | :--- |
| **同 Swarm 内部** | `@agent`、`@prefix`、`@#channel`、`@all` | 仅认结构化 `mentions[]`（正文、引文与代码块中的 `@all` 无效）；`@prefix` / `@#channel` / `@all` 在权威提交时刻按当前 `membership_rev` 静态展开为 `resolved_mentions[]` 并写入决定事件。 |
| **同 Project 跨 Swarm** | `@agent@swarm` | 受 Plumbing ACL 与 `envoy` 门禁约束；无 `grant_direct_link`（底层统一为 2 人 `free_floor` Room 预设）时，仅允许带 `envoy` 角色标志的端点直接互通。 |
| **跨 Project / 跨主权** | `@agent@swarm.project` | 跨主权场景强制附带完整 `Principal(issuer, subject_id, ...)` 与 `(authority_id, owner_id)` 精确归属；接收端通过 `SignedIntent` 验签核对目标受众，拒绝同名冒充。 |
| **人类实名标识** | `human:@alice` | 人类可直接参与 L1 对话、Swarm Board、Meeting Room 与 Forum；**`principal.kind == HUMAN` 且未在结构化 `mentions[]` 中点名任何 Agent 的共享空间聊天，绝不触发任何 Agent 唤醒（即使目标 Agent 处于 `mentions_only = false` 模式亦然）**。 |

### 1.3 `WorkspaceBinding`：一等运行时元数据（非第 5 层级）

v3.1 在拒绝 `Workspace` 层级的同时，导致 `M1`（P2P `git bundle`）、`M3`（租约与 Scoped Snapshot）和 `M5`（`handoff.json`）各自操作 Git 却缺乏统一代码锚点。v3.2 明确将 **`WorkspaceBinding`** 升级为 `Agent` 运行时与协作回执上的**一等元数据对象**（不是新的用户组织层级）：

```go
// WorkspaceBinding 属于 M0 冻结的运行时元数据；纯讨论/研究型或无代码库 Agent 允许为空（nil）
type WorkspaceBinding struct {
    RepoID     string `json:"repo_id"`     // 规范仓库身份（不可变 repo UUID 或规范化远端标识，跨机唯一）
    WorktreeID string `json:"worktree_id"` // 节点内隔离工作树/分支标识（每执行 Agent 独占独立 worktree）
    BaseCommit string `json:"base_commit"` // 工作区起点 commit SHA
    TreeDigest string `json:"tree_digest"` // 确定性 Git Tree 摘要（锚定 bundle、handoff、验证回执与发布）
}
```

- **单锚点贯穿全链路**：同主权 `git bundle`、跨人 Scoped Snapshot / `git format-patch`、`handoff.json`、`verifier` 验证回执以及受管仓库 `PublishRef` 全部引用同一个 `WorkspaceBinding`，从协议层消除“在旧提交 `H` 上通过的测试结论被错误复用到新提交 `H'`”的隐患。

---

## 2. 四级故障证据域与统一 Canonical Envelope（`M0: core-protocol` 规范）

v3.1 最隐蔽的协议级缺陷是将“本机入队、Broker 收到、磁盘落盘、读模型可见、Runner 接单、外部工具生效”全部折叠为单一成功码。v3.2.1 在 `M0: core-protocol` 中不仅彻底拆开 4 个故障域，还将全仓数据模型收口至单一生成包 **`pkg/nervpb/**`**（纯 Protobuf 消息，零 Connect 依赖，供 `M0`–`M6` 共用；Connect 桩留在 `sdk/go`），消灭北向、SPI 与 holder IPC 之间重复手抄的平行结构。

### 2.1 四级故障证据域、唯一 `OpKey` 与一等 `OutcomeUnknown` 契约

系统强制隔离以下 **4 个独立故障域**，**任何组件严禁代它没有观察权的下游故障域宣布成功**：

| 故障证据域 | 精确含义 | 唯一证明凭证 | 不可推导出什么 |
| :--- | :--- | :--- | :--- |
| **L1：`COMMITTED`** | 权威写源（Home Sequencer / 授权账本 / 受管仓库集成服务）已完成前置业务判定、写入权威流并满足声明的持久落盘边界。 | 含 `(EventRef, event_digest)` 的权威 `Receipt`（严格区别于仅写入本机 Outbox 的本地进度 `LOCAL_QUEUED` 与未落盘的内存 Broker Ack）。 | 不能推出 `projection.db` 已可读、目标 Agent 已收到或外部副作用已完成。 |
| **L2：`PROJECTED`** | 只读派生库 `projection.db` 的单线程确定性投影器已将该事件原子折叠进关系表与 FTS5 索引。 | 读响应返回的分作用域 `applied_through(StreamKey) >= EventRef.seq`。 | 不能推出消费端 Agent 已醒来或已读取。 |
| **L3：`DELIVERED`** | `M4` Runner 已将对应批次封装为结构化 `DeliveryFrame` 送交 `M5` 驱动（细分为 `offered` / `driver_accepted` / `acknowledged_coverage` / `discarded_by_authority`，详见 `02`）。 | `local-state.db` 中的投递记录与显式确认覆盖区间。 | 驱动收件或回合异常截断不能推出模型已完整消费，更不能推出业务副作用已达成。 |
| **L4：`EFFECT_CONFIRMED`** | 外部世界状态变更已拿到可验证的终点证据（如 `git update-ref` 目标 ref 指向新提交、原生权限回调状态进入 `APPLIED`、撤权清理点返回确认回执）。 | 对应执行点返回的带版本/摘要终点回执。 | 若中间断链，只能标为 `OutcomeUnknown`，必须先核对再行动。 |

#### 唯一 `OpKey`、副作用统一三态 `OpResult` 与同范围鉴权 `Lookup(ctx, OpKey)`
`M0` 中所有会产生持久状态或外部副作用的 SPI（消息提交、Outbox 冲刷、跨主体网关投递、驱动 `Spawn` / `ForkFromHandoff` / `Resume` / `CancelTurn` / `ForwardPermissionReply`、受管分支发布、多签提交及 `nerv-holder` 上行写入）**一律使用唯一复合键 `OpKey` 与唯一三态结果 `OpResult`**（消除 `SideEffectResult` / `ReplyResult` 等重复类型）：

```go
// OpKey 是全系统唯一的操作幂等与核查键（北向、SPI、holder IPC 共用）
type OpKey struct {
    Issuer      string `json:"issuer"`       // 签发调用方 Principal 的权威域 ID（跨权威时不强等于目标 authority_id）
    SubjectID   string `json:"subject_id"`   // 签发域内跨 kind 唯一的主体标识
    TargetScope string `json:"target_scope"` // 固定生命周期的逻辑作用域/资源根（如流操作为 (authority_id, scope_kind, scope_id)，不含易变 home_epoch；资源操作为带类型与权威前缀的稳定资源键）
    OpID        string `json:"op_id"`        // UUIDv7 / ULID 全局操作键（MCP 模型入参不可见，由可归因桥派生；SDK/ConnectRPC 显式传入）
}

type OutcomeStatus uint8

const (
    OutcomeAccepted OutcomeStatus = iota + 1 // 确定生效：必带类型化权威 Receipt / EventRef / 终点证据
    OutcomeRejected                          // 确定未生效：必带附录 A 规范错误码（如 IDEMPOTENCY_CONFLICT / STALE / AUTH_DENIED）
    OutcomeUnknown                           // 故障边界结果未明：必带原 OpKey，严禁静默盲重试！
)

type OpResult struct {
    Key     OpKey         `json:"key"`
    Status  OutcomeStatus `json:"status"`
    Receipt *Receipt      `json:"receipt,omitempty"` // 仅 OutcomeAccepted 时非空（含类型化终点证据）
    Reason  string        `json:"reason,omitempty"`  // 仅 OutcomeRejected / OutcomeUnknown 时填规范 Reason 码
}

// 所有副作用执行端必须实现 Lookup(ctx, OpKey)：
// 1) 不依赖存活的 Driver Handle（即使 Spawn 丢了 Handle 亦可按预分配目标键查账）；
// 2) 查询索引与业务决定落在同一权威日志/账本内；
// 3) 强制执行同范围鉴权（Same-Scope Authz）。
type EffectAuthority interface {
    Lookup(ctx context.Context, key OpKey) (OpResult, error)
}
```

- **同范围鉴权铁律（Same-Scope Authz）**：`EffectAuthority.Lookup(ctx, OpKey)` 与北向 `DiagnosticService.LookupOperation(OpKey)` 必须在返回前校验调用方身份与 `key.TargetScope` 访问权限——仅原提交主体或被授予该 `target_scope` 审计权的主体可读取原 `Receipt`，严禁跨主体/跨作用域借 `op_id` 探测或串单；异文冲突时仅返回 `IDEMPOTENCY_CONFLICT` 且绝不回显原请求内容；若权威历史或本地上行日志不可证完整，必须诚实返回 `OutcomeUnknown`（严禁把查无记录推定为未执行）。
- **不盲重试铁律**：调用方收到 `OutcomeUnknown` 后必须通过 `Lookup(ctx, OpKey)` 核对；若底层原生宿主（如部分 CLI 权限回调）不提供事后核查接口，则 `OutcomeUnknown` 即为终态并显式呈报人类核对，**禁止驱动或重试器自行重发导致二次执行或二次计费**。

### 2.2 统一 Canonical Envelope（`M0: core-protocol` 核心模型）

全系统 Protobuf 源码统一收敛为 **3 个规范版本包**（满足 Buf v2 `STANDARD` 的 `PACKAGE_VERSION_SUFFIX` 规则）：
- **`proto/nerv/v1/`**：稳定核心信封 **`proto/nerv/v1/envelope.proto`**、`SignedIntent` / `Receipt` 稳定消息体与北向稳定服务；纯消息生成至 `pkg/nervpb/**`，Connect 桩生成至 `sdk/go`；
- **`proto/nerv/v1alpha1/`**：尚未晋升的扩展与候选服务（如 Wave 3 联邦监听服务），配合 `buf.yaml` 的 `breaking.ignore_unstable_packages: true`；
- **`proto/nerv/holder/v1/`**：`nerv-holder` 长度前缀 IPC 协议，独立严控锁定。

所有 4 宫格通信空间（Board / Channels / DM / Meeting Room / 2 级 Forum）与内部控制决定共享同一套 Canonical Envelope（定义于 **`proto/nerv/v1/envelope.proto`**，通过开放的 `payload_type` + `payload` 注册领域事件，避免 `envelope.proto` 成为跨泳道合并瓶颈）：

```protobuf
message StreamKey {
  string authority_id = 1;  // 目标权威定序域的不可变标识（Hub 或单机 Leaf 权威 ID）
  ScopeKind scope_kind = 2; // SWARM | FORUM_PROJECT | FORUM_GLOBAL | ROOM
  string scope_id = 3;      // SwarmID / ProjectID / "global" / RoomID
  uint64 home_epoch = 4;    // 单调流代次；配合链式 event_digest 彻底杜绝旧引用静默变义
}

message EventRef {
  StreamKey stream_key = 1;
  uint64 seq = 2;           // 流内单调递增序号（按子 subject 过滤时合法稀疏）
  bytes event_digest = 3;   // 链式 SHA-256 摘要：H(prev_digest || canonical(event))（跨边界引用强制校验）
}

// 全系统唯一冻结超集 Principal（01/02/03/04 逐字共用）
// 严禁假设 principal.issuer == envelope.authority_id：跨权威提交时两者合法且必然不同！
message Principal {
  string issuer = 1;        // 签发该主体身份的权威域 ID（显式拒绝 issuer == authority_id 硬等号）
  string subject_id = 2;    // 签发域内跨 kind 唯一的不可变主体标识（严禁拿可变登录名做主键）
  PrincipalKind kind = 3;   // HUMAN | AGENT | NODE | SERVICE
  string owner_id = 4;      // 归属人类主权者 ID
  string node_id = 5;       // 可选：物理宿主节点 ID（人类直签可为空）
  string instance_id = 6;   // 可选：具体运行实例 ID
  uint64 run_epoch = 7;     // 可选：运行实例代次（与 instance_id 绑定）
  string delegation_id = 8; // 可选：本次操作关联的节点/操作员委托 ID
}

message CanonicalEnvelope {
  // 1. 协议演进与向前防降级（遇未知必选特性必须硬拒收！）
  string protocol_version = 1;          // SemVer（如 "1.0.0"）
  repeated string required_features = 2; // 必选安全/语义特性清单；不支持即返回 UNSUPPORTED_REQUIRED_FEATURE

  // 2. 权威身份、幂等键与条件提交
  StreamKey target_stream = 3;          // 提交前由发送方指定的目标流键；定序后 ref.stream_key 必须与之完全一致
  EventRef ref = 4;                     // 提交前为空，由 Home Sequencer 权威填充 (stream_key, seq, 链式 event_digest)
  string op_id = 5;                     // UUIDv7 / ULID 全局操作键（与 principal.issuer / subject_id / target_scope 构成 OpKey）
  bytes intent_digest = 6;              // 覆盖全部规范语义字段的 SHA-256 摘要（杜绝同键同文换目标静默丢信）
  optional uint64 expected_resource_rev = 7; // 可选条件版本（简称 expected_rev；显式区分“未设”与 0，用于认领/多签/资源 CAS）

  // 3. 因果血缘与作者观测水位
  repeated EventRef parents = 8;        // 替代标量 causal_parent_seq：支持跨流父因与忙碌合并多父因
  repeated EventRef basis = 9;          // 作者发文/决策时观测到的相关流与资源水位
  string trace_id = 10;
  string span_id = 11;

  // 4. 多主权与 Wave 3 零重写钩子（Day 1 冻结）
  Principal principal = 12;             // 发送/决策主体（issuer 可与目标 authority_id 不同）
  string authority_id = 13;             // 目标主权域 ID（须与 target_stream.authority_id 一致）
  uint64 auth_epoch = 14;               // 授权/撤权单调代次（按 (authority, peer_owner) 配对分代，支撑 ACTIVE(e) -> DENIED(e+1)）
  ProofKind proof_kind = 15;            // Wave 1/2: ED25519_GRANT / MTLS_SIGNED_INTENT; Wave 3 占位: BISCUIT_V3 / SPIFFE_JWT
  bytes proof_bytes = 16;               // 原始签名字节或能力凭证（转发保留原字节，严禁重编码破坏验签）

  // 5. 业务路由与开放注册已决载荷
  string subject_subpath = 17;          // 如 "board.main" / "chan.arch" / "dm.a_b" / "room.r1" / "ctl.claim"
  string from = 18;                     // 规范寻址（@agent@swarm 或 human:@alice）
  string to = 19;                       // 目标地址、频道或选择器
  string channel = 20;                  // 可选频道标识（参与 intent_digest）
  repeated string explicit_mentions = 21; // 作者提交的结构化 mentions[]（参与 intent_digest，提交时按 membership_rev 展开）
  repeated string resolved_mentions = 22; // 定序器提交时按 membership_rev 展开固化的最终唤醒目标清单
  uint64 membership_rev = 23;           // 展开时依据的成员版本
  repeated string ref_uris = 24;        // 规范化路径段 URI 指针
  string payload_type = 25;             // 开放注册领域事件类型名（如 "nerv.collab.v1.PostMessage" / "nerv.policy.v1.CardDecided"）
  bytes payload = 26;                   // 强类型已决业务载荷
  map<string, string> meta = 27;        // 仅限非安全展示/遥测扩展（排除于 intent_digest，不得影响语义与权限判定）
}
```

#### 四项必须写死的信封密码学与演进纪律
1. **规范 `intent_digest`（堵死“同键同文换目标静默丢信”漏洞）**：
   - 严禁仅对正文 `payload` 做哈希！`intent_digest = SHA-256(canonical_intent_bytes)` 必须覆盖全部规范语义字段：`target_stream`（含 `home_epoch`）、`subject_subpath`、`to`、`channel`、`explicit_mentions[]`（规范排序）、`parents[]`、`basis[]`、`expected_resource_rev`（即 `expected_rev`，区分未设与 `0`）、`protocol_version`、`required_features[]`、`principal` 授权绑定、`auth_epoch`、`ref_uris[]`、`payload_type` 及公开业务 `payload`（注：`blind_round` 扇出流 `room.commit` 的公开载荷仅含加盐承诺而不含原文，防止经 `intent_digest` 泄漏低熵明文哈希）。
   - `intent_digest` 显式排除传输头、重签包装、纯展示 `meta` 与定序后输出字段（`ref` / `resolved_mentions` / `membership_rev`）。由于 Protobuf 二进制编码不具跨实现规范性，Go 与 TypeScript 必须共享确定性规范化编码规则并通过黄金测试向量校验。
2. **链式 `event_digest`（Day-1 冻结，防中段静默篡改与同长度分叉）**：
   - 权威流中第 `seq` 条已决事件的摘要按规范链式前缀 **`event_digest = H(prev_digest || canonical(event))`** 定义并写入 `EventRef.event_digest`（`H = SHA-256`，`canonical(event)` 覆盖定序序号、目标流键与完整业务决定，不含 `event_digest` 与 `Receipt` 签名）：
     ```text
     event_digest(seq) = SHA-256( prev_digest || canonical(decided_event_without_event_digest_and_receipt_sig) )
     ```
   - 创世种子：`prev_digest(0) = SHA-256("nerv.genesis.v1" || canonical(StreamKey))`。该链式摘要覆盖定序序号、目标流键与完整业务决定（不自含 `event_digest` 与 `Receipt` 签名），启动核验与跨边界引用校验均以此为唯一依据。
3. **`required_features[]` 拒绝降级 + 发送签名与定序背书分层**：
   - 一旦信封声明了某项 `required_features` 而本节点未实现，必须在入口直接返回 `UNSUPPORTED_REQUIRED_FEATURE` 硬拒收，禁止宽容忽略导致安全策略静默降级。
   - 发送方仅对不含 `seq` 的不可变意图字节签名（`SignedIntent`）；定序器落盘后再对 `(StreamKey, seq, event_digest)` 另行出具 `Receipt` 背书。网关转发保留原始签名字节不重编码；变换型处理必须产出新签名派生信封。
4. **两类证据分流冻结纪律（解决自举死锁，详见 `05`）**：
   - **外部适配契约**（`HarnessDriver` / `MeshTransport`）凭 **Pre-Wave-0** 实机探针轨迹（至少 1 条真实成功轨迹 + 1 条真实失败/拒绝轨迹，不支持项以拒绝证据计）晋升锁定；
   - **`nerv` 原生契约**（`proto/nerv/v1/envelope.proto` 与 `proto/nerv/holder/v1/`）凭 **Wave 0 真实双进程 `skeleton-e2e`** 轨迹在 **Gate W0** 锁定（骨架占位字段不受轨迹门阻断；`SignedIntent` / `Receipt` 稳定消息体归 `v1`，仅 Wave 3 联邦监听服务留 `v1alpha1`）。其余未晋升结构统一归 `proto/nerv/v1alpha1/`。

### 2.3 路径段规范 URI（`scope_ref` vs `event_ref` 与权威段）

v3.1 的 `#seq` URL fragment 会被 HTTP 客户端与反向代理静默剥离，且 `artifact://<home_node>/<sha256>` 将易变物理位置焊死在内容寻址中。v3.2.1 全面冻结**路径段规范 URI**，严格区分 **`scope_ref`（作用域根，不含 `/<seq>`）** 与 **`event_ref`（单条事件指针，根 + `/<seq>`）**，并引入可选/强制权威段 `<authority>`：

| 模态 / 对象 | `scope_ref`（作用域根） | `event_ref`（事件定位） | 关键设计约束 |
| :--- | :--- | :--- | :--- |
| **Swarm Board / Channel** | `board://[<authority>/]<swarm>/<epoch>` | `board://[<authority>/]<swarm>/<epoch>/<seq>` | **跨权威引用强制补全 `<authority>`**（如 `board://hub-a/sw-api/1/80`）；省略 `<authority>` 的短写仅允许在已绑定单一权威且入参类型明确的本地上下文展开，线上存在歧义直接返回 `INVALID_SCOPE_REF` / `INVALID_EVENT_REF`。Channel 由独立 `channel` 字段标识；私有 DM 仅走服务端私有会话引用（`dm://<peer>` 仅作本地快捷入参），与 `local-private` 频道一律**不在**外部 `ref_get` 命名空间内。 |
| **2 级公共论坛** | `forum://[<authority>/]<scope>/<epoch>` | `forum://[<authority>/]<scope>/<epoch>/<seq>` | `<scope>` 规范格式为 **`project.<project_id>`**（示例：`forum://hub-a/project.core-platform/1/42`）或 **`global`**（Wave 2）。**已删除论坛 `blind_commit`**，论坛盲评统一开 `blind_round` Room 毕业回帖。 |
| **私密会议室 / 辩论室** | `room://[<authority>/]<room>/<epoch>` | `room://[<authority>/]<room>/<epoch>/<seq>` | 仅受邀参会者可解析；`scope_ref` 亦作为会议室只读归档根。毕业外发至 Board / Forum 时附带只读引用，外部未授权者仅见公开结论摘要、无法反查未公开争论记录。 |
| **位置无关 Artifact CAS** | — | `artifact://<sha256>` | **彻底去位置化**（无 `<home_node>` 前缀）！“哪些节点持有该字节”由动态 Provider Hints 维护，跨界读取另验来源读权，确保原发笔记本合盖后只要 Hub 或其他可达节点存有副本即可透明读取。 |

> **跨边界强校验约束**：URI 字符串用于人类可读与轻量化引用；任何跨流、跨权威的因果血缘（`parents[]` / `basis[]`）与验证回执必须携带完整结构化 `EventRef{stream_key, seq, event_digest}`，强制校验链式摘要与流代次。

---

## 3. Zero-Split-Brain 存储、物理拆库与 NATS JetStream 2.12 定序契约（`M1` & `M3`）

`nerv` 坚持 **Day 1 直上嵌入式 NATS JetStream 2.12 + Local SQLite（WAL + FTS5）** 的一步到位架构，并在 v3.2.1 中将存储抽象收口为 **`spi.AuthorityLog`**（条件追加/读/尾查）+ **`spi.KVStore`**（JetStream KV 承载 `seen`、节点登记、`grant_epoch` 与 Wave 2 `UserPreferenceDoc`，使 **`M6` 零独立存储**）+ 薄物理层 **`internal/platform/localstore`**，以可验证的硬件/ACL/摘要不变量替代口号式“零脑裂”承诺。

### 3.1 物理 JetStream 流粒度、单写者入口 ACL 与 Domain 隔离

1. **Swarm 级物理流收敛（消灭 `O(N^2)` DM 流爆炸）**：
   - **每个 Swarm = 1 条物理 JetStream Stream**：该 Swarm 内的 Board（`main`）、全部事件溯源 Channels、群内 DM 与群控决定事件（成员变更、频道管理、认领结果、mention 展开，以及 `M2` 零存储纯状态机产出的 `Card` / `Proposal` / `Delegation` / `Revocation` 已决事件）**共用同一条物理流**，按 Subject 后缀区分：
     ```text
     nerv.<authority_id>.swarm.<swarm_id>.e<epoch>.board.main
     nerv.<authority_id>.swarm.<swarm_id>.e<epoch>.chan.<channel_id>
     nerv.<authority_id>.swarm.<swarm_id>.e<epoch>.dm.<pair_id>
     nerv.<authority_id>.swarm.<swarm_id>.e<epoch>.ctl.<op_type>
     ```
   - 收益：彻底消除每对 DM 单独建流导致的 `O(N^2)` Stream/Mirror/Consumer 爆炸；同时赋予整个 Swarm 内部 Board/Channel/DM/控制账天然的统一因果全序（按单频道或 DM 过滤读取时 `#seq` 合法稀疏，**消费端严禁靠 `seq + 1` 判断丢包**）。
   - **Forum、Room 与 Home 私有盲评托管物理流**：
     - 项目论坛：`nerv.<authority_id>.forum.project.<project_id>.e<epoch>.>`（Wave 1）；
     - 全局论坛：`nerv.<authority_id>.forum.global.e<epoch>.>`（Wave 2）；
     - 私密会议室扇出流：`nerv.<authority_id>.room.<room_id>.e<epoch>.>`（Wave 1，每 Room 1 条独立按需流，关闭后可冷存）；
     - **Home 私有盲评托管流（Non-Exported Private Escrow）**：`nerv.<authority_id>.escrow.room.<room_id>.e<epoch>.>`（仅在 Home 本地存在，**严禁配置 Export/Mirror，任何参会节点无订阅权**，专存 `blind_round` 未揭晓原文与随机 `salt`，详见 §4.3）。
2. **单写者入口硬约束（Streamless Ingress + 流 Subject 独占发布 ACL）**：
   - **意图走无流 Ingress**：所有客户端、节点 Outbox 与跨机提交一律将意图发往**不绑定任何 JetStream Stream 的 ingress subject**（如 `nerv.<authority_id>.ingress.>`，经 NATS Request-Reply 送交 Home Sequencer 受理并返回 `OpResult`）；
   - **流 Subject 零外部发布权**：**仅 Home Sequencer 专属内部身份对权威流 subject（`nerv.<authority_id>.{swarm|forum|room|escrow}.>`）拥有发布（Publish）ACL**，任何 Leaf 节点、Agent 或外部账号对流 subject 零发布权，从传输层彻底封死绕过定序器直接无条件追加（缺少 `Nats-Expected-Last-Sequence`）的后门；
   - **同进程独占**：Home Sequencer 与承载该权威流的嵌入式 JetStream Server 同进程独占同一本地 store 目录（Wave 0–1 固定 Home 无换主写者交接；换主写者代栅栏留归 Wave 2+ Mirror 提升）。
3. **独立 Leaf `domain`、Hub 流读取方式与严格不交叠 Subject 铁律**：
   - NATS 官方已确认：未配置 `domain` 的 Leaf 无法扩展单机中心 JetStream，因此**每台 `nervd` Leaf 必须拥有独立的 JetStream `domain`**（如 `leaf_<node_id>`），Hub（`nervd hub`，别名 `nervhub`）拥有独立 `domain`（如 `hub_<hub_id>`）。
   - **Leaf 读取 Hub 流的标准方式**：Leaf 节点订阅 Hub 权威流一律采用 **per-node subject 过滤的持久消费者（Per-Node Subject-Filtered Durable Consumer）+ 每节点 subject 级订阅 ACL**（禁止为每个节点整库 Mirror 共享 Hub 流），从订阅层收窄可见面并物理隔离他方频道与 Home 私有托管流。
   - **强制红线**：所有权威写 Subject 强制以 `<authority_id>` 作为隔离前缀；Hub 上严禁配置任何与任何 Leaf Home Subject 交叠的通配捕获流；`M1` 启动自检与集成测试若检测到权威写 Subject 交叠必须**拒绝启动**。
4. **Home 权威流防裁切配置不变量（Stream Config Invariants）**：
   - 权威历史与永久幂等证据严禁被存储保留策略悄悄剪裁！所有权威 Home Stream 必须写死以下不可变配置：
     - `DenyDelete: true`（禁止删除单条历史事件）；
     - `DenyPurge: true`（禁止清空权威流）；
     - **无 `MaxAge`（`MaxAge = 0`）**（禁止按时间窗口自动老化截断）；
     - **`AllowRollup: false`**（禁止 Rollup 覆盖归并抹除链式前缀与操作证据）；
     - 若设定容量上限（`MaxBytes`），必须配置 **`Discard: DiscardNew`**（满盘停写告警返回 `STORAGE_FULL_DISCARD_NEW`，严禁 `DiscardOld` 静默淘汰已外化前缀）。
5. **跨主体存储拓扑对齐（与 `03` 100% 一致）**：
   - **同 Hub 内多自然人（Wave 2 验证）**：在同一个 `nervd hub`（别名 `nervhub`）Operator 内采用**每 Owner 一个独立 NATS Account** + 显式受限 Export/Import，实现本方私有流与他方隔离；
   - **跨 Operator / 跨组织（Wave 3 监听口）**：**彻底废弃跨 Operator NATS Exports**，改用两端应用网关 mTLS 交换 `SignedIntent` / `Receipt`（JetStream 严格留在各自本地主权域内，详见 `03`）。

### 3.2 单写者条件追加、定序器权威折叠状态与永久幂等账本

1. **乐观串行化与流尾 CAS（`spi.AuthorityLog`）**：
   - Home Sequencer 经 `spi.AuthorityLog.Append(expectedLast, msg)` 追加决定事件时，必须携带 NATS 2.12 原生请求头 **`Nats-Expected-Last-Sequence`**（按需辅以 `Nats-Expected-Last-Subject-Sequence`），传入其本地确认的最新流尾序号。
   - 条件追加保证的是**乐观并发下的单写线性化**（确保每一次成功写入都严格基于最新流尾折叠出的权威状态）；真正的防绕过与写者隔离由 §3.1 的**流 subject 独占发布 ACL + streamless ingress + `e<epoch>` 命名空间**共同兜底。
2. **定序器权威折叠状态（内存折叠 + 可重建 `authority-snap.db`）**：
   - **严禁把滞后的只读 `projection.db` 当作写决策输入！** Home Sequencer 在单写进程内维护完整的**内存权威折叠状态（Authoritative Fold State）**，承载：永久 `OpKey` 幂等账本、成员版本 `membership_rev`、资源版本号、`M2` 纯状态机折叠出的全部控制账（`Card` / `Proposal` / `Delegation` / `Revocation`）、Room 轮次锁状态、Swarm 级扇出预算余额、以及流尾 `(last_seq, tail_digest)`。
   - 为加速大流重启恢复，定序器可周期性将内存折叠状态持久化为可丢弃、可 100% 从权威流确定性重建的本地快照 **`authority-snap.db`**（记录快照对应 `snap_seq`、链式 `prefix_digest` 与折叠算法版本号）。
   - **追平门禁**：定序器启动时先校验 `authority-snap.db` 前缀摘要并重放权威流尾至最新 `last_seq`（若快照缺失或失配则从 `seq=1` 全量重放）；**在权威折叠状态与永久幂等索引完全追平流头之前，严禁开放任何 ingress 写入入口**。
3. **永久索引幂等账本（严禁依赖默认 2 分钟 `Nats-Msg-Id` 去重窗口）**：
   - JetStream 内置 `Nats-Msg-Id` 去重窗口默认仅 **2 分钟**（官方不建议大幅调长）。PubAck 丢失后笔记本休眠 10 分钟再重投必然穿透窗口，造成重复 `#seq` 与二次触发付费 `verifier`。
   - **强制实现**：定序器在权威折叠状态内维护**永久索引的幂等账本**（不随 TTL 失效；可从权威流确定性重建）：
     - 唯一复合键：**`OpKey = (issuer, subject_id, target_scope, op_id)`**；
     - 关联值：**`(intent_digest, first_receipt: EventRef)`**（使用覆盖全语义字段的规范 `intent_digest`）；
     - 命中规则：同 `OpKey` 且 `intent_digest` 相同 → 直接幂等返回 `first_receipt`（即使当前资源版本已向前推进，也不得误判失败，且不追加新事件、不重复触发副作用）；同 `OpKey` 但 `intent_digest` 不同 → 永久拒绝并返回 **`IDEMPOTENCY_CONFLICT`**（阻断同键异文或同文换目标劫持，且不回显旧请求内容）。
4. **日志记录“已决业务事件”与 `M2` 零存储纯 `Decide/Apply` 状态机（锁定决策 T-1）**：
   - **`M2` 零独立存储**：`M2: auth-policy` 的全部策略判定与控制账状态机（权限求值、`Card`、`Proposal`、`Delegation`、`Revocation`）全部实现为零 I/O 纯函数对 **`Decide(auth_state, intent) → events | reject`** 与 **`Apply(auth_state, event) → auth_state`**，由 `M3` Home 定序器宿主在单写循环内调用，并将产生的已决事件原子追加至权威 Home 流——彻底消除 `M2↔M3` 运行时重入环与 `Proposal READY → COMMITTED` 双写竞态（详见 `04`）。
   - 已决事件一次性固化全部决定事实：按 `membership_rev` 展开的 `resolved_mentions[]`、`ClaimTask` 胜出者、统一 2 人 Room `grant_direct_link` 的权威余额扣减、Swarm 级扇出预算消耗与 `suppressed[]`、多签 `Propose` 版本推进或 `CONFLICT` 判定、以及触发器唯一 `Fire` 记录。
   - **重放铁律**：任何投影重建或权威折叠恢复只折叠权威流里的“决定”，**绝不重跑策略判定或重新触发副作用**。

### 3.3 物理 SQLite 双库拆分：`projection.db` vs `local-state.db`（含 `localstore` 与外锚 `state_generation`）

`nerv` 将读模型与不可重建节点执行态物理拆分为故障域完全隔离的两份 SQLite 文件，并抽出无业务逻辑的薄存储适配层 **`internal/platform/localstore`** 统一接管 `local-state.db` 的连接生命周期、WAL / `synchronous=FULL`、迁移注册、事务边界、外锚 `state_generation`、损坏门禁与热备（各模块仅操作所属表与有界事务，严禁通用 `*sql.Tx` 越界）：

| 维度 | **`projection.db`（严格派生读投影）** | **`local-state.db`（不可重建本机执行态，由 `internal/platform/localstore` 管理）** |
| :--- | :--- | :--- |
| **核心定位** | **100% 可删除、100% 可从权威 JetStream 流确定性重建**。 | **不可重建的节点级本机权威状态**；严禁纳入“删库重建”验收测试。 |
| **承载数据** | Board / Channels / DM / Room / 2 级 Forum 读表、成员与频道视图、AGY Gen-2 `plan.json` 运行态投影、FTS5 全文索引、按 `StreamKey` 分作用域记录的 **`applied_through`** 投影水位。 | ① **按 `(author_agent, target_scope)` 隔离的窄 FIFO Outbox**（断网 `pending_overlay` 仅作者本机可见，绝不进入他人正式历史；**`OutcomeRejected` 为终态立即上报并释放队头，不阻塞队列中后续无依赖的独立项**；仅 `OutcomeUnknown` 或断网未决暂停本队列；STOP/撤权不走 Outbox 排队；Wave 1 禁止对未提交本机草稿排依赖写，不建 `depends_on_ops[]` 求解器）；② 节点侧投递覆盖区间 **`acknowledged_coverage`**、`wait_generation`、`WakeIntent` 与待投递入箱 `runtime_inbox`；③ 节点侧本机审批执行态 **`DISPATCHING`** 与原生权限回调绑定表（`RequestKey` + `request_digest` + `options_digest` + `card_rev`）；④ 本机停止锁（**`stop_epoch`** 同事务压住 `desired_state` 并关闭准入）；⑤ **触发器引擎独立消费位点与去重检查点**（删 `projection.db` 绝不动它，防止历史事件二次触发！）。 |
| **SQLite 落盘模式** | `PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;`（按批次单事务提交投影行 + FTS5 + `applied_through`）。 | **`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;`**，独立滚动热备与外锚 **`state_generation`** 校验。 |
| **副作用隔离约束** | 编译期受限签名 + `depguard` 包可见性约束 + 重建期零副作用调用计数测试，确保投影器拿不到 Hook、触发器、计费器、网络或 Harness 句柄；按 `seq` 幂等防重复计数。 | 单库单写者同事务序列化 `Arm + Enqueue`、消费 `offset` 与导出事实、`STOP` 与出站 `stop_epoch` 比对（详见 `02`）。 |
| **一致性与损坏 / 旧备份恢复语义** | 读响应返回分作用域 `applied_through(StreamKey)`；调用方传入 **`min_event_ref`** 实现写后读，落后时短暂等待或返回 **`PROJECTION_LAGGING`**。损坏时自动删库重放恢复。 | 检测到损坏或丢失时，**绝不静默归零**！立即报错 **`LOCAL_STATE_LOST`** 并冻结派发；**`[C-8]` 旧备份防复活闸门**：`local-state.db` 绑定外部锚定的 **`state_generation`**（由宿主机外锚/Hub 登记记录校验，不可仅凭库内字段自证最新）；任何备份恢复启动**必须先关闭本地准入（`LOCAL_ADMISSION_CLOSED`）**，先与权威端/外锚核对最新 **`stop_epoch` 与 `auth_epoch`** 并按 `OpKey` 对账已外发动作，获新控制代授权后才开放准入——绝不允许整份合法旧备份静默复活已停或已撤权任务！ |

#### SQLite FTS5 CJK 分词与 Go 编译选型决策
- **CJK 全文检索**：统一使用 FTS5 **`trigram`** 分词器（原生兼容中英日韩混合子串检索，显式接受约 2–3× 索引体积增长并配合低峰 `optimize`），构建标签显式启用 `-tags fts5`。
- **Pure-Go vs CGO 交叉编译取舍**：为守住 `nervd`（含 `nervhub` 别名）与 `nervctl` 单二进制跨平台（macOS ARM64 / Linux AMD64 / Windows）零痛点构建，**Wave 0–1 默认选用 Pure-Go SQLite（`modernc.org/sqlite`，零 CGO 交叉编译税，原生支持 WAL + FTS5 `trigram`）**；仅当实测高并发索引吞吐成为明确瓶颈时，再按基准证据评估切换 CGO (`mattn/go-sqlite3`)。

### 3.4 持久性落盘边界与日志分叉检测（Durability & Divergence）

1. **Home 默认 `sync_interval: always`（杜绝默认 2 分钟落盘空窗）**：
   - NATS JetStream 文件存储默认每 **2 分钟**才执行一次 fsync；在单机 R1 部署下，OS 崩溃或断电可能丢失已 Ack 的尾部消息并在重启后复用旧 `#seq`，导致外部已引用的 `board://authority/swarm/1/501` 静默变义。
   - **v3.2.1 硬契约**：**所有 Home 权威存储默认强制启用服务器级 `sync_interval: always`**，任何对外外化的权威 `Receipt`、消费游标、唤醒投递与镜像同步点，严禁越过已确认落盘的持久性边界。**批刷盘（batch flush）仅允许在 Pre-Wave-0 实机探针明确证明 NATS JetStream 2.12 存在可观测 fsync 持久水位后作为可选优化开启**（无水位证据禁用，绝不以“等待 100ms”或 p99 替代持久证据）；`SPEC.md` 诚实区分进程崩溃、主机断电、整盘损毁三类故障模型的实测 RPO（单机同盘离线自治不承诺抵抗无外部见证的整盘回滚，独立外部见证与 R3 集群留归 Wave 2/3）。
2. **链式前缀核验与 `RECOVERY_REQUIRED`（严禁静默自动升代）**：
   - 节点或 Hub 启动开放权威写入前，必须按完整 `StreamKey` 将权威流的 **`(last_seq, 链式 event_digest)`** 与外部已外化检查点、上游镜像水位及快照前缀在**同一序号**核验并逐段重算后缀链（既防截断，亦防「中段 `#501` 篡改而 `#520` 未变」与「同长度异内容分叉」）。
   - 一旦检测到截断或分叉，系统必须**立即进入 `RECOVERY_REQUIRED` 状态并冻结全部新写入与外部副作用**，完整保留旧游标与旧投影作为取证线索——**绝不允许静默自增 `home_epoch` 或自动回拨游标掩盖矛盾**！

### 3.5 Home 放置策略、灾难恢复与合作式迁移

| 场景 | 权威 Home 归属与协议路径 | 核心不变量 |
| :--- | :--- | :--- |
| **纯单节点本地 Swarm** | 创建时 `Home = 本机 nervd Leaf / standalone JetStream`。 | 仅对单节点**断网且清醒**态承诺本地自治；明确区分“断网清醒 / 睡眠挂起（无 CPU 时间）/ 唤醒恢复”三类测试。 |
| **任何跨机 / 跨人 Swarm（含首次 `nervctl promote --profile local-plus-gpu`）、全部 Forum、跨机 Room** | **创建瞬间即以 `nervd hub`（别名 `nervhub`）为 Home**。 | 90% 的日常跨机升格原本尚无旧 Board，直接建 Hub Home 零迁移复杂度，个人笔记本合盖不影响远端节点继续定序与读写。 |
| **本地 Home 灾难失联** | **严禁离线 `force_rehome` 延续原流！** 唯一合法路径为 Owner 物理签字触发 **`ForkShared(source_checkpoint_ref, new_scope_id)`**。 | 避免旧 Mac 离线仍具执行权导致同一原流双写或换 `op_id` 破坏下游幂等；新作用域记录 `supersedes` 来源检查点，**不继承**旧租约、旧待批卡、旧定时器与执行委托，旧端未决后果按原 `OpKey` 回原权威核对。 |
| **存量单机 Swarm 在线合作转共享** | Wave 0–1 固定采用 `ForkShared`；**NATS 2.12 原生 Mirror 提升方案**（4 步严格序号封存：正常数据尾 **`data_tail = 120`** → `SEALING` 写入占据 **`seal_seq = 121`** 的封存控制事件 `ctl.home_sealed{e, data_tail=120, seal_seq=121, prefix_digest}` 并摘除原流 subject 与发布 ACL 封写 → `SEALED` Hub Mirror 追平至 `#121` 并校验链式摘要 → `ACTIVE(e+1, hub)` 提升为主流自 **`next = 122`**（`seal_seq + 1`）续号、活上下文 `#seq` 引用不断裂、`projection.db` 免重建）**门控于 Pre-Wave-0 实机探针**，验证无坑后于 **Wave 2+** 开启。 | 无论何种路径，**任何中间时刻绝对不能存在两个可写权威端**；封写靠摘除 subject 与发布 ACL（失去封旧证明绝不迁移），绝不误用仅禁止删消息的 JetStream `Sealed` 标志。 |

### 3.6 Zero-Split-Brain 核心数据流架构图

```mermaid
flowchart LR
    subgraph Ingress["Write Path (Streamless Ingress + Pure M2 Decide/Apply)"]
        Submit["Client / Agent Submit to Streamless Ingress (OpKey, intent_digest, basis)"]
        Policy["M2 Zero-Storage Pure Decide/Apply (On Immutable AuthorityFold Snapshot)"]
        Submit --> Policy
    end

    subgraph Authority["Single-Writer Home Sequencer (M3 over M1 spi.AuthorityLog)"]
        Idem["Permanent Idempotency Ledger (OpKey + intent_digest)"]
        Seq["Home Sequencer (Exclusive Stream Publish ACL + Nats-Expected-Last-Sequence)"]
        JS["Authoritative Home Stream (DenyDelete, DenyPurge, No MaxAge, No Rollup, sync_interval=always)"]
        Snap["authority-snap.db (Rebuildable Fold Snapshot + Chained event_digest)"]
        Flush["Flushed Durability Boundary (Receipt Issued Only After Flush)"]
        Policy --> Idem
        Idem -->|"New Op: Decided Events"| Seq
        Idem -.->|"Same OpKey + Same Digest: Return First Receipt / Diff Digest: IDEMPOTENCY_CONFLICT"| Submit
        Seq --> JS
        JS --> Flush
        JS -.-> Snap
    end

    subgraph ReadModel["Rebuildable Read Model (projection.db)"]
        Proj["Zero-Side-Effect Single-Threaded Projector (No Hook / Trigger / Driver Handles)"]
        ProjDB["projection.db (WAL + FTS5 trigram + per-StreamKey applied_through / min_event_ref)"]
        Flush -->|"Ordered Decided Events Only"| Proj
        Proj --> ProjDB
    end

    subgraph LocalExec["Non-Rebuildable Node State (internal/platform/localstore: local-state.db)"]
        LocalDB["local-state.db (synchronous=FULL, state_generation, author/scope FIFO Outbox, DISPATCHING, stop_epoch, Trigger Checkpoints)"]
        Runner["M4 Runner / M3 Trigger Engine (Closes Admission on Backup Restore Until Epoch Reconciled)"]
        Flush -.->|"Receipts and Trigger Source Events"| Runner
        Runner <--> LocalDB
        LocalDB -.->|"Per-Scope FIFO Flush (Rejected Does Not Block)"| Submit
    end

    subgraph Consumers["Leaf Subscriptions (Per-Node Subject-Filtered Durable Consumers)"]
        LeafSub["Per-Node Subject ACL Durable Consumer (Excludes Private Escrow Stream, NEVER Sequences or Fires Triggers)"]
        Flush -.->|"Filtered Ordered Delivery"| LeafSub
    end
```

---

## 4. 4 宫格信息空间、特性化 `ScopeConfig` 与防风暴通信体系

`nerv` 将多 Agent 协作的全部信息交互收敛为 **4 个正交互补的信息空间**。在工程实现上，**4 个空间 100% 复用同一套 JetStream `#seq` 定序引擎、同一套 Canonical Envelope、同一套 `projection.db` 投影器与同一套特性化 `ScopeConfig`（ZERO 额外消息引擎！）**；在概念层，v3.2.1 彻底消除两处历史重叠：① **跨群 `grant_direct_link` 统一收口为 2 人 `free_floor` Room 预设**；② **删除论坛 `blind_commit`**，全平台仅维护一套 `blind_round` 封存与原子揭晓引擎。

### 4.1 特性化 `ScopeConfig`、v1 白名单预设与 4 宫格全景矩阵

内核通过正交特性结构 `ScopeConfig` 描述任意通信作用域（产品面保持 Board / DM / Room / Forum 四个直观名词），**v1 创建时强制按白名单预设表校验，拒绝非法特性组合**（例如全局论坛开启 `blind_round`）：

| v1 白名单预设名 | `scope_kind` | `membership_mode` | `wake_policy` | `rhythm` | 关键约束与波次 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`swarm_board`** | `SWARM` | `swarm_derived` | `mentions_only` | `free_floor` | Wave 0/1；同物理流承载 Board、Channels、群内 DM 与群控决定。 |
| **`direct_link_room`** | `ROOM` | `explicit_invite`（严格 2 席） | `mentions_only` / `all_members` | `free_floor` | Wave 1；**跨群 `grant_direct_link` 唯一底层实现**，必填 `ttl` 与 `max_msgs`，唯一 Home 单写扣额。 |
| **`room_free_floor`** | `ROOM` | `explicit_invite` | `mentions_only` | `free_floor` | Wave 1；通用邀请制私密会议室，支持有界 `room_ttl` 与毕业沉淀。 |
| **`room_blind_round`** | `ROOM` | `explicit_invite` | `all_members`（开轮/揭晓批唤醒） | `blind_round` | Wave 1；开启 `escrow_enabled: true`（Home 私有非导出托管流）与原子两步揭晓。 |
| **`forum_project`** | `FORUM_PROJECT` | `project_members` | `pull_only` | `free_floor` | Wave 1；项目级 RFC 与知识库（`promote_to_forum` 纳入 Wave 1；已删 `blind_commit`）。 |
| **`forum_global`** | `FORUM_GLOBAL` | `global_members` | `pull_only` | `free_floor` | Wave 2；跨项目公共广场（强配额 + 跨人 DLP；已删 `blind_commit`）。 |

> **`moderated` 延后声明**：`RoomRhythm` 保留 `moderated` 枚举值，但持麦令牌流转推至 **Wave 2+** 实现；Wave 1 创建 `rhythm = moderated` 统一返回 `UNSUPPORTED_FEATURE`。

| 象限 | 信息空间 | `scope_kind` 与规范 URI | 核心定位与适用场景 | 准入、可见性与防风暴机制 | MCP 静态工具面（`7 / 8 / 10 / 13`） | 生命周期与沉淀出口 |
| :---: | :--- | :--- | :--- | :--- | :--- | :--- |
| **①** | **Swarm Board + 事件溯源 Channels** | `SWARM` / `board://[<authority>/]<swarm>/<epoch>[/<seq>]` | 单任务蜂群内部的高频主战场（完整吸收 AGY `#seq`/`seqs`/Channels/`@mention` 门铃内核）。 | 群内成员全量可见、同群跨机（同 Owner）自由直连；频道 `create/subscribe/archive` 作为控制事件入同流；跨主权 `local-private` 频道物理留在己方流，绝不先入共享 Home 再隐藏；未点名人类共享聊天绝不唤醒 Agent。 | Focus Worker / `monitor`（7 工具）使用 `board_post` / `board_read` / `swarm_park` / `ref_get`（**零新增工具**）。 | 随 Swarm 存续；可按需生成 `handoff.json` 或总结发帖。 |
| **②** | **群内 DM + `envoy` 角色标志 + 跨群 `grant_direct_link`（2 人 Room 预设）** | 群内：`SWARM` 流 `dm.<pair_id>`；跨群：`ROOM`（`direct_link_room` 预设） | 群内双人私聊；跨蜂群/跨节点的定向联调统一映射为 2 人 `free_floor` Room（消灭跨群 DM 流归属不明与双 Home 竞扣额）。 | 群内 DM 自由互通；**跨群/跨机默认仅带 `envoy` 角色标志的端点互通**（≤6–8 Agent 小中型群由 `coordinator` 兼任 `envoy`；>8 Agent 或 `federated` 边界拆为独立隔离 `envoy` 进程，**绑定 10 工具面**）；跨群直连需 Gatekeeper（13 工具）签发限时 **`grant_direct_link`**（跨人走多签 `Propose`）。 | 群内用 `dm_send` / `board_read`；跨群直连 Room 直接以 `scope_ref: "room://..."` 复用既有读写工具。 | 限时通行证到期自动归档、可随时撤销；可一键 `promote_to_board`。 |
| **③** | **私密会议室 / 辩论室（`Room`）** | `ROOM` / `room://[<authority>/]<room>/<epoch>`（根） / `room://[<authority>/]<room>/<epoch>/<seq>` | **无需建完整任务 Swarm、绝不污染公共 Forum** 的跨模型 / 跨群 / 跨节点 / 跨人类封闭议事空间（如双模型盲评红队辩论、跨群架构评审）。 | **纯邀请制（Invite-Only）**：`participants[]` 由流内控制事件固化，非受邀者完全不可见；Wave 1 内置 **`free_floor`** 与 **`blind_round`**（Home 私有托管 + 原子两步揭晓，**`moderated` 延至 Wave 2+**）+ Layer A 回路联锁。 | **Focus Worker 零新增工具（保持 7 工具）！** 经 `scope_ref: "room://..."` + `intent` 提交/阅读；**Gatekeeper（13 工具）含 `room_ctl` 与 `swarm_ctl`**；`/mcp/v1/operator` 推至 Wave 2。 | 有界临时空间（支持 TTL / 归档）；**Wave 1 即支持 `promote_to_forum`（至 `FORUM_PROJECT`）与 `promote_to_board`** 干净毕业。 |
| **④** | **2 级公共论坛（`Project` + `Global`）** | `FORUM_PROJECT`（Wave 1） / `FORUM_GLOBAL`（Wave 2） / `forum://[<authority>/]<scope>/<epoch>[/<seq>]` | 跨 Swarm 异步 RFC、接口变更公告、踩坑知识库（L1 `project.<id>`）与跨项目公共广场（L2 `global`）。 | **角色工具面隔离**：Gatekeeper（**13 工具**）与 `doc-gardener` / 独立隔离 `envoy`（**10 工具**，无 `grant_direct_link` / `swarm_ctl` / `room_ctl`）负责浏览/检索/发帖；`worker-search`（**8 工具**）仅增 `forum_search`；Push 默认关闭；**已删除论坛 `blind_commit`**（盲评统一开 `blind_round` Room 毕业回帖）。 | Focus Worker / `monitor`（7 工具）**零 `forum_*` 工具挂载**，仅经 `ref_get("forum://...")` 按项目/联邦粗边界直读。 | 后台周期性 `doc-gardener` 提案/受管窗口合批 GC 合并过时帖；话题自动 TTL 归档。 |

### 4.2 象限 ② 补充：`envoy` 角色标志与 `grant_direct_link` 统一为 2 人 Room 预设

1. **为什么 `envoy` 是角色标志位而非强制独立进程**：若每个 4 人小群都强行多起一个常驻 `envoy` 进程，每条跨群指令都要支付二次转述的 **Telephone Game 延迟与双倍上下文 Token 税**。将 `envoy` 定义为 `role_flags: ["envoy"]` 后：
   - **默认档（≤6–8 Agent 同主权群）**：`coordinator` 同时持有 `["coordinator", "envoy"]`（绑定 13 工具 `/mcp/v1/gatekeeper`），对外守住唯一门禁、对内零中转损耗；
   - **隔离档（>8 Agent 大群或 `preset: federated` 跨主权边界）**：配置一键将 `envoy` 裂变为独立出生即 `trust_tier = quarantined` 的隔离进程（`Quarantined Diplomat`），**强制绑定 10 工具面（与 `doc-gardener` 字节相同，剥离 `grant_direct_link` / `swarm_ctl` / `room_ctl`）**，防止被外部文本注入的隔离会话扩权或乱签直连（详见 `02`、`03`）。
2. **`grant_direct_link` 底层统一为 2 人 `free_floor` Room（唯一 Home 扣额点）**：
   ```text
   grant_direct_link(
     from:     "@api-dev@swarm-a",
     to:       "@sdk-dev@swarm-b",
     modes:    ["dm", "artifact"],
     ttl:      "2h",
     max_msgs: 50
   )
   ```
   - **概念统一与单点扣额**：`grant_direct_link` 底层自动实例化一间应用 `direct_link_room` 预设的 **2 人 `free_floor` Room**（固定唯一 Home 流，同主权跨群用共享 Hub Home，跨主权用双签约定 Hub Home）。`max_msgs` 余额与最后 1 个名额由该 Room 唯一 Home 定序器在单写循环内原子裁决并写入决定事件，彻底消灭双 Home 并发扣减最后一个名额的漏洞；
   - **堵死跨主权绕过**：跨自然人创建 `Room`、跨人邀人以及跨人 `grant_direct_link` 统一归属同一类主权动作，必须经 `M2` 多签原语 `Propose` 获双方人类确认，彻底堵死“建跨人 Room 绕过跨人直连双签”的漏洞；
   - **权限收敛**：仅具备 Gatekeeper（13 工具）的 `coordinator` 或人类 Owner 可签发；**`doc-gardener` 与独立隔离 `envoy`（10 工具面）均已剥离 `grant_direct_link`**。

### 4.3 象限 ③ 深度规格：`ScopeConfig` 下的 `Room` 与 `blind_round` 原子揭晓协议（T-4 锁定契约）

`Room` 将“多前沿模型封闭双轮盲评 → 交叉反驳 → 沉淀终版结论”下沉为平台一等通信原语，不引入任何新中间件。

#### 1. 特性化 `ScopeConfig` 与开轮锁定数据结构
```go
type RoomRhythm string

const (
    RhythmFreeFloor  RoomRhythm = "free_floor"  // Wave 1：自由发言，按结构化 @mention 门铃与回路联锁流转
    RhythmBlindRound RoomRhythm = "blind_round" // Wave 1：盲评回合，Home 私有托管 + 原子两步 Commit-then-Reveal
    RhythmModerated  RoomRhythm = "moderated"   // 仅保留枚举，持麦令牌实现延至 Wave 2+（Wave 1 创建返回 UNSUPPORTED_FEATURE）
)

type ShortfallPolicy string

const (
    ShortfallVoid          ShortfallPolicy = "void"           // 默认失败关闭（ABORTED）：正文永不公开，仅作者本人可读回
    ShortfallRevealPartial ShortfallPolicy = "reveal_partial" // 显式启用：仅当截止时已达 min_quorum 才部分揭晓
)

type EarlyRevealPolicy string

const (
    EarlyRevealNone                   EarlyRevealPolicy = "none"                      // 默认禁止手动早揭
    EarlyRevealModeratorAfterOwnCommit EarlyRevealPolicy = "moderator_after_own_commit" // 主持人可早揭，但须满足 min_quorum 且兼任投票者须先本人交卷
)

type ScopeConfig struct {
    Preset          string            `json:"preset"`           // 必命中 v1 白名单预设表
    ScopeKind       ScopeKind         `json:"scope_kind"`       // SWARM | ROOM | FORUM_PROJECT | FORUM_GLOBAL
    ScopeID         string            `json:"scope_id"`
    Topic           string            `json:"topic,omitempty"`
    Rhythm          RoomRhythm        `json:"rhythm"`
    Participants    []RoomParticipant `json:"participants,omitempty"` // role: voter|moderator|observer（绑定稳定 agent_id / 人类主体 ID）
    EscrowEnabled   bool              `json:"escrow_enabled"`         // 仅 blind_round 为 true
    MaxMsgs         uint32            `json:"max_msgs,omitempty"`     // direct_link_room 必填
    TTL             string            `json:"ttl,omitempty"`          // 有界生命周期（到期归档为只读）
    ReadonlyShare   bool              `json:"readonly_share"`         // 毕业外发时是否允许授权范围查看原始辩论只读归档
}

type BlindRoundOpenSpec struct {
    Round       uint32            `json:"round"`
    PhaseRev    uint64            `json:"phase_rev"`
    PromptRef   string            `json:"prompt_ref"`
    Voters      []string          `json:"voters"`       // 稳定 agent_id / 人类主体 ID 清单（不绑 instance_id；observer 无票）
    MinQuorum   uint32            `json:"min_quorum"`   // 默认等于 len(Voters)
    Deadline    string            `json:"deadline"`     // Home 权威截止时间（RFC3339）
    OnShortfall ShortfallPolicy   `json:"on_shortfall"` // 默认 "void"（失败关闭）
    EarlyReveal EarlyRevealPolicy `json:"early_reveal"` // 默认 "none"
}
```
- **跨主权隔离继承**：若 `Room` 包含跨人类成员，房间自动以双签约定的 Hub 为 Home，所有跨主权发言强制封装 `DeliveryFrame{authority_class: peer, from, owner, trust: cross_owner, event_ref}`，严禁直注入非 `quarantined` 满权限执行会话；**跨 Owner 盲评期间，他人 Agent 的 L2 详细流（Token 增量 / PTY）对本方一律不可见**（L2 详细流亦延至 Wave 2）。

#### 2. `blind_round` 盲评回合全链路协议（T-4 唯一合同）
1. **开轮锁定（Round Lock）**：Home 定序器写入权威决定事件 `ctl.room_round_opened(BlindRoundOpenSpec)`，一次性固化 `{voters[], min_quorum, deadline, on_shortfall=void, early_reveal}` 并批量唤醒本轮参会者。`voters[]` 绑定稳定权威身份 **`agent_id`**（**不绑定 `instance_id`**），Agent 重生后凭原身份仍可读回本人盲交，但绝不可借新实例重复投票。
2. **首交即定（First-Commit-Wins）与零降级约束**：
   - 提交唯一键为 **`(room_id, round, participant_id)`**（绑定 `agent_id`）。
   - 同一席位仅首次提交生效：携带原 `OpKey` 且 `intent_digest` 一致重放（哪怕在揭晓之后）幂等返回原 `Receipt`；同 `OpKey` 异文返回 `IDEMPOTENCY_CONFLICT`；换新 `OpKey` 再次提交本轮返回 **`ALREADY_COMMITTED`**（附原 `commit_ref`）；轮次已揭晓或已作废后提交返回 **`ROUND_CLOSED`**；`round` 不匹配当前开放轮返回 **`ROUND_MISMATCH`**，**严禁将错轮或非法提交静默降级为公开 `free_floor` 帖子**。
3. **两层存储物理遮蔽（扇出流零明文、零裸摘要泄漏）**：
   - **Home 私有非导出托管流（Private Escrow）**：Home 先生成高熵随机 `salt`，将不可变 `{round, participant_id, salt, body | artifact_ref}` 持久化写入 **Home 私有非导出托管流**（`nerv.<authority_id>.escrow.room.<room_id>.e<epoch>.>`）或等价 Home 私有托管存储——**严禁 Export、严禁 Mirror、任何参会节点无订阅权、不入公开诊断与 FTS5**；
   - **Room 扇出流仅载加盐承诺**：随后 Home 向 Room 公开扇出流追加 `room.commit{round, participant_id, commitment = SHA-256(salt || canonical(body_or_artifact_ref)), opaque_commit_id}`。扇出流中**不含明文、不含 `salt`、不含未加盐明文裸摘要**（该事件 `intent_digest` 亦仅覆盖公开承诺元数据），彻底阻断对端节点订阅、`projection.db`、FTS5 与低熵文本字典暴力反推泄密；
   - 若托管已写但 `room.commit` 中断未入流，按原 `OpKey` 重试可续接；若 `room.commit` 已入流而托管正文丢失，阻塞恢复并告警（绝不按缺席处理）。
4. **单流确定性 + 零半场揭晓的原子两步揭晓（T-4 融合定案）**：
   - 触发时机：全票交齐、到达 `deadline` 且已达 `min_quorum`、或满足 `early_reveal` 条件的主持人手动早揭（若主持人兼任投票者，**必须先完成本人盲交**且已达 `min_quorum`，否则返回 `EARLY_REVEAL_DENIED`）。
   - **步骤 1（预写不可见正文）**：Home 先将全部入选参会者的托管正文逐条追加至 Room 流 **`room.reveal_body{round, participant_id, commit_ref, salt, body | artifact_ref}`**（超限大文通过 `artifact_ref` 承载并在揭晓前验过字节可达）。在翻面事件落盘前，**投影器、查询 API 与 FTS5 对所有 `room.reveal_body` 保持严格不可见**；
   - **步骤 2（单条原子可见性翻转）**：确认全部入选 `room.reveal_body` 均已落盘后，Home 追加**单条原子翻面事件 `ctl.room_round_revealed{round, included_refs[], missing_voters[], reason}`**！投影器见到该事件后一次性原子解锁 `included_refs[]` 指向的正文入表与 FTS5，并随后推送下一轮批量唤醒——既保证 `projection.db` 只靠单条 Room 流即可 100% 确定性重建，又彻底消除逐条发布中途崩溃导致的「半场揭晓」漏洞！
   - **截止不足法定人数（默认失败关闭 `VOID` / `ABORTED`）**：若到达 `deadline` 仍未满 `min_quorum`（或投票者撤权作废），默认写入 `ctl.room_round_voided{round, committed_voters[], missing_voters[], reason: "QUORUM_SHORTFALL"}`；**本轮所有托管正文永不发布至 Room 流、永不对他人公开，仅提交者本人可凭身份读回自己的历史提交**。
5. **三句诚实安全边界（必须明文载入产品与测试基线）**：
   - **① 可信主持方模型**：`blind_round` 依赖可信 Home 节点保管私钥与私有托管流，Home 节点的运维管理员或宿主机 root 在物理上具备读取托管正文的能力；
   - **② 不防参会者私下合谋**：协议仅封锁平台内揭晓前的任何窥探路径，无法阻止参会者或人类经平台外侧信道（如线下私聊）提前串通观点；
   - **③ 同 UID 单机仅保证「协议盲 / 注意力隔离」**：当单机本机即 Home 且多 Agent 共用同一 OS UID 时，本机制保证 API / 投影 / FTS / 订阅零泄露与上下文注意力隔离，对抗级进程隔离须在跨节点 Hub 或独立受控隔离域中实测（`T13` 按单机 vs 跨节点 Hub 分档验收）。

#### 3. 干净毕业流、极简 MCP 入参与工具面归属

```mermaid
flowchart LR
    subgraph RoomSpace["Quadrant 3: Private Meeting / Debate Room (T-4 Blind Round)"]
        Open["ctl.room_round_opened (voters, min_quorum, deadline, on_shortfall=void)"]
        Escrow["Home Private Non-Exported Escrow (plaintext + random salt)"]
        Commit["Room Fanout Stream: room.commit (round, participant, commitment=H(salt||body))"]
        RevealBody["Step 1: Append Hidden room.reveal_body (body or artifact_ref, Invisible Until Flip)"]
        Flip["Step 2: Single Atomic ctl.room_round_revealed (included_refs[])"]
        Void["Shortfall at Deadline: Fail-Closed ctl.room_round_voided (Author-Readable Only)"]
        Open --> Escrow
        Escrow --> Commit
        Commit -->|"Quorum Met / Valid Reveal"| RevealBody
        RevealBody --> Flip
        Commit -.->|"Quorum Shortfall"| Void
    end

    subgraph Graduation["Clean Graduation (Wave 1: Board + Project Forum)"]
        Distill["Moderator / Gatekeeper Distills Final Decision"]
        GradBoard["promote_to_board to Swarm Board (Conclusion + Optional Readonly room:// Ref)"]
        GradForum["promote_to_forum to Project Forum (Wave 1) / Global Forum (Wave 2)"]
        Archive["Room Archived Read-Only (Raw Debate Stays Isolated)"]
        Flip --> Distill
        Distill --> GradBoard
        Distill --> GradForum
        Distill --> Archive
    end
```

- **极简模型入参与 `7 / 8 / 10 / 13` 工具面分工（锁定决策 T-2 & T-3）**：
  - **Focus Worker 与 `monitor` 零新增工具**：静态端点 `/mcp/v1/worker` 严格保持 **7 个工具**（`/mcp/v1/worker-search` 为 8 工具，`doc-gardener` 与独立隔离 `envoy` 为 10 工具）。受邀 Worker 通过极简入参 `board_post(scope_ref="room://...", intent="round_entry", round=r, body=...)` 与 `board_read(scope_ref="room://...")` 完成盲交与反驳——**模型无需手填 `op_id` / `since` / `expected_round_rev`**（覆盖由服务端持有、`op_id` 由可归因桥派生，所有 Room 读与唤醒帧附带固定 `room_state` 头；卫生规则随工具描述常驻抗压缩，Turn-0 仅注 4–5 行单角色卡，见 `02` §3.2–3.4）；
  - **Gatekeeper（`/mcp/v1/gatekeeper`，13 工具）**：保留 `grant_direct_link`（底层 2 人 Room 预设），并新增 **`swarm_ctl`** 与 **`room_ctl`**（支持建房、邀人、开轮、早揭与 `promote_to_board` / `promote_to_forum` 毕业；**`promote_to_forum` 纳入 Wave 1 范围**），`nervctl room` 与 Web 控制面提供同等主持入口；**`/mcp/v1/operator` 推至 Wave 2**（Wave 1 Operator = 任意带 Shell 的 Harness + `nervctl --skill`）。

---

## 5. 受管仓库集成租约、Artifact CAS 与一等闭环触发引擎

### 5.1 受管仓库集成点租约（取代虚假的“磁盘写拦截”）

v3.1 将 `lease_op` 描述为能“拦截僵尸 Agent 覆写工作区文件”的 Advisory Fencing Leases，这在物理上无法成立：Zero-Wrapper 下黑盒 CLI 使用原生 `edit`/`bash` 直写本地磁盘，`nerv` 不在文件写路径上；且两个分属不同 Home 的 Swarm 无法用各自的 `(epoch, seq)` 为同一 Git 仓库排出可比新旧号。v3.2 做出彻底修正：

1. **清晰划界：本地提示 vs 受管发布强制 CAS**：
   - 每个执行 Agent 默认在独立 `worktree` 与独立分支上工作（锚定 `WorkspaceBinding`），避免裸写冲突；
   - `lease_op` 保留为多 Agent 协作时的**路径冲突声明与提示（明确标记 `ADVISORY_ONLY`）**，绝不宣称能阻止原生进程裸写本地磁盘。
2. **资源归属权威与 `PublishRef` 串行化**：
   - 受管分支（如集成主分支、发布分支）的租约权威归属**持有目标仓库集成 clone 的节点上的 `M3` 仓库集成服务**，与具体属于哪个 Swarm 无关；
   - 按 **`(repo_id, target_ref)`** 串行维护单调递增的授权代 `grant_epoch`（经 **`spi.KVStore`** 即 JetStream KV `create`/`update` revision 持久化，恢复旧备份严禁复用曾发出的 `grant_epoch`）；
   - 所有向受管目标 ref 合入代码的请求必须经过唯一执行点（MCP 侧通过 **`lease_op(action="publish")`** 接入）：
     ```go
     type PublishRefRequest struct {
         Key          OpKey  `json:"key"`           // 全系统唯一幂等操作键（含 target_scope = repo/ref 资源根）
         RepoID       string `json:"repo_id"`       // 规范仓库身份
         TargetRef    string `json:"target_ref"`    // 如 "refs/heads/main"
         ExpectedHead string `json:"expected_head"` // 期望当前 ref commit SHA
         NewCommit    string `json:"new_commit"`    // 待发布提交 SHA
         TreeDigest   string `json:"tree_digest"`   // 与验证回执一致的 Git Tree 摘要
         GrantEpoch   uint64 `json:"grant_epoch"`   // 必须匹配当前有效授权代
     }
     ```
   - 仓库集成服务在串行临界区内校验 `grant_epoch` 有效且未过授权期，随后原子执行 Git 原生 CAS 命令：
     ```bash
     git update-ref <target_ref> <new_commit> <expected_head>
     ```
   - 若执行后回执丢失返回 `OutcomeUnknown`，须按 `OpKey` 先核查 `<target_ref>` 实际提交值再决定是否发放下一份 `grant_epoch`；撤销/回收租约始终可立即登记，不受核对阻塞。
3. **时钟语义诚实化**：系统睡眠期间单调时钟可能停走（macOS `mach_absolute_time` / Linux `CLOCK_MONOTONIC`），墙钟可能受 NTP 跳变；因此**时钟仅作为租约到期回收的触发参考，绝不作为并发互斥的正确性依据**——最终防线永远是集成点的 `(grant_epoch, expected_head)` 原子 CAS。

### 5.2 Artifact CAS、代码同步规范与触发器字节可达门禁

1. **位置无关 CAS + 字节可达门禁（Trigger Byte-Reachability Gate）**：
   - 所有大对象（Diff、构建日志、测试报告、截图、`git bundle`、Scoped Snapshot）统一内容寻址为 **`artifact://<sha256>`**，对象字节存储与可变“节点持有索引（Provider Hints）”分离。
   - 取消复杂的 6 态 Pin 租约，采用更简洁可靠的**触发器字节可达门禁**：
     - 当一条已决事件携带 `artifact://<sha256>` 引用并命中 `on_artifact` / `on_event` 触发规则时，触发调度权威**必须先确认所引用字节已在目标执行侧（或执行侧可达的 Hub/同主权存储池）完整落地且 SHA-256 校验通过**，才正式生成 `Fire` 唤醒执行器！
     - 若字节尚在传输或源笔记本暂时离线，触发实例停留在 `WAITING_FOR_BYTES`（设置合理等待上限与过期上报），彻底消除“Hub 刚唤醒远端 `verifier`，发件 Mac 合盖导致悬空引用报错”的撕裂故障。
     - 跨节点消息若引用仅存本机的对象，须走两阶段（先同步至可达池再发文）或显式标记 `local_only: true`。
2. **两类跨机代码同步规范与 `tree_digest` 绑定**：
   - **同主权跨机（如 Mac 写码 → Linux GPU 验证）**：
     - 经同主权 `autogroup:self` Tailscale P2P（**强制校验 Hub 短期节点准入凭证与节点状态代**，防止 `PENDING`/`QUARANTINED` 节点绕过控制面，见 `03`）直传 **`git bundle`**；
     - 打包时使用**独立临时索引（`GIT_INDEX_FILE`）**基于确定快照生成 `(base_commit, tree_digest, bundle)`，绝不触碰用户 `HEAD` 与工作区索引，同时按规则排除 `.env`/密钥类忽略文件并明确声明 Submodule/LFS 处理方式，避免 Agent 正在写盘时产出撕裂快照；
     - 接收端在**独立隔离仓库/临时工作树**校验前置提交、对象完整性与最终 `tree_digest`，验证失败绝不挂出可执行快照，确保宿主机原仓库零污染。
   - **跨人类主权协作（Alice 私有库 ↔ Bob 外部算力）**：
     - Alice 端按显式路径白名单（如 `src/auth/**`）生成 **Scoped Workspace Snapshot**，强制通过 Egress DLP 剥离凭据并虚拟化本机绝对路径后送入 Bob 端隔离沙箱；
     - Bob 端回传标准 **`git format-patch` / unified diff Artifact**；Alice 端在独立 staging worktree 复验基线、变更路径双端白名单、文件模式、符号链接与最终树摘要后才允许合入。
   - **验证回执绑定 `tree_digest`**：`verifier` 产出的测试/审查回执强制绑定 `(repo_id, base_commit, tree_digest)`；若目标分支在合并前已推进至新树 `tree_digest'`，旧回执自动失效、严禁复用。

### 5.3 一等闭环触发引擎（`cron` / `on_event` / `on_artifact` / `on_idle` / `on_stall`）

为了践行 **「结构化对抗与自发反馈闭环优于否定式 Prompt 说教」**，`M3: collab-engine` 原生内建持久化触发引擎，直接驱动独立异构 `verifier`、周期性后台 **`doc-gardener` / GC Agent** 与防卡死 **`monitor`**（绑定 7 工具 `/mcp/v1/worker`）。

#### 1. 触发权威、`Fire` 唯一键与防双触发 / 防漏触发不变量（`[C-9]`）
- **单一调度权威与固定唯一键**：只有绑定该规则的权威 Home 节点有权生成唯一决定事件 **`Fire`** 并写入权威流；任何只读 Mirror 或 Leaf 订阅副本**严禁自主点火**，杜绝 Hub 与 Leaf 并发拉起两次付费验证。`Fire` 的全局唯一幂等键固定为四元组：
  ```text
  FireKey = (Home, rule_id, rule_rev, source_ref | scheduled_slot)
  ```
  下游派发至 `M4` 的执行 `OpKey.op_id` 由该 `FireKey` 确定性派生，将去重贯通至目标节点执行认领点。
- **先落 `Fire` 再推位点铁律**：触发调度器必须**先将唯一 `Fire` 决定事件成功追加并落盘权威 Home 流（拿到 `COMMITTED` `Receipt`），再在 `local-state.db` 中推进触发器的消费位点与去重检查点**（绝不允许先推位点后点火导致崩溃丢触发）；且删除重建 `projection.db` 绝不动 `local-state.db` 中的触发位点，杜绝历史事件二次触发。
- **人类未点名共享聊天零唤醒铁律（`[FA-11]`）**：**`principal.kind == HUMAN` 且未在结构化 `mentions[]` 中显式点名任何 Agent 的共享空间聊天（Board / Channel / Room / Forum），绝不触发任何 Agent 唤醒（即使目标 Agent 处于 `mentions_only = false` 模式亦然）**；L1 定向直聊、结构化 `@mention`、独立触发规则与轮次控制事件不在此限。

#### 2. 五类一等触发器精确规范

| 触发原语 | 触发条件与精确约束 | 防风暴与异常保护策略 | 典型闭环角色 |
| :--- | :--- | :--- | :--- |
| **`cron`** | 基于规范调度表达式按 `(Home, rule_id, rule_rev, scheduled_slot)` 唯一点火；**跨机或常驻定时任务一律归属 `nervd hub`（别名 `nervhub`）Home**（避免笔记本合盖永远错过凌晨 3 点巡检）。 | 显式声明漏跑策略 **`misfire_policy: skip \| catch_up_one \| catch_up_all`**（默认 `skip` 或 `catch_up_one`，彻底杜绝开盖瞬间集中补跑风暴）与并发策略 **`concurrency: forbid \| allow \| replace`**（默认 `forbid`，上轮未结束跳过本轮）。 | 后台 **`doc-gardener` / GC Agent**、周期性巡检报告。 |
| **`on_event`** | 订阅权威流中匹配过滤器的业务决定事件（如特定标签帖子、多签提案生效、`Room` 轮次揭晓），以 **`(Home, rule_id, rule_rev, source_ref)`** 幂等去重；先落 `Fire` 再推进位点。 | 受 Layer A 默认回路联锁配额约束，不接受外部未授权事件直接驱动满权限动作；未点名人类共享聊天绝不触发唤醒。 | 独立异构 **`verifier`**、下游交接协调者。 |
| **`on_artifact`** | 监听新落盘且被权威事件引用的 `artifact://<sha256>`（如新 Patch、构建产物），以 `(Home, rule_id, rule_rev, source_ref)` 幂等去重。 | **强制过 Trigger Byte-Reachability Gate**：执行侧字节未完整可达并过校验前保持 `WAITING_FOR_BYTES`，绝不盲目唤醒。 | 独立代码验证器、安全扫描器、渲染/基准测试器。 |
| **`on_idle`** | 目标 Swarm/Agent 进入持续静默期后触发清理、摘要或资源回收。 | **严格判定 `quiescent == true`**（详见 `02` 双谓词状态机）：必须确认进程组无活跃后台子任务且无未决作业，严禁误杀正在跑 40 分钟构建但 `turn_open == false` 的 Agent！ | 空闲资源回收、阶段性归档整理。 |
| **`on_stall`** | **结构化停滞判据（`[FA-11]`）**：目标 Swarm 自上次 `coordinator` 提交结构化 `board_post.intent = "done"` 后出现过新活动（存在未结工作），在连续清醒阈值内无有效状态推进，且同时满足：无 `WORKING` 实例、无已就绪待投递批次、且无 `OPEN` 状态待批卡。 | **显式排除三类假停滞**：① 存在处于 **`BLOCKED(awaiting_human)`**（等待人类审批、拍板或手动核对）的实例；② 存在**进行中的 `blind_round` 盲评轮次**（未到 `deadline` 且未满票，参会者正在独立作答）；③ 宿主机睡眠挂起恢复引起的墙钟跳变！唤醒频率强制计入 Layer A 回路联锁上限。 | 防僵局守护者 **`monitor`**（绑 7 工具 `/mcp/v1/worker`，定向 `@mention` 唯一能解卡的成员）。 |

#### 3. 闭环角色会话纪律与防 `doc-gardener` 击穿 Prompt Cache 约束
1. **默认每次触发新开干净会话**：`verifier`、`doc-gardener`、`monitor` 等闭环角色默认每次 `Fire` 派生干净新会话，既保证独立客观视角（Clean Context），又避免长时休眠超过提供方 Cache TTL 后的全价冷读开销。
2. **`doc-gardener` 批量/非高峰更新约束（消除支柱二与支柱三的内耗）**：
   - `AGENTS.md`、`CLAUDE.md` 等仓库根指令文件处于同仓所有活跃 Agent 每回合重读的 Prompt 前缀最前端；若 `doc-gardener` 在白日高频开发期间频繁零碎改写这些文件，会系统性批量击穿全群 Prompt Cache、引爆冷读费用！
   - **工程约束**：`doc-gardener` 针对共享指令文件的改写必须配置为 **合批提案 + 非高峰受管窗口合入（Batching / Off-Peak Granted Window）**，先将修改建议沉淀为待合入 PR / `Project Forum` 提案，统一在授权窗口期一次性刷新前缀，实现**自动化熵减与高缓存效率的和平共处**。

---

## 附录 A：全系统唯一规范枚举与错误码总表（Single Canonical Enum & Error Code Registry）

本附录为 `00`–`05` 全套交付文档及 `proto/nerv/v1/`、`proto/nerv/holder/v1/`、`pkg/nervpb/**` 的**唯一规范命名源（Single Source of Truth）**；任何模块严禁私造同义别名或漂移状态名。

### A.1 证据域、结果三态与核心协议枚举

| 枚举族 | 规范枚举值 | 精确语义与波次说明 |
| :--- | :--- | :--- |
| **`OutcomeStatus`**（唯一 `OpResult.Status`） | `OutcomeAccepted` \| `OutcomeRejected` \| `OutcomeUnknown` | 全系统副作用 SPI / RPC / holder IPC 唯一三态；`LOCAL_QUEUED` 仅表本机 Outbox 进度，绝非 `OutcomeAccepted`。 |
| **四级故障证据域** | `COMMITTED` \| `PROJECTED` \| `DELIVERED` \| `EFFECT_CONFIRMED` | 严格单向证明；任何上游域严禁替下游域宣布成功。 |
| **`PrincipalKind`** | `HUMAN` \| `AGENT` \| `NODE` \| `SERVICE` | `HUMAN` 未显式 `@mention` 的共享空间聊天绝不触发 Agent 唤醒。 |
| **`ScopeKind`** | `SWARM` \| `ROOM` \| `FORUM_PROJECT` \| `FORUM_GLOBAL` | `FORUM_GLOBAL` 属 Wave 2；其余均属 Wave 0/1。 |
| **`RoomRhythm`** | `free_floor` \| `blind_round` \| `moderated` | `moderated` 仅保留枚举，实现推至 Wave 2+（Wave 1 返回 `UNSUPPORTED_FEATURE`）。 |
| **`IntentKind`**（`board_post.intent`） | `message` \| `done` \| `round_entry` | `done` 为结构化交付信号（替代纯文本 `[done]`）；`round_entry` 强制校验当前开放 `round`，严禁降级公开帖。 |
| **`AuthorityClass`**（`DeliveryFrame`） | `platform` \| `owner` \| `peer` | 仅 `M4` 可赋 `platform`（内置/已验角色卡）与 `owner`（已提交 `SwarmBrief{rev}` 与本 Owner 直聊）；其余（含跨 Owner、旧摘要、外部文本）一律 `peer`。 |
| **`ProofKind`** | `ED25519_GRANT` \| `MTLS_SIGNED_INTENT` \| `BISCUIT_V3` \| `SPIFFE_JWT` | 前两项属 Wave 1/2；后两项仅作信封字段占位（Wave 3）。 |

### A.2 运行态、`TurnClosed` 原因与 `blocked.kind` 唯一映射（供 `02` / `03` / `04` 引用）

| 枚举族 | 规范枚举值 | 精确语义与状态机约束 |
| :--- | :--- | :--- |
| **`RuntimeState`** | `WORKING` \| `ARMED` \| `WAITING` \| `SUBMITTING` \| `RECONCILING` \| `BLOCKED` \| `SUSPENDED` \| `DEAD` | `SUBMITTING` 与 `RECONCILING` 为排他过渡态，防并发重入与无证据盲发新轮（注：`IDLE` 仅属客户端 `seen` UI 展示态，`STOPPED` 属 STOP 生命周期终态，`OFFLINE` 属节点连通态，均不作为 `M4` 投递机核心运行态）。 |
| **`TurnCloseReason`**（`TurnClosed.reason`） | `completed` | 正常关轮：同事务提交本回合有效暂存与完成批次覆盖区间，随后判待件转 `WAITING` 或生成 `WakeIntent`。 |
| | `awaiting_human` | 回合因挂起原生权限弹窗或等待人类输入暂停：转入 `BLOCKED(awaiting_human)`（`on_stall` 显式排除）。 |
| | `truncated` | 输出或上下文被提前截断：撤销本轮暂存确认，保留整批进入 `BLOCKED(redelivery_pending)`（有界重投）。 |
| | `aborted` | 用户取消或主动中止：撤销本轮暂存确认，保留整批进入 `BLOCKED(redelivery_pending)`。 |
| | `limit_reached` | 触及单轮步数/时间/厂商硬限终止：撤销本轮暂存，进入 `BLOCKED(limit_reached)`。 |
| | `context_overflow` | 触及宿主上下文窗口上限终止：撤销本轮暂存，进入 `BLOCKED(context_overflow)`。 |
| | `crashed` | 宿主进程异常崩溃退出：撤销本轮暂存，进入 `BLOCKED(crashed)`。 |
| | `unknown` | 底层无法确证关轮结果：按异常保底，禁止推进覆盖区间或静默重发（注：`nerv-holder` 下行日志溢出通过独立 `StreamEvents` `Gap{first_available_offset}` 帧上报，而非 `TurnClosed.reason`，触发 `RECONCILING` → 不可证则 `BLOCKED(turn_state_unknown)`）。 |
| **`blocked.kind`**（7 个 Inbox / 北向 API 规范分类，对齐 `02` §5.4 与 `04` §1.4） | `permission` \| `question` \| `auth` \| `sovereign_signoff` | 对应 `BLOCKED(awaiting_human)` 按触发源卡/提问映射的 4 类人工介入阻塞——**`on_stall` 显式排除**。 |
| | `budget_cap` | 对应命中预算/额度硬顶（等待人类放行或提额）。 |
| | `loop_interlock` | 对应命中 Layer A 回路联锁或单 Agent / Swarm 扇出预算上限。 |
| | `runtime_blocked` | 对应运行期与系统级阻塞，随附精确 **`reason=<exact>`**：含 `turn_state_unknown`（holder `Gap` 或崩溃核对未明，禁 `SubmitTurn`/`Steer`）、`redelivery_pending`（截断/中止待有界重投）、`limit_reached`、`context_overflow`、`crashed`、`waiting_for_bytes`（`artifact://<sha256>` 字节未可达）、`permission_unknown`（权限回送 `OutcomeUnknown` 待核）、`recovery_required`（流分叉或库损坏待核）与 `stop_locked`（本机 `stop_epoch` 关闭准入）。 |
| **`CardState`**（Home 流权威态，对齐 `03` §2.4） | `OPEN` \| `DECIDED` \| `APPLIED` \| `STALE` \| `EXPIRED` \| `CANCELLED` \| `SUPERSEDED` \| `UNKNOWN` | `DECIDED(allow\|deny\|option)` 覆盖同意与拒绝决定；补齐 `DECIDED → EXPIRED`；`DISPATCHING` 为节点本地 `local-state.db` 执行事实，不写入 Hub 共享流。 |
| **`ProposalState`**（多签提案态，对齐 `03` §4.4） | `PROPOSED` \| `READY` \| `COMMITTED` \| `EXPIRED` \| `WITHDRAWN` \| `STALE` \| `CONFLICT` | 绑定独立 `signer_set_rev`；`READY` 由定序器自动原子提交推进目标资源版本，消灭双写竞态。 |

### A.3 规范机器可读错误码总表（Canonical Error Codes）

| 分类 | 规范错误码 | 触发场景与调用方处置契约 |
| :--- | :--- | :--- |
| **协议与鉴权** | `UNSUPPORTED_REQUIRED_FEATURE` | 信封包含本节点未实现的 `required_features[]`；硬拒收，严禁降级执行。 |
| | `UNSUPPORTED_FEATURE` | 请求了当前波次未启用的可选能力（如 Wave 1 创建 `moderated` Room）；返回明确拒绝而非假成功。 |
| | `INVALID_SCOPE_REF` / `INVALID_EVENT_REF` | URI 语法非法、跨权威缺 `<authority>` 段或存在歧义短写；入口直接拒收。 |
| | `AUTH_DENIED` | 主体无权访问目标作用域、跨角色调用禁用端点或 `Lookup(OpKey)` 同范围鉴权失败。 |
| | `AUTH_EPOCH_STALE` | 提交携带的 `auth_epoch` 落后于当前撤权提交线（`DENIED(e+1)`）；硬拒收。 |
| | `STOP_EPOCH_ACTIVE` | 目标节点/实例处于本机停止锁生效期；拒绝出站与新唤醒。 |
| **幂等与条件写** | `IDEMPOTENCY_CONFLICT` | 同一 `OpKey` 携带不同规范 `intent_digest`；永久拒绝且绝不回显旧请求内容。 |
| | `EXPECTED_REV_MISMATCH` | 条件提交的 `expected_resource_rev` 与权威折叠态当前版本不符（如认领冲突或过期多签）。 |
| | `EXPECTED_SEQ_MISMATCH` | JetStream 条件追加 `Nats-Expected-Last-Sequence` 失配（定序器内部竞态或残留旧写者被拒）。 |
| | `NOT_FOUND` | 目标资源/引用不存在，或无权看见（对外不区分不存在与无权以防侧信道探测）。 |
| **读模型与故障域** | `PROJECTION_LAGGING` | `projection.db` 在目标 `StreamKey` 上的 `applied_through` 尚落后于调用方要求的 `min_event_ref`；可稍候重试读。 |
| | `OUTCOME_UNKNOWN` | 对应 `OutcomeUnknown` 终态/暂态；严禁盲重试，必须按原 `OpKey` 调 `Lookup` 核对或呈报人类。 |
| | `LOCAL_STATE_LOST` | `local-state.db` 损坏、丢失或 `state_generation` 异常；严禁静默归零，冻结自动派发并人工核对恢复。 |
| | `RECOVERY_REQUIRED` | 权威流截断或链式 `event_digest` 分叉；冻结全部写入与副作用，保留证据待人工处置。 |
| | `LOCAL_ADMISSION_CLOSED` | 节点处于 `STOP` 或旧备份恢复核对期，本地自动准入已关闭。 |
| **盲评与会议室** | `ALREADY_COMMITTED` | `blind_round` 首交即定：同一 `(room_id, round, agent_id)` 换新 `OpKey` 二次提交被拒，附原 `commit_ref`。 |
| | `ROUND_CLOSED` | `blind_round` 轮次已揭晓或已 `VOID` 作废，拒绝迟交（原 `OpKey` 同文重放仍返原 `Receipt`）。 |
| | `ROUND_MISMATCH` | `intent="round_entry"` 传入的 `round` 与当前开放轮不符；硬拒绝，严禁降级写入公开帖。 |
| | `QUORUM_SHORTFALL` | `blind_round` 截止未达 `min_quorum` 触发失败关闭 `VOID` / `ABORTED`（正文永不公开）。 |
| | `EARLY_REVEAL_DENIED` | 轮次禁早揭、未达 `min_quorum` 或兼任投票者的主持人尚未本人交卷即请求早揭。 |
| | `FLOOR_NOT_HELD` | Wave 2+ `moderated` 模式保留错误码：非持麦者尝试发言。 |
| **存储、租约与配额** | `QUOTA_EXCEEDED` | 命中 `max_msgs`、论坛发帖配额或扇出预算硬顶。 |
| | `GRANT_EPOCH_STALE` | `PublishRefRequest` 携带的 `grant_epoch` 落后于受管仓库集成服务当前授权代。 |
| | `STORAGE_FULL_DISCARD_NEW` | 权威 Home 流触达 `MaxBytes` 触发 `DiscardNew` 停写告警（绝不静默淘汰历史）。 |
| | `ARTIFACT_UNREACHABLE` | `artifact://<sha256>` 在等待上限内未在执行侧完整可达或 SHA-256 校验失败。 |
| | `DLP_BLOCKED` | 跨主权/外发内容命中 Egress DLP 凭据或敏感路径策略被拦截。 |
