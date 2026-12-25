# `nerv` v3.2.1 架构与开工交付包 — 总览、决策总账与文档导览（00-INDEX）

> **项目名称与协议**：**`nerv`**（单二进制多角色 `nervd hub|node|standalone|holder|connect` [`nervhub` 保留为 `nervd hub` 别名] + 统一 CLI `nervctl`，配置：`nerv.toml`） ｜ **Go + TypeScript** ｜ **Apache 2.0**  
> **交付包版本**：**v3.2.1 Final（两轮双模型交叉辩论收口 — 全量合入阶段 A+B 13 项阻断 P0、三界代码/功能架构重构与 `T-1`–`T-4` 终审定案，放行目标节点 Pre-Wave-0 与 Wave 0 并行开工）**  
> **基准日期**：2026-12-25  
> **设计来源与验证底座**：综合 6 条专题深度调研（OpenAI EIM-1 & Anthropic 2026 实证、Antigravity Native Swarm 源码机制、开源多 Agent 编排器与通信协议、Tailscale/Headscale 双轨组网、多人类主权联邦）、本机 **`herdr` Gen 1 + Gen 2 (`herdr-core`/`herdr-app`)** 深度剖析，以及经隔离 `herdr` 会话实机执行的 **两轮双模型独立盲评与正面交叉辩论**（v3.1→v3.2 首轮与 v3.2→v3.2.1 次轮全包及代码/功能架构深度辩论：Codex `GPT-6.3 Astra xhigh` × Claude Code `Fable 5.2`）全部裁决成果。

---

## 一、定位与五大第一性哲学铁律

**`nerv` 是面向异构 Agent 的底层调度、通信、辩论与自发反馈闭环神经网络（Unopinionated, Zero-Behavioral-Wrapper, Headless-First Multi-Agent Nervous System）。**

就像操作系统提供进程、Socket、Cron 与 POSIX 权限（只划定谁能连谁、提供触发原语，绝不教进程怎么写算法），`nerv` 从第一行代码起坚守 **5 条不可妥协的铁律**：

1. **机制与策略分离（Mechanism, Not Policy）× AGY 级极简抗压缩基线**：Layer A 只做极简中立基础设施内核（连通/身份/管道 ACL、单写权威定序、中立 4 宫格通信原语、自发触发器、Headless 契约）；同时参考 Antigravity Swarm 的克制风格，采用**两层抗压缩极简内置基线**——至多 6 条看板操作卫生规则内嵌 MCP 工具描述（不随原生上下文压缩丢失：`mentions[]` 结构化点名、`ref_get` 引用替代复述、`intent="done"` 终态、服务端托管游标无须模型手填 `since`/`op_id`），Turn-0 静态 Brief 头仅放当前单角色 **4–5 行卡片**（CI 硬上限 ≤5 行 / 480B，`prompt_mode` 与 `--no-default-prompt` 仅归属 Owner Profile / CLI，仓库级 `nerv.toml` 严禁携带任何提示词或模式），坚决拒绝厚重预设流程与 500 行否定式说教；Layer B 预留 `prompt_append` / 角色覆写 / 5 拦截点 Hook 管线 / `open|guarded|federated` 预设，随模型变强随时可卸脚手架。
2. **结构化对抗与自发反馈闭环 > 否定式 Prompt 说教**：拒绝写 500 行“不准写 Bug、不准发散、不准腐化文档”的否定式说教（避免 Anthropic 实证的 +1,200% 规则债与 61,435 次/日审批风暴）；通过一等 `cron`/`on_event`/`on_artifact`/`on_idle`/`on_stall` 触发器与独立异构角色挂载，原生运行独立 `verifier`、周期性后台 **Doc-Gardening / GC Agent** 与防卡死 `monitor`。
3. **上下文源头洁净原则（Clean-by-Construction Context）**：绝不等窗口发臭再靠事后 Compaction 善后（既稀释注意力又引入 OpenAI 2026-09 证实的压缩摘要投毒面）。从诞生第 0 轮即靠 **Focus Worker 7 工具（零 `forum_*`）+ 统一只读 `ref_get(uri)`** 实现物理注意力隔离、靠廉价派生干净新会话与 `handoff.json` 取代脏会话硬压、靠 `nerv` 后端真相源让总管 Agent 随时 `/new` 无状态重置。
4. **零行为套壳 × 显式进程所有权（Zero Behavioral Wrapper, Explicit Process Ownership）**：绝不覆写、劫持或阉割本机已装的 **Codex / Claude Code / Antigravity (`agy`) / OpenCode / Pi / DeepSeek Harness (`dsh`)** 原生默认配置、权限与工具；同时对平台创建的 `Spawned` 会话以单二进制多角色 `nervd holder`（**`nerv-holder` 5 项极窄职责**：一 Agent 一 holder、永不停读 stdout/stderr、协议帧对齐落盘环与 `Gap` 显式上报、上行完整帧写日志 `WRITTEN@up_offset`、`control_rev` 单附着抢占与 OS 保活）显式持有 stdio 管道与进程组信号，实现 `nervd` 热升级/崩溃时运行中 Agent 毫发无损。
5. **极简正交四粒度 + 跨群单门禁防风暴 + 诚实安全边界**：逻辑轴 **`Project → Swarm → Agent`** × 物理轴 **`Owner → Node`**（`WorkspaceBinding` 为一等运行时元数据，非第 5 层级）；蜂群内照抄 Antigravity Swarm，蜂群间默认经 **`envoy` 角色标志位**（小中型群 `coordinator` 兼任消去二传手税，大群/跨人独立隔离并绑定 10 工具面）+ 限时 `grant_direct_link`（底层统一为两人 `free_floor` Room 预设，跨 Owner 触发双签 Card）互通；不自欺欺人，诚实声明 `open` 档同 UID 为同一信任域，所有跨主权与高危扩权收口至进程外硬门禁与物理人类在场签字。

---

## 二、v3.1 → v3.2 → v3.2.1 关键架构演进与终版加固总览

| 升级维度 | 早期隐患 / v3.2 次轮辩论检出缺口 | v3.2.1 终版定案（详见各专项规范） |
| :--- | :--- | :--- |
| **存储、身份与定序语义** | 单一成功码、双写 SQLite、`Principal` 两版本与 URI 缺权威段、缺少单写者硬件约束与 Home 落盘默认值、节点级 Outbox FIFO 队头阻塞 | 4 级故障域 + 一等 `Unknown(op_id)` + `Lookup(ctx, OpKey)` 同范围鉴权；唯一超集 `Principal`（拒 `issuer == authority_id`）、4 元组 `OpKey = (issuer, subject_id, target_scope, op_id)` + 全语义 `intent_digest` + 链式 `event_digest`；**物理双 SQLite `projection.db`（纯净重建 + CJK FTS5）vs `local-state.db`（`synchronous=FULL` + 外锚 `state_generation`，由 `internal/platform/localstore` 统管）**；无流 ingress + 仅 Home 定序器享流写 ACL + Home 默认 `sync_interval: always` + `DenyDelete/DenyPurge`；Outbox 缩窄为 `(author_agent, target_scope)`；带权威段路径 URI `board://<authority>/<swarm>/<epoch>[/<seq>]`；受管 `git update-ref` CAS（→ `01`） |
| **4 宫格空间与 Room 统一** | 缺独立私密辩论空间；v3.2 `blind_round` 密文进扇出流致 `T13` 物理遮蔽失效；跨群 DM 归属不明与论坛 `blind_commit` 语义重复 | 同 JetStream 底座零新引擎内置 **Private Meeting Room / Debate Room**；**概念去重**：跨群 `grant_direct_link` 统一为**两人 `free_floor` Room 预设**（带 TTL + `max_msgs`，单一 Home 扣额点），DM 收口为群内私聊；**删除论坛 `blind_commit`**（盲评统一开 `blind_round` Room 并经 Wave 1 `promote_to_forum` 沉淀）；`moderated` 持麦延 Wave 2+；**`blind_round` 物理盲交与原子揭晓（T-4）**：扇出流仅含加盐承诺 `commitment = H(salt \|\| body)`，正文独占写入 Home 私有非导出托管流，**首交即定（First-Commit-Wins）** + 不足法定人数默认 `VOID`，揭晓先写 `room.reveal_body`（大文用 `artifact_ref`）再写**单条原子翻面事件** `ctl.room_round_revealed(round, included_refs[])` + 三句诚实信任边界（→ `01` / `02`） |
| **运行时、SPI 与 MCP 工具面** | `AttachExisting` 不可行；v3.2 缺 `CancelTurn`、缺 `nerv-holder` 上行写日志、缺 `SUBMITTING`/`RECONCILING` 排他态、模型手填 `since`/`op_id` 易错、缺 `swarm_ctl`/`room_ctl`/`lease_op(publish)` | 单二进制多角色 `nervd hub\|node\|standalone\|holder\|connect`（`nervhub` 别名）；**5 项极窄职责 `nerv-holder`**（永不停读 stdout/stderr、帧对齐落盘环 + `Gap → BLOCKED(turn_state_unknown)`、上行写日志、`control_rev` 抢占 + OS 保活）；**16 方法 `HarnessDriver` SPI**（补 `CancelTurn`，全副作用统一 `OpKey`/`OpResult`）；`Link = Bridge + 人类代理身份`；**MCP `2026-07-28` 分角色静态端点 `7 / 8 / 10 / 13`（T-2）**（`worker` 7 含 `lease_op(publish)` 服务 Focus Worker/`verifier`/`monitor`；`worker-search` 8；`gardener` 10 与隔离 `envoy` 共用；`gatekeeper` 13 含 `grant_direct_link` + `swarm_ctl` + `room_ctl`；`/mcp/v1/operator` 延 Wave 2）；**极简模型 Schema + ≤6 条卫生规则进工具描述 + Turn-0 仅 4–5 行单角色卡（T-3）**；`wait_generation` + 按键驱动 60s 硬上限 `draft_wait`（→ `02`） |
| **安全、联邦与人机治理** | 同 UID 边界模糊、仓库 `nerv.toml` RCE/提示注入、伪进程内审批断层、本机 UDS 弹窗自批漏洞、跨主权撤权与多签 `membership_rev` 误失效 | 诚实同 UID 边界 + 节点级 `Delegation`（`origin_nodes[]` 禁 `temporary`）+ Owner Profile 白名单（`prompt_mode` 严禁进仓库 `nerv.toml`）；**`M2` 零存储纯 `Decide/Apply` 状态机（T-1）**（控制账落 Home 流，节点侧 `DISPATCHING`/`STOP` 落 `local-state.db`）；3 档物理在场（Wave 1 `DEVICE_BOUND` = `nervctl device sign`）+ SSH Device-Code（仅印短码与权威名）；**权限中继安全底线**（默认禁 UDS 弹窗、个人 Hub 允许 TTL 非流中继原文、共享 Hub 严格直连或 `LOCAL_ONLY`、无头会话补 `nervctl inbox show/answer`）；同 Hub per-Owner NATS Account + 跨 Operator mTLS `SignedIntent`/`Receipt`；跨主体新准入一律在线过权威点；多签 `Change` 绑独立 `signer_set_rev`（→ `03`） |
| **三界代码架构、API 与黄金路径** | `M2`/`M6` 持久化孤儿、`pkg/spi` 与 `sdk/go` 重复建模、假进程内 DI `spi.ApprovalRouter`、缺少空白机首启与卡住处置闭环 | 按**「模块 / 存储 / 进程」三界重切接缝**：Proto 纯消息生成至 **`pkg/nervpb/**`（`M0`，零 Connect 依赖）**、Connect 桩留 `sdk/go`；抽出 **`internal/platform/localstore`** 与 **`internal/app`** 组合根；删 `spi.ApprovalRouter`，`pkg/spi` 标明 `inproc`/`submit`/`consume` 端口，替换 `spi.EventStream` 为 **`spi.AuthorityLog` + `spi.KVStore`**（`M6` 零存储）；分作用域 `EventRef` 屏障重同步 + TCB Web 红线；统一 **`nervctl` Day-1 黄金四命令**（`up`/`swarm start`/`chat`/`room start`）+ 卡住四件套（`explain`/`cancel`/`steer`/`kill+respawn`）；**7 泳道 + 独立 V**；清删 Day-1 空壳目录（→ `04`） |
| **探针卫生、冻结门与交付验收** | 探针直接操作真实活 TUI 并入库原始权限帧、`buf breaking` 冻结门自举死锁、营销数字替代可证伪验收 | **「牺牲会话、不牺牲身份」探针卫生铁律** + 新增第 11 项 MCP 客户端协议代探针 + 真实 `systemctl`/`launchctl` 保活实测；**两级证据冻结门**（外部适配契约凭 Pre-Wave-0 轨迹入稳；原生契约凭 Wave 0 双进程 Hub+Node `skeleton-e2e` 轨迹在 **Gate W0** 锁定）；升级为 **`T1`–`T15` 可证伪故障注入验收矩阵**；显式划清 Wave 2/3 延后边界（→ `05`） |

---

## 三、`nerv` v3.2.1 终版决策总账（`D1`–`D12` — 架构决策已定，外部与原生接口分别凭 Pre-Wave-0 / Gate W0 证据晋升锁定）

### 3.1 核心架构决策总账（`D1`–`D12`）

| 编号 | 决策域 | 最终定案（v3.2.1 Final） | 权威细则位置 |
| :---: | :--- | :--- | :---: |
| **D1** | **项目代号、二进制与开源协议** | **`nerv`**（单二进制多角色 **`nervd hub\|node\|standalone\|holder\|connect`**，保留 `nervhub` 为 `nervd hub` 别名；统一 CLI **`nervctl`**；配置 `nerv.toml`） ｜ **Apache 2.0** | `00` / `04` |
| **D2** | **语言栈与仓库形态** | **Go**（`M1`–`M6` + `internal/platform/localstore` + `internal/app` + `nervd` + `nervctl`）+ **TypeScript**（`M7` Web/插件）+ **Buf Protobuf**（`proto/nerv/{v1,v1alpha1}` + `proto/nerv/holder/v1` → 纯消息 `pkg/nervpb/**` + Connect 桩 `sdk/go`）模块化 Monorepo（目标节点初始化） | `04` / `05` |
| **D3** | **存储与定序架构** | **嵌入式 NATS JetStream 2.12**（无流 ingress + 仅 Home 定序器流写 ACL + `Nats-Expected-Last-Sequence` + Home 默认 `sync_interval: always` + `DenyDelete/DenyPurge` + 4 元组 `OpKey` 永久幂等 + 链式 `event_digest`）+ **物理双 SQLite**（`projection.db` 可重建 + `local-state.db` `synchronous=FULL` + 外锚 `state_generation`，由 `internal/platform/localstore` 统一承接）+ 带可省权威段 URI + 受管 `git update-ref` CAS | `01` |
| **D4** | **4 粒度与 4 宫格空间** | 逻辑 `Project → Swarm → Agent` × 物理 `Owner → Node`（`WorkspaceBinding` 元数据）；**Swarm Board + 群内 DM + Private Meeting Room（`free_floor` / 物理盲交原子揭晓 `blind_round`；`moderated` 持麦延 Wave 2+）+ 2 级 Public Forum**，共享单一 JetStream 引擎；**跨群 `grant_direct_link` 统一为两人 `free_floor` Room 预设**；**删除论坛 `blind_commit`**（盲评开 `blind_round` Room 经 Wave 1 `promote_to_forum` 沉淀） | `01` |
| **D5** | **6 大原生 Harness、16 方法 SPI 与所有权** | **Codex / Claude Code / Antigravity (`agy`) / OpenCode / Pi / DeepSeek Harness (`dsh`)** + 通用 ACP + Worker SDK（`driver-herdr-core` 移出核心仓作 Wave 2+ 可选外部驱动）；**16 方法 `HarnessDriver` SPI**（补 `CancelTurn`，全副作用统一 `OpKey`/`OpResult`，`Lookup` 不依赖 `Handle`）；**零行为套壳原样调用本机默认配置** + 5 项极窄职责 **`nerv-holder`**（含帧对齐落盘环与上行完整帧写日志）；`Link = Bridge + 人类代理身份`，`nervctl promote` 默认 `ForkFromHandoff + Link` | `02` |
| **D6** | **角色静态工具面（`7/8/10/13`）、抗压缩基线与状态机** | **MCP `2026-07-28` 分角色静态 URL 端点（路径版本号字节冻结，默认双栈兼容旧 `initialize`）**：`/mcp/v1/worker` **7** 工具（含 `lease_op(publish)`，服务 Focus Worker / `verifier` / **`monitor`**）、`/mcp/v1/worker-search` **8** 工具（+ `forum_search`）、`/mcp/v1/gardener` **10** 工具（`doc-gardener` 与**隔离 `envoy`** 共绑，无直连/无控制权）、`/mcp/v1/gatekeeper` **13** 工具（+ `grant_direct_link` + Profile 包络受限 `swarm_ctl` + `room_ctl`）；`/mcp/v1/operator` 延至 Wave 2（Wave 1 = 原生 Harness + `nervctl --skill`）；**极简模型 Schema + ≤6 条卫生规则进工具描述 + Turn-0 仅 4–5 行单角色卡**（CI 硬上限，`prompt_mode` 严禁进仓库 `nerv.toml`）；`M5` 事实事件 + `M4` 双谓词 + `SUBMITTING`/`RECONCILING`/`wait_generation` + 按键驱动 60s 硬上限 `draft_wait` | `02` |
| **D7** | **本地信任、零存储 `M2` 与物理签字门** | 诚实同 UID 边界 + 节点级 **`Delegation`**（`origin_nodes[]` 禁 `temporary`）+ Owner Profile 白名单（仓库 `nerv.toml` 严禁提示词与越权键）；**`M2` 零存储纯 `Decide/Apply` 状态机**（Card/Proposal/Delegation/Revocation 全落 Home 流，节点侧 `DISPATCHING`/`STOP` 落 `local-state.db`）；**`VERIFIED`/`DEVICE_BOUND`（Wave 1 = `nervctl device sign`）/`SESSION_ONLY`** 三档在场 + SSH Device-Code（仅印短码与权威名）；4 类主权动作（含跨 Owner 建房/邀人）物理签字；本机 UDS 应答弹窗默认关闭，个人 Hub 允许 TTL 非流中继原文、共享 Hub 严格直连或 `LOCAL_ONLY`，无头会话配 `nervctl inbox show/answer` | `03` |
| **D8** | **Tailscale 与跨主权联邦** | 个人机 **User-Owned 无 Tag**、共享基建打 Tag + Headscale Deny-by-Default（`group:admins`）+ P2P Hub 准入校验（`--via` 临时沙箱延至 Wave 2/3，须前置信任契约 RFC）；**同 Hub 多人 = per-Owner NATS Account**，**跨 Operator = 应用网关 mTLS `SignedIntent`/`Receipt`**（消息体入 `v1`）；Wave 3 挂载 Biscuit/Pattern B（信封仅保留 `proof_kind`/`proof_bytes` 占位）；撤权提交线 `ACTIVE(e)→DENIED(e+1)`（跨主体新准入一律在线过权威点，`auth_epoch` 按 `(authority, peer_owner)` 分代） | `03` |
| **D9** | **双轨人机交互与多人治理** | **80% Personal Operator Agent**（Wave 1 = 任意原生 Harness + `nervctl --skill`，后端真相源 + 随时 `/new`；`/mcp/v1/operator` 延 Wave 2）+ **20% 确定性直控薄层**（Wave 1 黄金四命令 `nervctl up/swarm start/chat/room start` + 最小 TCB Web 确认端 + 卡住处置四件套 `explain/cancel/steer/kill+respawn`；完整双向 TUI `Human Takeover` 延 Wave 2）；`seen` 移出调度语义；统一多签 **`Propose(SwarmBrief{rev})`** 绑独立 `signer_set_rev` | `03` / `04` |
| **D10** | **Headless API 与客户端** | 100% Headless **Protobuf + ConnectRPC** 单端口网关 + 分作用域 `EventRef` 屏障重同步（`MissedEvents` 删除标量 seq）；TCB Web 确认页独立路由且严禁消费任何偏好与展示元数据；Wave 1 先交付 `nervctl` + 最小 Web 确认/看板端；Wave 2 交付 L2 `surface_interest`、`UserPreferenceDoc` CAS（走 `KVStore`）、`/mcp/v1/operator`、Antigravity MCP App / Pi TS Extension / `dsh` Cordis Plugin / 完整 Web 与可选外部 `plugin-herdr-app` | `04` |
| **D11** | **8 模块三界解耦与 `testkit/`** | `M0`（含零 Connect 依赖纯消息 **`pkg/nervpb/**`**）+ 独立 **`testkit/`** + `M1`–`M7` 严格无环 DAG，显式区分**模块 / 存储 / 进程**三界：抽出 **`internal/platform/localstore`**（零业务存储适配）与 **`internal/app`**（组合根）；`M2` 零存储纯状态机、`M6` 零存储经 `spi.KVStore`；删除伪进程内 DI `spi.ApprovalRouter`，`pkg/spi` 显式标明 `inproc`/`submit`/`consume` 三类端口，以 **`spi.AuthorityLog` + `spi.KVStore`** 替换 `spi.EventStream`；**7 条并行泳道 + 独立 V 验证** | `04` |
| **D12** | **探针卫生、两级冻结门与可证伪交付** | **Pre-Wave-0 实机探针**（「牺牲会话、不牺牲身份」卫生铁律 + 6 Harness + 第 11 项 MCP 客户端探针 + `srt` + NATS 2.12 fsync 水位 + Headscale + 独立 NATS/SQLite 原型 DR 演练）→ **两级证据冻结门**（外部契约凭 Pre-Wave-0 轨迹锁定；原生契约凭 Wave 0 真实双进程 Hub+Node **`skeleton-e2e`** 轨迹在 **Gate W0** 锁定）→ Wave 1 纵向贯通 → Wave 2 同 Hub 双主体与延后能力/6 驱动插件 → Wave 3 跨 Operator/Biscuit/MLS/MicroVM；全面启用 **`T1`–`T15` 可证伪故障注入验收** | `05` |

### 3.2 已批准的 Wave 2/3 延后边界总账（Approved Deferrals — 保 Wave 1 极简聚焦）

以下能力已获明确批准延后至 Wave 2/3（与第五节「永久剔除」区分；Day-1 仓库不建空壳目录，仅在必要协议处留最小扩展点）：

| 延后项 | 目标波次 | Wave 1 替代/收敛方案与前置门槛 | 权威细则位置 |
| :--- | :---: | :--- | :---: |
| **`--via` 临时借机沙箱** | Wave 2/3 | 须先过 `ViaAttestation` + `EphemeralDelegation` + 单 Swarm 凭据 + 强制死人开关 RFC；Day-1 删除 `via` 空壳目录 | `03` / `04` / `05` |
| **`driver-herdr-core` / `plugin-herdr-app`** | Wave 2+ | 移出核心仓库作可选外部驱动/插件；带内 OSC 7501/7577 永久标记 `inband_unverified`，严禁驱动审批/调度/执行自报恢复命令 | `02` / `04` / `05` |
| **`moderated` 持麦令牌（floor-grant）** | Wave 2+ | `01` 保留 `ScopeConfig` 枚举占位；Wave 1 Room 专注 `free_floor`（含跨群两人预设）与 `blind_round` + `promote_to_forum` | `01` / `02` / `05` |
| **`UserPreferenceDoc` CAS** | Wave 2 | 改走 `spi.KVStore` 实现；TCB Web 确认页永久严禁消费任何偏好与展示元数据（防 XSS/伪装） | `04` / `05` |
| **L2 `SurfaceInterest` 详细流** | Wave 2 | Wave 1 专注确定性 L1 流 + 分作用域 `EventRef` 屏障重同步，不提前冻结 Token/PTY 实时订阅语义 | `04` / `05` |
| **完整双向原生 TUI `Human Takeover`** | Wave 2 | Wave 1 聚焦确定性卡住处置四件套：`explain` / `cancel` / `steer` / `kill + respawn --from-handoff` | `03` / `04` / `05` |
| **`/mcp/v1/operator` 端点** | Wave 2 | Wave 1 Personal Operator = 任意原生 Harness + 与角色卡同源生成的 `nervctl --skill`，避免提前冻结未定型清单的 Golden 哈希 | `02` / `03` / `05` |

---

## 四、交付包文档清单与阅读/开工导览（`nerv-v3.2-package/`）

本交付包共 **6 份零重叠核心规范文档**（目录路径 `nerv-v3.2-package/` 为保持引用稳定沿用原名，全量内容已升级至 **v3.2.1 Final**，含 9 张核验通过的 Mermaid 架构/状态机/依赖图），可直接整夹拷贝至目标开发节点作为 Pre-Wave-0 实机取证与 Wave 0 编码蜂群并行施工的权威基准：

| 序号 | 文件名 | 核心覆盖模块 | 核心内容摘要（v3.2.1 Final） | 推荐读者 / 编码蜂群角色 |
| :---: | :--- | :---: | :--- | :--- |
| **00** | [`00-INDEX-AND-OVERVIEW.md`](./00-INDEX-AND-OVERVIEW.md) | 全局 | 定位、五大铁律、v3.1→v3.2.1 演进总览、决策总账 `D1`–`D12`（两级证据冻结）、Wave 2/3 延后总账、永久剔除表与总导览 | 架构负责人 / Coordinator / 所有成员必读 |
| **01** | [`01-CORE-STORAGE-AND-PROTOCOL.md`](./01-CORE-STORAGE-AND-PROTOCOL.md) | `M0` / `M1` / `M3` | 4 粒度与 `WorkspaceBinding`、唯一超集 `Principal` & 4 元组 `OpKey` + 链式 `event_digest`、4 故障域 + `Unknown` + 唯一枚举/错误码附录、带权威段路径 URI、NATS 2.12 单写约束（`sync_interval: always`）+ 物理双 SQLite（`local-state.db` 外锚 `state_generation`）、4 宫格空间（统一两人 `free_floor` Room 替跨群直连 + `blind_round` 私有托管流/加盐承诺/原子翻面揭晓，删论坛 `blind_commit`）、`git update-ref` CAS 与 `cron`/事件引擎 | `M0` / `M1` / `M3` 后端工程师（Lane A / B1 / B2） |
| **02** | [`02-HARNESS-RUNTIME-AND-MCP.md`](./02-HARNESS-RUNTIME-AND-MCP.md) | `M4` / `M5` / `nerv-holder` | 5 项极窄职责 `nerv-holder`（帧对齐落盘环 + 上行完整帧写日志 + `control_rev` 抢占 + OS 保活）、**16 方法 `HarnessDriver` SPI**（含 `CancelTurn` + 统一 `OpKey`/`OpResult` + `RequestKey`）、6 大原生驱动矩阵（`Link = Bridge + 人类代理身份`，`driver-herdr-core` 移出核心仓）、**MCP `2026-07-28` 分角色静态端点 `7 / 8 / 10 / 13`**（含 `swarm_ctl`/`room_ctl`/`lease_op(publish)`，`monitor` 绑 7、隔离 `envoy` 绑 10、`/mcp/v1/operator` 延 Wave 2）、极简模型 Schema + 工具描述抗压缩卫生规则与 4–5 行单角色卡、双谓词 + `SUBMITTING`/`RECONCILING` 状态机与 60s 硬上限 `draft_wait` | `M4` / `M5` 运行时与驱动工程师（Lane D1 / D2） |
| **03** | [`03-SECURITY-FEDERATION-AND-HUMAN-UX.md`](./03-SECURITY-FEDERATION-AND-HUMAN-UX.md) | `M2` / `M6` / UX | 诚实同 UID 边界 + 节点级 `Delegation`（禁 `temporary` 发起）+ Owner Profile 白名单（`prompt_mode` 严禁进仓库 `nerv.toml`）、**`M2` 零存储纯 `Decide/Apply` 状态机**、3 档在场等级（Wave 1 `DEVICE_BOUND` = `nervctl device sign`）+ SSH Device-Code（仅印短码与权威名）、权限中继安全底线（默认禁 UDS 弹窗 + 个人 Hub TTL 中继/共享 Hub 直连或 `LOCAL_ONLY` + `nervctl inbox show/answer`）、同 Hub 多 Account / 跨 Operator mTLS + 撤权提交线、Wave 1 卡住四件套与独立 `signer_set_rev` 多签 `Propose` | `M2` 安全工程师 / 交互与产品设计（Lane C） |
| **04** | [`04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md`](./04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md) | `M0` / `M6` / `M7` / `testkit` | Headless ConnectRPC 契约 + 分作用域 `EventRef` 屏障重同步 + TCB Web 红线、统一 `nervctl` CLI（Day-1 黄金四命令 `up`/`swarm start`/`chat`/`room start`）、多端客户端矩阵、按「模块/存储/进程」三界重切的 `M0`–`M7` + `testkit/` 架构（`pkg/nervpb/**` 纯消息 + `sdk/go` + `internal/platform/localstore` + `internal/app` + `spi.AuthorityLog`/`spi.KVStore`，删 `spi.ApprovalRouter`，`M6` 零存储）、单二进制多角色 `nervd`（`nervhub` 别名）与 **7 泳道 + 独立 V** 并行建仓目录树 | `M6` / `M7` 网关与客户端工程师 / Swarm 调度员（Lane E） |
| **05** | [`05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md`](./05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md) | 全流程交付 | **「牺牲会话、不牺牲身份」探针卫生铁律** + 目标节点第 1–3 天 Pre-Wave-0 实机探针手册（含第 11 项 MCP 客户端协议代探针、NATS fsync 水位与真实 OS 重启保活）、**两级证据冻结门**（Pre-Wave-0 外部轨迹 + Gate W0 双进程 Hub+Node `skeleton-e2e` 原生轨迹）、7 泳道并行交付波次与 Wave 2/3 延后边界、**`T1`–`T15` 可证伪故障注入验收矩阵**与修复版首日预检/建仓脚本 | Tech Lead / Verifier / 混沌测试工程师（Lane V） |

---

## 五、永久剔除清单（Cut Forever — 仅限架构反模式）

以下技术/模式被永久剔除出 `nerv`（原因均为架构错配、违背核心哲学或安全/法务红线，绝非因工程难度妥协）：

- **内核否定式说教 Prompt、单一强耦合编排剧本，以及仓库级 `nerv.toml` 携带提示词模板/模式**（违背 Bitter Lesson 并制造供应链提示注入面；质量与熵减由独立 `verifier` + 后台 `doc-gardener` + 物理工具面实现）；
- **虚假的 `AttachExisting` 统一接管承诺、单进程 `SCM_RIGHTS` FD 传递与「停读 stdout 施加背压冻结 Harness」**（被 `Probe/Adopt/Bridge/ForkFromHandoff` + 5 项极窄职责 `nerv-holder` 落盘对齐环与显式 `Gap` 上报取代）；
- **逐帖细粒度能力令牌（Per-Post Capability Tokens）与小群强制独立 `envoy` 进程**（被统一只读 `ref_get(uri)` 粗粒度边界校验 + `envoy` 角色标志位取代）；
- **`shared_roundtable` 自由文本冲突检测模式、孤立跨群 DM 流与论坛 `blind_commit` 重复原语**（物理不可执行或语义割裂；统一收敛至内核多签 `Propose(SwarmBrief{rev})`、两人 `free_floor` Room 预设与 `blind_round` Room）；
- **跨 NATS Operator 的 Account Exports & 离线 Biscuit 替代在线撤权**（物理协议错配/信息论互斥；跨 Operator 走应用网关 mTLS，撤权以 `ACTIVE(e)→DENIED(e+1)` 为提交点）；
- **`nervd` 托管阴影 Shell 命令执行器、进程内伪 DI 审批路由器（`spi.ApprovalRouter`）与默认开启的本机 UDS 原生弹窗应答**（分别绕过原生权限、撕裂进程边界与放任同 UID 自批弹窗）；
- **ANP LLM 元协议协商、MIT NANDA 全球 CRDT、AGNTCY DIR/DHT、Macaroons、Raft/BFT 共识、Matrix/Slack 作核心总线、Beads/Dolt 独立双写库、Temporal、常驻 LLM Narrator、消费级订阅 OAuth 抓取代理**。

---

## 六、核心核验参考索引

- **前沿实验室实证**：OpenAI [EIM-1 (2026-12-23)](https://openai.com/index/surprising-agent-behavior-in-eim1/) ｜ [Self-Replicating Prompt Injections (2026-09-25)](https://openai.com/index/self-replicating-prompt-injections-exist/) ｜ [Codex App Server](https://openai.com/index/unlocking-the-codex-harness/) ｜ [Harness Engineering](https://openai.com/index/harness-engineering/) ｜ [Symphony](https://github.com/openai/symphony) ｜ Anthropic [Scaling Agents (2026-12-15)](https://www.anthropic.com/institute/scaling-agents) ｜ [Political Economy (2026-12-09)](https://www.anthropic.com/research/the-political-economy-of-multi-agent-governance) ｜ [Welfare Regard (2026-11-05)](https://alignment.anthropic.com/2026/welfare-regard-in-multi-agent-systems/) ｜ [Patterns & Problems](https://www.anthropic.com/research/patterns-and-problems-in-emerging-multiagent-systems) ｜ [Harness Design](https://www.anthropic.com/engineering/harness-design-long-running-apps) ｜ [Sandboxing (`srt`)](https://github.com/anthropics/sandbox-runtime)
- **6 大原生 Harness 与 `herdr` 参考**：[openai/codex](https://github.com/openai/codex) ｜ [Claude Code](https://code.claude.com/docs/en/agent-teams) ｜ [Google Antigravity](https://antigravity.google/) ｜ [anomalyco/opencode](https://github.com/anomalyco/opencode) ｜ [badlogic/pi-mono](https://github.com/badlogic/pi-mono) ｜ [deepseek-ai/deepseek-harness](https://github.com/deepseek-ai/deepseek-harness) ｜ [herdr.dev / herdrdev](https://herdr.dev) ｜ [Agent Client Protocol (ACP)](https://agentclientprotocol.com/) ｜ [openclaw/acpx](https://github.com/openclaw/acpx)
- **协议、底座与安全**：[NATS JetStream](https://docs.nats.io/) ｜ [ConnectRPC](https://connectrpc.com/) ｜ [MCP (`2026-07-28`)](https://modelcontextprotocol.io/) ｜ [MCP Apps (SEP-1865)](https://github.com/modelcontextprotocol/ext-apps) ｜ [A2A v1.0](https://a2a-protocol.org/) ｜ [Tailscale Grants & Peer Relays](https://tailscale.com/kb/1537/grants-app-capabilities) ｜ [Headscale](https://github.com/juanfont/headscale) ｜ [Biscuit](https://www.biscuitsec.org/) ｜ [OWASP Agentic Top 10](https://genai.owasp.org/) ｜ [CaMeL (`arXiv:2503.18813`)](https://arxiv.org/abs/2503.18813) ｜ [Multi-CaMeL (`arXiv:2610.05640`)](https://arxiv.org/abs/2610.05640)
