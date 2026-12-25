# `nerv` v3.2.1 架构交付包（03）：安全边界、跨主权联邦与双轨人机交互规范

> **文档定位**：`nerv` v3.2.1 总体架构交付包 **Document 03**（Go + TS ｜ **Apache 2.0**）  
> **覆盖模块**：`M1: mesh-transport`（组网/准入/联邦传输）、`M2: auth-policy`（零存储纯 `Decide/Apply` 状态机：信任边界/Profile 白名单校验/委托/在场签字/撤权/多签/Attention Inbox 决定）、`M4: runtime-mcp`（审批跨进程消费/本地 `DISPATCHING` 与 `STOP` 落盘/`draft_wait`；`/mcp/v1/operator` 延后至 Wave 2）、`M6: api-gateway`（零存储可信确认会话与投影，经 `spi.KVStore`）、`M7: clients/*`（Wave 1 最小可信确认页与双轨交互面）  
> **配套规范**：存储与 4 宫格通信见 `01-CORE-STORAGE-AND-PROTOCOL.md`；驱动与 `nerv-holder` / `DeliveryFrame` 见 `02-HARNESS-RUNTIME-AND-MCP.md`；Headless API 与 `M0`–`M7` 接缝见 `04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md`；实机探针与 `T8`/`T9`/`T10`/`T14` 红队混沌验收见 `05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md`。  
> **v3.2.1 核心定案摘要**：  
> 1. **诚实划定本地信任边界与供应链防注入**：明文承认 `preset: open` 下同 UID 为单一 OS 信任域、`WhoIs`/UDS 不证明物理在场；节点级无人在场 **`Delegation`** 拆分为 `origin_nodes[]`（禁 `temporary` 节点）与 `target_nodes[]` 并签名绑定展开后 `effective_plan` 摘要（执行前绝不重读文件）；Owner Profile 白名单纳入 `prompt_mode` / `role_overrides.<role>` / `prompt_append`（计入摘要），**仓库级 `nerv.toml` 显式严禁任何提示词文本、模板路径或 `prompt_mode` 键**，配合 `DeliveryFrame.authority_class: platform | owner | peer` 封堵代理 RCE 与供应链提示注入；  
> 2. **三档物理在场 × SSH Device-Code × `FA-6` 权限安全底线 × 跨进程 `Card` 状态机**：统一严格降级下限，明确 Wave 1 `DEVICE_BOUND` 载体为另一已登记设备的 `nervctl device sign`（无载体则禁用受影响动作，绝不静默降级至 `SESSION_ONLY`）；CLI 只打印短码与权威名、绝不打印可伪造 URL；第 3 类主权动作覆盖 **跨 Owner 建房/邀人**（跨群 `grant_direct_link` 统一为两人 `free_floor` Room 预设）；落地 **`FA-6`**：本机 UDS 应答弹窗默认关闭（仅显式 `SESSION_ONLY` 开放）、个人单主权 Hub 允许带 TTL 非流加密中继原文而共享 Hub 严格直连或 `LOCAL_ONLY`、无头 `Spawned` 补 `nervctl inbox show / answer`；`M2` 零存储纯 `Decide/Apply` 将 `Card` / `Proposal` / `Delegation` / `Revocation` 写入 Home 流，Hub↔Node 审批经 `card.decided` / `card.result` 事件跨进程流转，节点侧 `DISPATCHING` 与 `STOP` 落盘节点 `local-state.db`（via `internal/platform/localstore`）；  
> 3. **Tailscale 双轨 × P2P 准入修复 × 应用网关联邦 × 可证伪撤权提交线**：修补 `autogroup:self` 绕过 Hub 准入漏洞；`--via` 标为 **Wave 2/3** 并附前置信任契约 RFC；彻底拆清 **同 Hub 多人（每 Owner 一个 NATS Account）** 与 **跨 Operator 联邦（应用网关 mTLS 交换 `v1` `SignedIntent`/`Receipt`，仅监听服务留 `v1alpha1`）**，`Principal` 逐字引用 `01` §2.2；撤权提交线 `ACTIVE(e) → DENIED(e+1)` 的 `auth_epoch` 按 `(authority, peer_owner)` 配对分代，**跨主体新准入一律在线过权威点（不可达即失败关闭拒绝）**，`freshness_staleness_bound` 仅适用于同主权 P2P；  
> 4. **双轨人机交互 × 确定性四件套 × 统一多签原语（4 类受治理资源）**：Wave 1 Track 1 为任意原生 Harness + `nervctl --skill`（`/mcp/v1/operator` 推 Wave 2），Track 2 交付最小可信确认 Web 页与 `nervctl` 黄金四命令；`blocked.kind` 补齐 `loop_interlock` 与全映射表；Wave 1 卡住 Worker 聚焦确定性四件套（`explain` / `cancel` / `steer` / `kill + respawn --from-handoff`），完整双向原生 TUI `Human Takeover`、L2 `SurfaceInterest`、`UserPreferenceDoc`、`moderated` 持麦与 `driver-herdr-core` 推 Wave 2/3；统一多签 `Propose` 改绑独立 `signer_set_rev`（非含 Worker 的 `membership_rev`），将治理规则列为第 4 类受治理资源，每票走 `sovereign_signoff` Card，`READY` 即刻原子自动提交，全模式死守 **Owner 路由（共看、分控）**。

---

## 一、诚实的本地信任边界、节点级 `Delegation` 与供应链防注入

在 `nerv` v3.1 中，支柱四“零套壳原样启动（`preset: open` 默认保留本机原生权限与 Shell）”与“通过本地 UDS / Tailscale `WhoIs` 实现物理人类签字与工具面隔离”之间存在物理矛盾。v3.2.1 放弃一切伪安全叙事，将操作系统真实的信任边界直接写进契约。

### 1.1 `preset: open` 的操作系统事实（Ground Truth）

1. **同 UID 即同一 OS 信任域**：在个人开发机默认的 `preset: open` 下，本机原生 Harness（Codex / Claude Code / Antigravity / OpenCode / Pi / `dsh`）与 Personal Operator Agent 均以同一操作系统用户 UID 运行并拥有原生 Shell/文件读写能力。**任何进程间仅靠本地文件、环境变量或拆分多条同 UID Unix Socket 建立的隔离，对满权限 Shell 进程均不具备密码学对抗性**——恶意的或被提示词注入的同 UID 进程可读取用户目录凭据、劫持 Shell 启动脚本或仿冒本地 RPC 调用。
2. **`WhoIs` 与 UDS 仅证明“节点与 UID”，绝不证明“物理人类在场”**：
   - 本机 UDS（`SO_PEERCRED`）只证明调用方属于当前 OS UID；
   - Tailscale `WhoIs(remoteAddr)` 只证明流量来自某台已登录该账号的物理节点；
   - 因此，当 Personal Operator Agent 与人类处于同一台 `ACTIVE` 节点时，若后端仅凭 `WhoIs` 或本地会话 Cookie 批准主权变更，**后端在信息论上无法区分“人类点击”与“被注入 Agent 调 API”**。
3. **高保证信任根的物理落点**：真正能抵御本机同 UID Agent 越权的认证与策略存储，必须位于**本机 Agent 不可写的独立权威端**（远端 `NervHub`［即 `nervd hub`］或独立 OS 服务身份 + 独立硬件/设备认证器）。在单机 `standalone` 无独立服务身份且未启用外部确认器的部署中，系统必须诚实标记审计与界面态 **`LOCAL_TRUST_ONLY`**，仅承诺受管 API 的流程检查，绝不宣称能限制本机任意原生行为。
4. **`M2: auth-policy` 的零存储定位与 `open` 档真实授权主体**：`M2` 是**零存储纯 `Decide/Apply` 状态机**（全部 `Card` / `Proposal` / `Delegation` / `Revocation` 均作为已决事件写入权威 Home 流，不自建私有数据库）。在 `preset: open` 下，`M2` 面向节点边界的实际授权主体是 **`(owner_id, node_id)`**。每个 Agent 进程持有的短期 `AgentToken` 与 `nerv-holder` 注入的专属 UDS 路径用于**精确归因、拦截过期实例代（`run_epoch`）与防误操作**，而非同 UID 下的对抗性隔离边界。

### 1.2 节点级无人在场委托（Node-Level Unattended `Delegation`）

Personal Operator Agent 在 `preset: open` 下能够“零确认直通”执行日常调度，这实质上是跨信任域的代理权限：若外部不可信摘要污染了 Operator 上下文，被误导的 Operator 无需触碰任何高危签字门，仅凭“正常调度”即可在有私钥和登录态的 GPU 机上拉起全权 Worker 或刷爆账单。更关键的是，**在同 UID 环境下，任何本机 Agent 都能拿到 Operator 的本地凭据，因此委托的真实边界绝不是“只给总管”，而是“哪些来源节点在人类不在场时能向哪些目标节点下发何种已冻结计划的权力上限”**。

`M2: auth-policy` 引入一等对象 **`Delegation`**（由零存储纯函数 `Decide/Apply` 写入权威 Home 流持久化，不另建 `M2` 私有库）：

```text
Delegation = {
  delegation_id:         string,       // 不可变委托标识
  owner_id:              string,       // 签发者（人类主权主体）
  origin_nodes:          string[],     // 允许发起无人在场调度的来源物理节点集（严禁包含 temporary=true 节点！）
  target_nodes:          string[],     // 允许落地执行的目标物理节点集（每目标节点须获其 resource_owner 授权）
  repo_ids:              string[],     // 允许操作的规范仓库 ID 集合
  repo_config_digests:   string[],     // 钉扎的仓库级 nerv.toml canonical SHA-256 摘要白名单
  profile_digests:       string[],     // 允许展开的 Owner 预定义 Profile 摘要白名单（含 prompt_mode 等键）
  effective_plan_digest: bytes,        // 签字绑定的展开后冻结计划规范摘要（执行前绝不重读文件！）
  billing_payer:         string,       // 显式绑定的付费主体（切换付款人必重签）
  projects:              string[],     // 允许操作的 project_id 集合
  actions:               string[],     // 允许的日常操作集合（如 swarm.create / dispatch / scale / bounded_pause）
  quota: {
    max_concurrency:     uint32,       // 最大并发 Agent 数
    max_usd_window:      BudgetCap,    // 滑动窗口费用上限（含币种、周期与绝对额）
    max_wakeups_window:  uint32,       // 时间窗唤醒配额
  },
  expires_at:            timestamp,    // 强制有效期（禁止永不过期）
  delegable:             false,        // 硬编码不可转授
}
```

**强制执行不变量（由纯函数 `M2` `Decide/Apply` 与 `PolicyEngine.Evaluate(snapshot, intent)` 裁决）**：

1. **拆分 `origin_nodes[]` 与 `target_nodes[]`，严禁 `temporary` 节点**：单字段 `node_id` 无法区分发起机与目标机（如笔记本经 `nervctl promote --profile local-plus-gpu` 调度远端 GPU 机）；v3.2.1 强制拆分为 `origin_nodes[]` 与 `target_nodes[]` 逐节点校验。**任何 `temporary: true` 临时节点严禁列入 `origin_nodes[]`，且绝不得继承或借用常驻节点的 `Delegation`**。
2. **签字绑定展开后 `effective_plan` 摘要，执行前绝不重读文件**：在生成签字卡或校验无人在场执行时，`M2` 将 Owner Profile、允许的仓库级收窄参数、`origin_nodes[]`、`target_nodes[]`、仓库与配置摘要、`resource_owner`、`billing_payer`、新增持久触发器（`cron`/`on_event`）及出口路由完整展开并固化为冻结快照，签字严格绑定 **`effective_plan_digest`**。**批准落盘与目标节点实际落地执行时仅消费该冻结快照，严禁按名称重读磁盘上的 Profile 或 `nerv.toml` 文件**，彻底堵死“签后改文件换计划”漏洞。
3. **包络内流畅直通，越界自动降级为待签卡片**：凡发起节点在 `origin_nodes[]` 内（且非 `temporary`）、目标节点均在 `target_nodes[]` 内、且展开后的 `effective_plan` 与摘要完全落在已批准 `Delegation` 包络与配额内的常规调度免弹窗流畅执行；**任何超出包络的动作**（例如新增来源/目标节点、修改 `billing_payer`、替换仓库配置引用或 Profile 摘要、挂载新持久触发器、提高预算或扩大项目域）均自动阻止执行，仅生成 **`PendingConfirmationCard`** 推入人类 `Attention Inbox`。
4. **禁止自我提权铁律与急停例外**：**签发新 `Delegation` 或放宽已有 `Delegation` 的任何字段，本身强制属于主权动作（第 3 类），必须走人类物理在场签字！** 任何本地 Agent、Operator Agent 或已持有的旧 `Delegation` 均无权为自己或他节点签发/延期/扩权 `Delegation`。Operator 在 `Delegation` 内的暂停权严格受 `projects` 与 `actions` 限域；人类发起的 `Emergency STOP` 只能收紧权力，在节点侧经 `internal/platform/localstore` 持久化落入 `local-state.db`（离线亦即时生效），绝不排在等待签字的队列后面，而“停止后的恢复运行”必须另行显式授权。

### 1.3 仓库级 `nerv.toml` 供应链防注入加固

仓库根目录的 `nerv.toml` 是攻击者可通过恶意仓库、Fork 或 Pull Request 直接控制的不可信输入。若允许仓库级 `nerv.toml` 声明任意节点、自定义命令、Hook 或提示词配置，一次 `nervctl promote` / `nervctl swarm start` 即等价于跨机任意代码执行（RCE）或供应链提示词注入。

v3.2.1 将 Profile 白名单加载与校验器移入 **`M2: auth-policy`**（调用方只读原始字节送入 `M2` 纯校验，彻底减负 `M3`），强制执行供应链硬门禁：

| 配置层 | 文件位置与信任源 | 允许声明的内容（白名单） | 严格禁止的内容 |
| :--- | :--- | :--- | :--- |
| **Owner 可信模板层** | `~/.config/nerv/profiles/*.toml` 或 **已签名的 `NervHub` Profile 目录** | 完整 Launch Profile：目标节点集、6 大原生 Harness 绑定与启动模式、角色映射、`preset` 档位、可选 Hook、`srt` 开关、预算限额与付费主体；以及 **提示词基线配置键：`prompt_mode`（`default \| custom \| none`）、`role_overrides.<role>`、`prompt_append`**（全部计入 Owner Profile canonical SHA-256 摘要，并受 `02` §3.4 的 CI 长度上限约束；优先级 `CLI --no-default-prompt > Owner Profile prompt_mode > 默认 default`，出生后不可变，`Adopted` / `Bridged` / `Linked` 默认 `none`）。 | 禁止从非受信仓库路径自动 `include` 或动态拉取执行脚本或提示词模板文件。 |
| **仓库级 `nerv.toml`** | 项目仓库根目录（**视为不可信外部输入**） | **仅允许按名称引用 Owner 级已定义的 Profile 名称**（如 `default_profile = "local-plus-gpu"`），并仅允许在安全方向上**收窄**白名单内非特权参数（如减少默认角色数、缩短超时）。 | **显式严禁携带任何提示词文本、提示词模板路径，或 `prompt_mode` / `role_overrides` / `prompt_append` 键（彻底封堵供应链提示注入）！** 同时严禁声明任意 `node_id`/地址、自定义 Harness 二进制路径或任意启动参数、自定义 Hook/命令、新出口路由、更高权限 `preset` 或新付费人；出现任何越权字段直接由 `M2` 加载校验器硬拒绝（`PROFILE_POLICY_VIOLATION`）。 |

- **摘要钉扎、不可重读与入模权威分层**：仓库 `nerv.toml` 首次生效或内容 canonical SHA-256 发生变化、或其引用的 Owner Profile 摘要（涵盖 `prompt_mode` / `role_overrides.<role>` / `prompt_append`）发生变化时，既有 `Delegation` 与 `effective_plan_digest` 自动失效，必须经人类确认新摘要后方可纳入无人在场执行包络；执行期只消费签字冻结快照，绝不重读磁盘文件。同时在运行时配合 `DeliveryFrame.authority_class: platform | owner | peer`（详见 `02` §4.6）：仅 `M4` 可将内置/已验 Owner Profile 角色卡标为 `platform`、将已提交 `SwarmBrief{rev}` 与本 Owner 直聊标为 `owner`，一切仓库来源、对端或外域文本一律定为 `peer`。

### 1.4 软信号的诚实降级与三档 `preset` 真实能力边界

v3.2.1 严格区分**注意力/防误发辅助信号**与**进程外硬隔离边界**，在文档与 UI 中绝不夸大 `preset: open` 下的防护能力：

| 安全/隔离机制 | `preset: open`（默认，个人同主权） | `preset: guarded`（无人值守 / 共享机） | `preset: federated`（跨自然人 / 跨组织） |
| :--- | :--- | :--- | :--- |
| **角色工具面（`7 / 8 / 10 / 13`）与 `ref_get`** | **注意力隔离与上下文洁净约定**（Focus Worker 7［`monitor` 绑此］/ Worker-Search 8 / Gardener 10 / Gatekeeper 13［含 `swarm_ctl`、`room_ctl` 与统一为两人 `free_floor` Room 预设的 `grant_direct_link`］；非同 UID 密码学防线）。 | 叠加受管目录/节点边界与预算熔断。 | 与独立隔离 `envoy`（绑定 **10 工具面**）结合，作为硬边界组成部分。 |
| **黏性 `TAINTED` 污点水印与 `authority_class`** | **诚实降级为遥测与 UI 溯源指示器**（配合 `DeliveryFrame.authority_class: platform \| owner \| peer` 防上下文混淆，不伪装成不可绕过的 OS 沙箱）。 | 标注派生对象来源，阻止高危自动触发。 | 配合**出生锁定 `trust_tier`** 与 `authority_class=peer` 强拦截：`cross_owner`/`external` 内容严禁经 User Message 或 `ref_get` 进入非 `quarantined` 满权限会话；交付前打标、派生继承。 |
| **出站秘密 DLP 过滤器** | 默认关闭（同主权内部低摩擦）。 | 可选开启，防误发密钥与路径虚拟化。 | **诚实定位为尽力而为的防误发（Best-Effort Anti-Leak）层**：拦截已知密钥/Token/私钥/`.env` 并把本机绝对路径虚拟化为 `workspace://...`；**不承诺对抗满权限 Shell Agent 的编码/分片恶意窃密**——真实对抗性防泄密依靠独立 `srt`/MicroVM 沙箱、凭据与数据源物理隔离及出口封禁。 |
| **外部边界可卸载性** | 允许无额外沙箱原样运行本机 Harness。 | 可按任务开关，预算硬顶需唯一计费点。 | **不可卸载最小底线（Non-Unloadable Baseline）**：跨人最低验签、隔离准入与撤权拒绝路径属于 Layer A 强制不变量；Layer B 预设只能收紧，**绝不可放宽跨主权底线**。 |

---

## 二、三档物理在场等级、SSH Device-Code 流程、4 类主权动作与权限透传状态机

### 2.1 三档物理在场等级（Presence Tiers）与统一严格动作下限（Action Floor）

为同时满足高安全要求与私有 Headscale / 无头 Linux 服务器部署现实，`M2: auth-policy` 将每次人类签字的证据强度建模为显式三档在场等级，并按动作类别、部署形态与可用证据强制取最严下限（`03` 与 `05` §1.3 / `T9` 口径完全统一）：

| 在场等级 | 密码学与交互证明方式 | 适用环境与 Wave 1 载体约束 | 安全保证说明 |
| :--- | :--- | :--- | :--- |
| **`VERIFIED`** | 独立可信端在有效 HTTPS 源上调用 **WebAuthn / FIDO2 硬件或平台认证器（`userVerification: required`）**，权威端严格校验预期 Origin、RP ID、挑战与 UV 标志，一次性挑战绑定目标权威、卡片 ID、完整 `action_digest`、`resource_rev`、`policy_rev`、签字人与过期时间。 | Tailscale MagicDNS HTTPS（`*.ts.net`）或配置有效证书的 Headscale + 独立可信分发的最小确认 Web 页（严禁工作节点可写的 `--web-dist`）。 | **最高保证**：真实物理人类在场且独立于本机同 UID Agent。 |
| **`DEVICE_BOUND`** | 由**预先经可信安装仪式登记的另一台独立可信设备私钥**对同一一次性挑战与 `action_digest` 签名。 | **Wave 1 明确载体为另一台已登记独立机器上的 `nervctl device sign`**（Wave 2 起可选扩展独立桌面/移动签字壳）；作为**明确声明无法提供有效 WebAuthn HTTPS 源的私有 Headscale 环境**的合法兜底路径。 | 证明请求由**已登记独立可信设备**签出，与被调度的工作节点物理隔离；首次登记走可信引导仪式，**严禁凭短码登记新设备**，换绑与恢复严禁由旧 Operator 自批。 |
| **`SESSION_ONLY`** | 仅凭已认证的 Owner 会话凭据确认（无独立硬件或独立设备密钥挑战）。 | **严格限定于同主权个人动作**，仅当 Owner 在安装初始化时知情显式放宽时可用。 | **强制 UI 与审计警告**：凡启用此档，确认界面、CLI 与审计日志必须持续明文标注 **“对本机同 UID Agent 无防护（`LOCAL_TRUST_ONLY`）”**。 |

**统一严格动作下限硬规则（Strict Action Floor）**：
- **跨 Owner / 跨组织主权动作**（`accept_federation`、跨 Owner 建房/邀人［含统一为两人 `free_floor` Room 预设的跨群 `grant_direct_link`］、跨人 `SwarmBrief` 多签、放宽对端额度或权限）：**硬锁定 `VERIFIED`**；仅在明确声明无法提供有效 WebAuthn HTTPS 源的私有 Headscale 部署中，允许回退至另一台已登记独立设备执行的 `DEVICE_BOUND`（Wave 1 经 `nervctl device sign`），**永久禁止降级为 `SESSION_ONLY`！**
- **载体缺失一律禁用动作、绝不静默降级**：若当前部署既缺乏满足可信分发要求的 WebAuthn HTTPS 源，又无另一台已登记独立设备可运行 `nervctl device sign`（不得拿 Wave 2 才交付的桌面/移动壳为 Wave 1 背书），**后端必须直接禁用受影响的高保证动作并返回不可用错误，绝不允许静默降级至 `SESSION_ONLY`！**
- **同主权个人主权动作**（`approve_node`、签发/放宽节点 `Delegation`、提高个人预算硬顶、超出单次作用期的持久化原生权限放行）：默认下限为 `VERIFIED` / `DEVICE_BOUND`；仅允许 Owner 在本机安装时知情显式选择 `SESSION_ONLY` 并强制挂出 `LOCAL_TRUST_ONLY` 风险警告。

### 2.2 SSH 无头环境 Device-Code 签字流程与后端渲染 `action_digest`

在 SSH 无头服务器或纯终端开发流中，**终端内输入的任何文本、环境变量、交互口令或 `nervctl sign-request` 的任何参数均不构成在场证明**（同 UID Agent 可开 PTY 驱动交互命令、替换 `nervctl` 或伪造终端展示内容）。因此，**CLI 只负责发起、打印短码与权威名、等待回执，绝不承担确认与签字职责**。

```mermaid
sequenceDiagram
    autonumber
    participant CLI as Headless SSH CLI
    participant Auth as Trusted Authority NervHub
    participant Device as Enrolled Trusted Device

    CLI->>Auth: Submit immutable typed action intent (op_id, typed_params, resource_rev)
    Auth->>Auth: M2 pure Decide computes action_digest and persists Card OPEN on Home stream
    Auth-->>CLI: Return card_id, short_code, authority_name, expires_at
    Note over CLI: Prints ONLY short_code and authority_name and NEVER prints a confirmation URL or self-approves

    Device->>Auth: Connect directly to pre-bound trusted authority with short_code
    Auth-->>Device: Return backend-rendered canonical params bound to action_digest
    Note over Device: Operator Agent summary shown ONLY as collapsed non-signed annotation

    Device->>Device: Human verifies diff and signs challenge (VERIFIED WebAuthn or DEVICE_BOUND nervctl device sign)
    Device->>Auth: Submit signed proof (card_id, card_rev, action_digest, resource_rev, policy_rev, nonce, sig)
    Auth->>Auth: M2 atomic conditional check (presence floor, digest, rev, expiry, nonce)
    Auth->>Auth: Commit OPEN to DECIDED on Home stream (emit card.decided or apply Hub-local mutation)
    Note over Auth: Node-targeted native prompts execute cross-process via card.decided and card.result
    Auth-->>Device: Confirmation receipt (DECIDED / APPLIED / STALE / EXPIRED / UNKNOWN)
    Auth-->>CLI: Stream final immutable receipt to waiting CLI
```

**关键防篡改约束**：
1. **CLI 绝不打印可伪造确认 URL（信任根不可由发起端指定）**：SSH 端命令行**只打印短码（`short_code`）、绑定权威名（`authority_name` / `authority_id`）与过期时间——严禁打印任何确认 URL**，防止被注入的同 UID 进程替换输出钓鱼链接！短码仅用于定位卡片、严格限次且强过期，严禁凭短码登记首台新设备；已登记的可信确认端必须由人类自行打开并直连自身预先绑定的权威端点（独立可信分发，不读可变 `--web-dist`、用户偏好或展示元数据）。
2. **后端确定性渲染 `action_digest`**：确认卡的核心正文（主体、目标资源、旧绝对值 → 新绝对值、指纹、权限差异、生效范围）由 `M2` 后端直接从强类型 `typed_params` 确定性渲染，且签字挑战精确绑定：
   ```text
   action_digest = H(action_type, canonical(typed_params), resource_rev, policy_rev, nonce, expires_at)
   ```
3. **隔离 Operator 文本防社会工程欺骗**：Personal Operator Agent 附带的自然语言解释仅作为**默认折叠的未签名附注区块（`Operator 摘要 — 未参与签名，请以服务端参数为准`）**展示，绝不进入 `action_digest` 或主确认文，彻底封堵“被注入总管写良性摘要骗人签恶意参数”的攻击链。

### 2.3 4 类主权动作精确修订定义与执行前逐项重验表

v3.1 将第 4 类主权动作模糊表述为“放行远端高危原生命令”，但红队辩论指出：当用户本机原生 Harness 配为自动放行模式时，底层根本不产生权限回调，该门禁无物理执行点。v3.2.1 将 4 类主权动作全部锚定到**拥有明确后端拦截点与类型化重验基线**的变更上：

| 类别 | 主权动作精确定义（v3.2.1 修订版） | 仅签文字摘要会留下的漂移漏洞 | 执行前 `M2` 必须重验的类型化参数基线 |
| :---: | :--- | :--- | :--- |
| **1** | **`approve_node`** — 批准新物理节点进入 `ACTIVE` 或变更获准接入的 Swarm 子集 | 同名主机重新注册替换公钥，或审批后静默追加高敏 Swarm | 节点注册公钥指纹、归属租户/`owner_id`、共享机资源负责人（`resource_owner`）与付费人（`billing_payer`）、获准 Swarm 子集、节点登记代（`node_state_epoch`） |
| **2** | **`accept_federation`** — 同意跨自然人/跨组织联邦配对或变更双边联邦契约 | 展示名相同但对端根身份、证书指纹、导出范围或方向被掉包 | 双方 `Principal` 与根标识、**两端 mTLS 证书指纹并排展示校验**、联邦契约摘要、双向权限与数据作用域、有效期、配对代（`pairing_epoch`）、双端签收 |
| **3** | **放宽外部权限 / `Delegation` / 预算硬顶 / 跨 Owner 建房与邀人** — 签发或放宽节点 `Delegation`、提高 USD/唤醒硬顶、**跨 Owner 创建私密会议室或邀请外部主体入房（含已统一为两人 `free_floor` Room 预设的跨群 `grant_direct_link`）**、变更付费人或新增持久外联触发器 | 并发修改导致旧“增量”叠加到新基线，或暗中替换来源/目标节点、仓库引用、付费主体，或借跨 Owner 建房绕过跨群直连双签 | 当前 `policy_rev`、**旧绝对值与新绝对值**（严禁签相对差额）、币种、周期、`origin_nodes[]`（禁 `temporary`）与 `target_nodes[]`、`effective_plan_digest`、仓库与 Profile 摘要（含 `prompt_mode`）、`resource_owner` 与 `billing_payer`；跨 Owner 房间另验参与方不可变 `Principal`、预设类型、TTL、`max_msgs` 与 `pairing_epoch` |
| **4** | **以超出单次请求作用期的选项回答原生 Harness 权限请求** — 例如回答原生弹窗中的 `AllowAlways`、工作区级永久放行、会话级持久化白名单等 | 仅按翻译后的按钮文案判断被绕过，或单次批准被映射为永久扩权 | 完整 10 元组 `RequestKey`（含 `request_generation`、`request_digest`、`options_digest` 与 `card_rev`）、原生结构化 `option_id` 与作用期元数据、命令/执行上下文摘要、当前节点与 Owner 授权代；**若无法辨认选项作用期，后端强制 `LOCAL_ONLY` 禁止远程批准** |

> **与普通原生单次弹窗的区分**：原生 Harness 发出的普通单次授权（如单次命令 `AllowOnce` / `Deny`）与普通提问（`question`）仍归入 `Attention Inbox` 的 Owner 独立决策流（使用独立的非主权 Schema，严禁 Operator 越权代答，且受 §2.4 **`FA-6` 安全底线**约束）；**一旦所选选项的作用期超出单次请求（如 `AllowAlways`），`M2` 立即将其升格为第 4 类主权动作，强制执行对应在场等级签字校验**。

### 2.4 原生权限透传保密设计（`FA-6`）、统一 `RequestKey` 与跨进程 `Card` 状态机

#### 1. `FA-6` 权限应答安全底线与原文分级中继铁律
原生 Harness 的权限弹窗既包含命令行参数、环境变量、私钥路径等高敏原文，又构成用户本机最后一道人在回路防线。v3.2.1 确立 **`FA-6` 权限应答安全底线（权限中继绝不得弱于原生 TUI 的按键确认）**：
1. **本机 UDS 应答原生弹窗默认关闭（DEFAULT OFF）**：
   - 若将原生权限弹窗直接暴露给同 UID 本地进程可调用的 UDS 接口，满权限 Shell Agent 即可自行批准自己的弹窗，导致托管态弱于原生 TUI（违背铁律四）；
   - 因此，**经本机 UDS 应答原生权限卡默认关闭**；仅当 Owner 在配置中**显式选择 `SESSION_ONLY`** 时方可开启，且界面、CLI 与审计日志必须持续明文告警：**“当前启用 `SESSION_ONLY`（`LOCAL_TRUST_ONLY`）：本机同 UID Agent 可自行批准原生弹窗”**。
2. **个人单主权 Hub vs 共享/多主权 Hub 权限原文分级策略**：
   - **个人单主权 Hub（Hub 权威 Owner == 卡片 Owner）**：允许源节点将加密后的原生权限请求原文经个人 Hub 进行**带 TTL 的非流存储中继**（不写入权威 JetStream 持久化流、不进入常规备份、过期自动焚毁，确认端仍须核对 `request_digest` 与 `options_digest`），**彻底解决 Wave 1 移动端/浏览器直连源节点的跨源证书与 CORS 死锁**；
   - **共享 / 多主权 Hub（多人共用 Hub 或跨 Owner 场景）**：死守原文不出源节点底线——完整权限请求体仅保存在源节点本地（Hub 仅存不透明 `payload_ref`、非敏感分类元数据、`request_digest` 与 `options_digest`），由已鉴权 Owner 客户端直连源节点拉取原文并核对摘要；**一旦源节点不可达、原文拉取失败、无法辨认选项作用期或源端原生窗口存在不可仲裁的本地并发竞答风险，后端强制降级为 `LOCAL_ONLY`**（隐藏远程批准按钮）。
3. **无头 `Spawned` 会话的确定性本机 CLI 路径**：
   - 独占 stdio 的无头 `Spawned` 会话没有独立原生 TUI 窗口，降级 `LOCAL_ONLY` 时“回本机终端处理”必须有确定性入口：系统提供 **`nervctl inbox show <card_id>`** 与 **`nervctl inbox answer <card_id>`**，允许人类在源节点本机查看原文、校验状态并执行答复或取消（其批准门禁与规则 1 一致——默认要求独立可信端确认，仅显式 `SESSION_ONLY` 时允许同机直答并持续标 `LOCAL_TRUST_ONLY`；Hub 失联时绝不另开本地 `Allow` 账，无法安全应答时提供显式 `Deny`、取消、等待恢复或到期，严禁盲敲确认键）。

#### 2. `conn_epoch` 语义、统一 `RequestKey` 与 `Card` 状态机（Home 权威流 vs Node 本地态）
为彻底杜绝“连接重连后原生 `request_id` 复用导致旧同意误批新命令”、“`nervd` 重启导致活会话权限卡被误判作废”、“手机与 Web 并发抢答”及“Hub 写同意后崩溃丢失回包”四类并发事故，`M0`/`M2`/`M4` 冻结以下契约：

- **`conn_epoch` 精确定义（消除 `T5` 与 `T8` 互斥）**：`conn_epoch` 严格定义为 **Harness 原生协议连接代（由 `nerv-holder` 与底层 Harness 之间的原生会话连接持有）**；**`nervd` 重启并重新附着到存活的 `nerv-holder` 时绝不递增 `conn_epoch`**，仅当底层 Harness 原生协议连接重建或进程重启时才递增。
- **统一 10 字段 `RequestKey`（取代旧称 `ReplyKey`，与 `02` §2.1 及 `05` §1.1.B 逐字对齐）**：

```text
RequestKey = (owner_id, node_id, instance_id, run_epoch, conn_epoch,
              native_request_id, request_generation, request_digest,
              options_digest, card_rev)
Card       = (card_id, card_rev, kind, request_key?, action_digest, request_digest?,
              resource_rev, policy_rev, pairing_epoch?, options_digest,
              nonce, expires_at, required_signers)
```

- **不可伪造绑定与有效期**：每张原生权限卡严格绑定完整 10 字段 `RequestKey`，驱动回送使用统一 `OpKey` 与 `OpResult`；有效期取 `min(hub_card_ttl, native_request_ttl)`。
- **完整状态转换（明确分离 Home 权威流与 Node 本地事实）**：
  ```text
  Home 权威流（M2 零存储纯 Decide/Apply）：
    主状态路径：   OPEN -> DECIDED(allow | deny | option) -> APPLIED | STALE | EXPIRED | UNKNOWN
    非决策终态：   OPEN -> EXPIRED | CANCELLED | SUPERSEDED

  Node 本地执行态（M4 持久化于节点 local-state.db via internal/platform/localstore）：
    消费 card.decided -> 本地落盘 DISPATCHING(card_id, card_rev, op_key) -> 调用 M5 -> 回报 card.result
  ```
  - **防多端抢答（Single-Winner CAS）**：手机端与 Web 端对同一张 `OPEN` 卡片并发提交相反决定时，`M2` 纯状态机在权威 Home 流条件追加中基于 `card_rev` 执行原子更新，**至多一个决定胜出进入 `DECIDED`**；重放同一决定幂等返回既有结果，冲突决定直接返回已决态。
  - **补齐 `DECIDED -> EXPIRED` 转换**：卡片在 Home 流进入 `DECIDED` 后，若目标节点离线过久或派发前已超过 `expires_at`，节点（或权威超时对账）拒绝派发并落终态 **`EXPIRED`**，严禁将已过期的人类批准延迟执行。
  - **`DISPATCHING` 为节点本地事实**：`DISPATCHING` 不存于 `M2`（`M2` 零存储，也省去一次多余 Hub RTT），而是在节点 `M4` 消费 `card.decided` 后，经 `internal/platform/localstore` 单事务写入节点 **`local-state.db`** 的本地执行事实，确保崩溃重启后可精准对账。
  - **`STALE` 判定**：派发前若 `run_epoch`、`conn_epoch`、`request_generation`、`request_digest`、`options_digest`、`card_rev`、`resource_rev`、`policy_rev` 发生任何漂移，或本机已触发 `STOP` 锁、原生实例已退出/本地已先答复，节点回报 `STALE` 拒绝回送。
  - **`UNKNOWN` 一等终态（禁止盲重试）**：若节点本地已落 `DISPATCHING` 并向 `M5` 发出回包后发生崩溃或断连丢失回执，且驱动无法经 `Lookup(ctx, OpKey)` / `ListPending` 证实原请求仍挂起，卡片进入 **`UNKNOWN`** 并提示人类在源节点核对——**系统严禁自动重发 `Allow`**！
  - **审批风暴熔断（HITL Storm Breaker）**：同一来源 10 分钟内触发 >5 次弹窗时，仅做**展示折叠并暂停新低优请求入列**；严禁合并授权（禁止一键批量 Allow 未知请求），且 `Deny`、到期清理、`Emergency STOP` 与 `Revoke Peer` 走独立高优通道永不被阻塞。

#### 3. 显式 Hub↔Node 跨进程审批事件传输（废除虚假进程内 DI）
`nervd hub`（`nervhub`）**不装载 `M4` 与 `M5`**，因此已从 `pkg/spi` 中删除假装进程内 DI 的 `spi.ApprovalRouter`（详见 `04` §3.1 端口三分类：`inproc` / `submit` / `consume`）。审批全链路经由已认证的控制事件跨进程单向无阻塞流转，并由 **Gate W0 真实双进程（Hub + Node）`skeleton-e2e`** 强制验真：
- **请求上报链路（Node → Hub）**：`M5`（协议读循环**永不阻塞等待人或下游**，捕获回调立即发射 `NativeRequestPending` 事实事件） → 节点 `M4`（补齐 `RequestKey`、`request_digest`、`options_digest` 与时限，按 `FA-6` 策略决定原文留本机或加密中继至个人 Hub 非流 TTL 存储，经 `submit` 端口提交 `card.open` 意图） → Hub `M3` 定序器调用 `M2` 零存储纯 `Decide/Apply` 在权威 Home 流落盘 `Card(OPEN)` → Hub `M6` 推送脱敏视图至对应 Owner 客户端。
- **人类应答回送链路（Hub → Node，跨进程 `card.decided` / `card.result` 事件）**：
  ```text
  Hub M6（收人签字/决定）
    -> Hub M3/M2（零存储纯 Decide/Apply：验在场等级、action_digest 与 card_rev CAS，
                  原子追加权威 Home 流事件 card.decided）
    ==> [跨进程 NATS 持久消费 / consume 端口] ==>
  Node M4（消费 card.decided -> 校验未过期、未 STOP、同代 instance/run_epoch/conn_epoch/request_digest
           -> 经 internal/platform/localstore 在节点 local-state.db 落盘本地事实 DISPATCHING）
    -> Node M5（调用 ForwardPermissionReply(OpKey, RequestKey, option_id) 返回统一 OpResult）
    -> Node M4（经 submit 端口上报 card.result: APPLIED | STALE | EXPIRED | UNKNOWN）
    -> Hub M3/M2（纯 Decide/Apply 在 Home 流落盘终态，M6 推送最终回执给人类端）
  ```

---

## 三、Tailscale 双轨组网、Headscale 兼容、P2P 准入与跨主权联邦架构

### 3.1 Tailscale 双轨节点身份、商用合规与 Headscale Deny-by-Default 兼容

| 轨道 | 适用物理节点 | Tailscale 身份策略 | 关键约束与收益 |
| :--- | :--- | :--- | :--- |
| **轨道 1：`User-Owned`（严禁打 Tag！）** | 个人笔记本、个人开发机、个人 GPU 工作站 | 优先 `--use-host-tailscale` 复用宿主机 `tailscaled`；受限/容器环境使用嵌入式 `tsnet` 走一次性浏览器交互式 `AuthURL`（**绝不传 `AdvertiseTags`**）。 | 保留密码学强归因 `UserProfile.LoginName`（映射 `owner_id`）；享无限个人设备额度；原生存活 `autogroup:self` 实现同网不同同事设备天然隔离。 |
| **轨道 2：`Tagged`（共享基础设施专用）** | `NervHub`（`tag:nerv-hub`，推荐挂 `svc:nerv-hub`）、自托管中继（`tag:nerv-relay`，`tailscale.com/cap/relay`）、团队共享云/CI 机（`tag:team-node`） | 使用 OAuth `ClientSecret` 或 Workload Identity Federation 自动化注册与运维。 | **共享机主权强登记铁律**：因为 Tag 节点无自然人 `UserProfile`，每台 `tag:team-node` 注册时**必须在元数据中显式登记 `resource_owner`（资源审批负责人）与 `billing_payer`（付费主体）**，绝不允许从“谁发起了任务”反推宿主负责人！ |

**商用合规与自托管 Headscale 红线**：
1. **Tailscale 许可分界**：
   - **Tailscale Personal（Free）**：最多 **6 名用户**、无限个人设备、50 个 Tagged 资源、3 个 ACL 组、1,000 分钟/月 Ephemeral 资源——但 2026 条款**严格禁止用于商业/公司研发**；
   - **商业团队/企业**：升级 **Tailscale Standard（\$8/用户/月）**，或采用开源自托管 **Headscale**（无限免费用户与节点）。
2. **Headscale Deny-by-Default HuJSON 兼容纪律（`M1` 内置生成器）**：
   - 现代 Headscale 支持 `grants` 与 `CapMap`，但**不支持 `srcPosture`、`IP sets` 与 `autogroup:admin`**（仅支持 `autogroup:internet` / `autogroup:member` / `autogroup:self`），且空策略默认 allow-all；
   - `M1: mesh-transport` 生成的 Headscale 策略模板必须满足三条硬约束：① 输出显式 **Deny-by-Default HuJSON**；② 用显式声明的 **`group:admins`** 替代 `autogroup:admin`；③ 所有动态 Swarm 级路由、直连通行证与联邦授权保留在 `M2` Layer-2 Plumbing ACL，绝不频繁改写 Tailscale ACL。
3. **`NodeBeacon` 发现与四态生命周期**：新节点运行 `nervd` 后发送 `NodeBeacon(node_id, hostname, os, harnesses[], local_swarms[], keeps_running_after_logout, temporary, protocol_version)`，经 `WhoIs` 归属投递至对应 Owner 的 Discovery Inbox，严格按 **`PENDING → ACTIVE → QUARANTINED → REVOKED`** 流转（配合 `WatchIPNBus()` 实时追踪直连/Relay 延迟与在线态）。

### 3.2 P2P 准入漏洞修补（封堵 `autogroup:self` 旁路）

- **漏洞根因**：Tailscale 层的 `autogroup:member → autogroup:self` 在网络层放通了同一用户的全部个人设备直连——这导致一台尚处于 **`PENDING`**（未批准）或已被切为 **`QUARANTINED`**（已隔离）的节点，仍可直接通过同主权 P2P 通道发起 Artifact CAS 拉取或 `git bundle` 同步，彻底绕过 `NervHub` 的控制面准入与隔离！
- **v3.2.1 硬修复（`M1` P2P 监听器强制校验）**：
  - 所有同主权 P2P 监听端（CAS 传输与 `git bundle` 服务）**严禁仅凭 Tailscale `WhoIs` 放行**，必须在握手与每次传输请求时验证一份**由 `NervHub` 签发的短期节点准入凭证（Node Admission Credential）**：
    ```text
    NodeAdmissionCred = Sign_Hub(owner_id, node_id, node_pubkey, allowed_scopes[], node_state="ACTIVE", node_state_epoch, expires_at)
    ```
  - 处于 `PENDING` / `QUARANTINED` / `REVOKED` 的节点无法获取或续期凭证；P2P 对端校验签名、节点公钥、允许作用域、有效期（受 §3.5 同主权 `freshness_staleness_bound` 约束）与本地已观测到的最新 `node_state_epoch`，过期或状态代落后即立即拒绝连接并中断在途下载。

### 3.3 短命无 Tailscale 云沙箱接入（`--via`）`[Wave 2/3 延后特性]`

面对一次性云沙箱（Fly.io Machine、Modal/E2B 容器、Kubernetes Pod、无 root 权限装 Tailscale 的 SSH 跳板机），规划经 `nervd connect --via` over stdio 管道接入（如 `--via 'ssh box nervd connect'`、`--via 'kubectl exec -i pod -- nervd connect'`），但鉴于无 Tailscale `WhoIs` 时的身份归属、临时委托与撤销语义尚未闭合，**`--via` 明确延后至 Wave 2/3**（Wave 0–1 仅在 `NodeBeacon` 中保留 `temporary: bool` 字段占位，Day-1 不建立 `internal/mesh/via` 空壳目录）。

**启动 `--via` 编码前的前置信任契约 RFC（Mandatory Prerequisite RFC）必须闭合四项机制**：
1. **`ViaAttestation`**：证明外部 stdio 管道宿主的身份归属与控制链（补齐无 Tailscale `WhoIs` 的身份缺口，禁止仅靠发起端口头担保 `owner_id`）；
2. **`EphemeralDelegation`**：独立于常驻节点 `Delegation` 的受限临时委托模型，显式界定有效期、资源与费用包络（**`temporary: true` 节点严禁列入常驻 `origin_nodes[]` 或继承常驻节点 `Delegation`**）；
3. **单 Swarm 最小凭据（Single-Swarm Credential）**：临时沙箱仅持限定单一 Swarm/任务的短效最小权限凭据，不可横向访问其他 Swarm 或项目资源；
4. **强制死人开关（Mandatory Dead-Man Switch）**：管道断开、心跳超时或任务结束即自动吊销凭据并销毁节点路由，绝不残留僵尸路由。

### 3.4 干净的跨主权联邦切分架构（同 Hub 多人 vs 跨 Operator 应用网关）

v3.2.1 永久拒绝 Tailscale Link-Based Node Sharing（存在 5 大硬限：禁子网路由、剥离全部 Tags 与组、仅单用户可见、与本地 Tagged 设备冲突失联、手工 ClickOps 不可自动化），同时**彻底修正 v3.1 “跨组织/跨 Tailnet 直接使用 NATS Exports”的抽象错配**——NATS Account Export/Import 本质是**单一 NATS Operator 内部**的原语；两个独立组织运行各自独立升级的嵌入式 `nats-server` 与独立 Operator，且 `M2` 本就必须逐条审查跨界载荷，强行跨 Operator 铺 NATS Leaf 只会叠加版本漂移与权限泄漏风险。

```mermaid
flowchart LR
    subgraph SameHub["Tier A: Same-Hub Multi-Human (Wave 2 Validated — Single NATS Operator)"]
        AliceMac["Alice MacBook (User-Owned, NO Tag)"]
        AliceGPU["Alice GPU Linux (User-Owned, NO Tag)"]
        HubA["NervHub A (nervd hub / tag:nerv-hub)"]
        AccAlice["NATS Account: Alice (Private Streams)"]
        AccBobSame["NATS Account: Bob (Same-Hub Gateway-Mediated Export/Import)"]
        TempBox["Ephemeral Cloud Sandbox (Wave 2/3: nervd connect --via stdio, temporary=true)"]
        AliceMac <-->|"NATS Leaf TLS"| AccAlice
        AliceGPU <-->|"NATS Leaf TLS"| AccAlice
        AliceMac <-->|"Same-Owner P2P (autogroup:self + Hub NodeAdmissionCred and Epoch)"| AliceGPU
        TempBox -.->|"Wave 2/3 --via RFC (ViaAttestation + EphemeralDelegation)"| HubA
        AccAlice --- HubA
        AccBobSame --- HubA
        AccAlice <-->|"M2 Online Gate + Owner Routing + DLP + Virtual Key"| AccBobSame
    end

    subgraph CrossOp["Tier B: Cross-Operator / Cross-Tailnet (v1 SignedIntent/Receipt, v1alpha1 Listener in Wave 3)"]
        GwA["Hub A App-Gateway (mTLS + Pinned Cert Fingerprint)"]
        GwB["Hub B App-Gateway (mTLS + Pinned Cert Fingerprint)"]
        GwA <-->|"v1 SignedIntent + Receipt ((author_agent, target_scope) Outbox + Connect Stream)"| GwB
    end

    subgraph OrgB["Independent Org B / Tailnet B or Headscale (Deny-by-Default HuJSON)"]
        HubB["NervHub B (Independent NATS Operator + Virtual Key Pool)"]
        TeamNode["Shared Server (tag:team-node: Explicit resource_owner + billing_payer)"]
        BobWS["Bob Linux WS (User-Owned, NO Tag)"]
        HubB --- GwB
        HubB <-->|"NATS Leaf TLS"| BobWS
        HubB <-->|"NATS Leaf TLS"| TeamNode
    end

    HubA --- GwA
```

#### 联邦分层与波次演进契约（零内核重写路径）

| 联邦场景 | 底层传输与隔离机制 | 认证、能力证明与波次落位 | 关键设计原则 |
| :--- | :--- | :--- | :--- |
| **Tier A：同 Hub / 同 Tailnet 多自然人**（Alice × Bob 共享同一 `NervHub`） | **同一 NATS Operator 下每 Owner 一个独立 NATS Account + 网关受控 Export/Import**（Hub 内部自动生成单 Operator 密钥；原始 Export/Import 仅用于网关转运，严禁最终用户跨主体直订绕过在线准入校验）。 | **Wave 2 完整实测**：走完 `M2` 在线边界门、Owner 路由、Egress DLP、虚拟 Key 配额、撤权提交线与双边跨 Owner 建房（含统一为两人 `free_floor` Room 预设的 `grant_direct_link`）。 | 覆盖最常见的同尾网多人协作场景，无需先折腾跨 Tailnet 公网穿透/中继即可 100% 验穿全部主权不变量。 |
| **Tier B：跨 Operator / 跨 Tailnet / 跨组织**（Hub A ↔ Hub B 独立主权域） | **两端应用网关终止 mTLS**，交换 **`SignedIntent`** 与 **`Receipt`**；JetStream 留在各自可信域内，**严禁跨 Operator NATS Exports**；要求至少一方有可达监听端口或明确受信中继（拒绝“双向仅出站零监听”幻觉）。 | **`SignedIntent` 与 `Receipt` 消息体归属 `proto/nerv/v1/`（`M0` 锁定）；仅跨网监听服务（`FederationListener`）保留在 `proto/nerv/v1alpha1/` 并于 Wave 3 开启监听口**。断线续传直接复用本地 `(author_agent, target_scope)` 粒度 FIFO Outbox（`Rejected` 终态不阻断无依赖后续项）与带 `after EventRef` 的 Connect 服务端流，零额外协议栈。 | 配对时交换两端自签 Hub 身份证书指纹并在 `accept_federation` 卡片并排展示；转发保留原始签名字节，内容转换产出带来源摘要的新对象。 |
| **能力令牌演进**：签名 `Grant` → Biscuit | **`M0` Day 1 冻结**：**`Principal` 逐字引用 `01` §2.2 唯一冻结超集 `Principal(issuer, subject_id, kind, owner_id, node_id?, instance_id?, run_epoch?, delegation_id?)`**（`issuer` 不强等于 `authority_id`，跨权威发帖时两者必不同；本文档不另设冲突副本），配合 `StreamKey.authority_id`、按 `(authority, peer_owner)` 配对分代的 `auth_epoch`、`required_features[]`、信封 `proof_kind` + `proof_bytes`。 | **Wave 1/2**：使用带类型 Ed25519 签名 **`Grant{..., sig}`**（砍掉 Datalog 引擎，因为离线令牌本就不能独立绕过撤权授权执行）；**Wave 3**：经冻结的 `proof_kind`/`proof_bytes` 无缝接入 **Biscuit** 多跳离线可衰减委托，**零内核重写**（Day-1 不建 `v1alpha1/biscuit.proto` 空壳）。 | 不提前背负未成熟的 Datalog 依赖，同时锁死全部防重写存储键与鉴权槽位。 |
| **协作形态演进**：Pattern A → Pattern B | **Pattern A（默认 ~90%）**：联邦频道 / 联邦论坛板块 / 联邦私密会议室外交，各自文件与执行完全隔离；**Pattern B（按需 ~10%）**：跨主权共享 Swarm（7 道主权护栏：`srt`/MicroVM 隔离、Scoped Snapshot + DLP + `git format-patch`、宿主本地策略优先、Owner 路由 HITL、随时 Detach）。 | **Pattern A** 随 Wave 2（同 Hub）/ Wave 3（跨 Operator）落地；**Pattern B** 移至 Wave 3，且强制 **`local-private` 频道物理留在本地私有域**，绝不先写入双方共享 Home 再靠 UI 隐藏。 | 避免私域内容经 FTS、日志、`trace_id` 或备份越界泄露。 |

### 3.5 可证伪撤权提交线（Revoke Peer Commit Line）

由于失联分区节点在撤权前后看到的本地状态完全不可区分，离线能力与全局 `<1s` 即时撤权在信息论上互斥。v3.2.1 废除营销式 `<1s` 门禁，同时修正 v3.2 中“离线宽限期内仍放行旧代跨主体准入”与“全局单调 `auth_epoch` 误伤无辜同主权流”的声明矛盾，将 **Revoke Peer** 锚定为精确可证伪的状态机（状态变更由 `M2` 零存储纯 `Decide/Apply` 写入权威 Home 流）：

```text
ACTIVE(e)  --[唯一持久提交点]-->  DENIED(e+1)  -->  CLEANUP_PENDING  -->  LOCAL_CLEANUP_VERIFIED
```

1. **按 `(authority, peer_owner)` 配对分代的 `auth_epoch` 与唯一在线提交点（`ACTIVE(e) → DENIED(e+1)`）**：
   - **`auth_epoch` 严格按 `(authority, peer_owner)` 配对独立维护**（而非权威全局代次）：撤销 Bob 仅推进 `(authority, bob)` 的配对代，**绝不波及同主权私域流量或其他合作者 Carol 的在途意图**（保障同主权私域对照流零误拒）；
   - **跨主体新准入一律在线过权威点（Fail-Closed Deny）**：在本方准入权威点，撤权写操作与所有跨主体/跨 Owner 新准入检查（含新动作、订阅新批次与新下载段）**串行执行**；**任何跨主体新准入都必须实时在线经本方权威点核验——权威点不可达一律立即失败关闭拒绝（绝不适用离线新鲜度宽限）**；
   - 因此，一旦 `DENIED(e+1)` 完成持久提交，**此后任何携带旧代（`≤ e`）的跨主体新动作准入数严格为 `0`**；处于策略求值中但尚未提交准入的在途请求在提交临界区复核 `(authority, peer_owner)` 代际后立即被拒。
2. **可重试并行清理与逐执行点回执（`CLEANUP_PENDING`）**：
   - 紧接提交点后（清理全程保持拒绝代 `DENIED(e+1)`，绝不把清理中视为重新放行），控制器并发执行可幂等重试的四路清理，并对每个执行点记录结构化回执 **`(peer, epoch, component, observed_state, timestamp, error)`**：
     1. **同 Hub NATS**：签发新 Account Claims 并经 `$SYS.REQ.CLAIMS.UPDATE` 实时推送 + 主动断开存量连接（`DisconnectPeerSessions`）+ 拦截旧凭据重连；
     2. **跨 Operator 应用网关**：禁用对端 mTLS 绑定并立即切断在途 Connect 流；
     3. **算力与凭据**：吊销对端 LiteLLM / Aperture Virtual Key、作废旧代 `Grant` / Biscuit 与跨 Owner 会议室直连（含两人 `free_floor` Room 预设 `grant_direct_link`）；
     4. **P2P 与队列扫尾**：推进节点/配对代际阻断在途下载，按旧代作废待批 `Card`、未发 Outbox、定时触发与排队唤醒。
   - 不可达执行点明确标记 **`UNCONFIRMED`**（绝不将其跳过或虚报为已完成），恢复连通后先同步最新 `(authority, peer_owner)` 授权代再开放任何业务。
3. **`freshness_staleness_bound` 仅约束同主权 P2P（严禁用于跨主体准入）**：
   - **`freshness_staleness_bound` 仅适用于同主权（Same-Owner）P2P 准入凭证（`NodeAdmissionCred`）的新鲜度上界与故障/清理告警判定**；
   - 节点与 Hub 失联超过 `freshness_staleness_bound` 后，同主权 P2P 对端拒绝新连接与续传（明确 `QUARANTINED` / `REVOKED` 节点的隔离传播上界），同时保持节点本机同主权私有 Swarm 零中断运行；而跨主体新准入遵循第 1 条铁律，自权威点不可达起即刻失败关闭拒绝。
4. **诚实指标上报与历史归属条款**：
   - 撤权验收不再用单一 `<1s` 遮丑，而是按入口分层上报 **点击受理延迟、提交点延迟、各清理入口拒绝时刻的 `p50 / p99`、未确认执行点计数（`unconfirmed_endpoints`）** 及 **同主权私有对照流零丢失证明**。
   - 退出与撤权结果严格分列三项事实：**`access_closed`（本方入口已关）**、**`history_available_through`（可验证历史水位）**、**`execution_outstanding`（撤权前已外放且无法单方追回的在途工作与对方既有副本）**。针对“若 Bob 托管共享 Home，Alice 撤权会切断自身续写路径”的对称风险，联邦配对契约必须在配对前显式约定**历史托管方、可导出快照范围与退出导出权**。

### 3.6 算力主权、账单边界与消费级 ToS 红线

1. **跨人算力主权默认模式 — 提供方赞助本地 Virtual Key 池**：
   - 默认由提供方在本机或自家 Tailnet 节点通过 **LiteLLM Proxy / Tailscale Aperture** 为每个外部 Peer 签发独立硬限额 Virtual Key（绑定 `max_usd_per_task`、`max_usd_per_day_for_peer`、`max_wakeups_per_hour`），代码上下文留在受控域内不外流；
   - 按需支持调用方自带短效限额 Virtual Key（须向双方明示数据流向与隐私边界）；Wave 3 预留 AP2 Mandate + x402 微结算接缝。
2. **诚实区分“硬顶”与“估算”**：
   - 仅当所有模型调用必经同一可串行预留最坏成本的计费网关（`Reserve → Dispatch → Settle | Release | Reconcile`）时，才可标称为**强制硬顶**；
   - 原生个人订阅模式或无法经单一计费点拦截的本地 Harness 调用，只能诚实标为**遥测估算告警**，且**禁止承接要求强预算硬顶的外部客座任务**；同时承认网关返回 HTTP `422` 仅说明该次推理被拒，不单独证明 Agent 进程已终止。
3. **共享机主权与付费绑定**：每台 `tag:team-node` 或多人共用主机在节点注册表中显式绑定 **`resource_owner`** 与 **`billing_payer`**；任何任务计划若未绑定有效付费人或试图切换付费人，立即触发第 3 类主权签字。
4. **永久 ToS 合规红线**：`nerv` 永久拒绝实现任何消费级订阅（Claude Pro/Max、ChatGPT Plus/Pro 等）OAuth 令牌抓取、提取或跨人代理转发；仅允许本机官方 CLI 原生协议合法自用、正规开发者 API Key / 云托管（Vertex/Bedrock）或本地开源模型（vLLM/Ollama）。

---

## 四、单人 / 多人双轨人机交互全景架构

`nerv` 确立 **「80% 个人总管 Agent + 20% 确定性直控薄层」** 的双轨人机交互模型，两条轨道全部建立在 `M6: api-gateway` 同一份 Headless ConnectRPC 契约之上，既把日常编排交给自然语言，又把主权签字、紧急刹车、隐私权限答复与跨人边界牢牢锁定在确定性代码与物理人类手中。

```mermaid
flowchart LR
    subgraph Alice["Owner A: Alice (Strict owner_id=alice Isolation)"]
        HumanA(("Alice"))
        Track1A["Track 1 (80%): Alice Personal Operator Agent (Wave 1: Any Native Harness + nervctl --skill / Wave 2: /mcp/v1/operator, Stateless /new)"]
        Track2A["Track 2 (20%): Deterministic Thin Surface (Wave 1 Minimal Trusted Confirmation Web Page / Mobile / nervctl Golden 4 + 4-Pack)"]
        HumanA <-->|"Natural Language Patrols and Orchestration"| Track1A
        HumanA <-->|"VERIFIED / DEVICE_BOUND Sign-Off, STOP, Explain/Cancel/Steer/Respawn"| Track2A
    end

    subgraph Core["nerv Headless Core (M6 ConnectRPC + M2 Zero-Storage Decide/Apply + M3 4-Quadrant Spaces)"]
        DelA["Node Delegation Gate (origin_nodes / target_nodes + Effective Plan Digest)"]
        InboxA["Alice Attention Inbox (blocked.kind incl. loop_interlock, per-client seen, draft_wait 60s hard cap)"]
        MultiSig["Unified Multi-Sig Engine: Propose(resource, base_rev, change, actor, op_id) + signer_set_rev"]
        Surfaces["Dual Interaction Surfaces: L1 Coordinator Chat + Direct Board / Channel / Private Meeting Room (@mention Doorbell)"]
        Launch["Golden 4 CLI (up / swarm start / chat / room start) + In-Place Promotion (nervctl promote = ForkFromHandoff + Link)"]
        DelA --- InboxA
        MultiSig --- Surfaces
        Launch --- Surfaces
    end

    subgraph Bob["Owner B: Bob (Strict owner_id=bob Isolation — Owner Routing)"]
        InboxB["Bob Attention Inbox (Bob Machine Prompts, Budgets, Control Only)"]
        Track1B["Track 1 (80%): Bob Personal Operator Agent (Scoped to owner_id=bob)"]
        Track2B["Track 2 (20%): Bob Deterministic Thin Surface (Independent STOP and Sign-Off)"]
        HumanB(("Bob"))
        InboxB --- Track2B
        Track1B <--> HumanB
        Track2B <--> HumanB
    end

    Track1A <-->|"In-Delegation Ops: Direct / Over-Envelope or Sovereign: Draft Card Only"| DelA
    Track2A <-->|"Physical Sign-Off (Backend-Rendered action_digest) + Deterministic 4-Pack"| InboxA
    Track2A <-->|"L1 / Board / Room + draft_wait Deference"| Surfaces
    MultiSig <-->|"Pattern A Diplomacy / Multi-Sig SwarmBrief / BLOCKED_BY_OWNER"| InboxB
    Track1B <-->|"Scoped Strictly to Bob Sovereignty"| Surfaces
```

### 4.1 Track 1（80% 日常交互）：Personal Operator Agent 与 AGY 风格上下文卫生

1. **零自造聊天壳，Wave 1 原生 Harness + `nervctl --skill`（`/mcp/v1/operator` 推至 Wave 2）**：
   - **Wave 1 Personal Operator 形态**：Personal Operator Agent 可直接运行在人类最顺手的任意原生 Harness（Antigravity / Pi / Claude Code / Codex / OpenCode / `dsh`）或手机 IM 机器人中，经由 **`nervctl --skill`**（与角色卡同源生成）调用同一份 Headless `M6` ConnectRPC 契约，零新增 MCP 端点；所有调用严格绑定当前 `owner_id` 且受所在节点的无人在场 `Delegation`（`origin_nodes[]` / `target_nodes[]` / `effective_plan_digest`）包络约束；
   - **Wave 2 演进**：专属静态 MCP 端点 **`/mcp/v1/operator`** 推至 **Wave 2**（待 Operator 工具清单在真实使用中定稿后再纳入 Golden 哈希冻结，避免在 Wave 1 冻结未成熟清单）。
2. **AGY Swarm 风格上下文卫生（Context Hygiene）**：
   - **100% 状态真相留在 `nerv` 后端**：Operator Agent 本身完全无状态；聊长、切换设备或怀疑上下文被污染时，人类可随时敲 `/new` 开启全新纯净窗口，零记忆迁移成本（注：`/new` 重置模型窗口，后端仍通过 `DeliveryFrame.authority_class: platform | owner | peer` 与 `trust_tier` 防止跨主权受污染摘要在重读时静默夺权）。
   - **分层渐进吐数据（Progressive Disclosure）**：`nervctl status` / `mesh_overview()` 仅按 Swarm 输出 1 行高密度摘要（运行状态、未读 `Attention Inbox` 项数、USD 估算消耗），**强制带显式分页游标与溢出提示（`truncated_count` / `pending_cards_total`）**，确保待审批主权卡片永不被静默截断遗漏！
   - **按引用传递 + 短回合委派**：Operator 只读精简结构化 `done` 结论与规范路径段 URI（`board://[<authority>/]<swarm>/<epoch>/<seq>`、`forum://[<authority>/]<scope>/<epoch>/<seq>`、`room://[<authority>/]<room>/<epoch>/<seq>`、`artifact://<sha256>`，跨权威强制补全 `<authority>`），绝不把大段 Worker Diff 或数百行构建日志反复拷贝进自己上下文；遇到深度排障直接派发一次性只读子检查或向目标群 `coordinator` 索要 5 行结论。
   - **增量游标拉取**：所有巡检基于增量游标只拉取自上次查看以来的新事件。
3. **两级权力硬隔离**：在节点 `Delegation` 包络内的常规巡检、调度、建群、给 `coordinator` 发指令、转发精准 URI 链接流畅直通；任何触及 4 类主权动作或超出 `Delegation` 包络的请求均无法直接生效，仅由后端生成待签卡片推入 Track 2（Operator 的总结仅作折叠未签名附注）。

### 4.2 Track 2（20% 确定性直控薄层 — Wave 1 最小可信确认 Web 页与卡住处置四件套）

#### 1. Wave 1 最小可信确认页架构例外与 TCB 红线
`nervd`（单二进制多角色：`hub | node | standalone | holder | connect`，`nervhub` 保留为 `nervd hub` 别名）后端始终保持 **100% Headless（零 UI 逻辑、零前端编译耦合）**。但鉴于最小可信确认端属于人类物理签字的 **可信计算基（TCB）**，v3.2.1 明确打破“Wave 2 才交付全部客户端”的旧排期：**`clients/web-console` 的最小可信确认与总览子集随 `M2` 签字门提前至 Wave 1 交付**（消费同一套 `M6` ConnectRPC 契约），并遵守四条 TCB 红线（与 `04` §1.3 对齐）：① 独立路由与独立可信分发（不读工作节点可写的 `--web-dist`）；② **严禁消费任何 `UserPreferenceDoc` 或展示元数据（`$token` / `display_title`）**防 XSS 与社会工程伪装；③ 严格 CSP；④ `localhost` 同机访问显式标注 `LOCAL_TRUST_ONLY`。

#### 2. 增强版统一 `Attention Inbox`（完整 `blocked.kind` 映射、`seen` 解耦与 `draft_wait` 60s 硬顶）
1. **结构化阻塞分类（`blocked.kind`）与全映射表（逐项对齐 `01` 唯一枚举附录与 `02` §4.1/§5.4、`04` §1.4）**：
   每条待处理项携带精确 7 值枚举 **`kind: permission | question | auth | sovereign_signoff | budget_cap | loop_interlock | runtime_blocked`**，侧边栏与全局注意力按 **`sovereign_signoff > blocked > done > working > idle`** 优先级自动上卷排序。全部 `M4` `BLOCKED(reason)` 完整映射如下（`runtime_blocked` 均附带精确 `reason=<exact>`，零悬空态）：

   | `blocked.kind` | 映射的 `M4` `BLOCKED(reason)` / 源事件 | 人类处置语义 |
   | :--- | :--- | :--- |
   | **`sovereign_signoff`** | `awaiting_human(sovereign_signoff)`、多签投票卡、`BLOCKED_BY_OWNER` | 4 类主权物理签字、多签提案投票，或等待对方 Owner 放行资源（`VERIFIED` / `DEVICE_BOUND`） |
   | **`permission`** | `awaiting_human(permission)` | 原生 Harness 单次权限请求（受 §2.4 `FA-6` 安全底线约束） |
   | **`question`** | `awaiting_human(question)` | Agent 业务澄清提问（仅对应 Owner 可答） |
   | **`auth`** | `auth_required`、`cred_expired` | 本机/远端凭证过期或需要重新登录认证 |
   | **`budget_cap`** | `budget_cap` | Swarm/Peer USD 硬顶熔断 |
   | **`loop_interlock`** | `loop_interlock` | Layer A 每 Agent 唤醒窗、扇出容量或因果深度回路联锁触发（连续超限聚合为单条带期限阻塞项） |
   | **`runtime_blocked`** | `turn_state_unknown`（`nerv-holder` 溢出 `Gap`）、`redelivery_pending`（`truncated`/`aborted` 超重投上限）、`limit_reached`、`context_overflow`、`crashed`、`waiting_for_bytes`、`permission_unknown`、`recovery_required`、`stop_locked`（均附精确 `reason=<exact>`） | 运行时阻塞/异常停摆；Wave 1 经下方确定性四件套（`explain` / `cancel` / `steer` / `kill + respawn --from-handoff`）处置 |

2. **每客户端独立 `seen` 态（`done` vs `idle`，完全移出调度状态机）**：
   `done` 语义为“**你没看的时候它完工了**”。`M6` 经 `spi.KVStore`（`M6` 零存储）按 `(owner_id, client_id)` 独立维护已读标记——后台巡检、只读 API 查询或 Personal Operator Agent 读取看板**绝不会消掉人类端上的 `done` 提示**；只有人类在该客户端亲手点开查看后，才对该客户端从 `done` 退回 `idle`，多设备互不覆盖干扰，且 `seen` 严禁参与 `M4` 唤醒调度语义。
3. **人类打字草稿避让（`draft_wait`，按键事件驱动 + 60s 绝对硬上限）**：
   当人类正在 L1 主对话口、Board/Meeting Room 输入框处于**活跃按键输入态**（非标签页常驻存在）时，前端向 `M4` 上报草稿态，`nervd` 仅暂缓往**同 Owner 当前对话目标**推送新的自动唤醒与 `Steer`；**从首个被挡待件起算 60 秒绝对硬上限**（多标签续租不重置，到点必须放行一次调度，彻底防止饥饿）；**`draft_wait` 绝不阻塞 `Emergency STOP`、撤权、原生权限回送、`blind_round` 截止、`cron` 或 `on_stall`**，并永久移除 `--force` 绕过安全门。

#### 3. 确定性紧急控制、零 LLM 透视与 Wave 1 卡住处置四件套（`FA-7`）
1. **确定性 `Emergency STOP` 与 `Revoke Peer`**：
   - 经独立高优控制通道直达 `M2`/`M4`，完全绕过一切 LLM 与常规事件积压；
   - 废除虚假的“0ms”宣传，采用可观测状态机 **`RUNNING → STOP_REQUESTED → LOCAL_ADMISSION_CLOSED → STOPPING → STOPPED | PARTIAL | UNKNOWN`**：节点侧经 `internal/platform/localstore` 在 **`local-state.db` 单事务内**持久写入停止锁 `stop_epoch`、将 `desired_state` 压为 `stopped` 并作废未发意图（跨重启保留且每次出站前在事务内比对 `stop_epoch`，即使 Hub 离线立即可控），再调用 `CancelTurn` 取消在途回合、按进程组清理 `nerv-holder` 托管的 `Spawned` 进程树并逐项回报观测态；对人类手动开启的 `Bridged` 客座会话诚实返回 **`PARTIAL`**（协作式停止，不误杀用户自有进程）；恢复运行必须另行显式授权。
2. **零 LLM 高密度视觉透视（AGY Gen-2 范式，分层波次）**：
   - 彻底拒绝常驻 LLM Narrator；
   - **Wave 1**：直接消费 `M6` ConnectRPC 的 **L1 全局轻量状态流（`WatchMeshSummary`）**、Inbox 与带 `after EventRef` 屏障的看板尾随流，展示确定性红绿灯总览、节点/蜂群拓扑、Diff/Artifact 引用、USD 曲线与按当前观看者权限重新过滤后的 `trace_id` 因果回放；
   - **Wave 2 延后**：按需 L2 **`SurfaceInterest` 详细流**（实时 Token 增量 / PTY 视口；且跨 Owner 时他人 Agent 的 L2 详细流一律不可见）与跨端 **`UserPreferenceDoc`**（基于 `spi.KVStore`）。
3. **Wave 1 卡住 Worker 确定性四件套（`FA-7`）vs Wave 2 完整 `Human Takeover`**：
   - **Wave 1 高频闭环（确定性四件套）**：摒弃把罕见的双向原生 TUI 接管当成卡住处置主路径，Wave 1 聚焦 4 条高确定性运维原语：
     1. **`nervctl agent explain <id>`**：一次拉齐进程所有权、能力实测矩阵、`blocked.kind`、双谓词、滞留批次、在途效果与可用动作（若仅卡审批则就地处理对应 Card）；
     2. **`nervctl agent cancel <id>`**：调用 `HarnessDriver.CancelTurn` 立即中止卡住或跑偏的当前回合；
     3. **`nervctl agent steer <id> ...`**：对支持 `NativeSteer` 且仍在原回合的实例发送即时纠偏（否则明确排队至下一轮或按能力矩阵如实报不支持）；
     4. **`nervctl agent kill <id>` + `nervctl agent respawn --from-handoff <id>`**：按进程组确定性终止故障实例并基于最新 `handoff.json` 干净重生，复刻 AGY `kill + add` 高效闭环。
   - **Wave 2 延后 — 完整双向原生 TUI `Human Takeover`（安全静止移交）**：需进入 `DRAINING` 校验 `quiescent` 谓词、移交唯一控制租约并广播 `👤 @owner 正在手动接管`、交回蜂群前核验 `WorkspaceBinding` 与预览积压未投递队列的完整双向原生 TUI **`Human Takeover`** 明确推至 **Wave 2**（Wave 1 仅提供只读观察与上述确定性四件套）。

### 4.3 双入口交互面与高频启动体验（黄金四命令 × L1 + Board/Room × `nervctl promote` × Launch Profiles）

1. **空白机零仪式首启（Wave 1 黄金四命令）与 L1 + Board / Room 双入口**：
   - **Wave 1 黄金四命令**（无 Tailscale、无 Hub、无手写 TOML 即可首启）：`nervctl up`（以 `standalone` 角色幂等启守护进程，持续标注 `LOCAL_TRUST_ONLY`）→ `nervctl swarm start`（无 Profile 时用内置 `local` 预设）→ `nervctl chat <swarm>`（确定性 L1 主对话口 + 看板尾随 + `draft_wait`）→ `nervctl room start --rhythm blind_round --rounds 2 --invite codex,opencode --topic-file q.md`（一键发起跨模型盲评，支持无现成群时自动建无仓库短期执行群）。
   - **L1 主对话口（`Human ↔ coordinator`）**：复刻 Antigravity `/swarm` 的干净主对话体验，向人类屏蔽底层 Worker 碎语；
   - **Direct Board / Channel / Private Meeting Room 直聊**：人类可直接进入任意 Swarm 看板、专题频道或邀请制**私密会议室（`Room`）**进行精准沟通。Wave 1 交付 **`free_floor`（含统一后的两人跨群直连预设）** 与 **`blind_round`**（Home 私有托管存储 + 加盐承诺 + 揭晓时先落 `room.reveal_body` 再写单条原子 `ctl.room_round_revealed`；首交即定、不足法定人数默认 `VOID` 失败关闭，支持 `promote_to_forum` / `promote_to_board` 洁净毕业）；**`moderated` 持麦令牌延后至 Wave 2+（v1 仅保留枚举值）**；
   - **`@mention` 门铃铁律**：仅结构化 `mentions[]` 字段触发唤醒（正文内引用的 `@all` 文本无效）；`principal.kind == HUMAN` 在看板、频道、论坛或会议室中**未 `@` 任何 Agent 的自由发言（人类 ↔ 人类聊天）绝不误唤醒 Agent（即使 `mentions_only=false`）**；自动化触发规则（`on_event`/`on_artifact`）独立声明触发源，不与人类聊天的门铃语义混为一谈。
2. **高频「就地升格（`nervctl promote`）」与 Owner 预定义 Launch Profiles**：
   - 鉴于 6 大 Harness 中 5 家活 TUI 无外部排他控制口（详见 `02-HARNESS-RUNTIME-AND-MCP.md`），`nervctl promote` 的全框架统一默认语义定案为 **`ForkFromHandoff(coordinator) + Link(原会话)`**（归入启动流程而非第四种进程所有权，其中 `Link = Bridge + 人类代理身份`，无桥不报成功且不转移租约）：原活会话毫发无损保留 Prompt Cache 并作为人类侧 L1 入口或观察锚点，新派生的 `coordinator` 天生拥有纯净上下文；仅对经 `Probe` 实测证明支持 `Adopt(Exclusive)` 且工具面兼容的宿主（如 `opencode serve`）额外提供显式 `--adopt` 选项（`herdr-core` / `plugin-herdr-app` 集成已移出核心仓库作 Wave 2+ 可选外部驱动）。
   - 搭配声明式 Owner 级 Launch Profiles（`~/.config/nerv/profiles/*.toml`，仓库内 `nerv.toml` 仅按名引用且严禁任何提示词键），如 **`nervctl promote --profile local-plus-gpu`** 或 **`nervctl swarm start --profile cross-family-review`**，一键拉起预配的多机异构蜂群、独立跨家族 `verifier` 与定时 `doc-gardener` 闭环。

### 4.4 多人协同治理：一人一总管、统一多签原语（删除 `shared_roundtable`）与严格「共看、分控」

#### 1. 一人一总管与 Pattern A 联邦外交
- **严格主体隔离（One Human = One Operator Agent）**：Alice 的 Personal Operator Agent 与确定性直控面仅持 `owner_id=alice` 身份，Bob 仅持 `owner_id=bob` 身份，后端按 `01` §2.2 `Principal` 与 `owner_id` 强隔离鉴权，零混权。
- **Pattern A 联邦外交（默认 ~90% 多人场景）**：Alice 与 Bob 各自在己方机器上以 `preset: open` 自由调度己方 Swarm；双方人类或各自总管在共享的**联邦频道 / `Project Forum` 共享板块 / 联邦私密会议室**内自由讨论对齐（遵守 `@mention` 门铃，人聊人不吵醒 Agent），拍板后各自 `@envoy`（隔离 10 工具面）回己方蜂群执行。

#### 2. 彻底砍掉 `shared_roundtable` 产品模式，收敛为统一多签引擎 `Propose`
**为何正式删除 `governance_mode: "shared_roundtable"` 产品模式**：
在红队双轮辩论中证实，针对黑盒 LLM，“靠 `coordinator` 自动检测多人自由文本冲突并暂停”在物理上不可成立——
- 若协议层强制“未经全体共签的人类消息一律禁发给 Agent”，则每一句日常微调都要 N 人同时在线签字，Bob 离线时 Alice 连共同维护的群都无法微调（**可强制但不可用**）；
- 若协议层允许自由文本照常投递给黑盒 `coordinator`，多签只管一份正式目标文档，则 `coordinator` 仍会把最新听到的自由文本当指令执行，多签引擎沦为摆设（**可用但不可强制**）。

砍掉 `shared_roundtable` 产品模式反而更纯粹地捍卫了 **机制与策略分离（Mechanism, Not Policy）**。`M2` 零存储纯 `Decide/Apply` 内核只提供**一套通用、可审计的版本化多签提交原语**（全部提案、投票与提交决定均落入权威 Home 流），一机四用：

```text
Propose(resource, base_rev, change, actor, op_id) + required_signers

Change = (change_id, resource_key, base_rev, typed_delta, change_digest,
          governance_rev, signer_set_rev, approval_rule_digest, expires_at)

状态转换（由 M2 零存储纯 Decide/Apply 在权威 Home 流单次条件追加推进）：
  PROPOSED -> READY --[即刻原子自动提交]--> COMMITTED(rev+1)
  PROPOSED | READY -> EXPIRED | WITHDRAWN | STALE | CONFLICT
```

**四项关键安全修正（堵死多签并发与阻断漏洞）**：
1. **绑定独立 `signer_set_rev`（绝不绑含 Worker 的 `membership_rev`）**：`membership_rev` 包含群内全部 Agent，每次增删 Worker（包括 `coordinator` 调用 `swarm_ctl` 扩缩容）都会递增；若 `Change` 绑 `membership_rev`，Worker 成员抖动会不断作废待签提案并制造变相否决权。v3.2.1 拆出仅跟踪人类主权签字人集合的 **`signer_set_rev`**，常规 Worker 扩缩绝不干扰多签提案。
2. **每张投票强制流经 `kind=sovereign_signoff` 的 `Card`**：每个签字人的每一票均对应一张独立的 `sovereign_signoff` 确认卡，绑定共同不可变 `change_digest` 以及该签字人专属的 `(signer, authority_id, base_rev, governance_rev, signer_set_rev, approval_rule_digest, nonce, expires_at)` 与强制在场等级（跨人多签锁定 `VERIFIED` / 受控 Headscale `DEVICE_BOUND`），按签字人主体严格去重（同一人多设备不重复计票）。
3. **`READY` 即刻原子自动提交**：由于 `M2` 零存储纯 `Decide/Apply` 直接在权威 Home 流条件追加，一旦最后一票满足 `required_signers` 达到 `READY`，定序器在**同一次原子提交**中复核 `(base_rev, governance_rev, signer_set_rev, approval_rule_digest, 未撤回, 未过期)` 并**立刻自动提交为 `COMMITTED(rev+1)`**——彻底消除提案人“凑足票后择机提交”的套利窗口，同时消灭签字账与业务资源账双写竞态。
4. **治理规则自身列为第 4 类受治理资源**：防止任何参与方私自篡改 `required_signers` 或调低 K 值。

**同一引擎统一驱动 4 类受治理资源**：

| 受治理资源 | `required_signers` 配置方式 | 并发冲突与执行点语义 |
| :--- | :--- | :--- |
| **1. `SwarmBrief{rev}`**（Swarm 正式目标与约束变更） | 单主责模式配为 `{lead}`（默认 `lead_owner`）；多人愿共同签字拍板时按群配为 `{alice, bob}` 或 K-of-N 策略（规则按 `governance_rev`、签字人集合按 `signer_set_rev` 冻结，提案人不可私自调低 K）。 | **允许多个提案并存（绝不赋予无执行权者“发个提案就锁死全群”的否决阻断权）**；首个凑足 `sovereign_signoff` 票数进入 `READY` 的提案即刻原子自动提交为 `rev+1`，其余基于旧 `base_rev` 的竞争提案转 **`CONFLICT`** 并指向胜者；仅当签字人集合（`signer_set_rev`）或治理规则（`governance_rev`）变动时旧案转 **`STALE`**（Worker 增删不触发 `STALE`）。**唯一确定性执行点**：`M4` Runner 仅把引用已提交 `rev` 的正式 Brief 变更以 `authority_class=owner` 注入 `coordinator`，普通聊天、`Steer` 与讨论不改变正式授权。 |
| **2. 跨 Owner 建房 / 邀人（含统一为两人 `free_floor` Room 预设的跨群 `grant_direct_link`）** | 硬编码双方主权者 `{owner_A, owner_B}` 双签（绑定同一 `change_digest`、双方不可变 `Principal`、预设类型、方向、TTL、`max_msgs` 与 `pairing_epoch`）。 | 统一运行于同一多签状态机：`PROPOSED`（按单侧展示进度 `A_SIGNED / B_SIGNED`）→ 凑足双方 `sovereign_signoff` Card 后 **`READY` 即刻原子自动提交为 `COMMITTED`（Room / 直连激活 `ACTIVE`）** → 终态 `EXPIRED / REVOKED`；任一方未确认或单方撤权均不得打开通信。 |
| **3. 联邦配对契约（`accept_federation`）** | 硬编码两端组织/Owner 主权者双签（并排绑定双方 mTLS 证书指纹、历史托管约定与作用域）。 | 双端经 `sovereign_signoff` Card 签收同一 `change_digest` 且均满足 `VERIFIED`（或受控 Headscale 独立设备 `DEVICE_BOUND`）在场下限后 `READY` 原子自动提交生效。 |
| **4. 治理规则自身（`GovernancePolicy{governance_rev}`）** | 控制 `required_signers`、K-of-N 阈值、签字人集合增删与受治理策略变更；**必须同时满足旧规则（`governance_rev`）与新规则（`governance_rev+1`）两者中更严格的一方**。 | 通过 `sovereign_signoff` Card 凑足双边/新旧最严法定票数后 `READY` 即刻原子自动提交推进 `governance_rev+1`（及对应 `signer_set_rev`），使基于旧规则的未决提案有序转 `STALE`，彻底封堵调低 K 值夺权漏洞。 |

#### 3. 全模式绝对不变的铁律：Owner 路由（「共看、分控」）
无论在 Pattern A 外交、单主责 `SwarmBrief` 还是多签 `SwarmBrief` 协作下，以下四条资源主权规则**在任何场景下均不可覆盖**：
1. **目标提交 ≠ 强占他机执行**：即使一份已提交的 `SwarmBrief{rev+1}` 在计划中列出了 Bob 的 GPU 节点，该计划在 Bob 节点落地前仍须经过 Bob 侧本地 `M2` 策略门与 `Delegation`（`origin_nodes[]` / `target_nodes[]` / `effective_plan_digest`）校验；若 Bob 拒绝授权，系统将对应步骤标记为显式状态 **`BLOCKED_BY_OWNER`**（映射至 `blocked.kind = sovereign_signoff`），允许 Alice 移除该资源重规划或取消，绝不伪造成功或强行派发。
2. **原生弹窗与预算 100% 路由归属者**：任何物理机触发的原生 Harness 权限确认、预算告警、节点 `Delegation` 审批，**100% 路由至该机器已登记 Owner（共享机为 `resource_owner` / `billing_payer`）自己的 `Attention Inbox`**。
3. **透明共看、严禁越权代控**：协作方界面可清晰看到非敏感状态指示 `⏳ 等待 @bob 确认`（绝不泄露 Bob 本机弹窗中的命令原文、环境变量，且跨 Owner 时他人 Agent 的 L2 详细流一律不可见！），但绝对无法替 Bob 点击批准、放宽 Bob 的预算或接管 Bob 的本机进程。
4. **独立停止与随时退出**：任何一方 Owner 对自己机器上运行的全部进程、直连/会议室与联邦配对始终保有**单方面即时 `Emergency STOP`、`Revoke Peer` 与无损 `Detach / Eject` 的最高主权**。
