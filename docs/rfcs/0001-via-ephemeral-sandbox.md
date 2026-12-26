# RFC-0001：`nervd connect --via` 短命无 Tailscale 云沙箱信任契约

- **状态**：Wave 3 前置强制架构契约（Mandatory Prerequisite RFC，对齐 `03-SECURITY-FEDERATION-AND-HUMAN-UX.md §3.3` 与 `05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md §2.3`）
- **基线版本**：`nerv v3.2.1`（Milestone 1 锁定基线 `16e5d13`）
- **责任泳道**：Lane A（架构契约）/ Lane B1（`M1: mesh`）/ Lane C（`M2: auth-policy`）

---

## 1. 背景、动机与严格非目标

面对一次性云沙箱（Fly.io Machine、Modal / E2B 容器、Kubernetes Pod、无 root 权限安装 Tailscale 的 SSH 跳板机等），运维与编排需要通过标准 stdio 管道（例如 `nervd connect --via 'ssh box nervd connect'` 或 `nervd connect --via 'kubectl exec -i pod -- nervd connect'`）将临时计算环境短时接入某个指定 Swarm 执行任务。

然而，在缺乏 Tailscale `WhoIs` 与常驻硬件信任锚的环境下，若直接开放 `--via` 管道接入会立刻破坏 `nerv` 的三项核心安全不变量：
1. **身份归属缺口**：若仅凭本地发起进程口头声明 `owner_id`，任何被劫持的跳板或恶意脚本均可冒充他人注册节点；
2. **委托越权与权限扩散**：临时云容器生命周期短且托管在第三方云基础设施上，若允许其继承常驻节点的 `Delegation` 或成为 `origin_nodes[]`，一次云容器逃逸即可横向劫持 Owner 全部私域 Swarm 与常驻算力；
3. **僵尸路由与泄漏凭据**：管道中断或云容器被云商回收后若凭据不自动吊销，重用 IP/容器或残留令牌仍可回连 Hub。

因此，Wave 0–1 仅在 `proto/nerv/v1/mesh.proto` 的 `NodeBeacon` 中保留 `temporary: bool` 字段占位，严禁建立 `internal/mesh/via` 空壳目录。**在启动任何 `--via` 编码实现前，必须以本 RFC 闭合四项强制信任机制并纳入 M2 纯策略状态机验收。**

### 明确非目标
- **严禁** 将 `--via` 节点纳入常驻 `Delegation.origin_nodes[]` 或允许其继承任何常驻节点的长期 `Delegation`；
- **严禁** `--via` 节点发起新的持久化 `Delegation`、修改策略版本、签署主权确认卡或访问跨 Swarm / 跨 Project 资源；
- **严禁** 在 `--via` 沙箱内代理转发消费级个人订阅 OAuth 令牌（遵守全局 ToS 合规红线）。

---

## 2. 四项强制信任机制契约

### 2.1 `ViaAttestation`（管道宿主身份归属与控制链证明）

彻底废除“发起端口头担保 `owner_id`”，所有 `--via` 接入必须完成双向密码学控制链握手，向 Hub 权威点提交可验证的 `ViaAttestation`：

1. **三方绑定元素**：
   - **发起端（Launcher）**：必须已是 Hub 登记在册且处于 `ACTIVE` 状态的常驻节点（持有有效 `NodeAdmissionCred` 与最新 `node_state_epoch`），并由该 Owner 经合法在场策略授权签发本次沙箱启动挑战 `via_challenge_nonce`（32B CSPRNG，单次有效，TTL ≤ 60s）；
   - **远端临时节点（Ephemeral Node）**：在沙箱进程启动时于内存生成一次性 Ed25519 密钥对 `(ephemeral_pub, ephemeral_priv)`（严禁落盘至共享卷），用 `ephemeral_priv` 对 `(authority_id, launcher_node_id, target_swarm_id, via_challenge_nonce, transport_digest, host_fingerprint)` 签名；
   - **控制链声明（Control Chain Proof）**：发起端用自身常驻节点私钥联合签署 `ViaAttestation`，绑定 stdio 传输类型（`ssh` / `kubectl` / `docker` / `custom_exec`）、经规范化校验的远端宿主指纹（如 SSH host key fingerprint / K8s Pod UID + namespace + service account token claim digest）以及沙箱不可变元数据摘要。
2. **候选契约结构（未来放入 `proto/nerv/v1alpha1/via.proto`）**：
   ```protobuf
   message ViaAttestation {
     string authority_id = 1;
     string owner_id = 2;
     string launcher_node_id = 3;
     uint64 launcher_node_state_epoch = 4;
     string ephemeral_node_id = 5;
     bytes ephemeral_ed25519_pub = 6;
     bytes challenge_nonce = 7;
     string transport_kind = 8;        // ssh | kubectl | cloud_sandbox
     bytes host_fingerprint_digest = 9;
     string target_swarm_id = 10;
     google.protobuf.Timestamp issued_at = 11;
     google.protobuf.Timestamp expires_at = 12;
     bytes ephemeral_signature = 13;
     bytes launcher_signature = 14;
   }
   ```
3. **服务端（`M2` 纯 `Evaluate` + `Decide`）硬校验规则**：
   - 必须在线过 Hub 权威点；Hub 不可达一律 fail-closed 拒绝；
   - 核验 `launcher_node_id` 属于 `owner_id`、状态为 `ACTIVE` 且 `launcher_node_state_epoch` 不落后于权威值；
   - 核验 `challenge_nonce` 尚未消费且未过期，双向 Ed25519 验签均合法；
   - 强制登记 `NodeBeacon.temporary = true`、`NodeBeacon.owner_id = owner_id` 与不可变 `launcher_node_id`。

### 2.2 `EphemeralDelegation`（独立受限临时委托模型）

`EphemeralDelegation` 与常驻 `nerv.v1.Delegation` **在类型、策略求值路径与权限边界上物理分离**：

1. **硬边界约束**：
   - **单向极窄授权**：`EphemeralDelegation` 仅授权指定 `ephemeral_node_id` 作为目标计算执行体运行指定单 Swarm 下的受控 Worker，**绝不授予管理面控制权、审批权或二次转委托权（`can_redelegate = false` 硬编码不可改）**；
   - **常驻委托物理隔离**：`M2` 策略引擎（已在 Wave 1 `internal/policy/presence/delegation.go` 落地并在 `TestChaosT9` 实测锁定）永久强制——凡 `NodeBeacon.temporary == true` 的节点，严禁列入常驻 `Delegation.origin_nodes[]`，严禁借用或继承常驻节点的 `Delegation`；
   - **显式三重包络上限**：
     - 绝对生存期硬顶 `max_ttl`（默认 ≤ 2 小时，硬顶 ≤ 24 小时，**不可无限续期**）；
     - 算力与费用包络（强制绑定单一限额 Virtual Key 的 `max_usd_per_task`、`max_tokens` 与 `max_wakeups_per_hour`；不允许使用无硬顶的个人订阅令牌）；
     - 文件与工具白名单（仅允许访问显式授权的 Scoped Workspace Snapshot 或只读 Artifact，合入结果仅允许经 `git format-patch` / 受管 `lease_op(publish)` 回传）。
2. **主权动作红线**：
   - 任何以 `temporary: true` 节点为发起源的第 1/2/3 类主权动作（策略变更、常驻委托签发、节点批准、跨 Owner 建房/邀人、账单付费人切换）在 `M2` 评估阶段一律直接返回 `ERROR_CODE_DELEGATION_VIOLATION` / `ERROR_CODE_AUTH_DENIED`。

### 2.3 单 Swarm 最小凭据（Single-Swarm Scoped Credential）

临时沙箱绝不颁发 Owner 全局凭据或跨 Swarm NATS Account 全权限凭据：

1. **凭据最小作用域**：
   - 仅签发绑定 `(authority_id, owner_id, ephemeral_node_id, swarm_id, run_session_id)` 的短效 `EphemeralSessionCred`；
   - NATS 主题发布/订阅 ACL 严格限制在：
     - 仅允许向该单 Swarm 专属入站主题提交意图（`nerv.<auth>.ingress.swarm.<swarm_id>`）与本节点控制回报主题（`nerv.ctl.<ephemeral_node_id>.>`）；
     - **严禁** 订阅其他 Swarm、Project Forum、Global Forum 或 Owner 其他私密会议室流；
     - **严禁** 直接访问 Hub 权威流直写主题（保持与常驻 Node 一致的零直写隔离）。
2. **跨 Owner 协作限制**：
   - 若单 Swarm 包含跨 Owner 边界，临时沙箱默认强制归入受限信任等级（`TRUST_TIER_RESTRICTED` 或 `TRUST_TIER_EXTERNAL`），严禁提升至 `TRUST_TIER_SAME_OWNER_OPEN` 的全权限免检通道。

### 2.4 强制死人开关（Mandatory Dead-Man Switch）

为彻底消灭“管道已断但云端容器残留有效凭据”的僵尸路由漏洞，双端必须强制实现确定性死人开关：

1. **租约心跳与短窗口过期**：
   - `EphemeralSessionCred` 签发后绑定极短心跳租约（默认 `heartbeat_interval = 5s`，`deadman_timeout = 15s`，不可配置大于 `60s`）；
   - 仅当经由原始 stdio 控制隧道收到由 `ephemeral_priv` 签名的递增租约续期心跳，且发起端常驻节点仍处于 `ACTIVE` 状态时，Hub 才续延内存与权威租约。
2. **四类自动触发即刻吊销事件**：
   - ① stdio 管道任意一端出现 `EOF` / 读错 / 写错；
   - ② 连续超过 `deadman_timeout` 未收到有效签名心跳；
   - ③ 绑定 Swarm 进入终止态或发起端/Owner 触发 `EmergencyStop` / `Revoke`；
   - ④ 达到 `EphemeralDelegation.max_ttl` 绝对到期时间。
3. **原子吊销与残留清零动作**：
   - Hub 在权威控制流记录 `ephemeral_node_revoked` 并推进该临时节点的 `node_state_epoch`；
   - 立即关闭该节点的 NATS 连接、吊销专属短效 Virtual Key、从 `nerv_nodes` / `nerv_agents` 路由表摘除该节点；
   - 将所有未决权限卡标记为 `CARD_STATE_CANCELLED` / `EXPIRED`，防止孤儿卡片误触审批；
   - 发起端向 stdio 通道发送受控关闭帧并关闭子进程管道（按 `OrphanGracePolicy` 不在云端留存可重连后门）。

---

## 3. 与既有模块边界及存储契约的兼容性

| 模块 | 变更要求 | 零破坏约束 |
| :--- | :--- | :--- |
| **`M0` (`proto/nerv/v1`)** | 无需改动 `v1` 既有冻结消息；复用 `NodeBeacon.temporary`、`Principal` 与 `SignedIntent`/`Receipt`；新增消息置于 `proto/nerv/v1alpha1/via.proto` | 严格通过 `buf breaking --against '16e5d13'` |
| **`M1` (`internal/mesh`)** | 新增独立传输适配子包，实现基于 stdio 帧多路复用的受限 Leaf/Gateway 通道与短效单 Swarm ACL | 遵守 `M1` 禁 `bufio.Scanner` 与零横向依赖规则 |
| **`M2` (`internal/policy`)** | 零存储纯函数扩展 `VerifyViaAttestation` 与 `EvaluateEphemeralDelegation`；强守 `temporary==true` 禁入常驻 `Delegation` | 不引入任何本地 DB 或外部存储 |
| **`M4`/`M5`** | 云沙箱内 `nervd connect` 复用既有受管驱动与本地静态 MCP 端点，显式禁止加载宿主机用户全局配置 | 严守 T15 零套壳与零全局配置污染 |

---

## 4. 编码准入前的可证伪验收清单（Gate W3-VIA）

启动 `--via` 特性合并必须通过以下 5 项自动化可证伪测试：
1. **`T-VIA-1`（无证明与伪造归属拒绝）**：缺 `ViaAttestation`、过期/重放 `challenge_nonce`、发起端非 `ACTIVE` 或签名篡改，Hub 100% 返 `ERROR_CODE_AUTH_DENIED`。
2. **`T-VIA-2`（禁止借用与发起持久化委托）**：`temporary: true` 节点尝试列入常驻 `origin_nodes[]`、借用常驻 `Delegation` 或发起新持久化 `Delegation`，100% 被 `M2` 硬拒。
3. **`T-VIA-3`（单 Swarm 隔离）**：持有 Swarm A 单 Swarm 凭据的临时沙箱尝试向 Swarm B 发帖、读消息或订阅事件，100% 被 ACL 与 `M2` 双层拦截。
4. **`T-VIA-4`（死人开关零僵尸路由）**：强制 `SIGKILL` 模拟 stdio 管道中断或超时不发心跳，在 `deadman_timeout` 内实证凭据失效、路由摘除、挂起卡片作废且原密钥无法重连。
5. **`T-VIA-5`（绝对 TTL 硬顶）**：达到 `max_ttl` 后即使心跳持续正常，仍强制终止会话与吊销凭据。
