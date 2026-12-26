# RFC-0002：Wave 3 高阶扩展架构迁移评估（MLS / Firecracker MicroVM / A2A & AP2+x402 / Zulip Bridge）

- **状态**：Wave 3 诚实架构迁移前置评审（对齐 `05-PRE-WAVE0-PROBES-AND-DELIVERY-GATES.md §2.3 & §3.2`）
- **基线版本**：`nerv v3.2.1`（Milestone 1 锁定基线 `16e5d13`）
- **核心原则**：**严禁将改变密码学可见性、内核隔离边界、资金账本或外部信任域的高阶扩展包装为“轻量 Hook 插件”偷渡上线。** 以下四项高阶能力在正式立项编码前，均须先完成本评审界定的存储层、索引层、观测层与安全边界迁移设计并获得独立签核。

---

## 1. 总览：为何绝不谎称“零内核改动”

`nerv` v3.2.1 通过 `M0` 冻结契约（`SignedIntent`/`Receipt`、`Principal`、`proof_kind`/`proof_bytes`、`required_features[]`）确保了 **跨 Operator mTLS 联邦** 与 **可插拔能力证明（如 `nerv.attenuated_cap.v1` / Biscuit）** 可以零内核重写演进。

但以下四类 Wave 3 扩展会触及核心不变量（明文可索引性、宿主机进程树观测、双录资金一致性、外部不可信边界），必须如实评估架构迁移成本：

| 扩展项 | 是否可做轻量 Hook | 触及的核心模块与存储/观测层 | 核心架构断层 |
| :--- | :---: | :--- | :--- |
| **MLS (RFC 9420) 端到端加密** | ❌ **严禁** | `M0`, `M1`, `M2`, `M3` (`projection.db`), `M6`, `M7` | Hub 失明后服务端 FTS5、DLP、`@mention` 展开与 `ref_get` 预览全面失效；MLS `epoch` 须与定序器提交原子绑定 |
| **Firecracker MicroVM 强隔离** | ❌ **严禁** | `M4`, `M5` (`nerv-holder`), `M3` (Workspace), `internal/app` | 宿主机 `/proc` 与直接目录挂载失效，须引入 guest agent over `vsock` 重构卷挂载、凭据注入、`quiescent` 与 MCP 通道 |
| **A2A v1.0 / AP2 + x402 商业结算** | ❌ **严禁** | `M2`, `M3`, `M6`, 独立账本存储 | A2A 须作为不可信边界网关经 `M2` 强制 `external` 隔离；AP2+x402 须引入可审计耐久双录账本与 `Reserve/Settle/Reconcile` 状态机 |
| **Zulip Bridge（外部 IM 桥接）** | ❌ **严禁** | `M2`, `M6`, 外部桥接守护进程 | 外部不可信文本与频道身份严禁绕过 `M2`/`FA-11`/盲评遮蔽，严禁在外部 IM 承载主权确认签字 |

---

## 2. 专题评估 A：MLS（RFC 9420）端到端加密

### 2.1 对现有架构的根本冲击
在当前 v3.2.1 架构中，Hub 侧 `M3` 持有 `CanonicalEnvelope.payload` 的明文视角以支撑以下生产能力：
1. **服务端全文索引（`projection.db` CJK FTS5 `trigram`）**：`BrowseForum` / `SearchForum` / `ReadMessages` 依赖 Hub 投影数据库索引明文标题与正文；
2. **服务端 Egress DLP 与跨主体合规审查**：`M2` 在跨 Owner 边界实时扫描出站明文并截断敏感凭证；
3. **权威 `@mention` 展开与生产自动投递泵（`runNodeScopeDeliveryPump`）**：Hub 从明文或受审事件提取收件人集合，盲评翻面后按 `included_refs` 广播明文；
4. **`ref_get` 与附件内容预览**：`M3` `RefResolver` 校验可见性并直接回传结构化文本摘要。

一旦启用 MLS (RFC 9420) 端到端加密，Hub 成为不可信密文定序与转发节点（Delivery Service），上述 4 项服务端明文能力**全部不可继续留在 Hub 侧**。

### 2.2 必须完成的存储/索引/协议迁移方案
1. **MLS `epoch` 与定序器提交的原子绑定**：
   - 在 `CanonicalEnvelope` 中通过 `required_features: ["nerv.mls.v1"]` 强制防降级（旧客户端未实现 MLS 时直接报 `ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE`）；
   - MLS `Commit`（成员变更 / 密钥轮换）必须由 Home 单写定序器（`M3`）作为强有序权威事件落盘，并经 `ExpectedResourceRev` CAS 绑定群成员 `mls_epoch` 与 `membership_rev`，严禁产生并发分叉的 MLS 群状态（防止“定序成功但密钥树分叉”）。
2. **索引层下沉至客户端 / Owner 本地可信域**：
   - Hub 侧 `projection.db` 对 MLS 加密流仅保留明文信封元数据索引（`StreamKey`, `seq`, `event_digest`, `mls_epoch`, `sender_leaf_index`, 密文 `ciphertext_digest`），**严禁把无法检索的密文灌入 FTS5**；
   - 全文检索（CJK FTS5）、消息预览与本地 DLP 整体迁至 Owner 本地 `nervd node` 或客户端本地加密 `projection.db`（解密后仅落盘于 Owner 独占本地目录）。
3. **投递路由与防元数据泄露拆分**：
   - 明文 `@mention` 不可再由 Hub 从正文解析；改由客户端显式提交最小化路由提示（或全员密文拉取 + 客户端本地过滤唤醒），同时必须评估盲评 `blind_round` 与 MLS 的交互——盲评提交期仍须防止密钥组内其他成员提前解密（需结合提交期承诺哈希或独立每轮托管密钥，否则同群 MLS 成员可直接解密他人未揭晓盲交！）。
4. **验收门槛**：完整实现分叉 Commit 拒收、撤权/踢人后前向安全与后向安全（PCS/FS）实证、断网补齐 Welcome/Commit 历史重放与本地重建 FTS5 索引一致性验证。

---

## 3. 专题评估 B：Firecracker MicroVM 强隔离

### 3.1 为何绝非“换一层沙箱包装”
Wave 1–2 的进程隔离（`bwrap` / `srt` / 独立 `nerv-holder`）与受管 Harness 共享同一宿主机 Linux 内核、文件系统命名空间视图与回环网络，因此 `M5` 可直接：
- 将宿主机工作区路径传给子进程，由宿主机 `M3` 直接执行 `git update-ref` CAS；
- 通过宿主机 `/proc/<pid>` 与进程组/cgroup 树直接观测 `quiescent` 与执行 `SIGTERM/SIGKILL`；
- 让子进程直连宿主机 `127.0.0.1:<mcp_port>` 的静态 MCP 端点池（`/mcp/v1/worker` 等）并传递本地 UDS。

切入 Firecracker MicroVM 后，受管 Agent 运行在独立 Guest Kernel 内部，上述四项假设**全部失效**：

### 3.2 必须重构的四条系统通道
1. **工作区卷挂载与 Git 原子发布边界**：
   - 宿主机不得向 MicroVM 裸露整个宿主机目录或真实 `.git/credentials`；
   - 必须通过只读根镜像（squashfs/ext4）+ 每任务独立写时复制工作卷（virtio-blk 或受限 virtiofsd，严禁映射 `.git/hooks` 与宿主机全局配置），任务结束后由宿主机只读挂载快照核验 `tree_digest` 并提取 `git format-patch` / bundle，再由宿主机 `M3` 执行受管 `git update-ref` CAS。
2. **身份凭据与最小化注入**：
   - 严禁把 Owner 长期密钥、NATS 凭据或消费级 OAuth 令牌注入 MicroVM；
   - 仅通过 Firecracker **MMDS（MicroVM Metadata Service）** 或受限 `vsock` 通道注入单任务短效代理地址（指向宿主机侧 LiteLLM / Aperture Virtual Key 代理），使真实 API Key 永不进入 Guest 内存。
3. **进程组观测（`quiescent`）与 `nerv-holder` 架构下移**：
   - 宿主机 `/proc` 只能看到单个 `firecracker` VMM 进程，完全看不到 Guest 内部派生的后台子进程（如 `sleep 300` / 编译守护进程）；
   - 必须在 Guest 内部运行极简静态 `nerv-guest-holder`（承担 Guest 侧 5 项极窄职责：帧对齐环、上行写日志、cgroup v2 后代树采样、`control_rev` 抢占与 `SIGTERM/SIGKILL`），宿主机 `M5` 驱动通过 **`AF_VSOCK`** 与 `nerv-guest-holder` 通信；宿主机同时保留 VMM 级硬断电兜底（Guest 失联时直接销毁 MicroVM 并诚实回报 `CloseReport`）。
4. **本地静态 MCP 上行网络路径**：
   - MicroVM 默认 **无外网、无宿主机 loopback 直连**；
   - Guest 内提供极薄本地 `127.0.0.1` → `AF_VSOCK` 转发器，宿主机侧 `vsock` 监听器将连接**按 MicroVM CID（内核强制不可伪造）** 强绑定到唯一 `(agent_id, instance_id, run_epoch)` 后再转发至 `M4` 静态 MCP 端点池（`7/8/10/13`），彻底杜绝 Guest 内伪造 `X-Nerv-Agent-Id` 越权调用其他角色端点。

---

## 4. 专题评估 C：A2A v1.0 协议网关 与 AP2 Mandate + x402 商业结算

规范严禁把外部 Agent 互操作协议与资金微结算混为一谈，二者须拆分立项并满足不同等级的工程约束：

### 4.1 A2A v1.0 协议边界网关（`trust_tier = external` 硬隔离）
1. **定位**：A2A v1.0（Agent-to-Agent 协议）仅作为外部异构系统接入 `nerv` 的**边缘协议翻译网关**（位于 `M6` 外缘独立服务），**绝不替代 `nerv.v1` 内部 `SignedIntent` / `CanonicalEnvelope` 权威语义**。
2. **强制安全护栏**：
   - 所有来自 A2A 的入站任务与消息必须翻译为带有独立外部主体身份（`PRINCIPAL_KIND_EXTERNAL` / `trust_tier = TRUST_TIER_EXTERNAL`）的 `SignedIntent`，完整过 `M2` 在线边界门、Egress DLP 与配额护栏；
   - **禁止** 将 A2A Agent Card 展示字段（名称、描述、URL）当作授权依据；所有工具调用、审批请求或跨作用域访问必须映射至 `nerv` 主权确认卡与显式 `OpKey` 幂等账本；
   - 外部 A2A 任务状态（`submitted`/`working`/`input-required`/`completed`/`canceled`）必须诚实映射到 `nerv` 四级证据域，严禁把“已发 HTTP 202”虚报为 L4 `EFFECT_CONFIRMED`。

### 4.2 AP2 Mandate + x402 商业微结算（独立耐久双录账本）
1. **为何绝非“单点 Hook”**：
   - 任何涉及真实资金扣费、跨组织算力结算或外部支付凭证（AP2 Mandate 授权委托 + x402 HTTP 402 支付流）的链路，在网络超时、进程崩溃、重放攻击或任务中止时，单点回调必然导致 **重复扣款（Double Spend）** 或 **白嫖算力（Unsettled Spend）**。
2. **必须建设的独立账本架构**：
   - **可审计耐久双录账本（Double-Entry Ledger）**：独立于 `projection.db` 与 `local-state.db` 的强一致交易存储（写前日志 + 不可变分录，每笔交易借贷平衡且绑定全局唯一 4 元组 `OpKey` 与 `mandate_digest`）；
   - **五态资金状态机**：`Reserve（预占最坏成本） → Dispatch（执行受控推理/任务） → Settle（按真实用量结算） | Release（失败/取消释放预占） | Reconcile（对账与超时冲正）`；
   - **主权授权与预算绑定**：高额 Mandate 签发强制触发 `VERIFIED` / `DEVICE_BOUND` 第 3 类主权确认，并显式校验 `billing_payer` 归属（承接 `03 §3.6` 共享机主权与付费人红线）；
   - **争议处置与审计导出**：提供不可否认的用量凭证链（`EventRef` + `Receipt` + 结算分录哈希），明确区分“预算拒发（HTTP 422/402）”与“进程已终止（`CloseReport`）”。

---

## 5. 专题评估 D：Zulip Bridge（及外部 IM 桥接）

1. **定位与信任边界**：
   - Zulip Bridge（以及未来的 Slack / Matrix / Discord 桥接）作为独立外部连接器进程运行，所有认证通过 `M6` 公开 ConnectRPC 契约完成，**零直连 JetStream、零直读双 SQLite**。
   - 外部 IM 身份映射到 `nerv` 必须经过显式绑定登记，默认锁定 `trust_tier = TRUST_TIER_EXTERNAL`（或受控外部访客），严禁利用 Zulip 用户名、邮箱展示串或 Stream 名称绕过 `M2` 权限校验。
2. **四项必须遵守的防破坏不变量**：
   - **严守 `FA-11` 人类共享聊天零唤醒**：Zulip 频道内普通人类讨论同步入 `nerv` 时，必须保留 `PRINCIPAL_KIND_HUMAN` 权威主体类型；除非存在显式结构化 `@mention`，即使目标 Agent 处于 `mentions_only=false` 亦绝不触发唤醒；
   - **严禁破坏 `blind_round` 盲评隔离**：盲评提交期（`COMMITTING`）与私有托管流严禁桥接出站至任何外部 IM；仅允许已揭晓或已毕业至公开 Board/Forum 的消息经 Egress DLP 脱敏后单向同步；
   - **严禁承载主权在场签字**：外部 IM 内的按钮点击或文本回复（如“同意”“approve”）**绝不可**作为 `VERIFIED` 或 `DEVICE_BOUND` 在场证明来批准主权确认卡（只允许展示脱敏摘要并引导人类前往本地 TCB 页面或 `nervctl device sign` 完成签字）；
   - **防回环与幂等映射**：桥接进程须维护持久化 `(zulip_msg_id ↔ nerv OpKey)` 双向映射表，所有入站写入使用确定性 `OpKey` 防重启重复投递，并标记桥接来源防止“Zulip → nerv → Zulip”无限消息风暴。

---

## 6. 迁移评审总结与立项签核门槛

| 编号 | 扩展项 | 必须前置完成的设计产出 | 强制独立验收门禁 |
| :---: | :--- | :--- | :--- |
| **M-01** | MLS (RFC 9420) | 客户端加密索引架构 + `mls_epoch` 原子定序规范 + 盲评兼容证明 | 并发 Commit 防分叉 + 踢人后 PCS/FS + 本地索引重建一致 |
| **M-02** | Firecracker MicroVM | `nerv-guest-holder` over `vsock` 协议 + CID 绑定 MCP 网关 + 卷隔离与补丁合入规范 | Guest 后台子进程 `quiescent` 准确检出 + 伪造 AgentID 拦截 + VMM 硬清理零残留 |
| **M-03** | A2A v1.0 / AP2+x402 | 外部协议 `M2` 边界映射表 + 独立双录账本与 `Reserve/Settle/Reconcile` 状态机规范 | 外部越权阻断 + 崩溃/重试零双扣 + 账本借贷平衡核对 |
| **M-04** | Zulip Bridge | 外部身份绑定与 `FA-11` 映射规范 + 双向幂等与防回环设计 | 未点名零唤醒 + 盲评零出站泄露 + 外部 IM 伪造审批 100% 拒收 |

上述四项评估结论即日起作为 `nerv` Wave 3 扩展立项的正式架构约束；任何未通过对应迁移设计与验收门禁的 PR，一律不得以插件/Hook 形式合入主干。
