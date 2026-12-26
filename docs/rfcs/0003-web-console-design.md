# RFC-0003：Web Console 一等公民设计规范（NERV Instrument 设计系统 × 全功能信息架构 × ConnectRPC 缺口清单）

- **状态**：设计定稿 v3（已完成三轮与 Claude Opus 5.6 的源码级联合评审并吸收，终审 8 条修正已并入，见附录 A）
- **基线版本**：`nerv v3.2.1`（契约基线 `16e5d13`，所有新增 RPC/字段必须通过 `buf breaking --against '.git#ref=16e5d13'`）
- **作用范围**：`clients/web-console/**`（主控台）、`clients/packages/ui-core/**`（纯视图模型与状态归约）、`sdk/ts`（生成契约消费方）；**`/tcb/confirm` 仅允许 §7 所列纯静态 CSS 可读性微调**
- **联合设计**：Web Console 首席交互与视觉架构师 × Claude Opus 5.6（本机 `claude` CLI，`modelUsage` 实测 `claude-opus-5-6`，仓库只读工具 `Read/Glob/Grep`，未修改任何 `~/.claude*` 配置、未触碰用户既有会话）
- **核心命题**：网页端与 `nervctl` / Operator Agent **平权**——凡 CLI 能做的，网页都能做；凡需要人类物理在场的，网页只负责**把人送到 TCB 门口**，绝不替人签字。

---

## 0. 目录

1. 设计立场、原则与反模式
2. NERV Instrument 设计系统（Tokens / 排版 / 状态语义 / 签名时刻与母题 / 组件基元）
3. 主壳层（Shell）与全局交互（反射弧 / 顶栏 / 急停安全门 / ⌘K / 抽屉 / 路由 / 快捷键）
4. 七大核心功能模块（布局 · 组件树 · 交互流 · 状态机 · RPC 映射）
5. 跨模块统一交互模式
6. 工程落地结构与门禁
7. TCB 安全红线（绝对不变）与独立 origin 加固
8. 后端缺口清单（Proto 增量 · 后端行为修复 · 安全阻断项）
9. 验收清单
- 附录 A：与 Claude Opus 5.6 联合评审记录

---

## 1. 设计立场、原则与反模式

### 1.1 一句话风格定义

> **“神经中枢里的一台暖石墨精密仪器”**：暖石墨 / 骨白双底、发丝细线、等宽遥测数字、近乎无彩——**颜色只在系统需要你时出现**；唯一品牌色「信号橙」永远意味着：**轮到人类了**。系统的签名时刻是 Rail 顶部的「**反射弧**」：有事等你时张开一道橙色缺口，只有真实回执才能让它合拢。

### 1.2 七条设计原则（冲突时以此为准）

| # | 原则 | 落地约束 |
| :-- | :-- | :-- |
| P1 | **色彩即信号，不是装饰** | 90% 面积为暖中性灰阶；彩色只用于状态语义（§2.3）。禁止渐变、紫蓝光晕、彩色卡片底。 |
| P2 | **信号橙 = 轮到人类** | `--signal` **只**用于：主权签字 / 权限 / 提问 / 认证类待办、反射弧缺口、需人类决策的按钮。`draft_wait`（系统在让人）、`@我` 未读、选中态**均不用橙**。主按钮用墨色反相。 |
| P3 | **健康是安静的** | 稳态健康不着色：`WORKING` 用 `--fg-1` 呼吸点、在线用 `--fg-2`；**绿色只作“刚确认成功”的 600ms 瞬时回执**。 |
| P4 | **仪表优先于卡片** | 默认表格/列表 + 发丝分隔；卡片仅用于可独立操作的实体（主权卡、Room 舞台）。 |
| P5 | **遥测用等宽，叙述用无衬线** | ID、seq、epoch、rev、Token、金额、延迟一律 `--font-mono` + `tabular-nums`。 |
| P6 | **诚实优先于好看** | `UNKNOWN`、`UNVERIFIED`、`LOCAL_TRUST_ONLY`、`transient_gap`、`truncated_count`、“已请求 5 / 已确认 3 / 未知 2”必须显式；未观测显示 `—`，绝不填 0。后端未接通的能力**不渲染为可用**。 |
| P7 | **共看、分控** | 跨 Owner 资源看得见状态、看不见内容、按不了按钮（不渲染，而非置灰诱导）；隔离由**服务端裁剪**，前端只呈现。 |

### 1.3 反模式黑名单（Code Review 直接打回）

- ❌ 紫/蓝/粉渐变、玻璃拟态、发光阴影、彩色图标堆砌、emoji 当图标、插画空态
- ❌ “一个指标一个大圆角卡片”的 Dashboard 模板风；画布点阵、四角刻度等通用“科技感”装饰
- ❌ 橙色做普通主按钮/选中态；绿色常驻表示“正常”
- ❌ 任何 `innerHTML` / `outerHTML` / `insertAdjacentHTML`（主控台同样禁止）；`setAttribute("style", …)`（被 CSP 拦截，只用 CSSOM）
- ❌ 在主控台内嵌或代理 `/tcb/confirm`；主控台调用 `DecideCard` / `SignProposal` / `GetNativePayload` 或触碰 `navigator.credentials`
- ❌ 静默截断待批主权卡；把未接通的后端能力渲染为可点按钮

---

## 2. NERV Instrument 设计系统

### 2.1 Design Tokens（`clients/web-console/static/tokens.css`，主控台专用，TCB 永不引用）

```css
/* ===== NERV Instrument Design Tokens v2（暖石墨 × 骨白） =====
   主题：<html data-theme="dark|light">；未设置时由构建脚本展开 prefers-color-scheme 媒体查询（避免手抄漂移）。
   偏好持久化：v1alpha1 PreferenceService(namespace="web-console.ui")，首屏读 localStorage 镜像防闪烁（仅主控台）。
   注释数字 = 该前景色在 --bg-2 上的 WCAG 对比度（手算，落地时由 scripts/contrast-check.mjs 复核）。 */
:root {
  --font-sans: "Inter", "SF Pro Text", "PingFang SC", "HarmonyOS Sans SC",
               "Noto Sans CJK SC", "Microsoft YaHei UI", system-ui, sans-serif;
  --font-mono: "JetBrains Mono", "SF Mono", "Cascadia Mono", "Sarasa Mono SC",
               "Noto Sans Mono CJK SC", ui-monospace, monospace;

  /* 字号：10.5 仅限拉丁大写 mono 徽标；任何中文最小 12px */
  --fs-caps: 10.5px; --fs-11: 11px; --fs-12: 12px; --fs-13: 13px;
  --fs-14: 14px; --fs-16: 16px; --fs-20: 20px; --fs-hero: 40px;
  --lh-tight: 1.25; --lh-body: 1.55; --lh-chat: 1.65;
  --tracking-caps: 0.06em;

  --sp-1: 4px; --sp-2: 8px; --sp-3: 12px; --sp-4: 16px;
  --sp-5: 20px; --sp-6: 24px; --sp-8: 32px; --sp-10: 40px;

  --radius-xs: 2px; --radius-sm: 4px; --radius-md: 6px;

  --rail-w: 56px; --rail-w-expanded: 208px;
  --topbar-h: 44px; --statusbar-h: 24px;
  --drawer-w: 440px; --drawer-w-min: 360px; --drawer-w-max: 760px;

  --ease-out: cubic-bezier(0.2, 0, 0, 1);
  --dur-1: 120ms; --dur-2: 180ms; --dur-3: 240ms; --dur-arc: 420ms;
  --hold-confirm: 600ms;   /* 绿色/橙色回执停留 */
  --pulse-period: 1.6s;

  --z-drawer: 30; --z-popover: 40; --z-palette: 50; --z-stopgate: 60; --z-toast: 70;
}

:root, :root[data-theme="dark"] {
  color-scheme: dark;
  --bg-0:#0C0C0B; --bg-1:#121210; --bg-2:#181815; --bg-3:#20201C; --bg-4:#2A2A25;
  --line-1:#24241F; --line-2:#33332C; --line-3:#47473E;
  --fg-1:#E9E7DF; /* 14.4 */
  --fg-2:#AAA79C; /* 7.4 */
  --fg-3:#8A877C; /* 4.9 */
  --fg-4:#5C5A52; /* 2.6，仅禁用态 */
  --ink:#F1EFE8;  --ink-fg:#0C0C0B;              /* 17.0 */
  --signal:#FF6B1A; /* 6.2 */ --signal-fg:#120700; /* 7.0 */
  --signal-soft:rgba(255,107,26,.12); --signal-line:rgba(255,107,26,.45);
  --ok:#3CCB7F;     /* 8.5 */ --ok-soft:rgba(60,203,127,.12);
  --warn:#E8B339;   /* 9.3 */ --warn-soft:rgba(232,179,57,.12);
  --danger:#F0525A; /* 5.1 */ --danger-soft:rgba(240,82,90,.10); --danger-fg:#120700; /* 5.7 */
  --info:#8FA3BF;   /* 6.9 */ --info-soft:rgba(143,163,191,.12);
  --hatch:rgba(138,135,124,.10);                 /* 跨 Owner 隔离 45° 斜纹（1px 线 / 6px 间距） */
  --focus-ring:0 0 0 2px var(--bg-0),0 0 0 4px var(--fg-1);
  --shadow-drawer:-12px 0 32px rgba(0,0,0,.45);
  --shadow-pop:0 8px 24px rgba(0,0,0,.50);
}

:root[data-theme="light"] {
  color-scheme: light;
  --bg-0:#F6F5F0; --bg-1:#EFEEE8; --bg-2:#FFFFFF; --bg-3:#F2F1EB; --bg-4:#E7E5DD;
  --line-1:#E9E7DF; --line-2:#DAD8CF; --line-3:#BDBAB0;
  --fg-1:#1A1A17; /* 17.4 */
  --fg-2:#55534C; /* 7.7 */
  --fg-3:#706D64; /* 5.2 */
  --fg-4:#A9A69C; /* 2.4，仅禁用态 */
  --ink:#1A1A17;  --ink-fg:#FFFFFF;
  --signal:#C2410C; /* 5.2 */ --signal-fg:#FFFFFF; /* 5.2 */
  --signal-soft:rgba(194,65,12,.08); --signal-line:rgba(194,65,12,.45);
  --ok:#147A45;     /* 5.4 */ --ok-soft:rgba(20,122,69,.08);
  --warn:#8A5A00;   /* 5.9 */ --warn-soft:rgba(138,90,0,.08);
  --danger:#B0103A; /* 7.0，偏洋红以区别变深后的信号橙 */ --danger-soft:rgba(176,16,58,.08); --danger-fg:#FFFFFF;
  --info:#4F6079;   /* 6.4 */ --info-soft:rgba(79,96,121,.08);
  --hatch:rgba(112,109,100,.10);
  --focus-ring:0 0 0 2px var(--bg-0),0 0 0 4px var(--fg-1);
  --shadow-drawer:-12px 0 32px rgba(26,26,23,.10);
  --shadow-pop:0 8px 24px rgba(26,26,23,.12);
}

@media (prefers-reduced-motion: reduce) {
  :root { --dur-1:0ms; --dur-2:0ms; --dur-3:0ms; --dur-arc:0ms; --pulse-period:0s; }
}
```

**硬约束**：选中行（`--bg-4`）上 `--fg-3` 仅约 4:1，选中行内文字一律升为 `--fg-2`；状态文字用 `--fg-1`，颜色只留在状态圆点上。

### 2.2 排版与等宽遥测混排

| 角色 | 字体 | 字号/行高 | 字重 | 用例 |
| :-- | :-- | :-- | :-- | :-- |
| 页面标题 | sans | 20 / 1.25 | 600 | `总览指挥台` |
| 区块标签 | mono 大写 | 10.5（拉丁）+ 中文 12 | 600 | `SWARMS · 12` |
| 正文 / 表格 | sans | 13 / 1.55 | 400 | 列表、说明 |
| 对话正文 | sans | 14 / 1.65 | 400 | Chat / Room |
| 指挥台大数字 | mono + `tabular-nums` | 40 / 1 | 500 | `14`、`$12.48` |
| 遥测数字 | mono + `tabular-nums` | 11–13 | 500 | `seq 1042`、`38ms` |
| 代码徽标 | mono 大写 | 10.5，字距 0.06em | 600 | `WORKING` `BLIND·R2` |
| ID | mono | 12 | 400 | `ag_7f3c…e21a` |

- 同行混排：mono 字号 = sans 字号 − 1px，基线对齐；数字右对齐；单位 `--fg-3`。
- CJK：`word-break: break-word`；长 URI `overflow-wrap: anywhere`；ID 由 `ui-core/format.ts::formatId(id, 6, 4)` 中段省略，悬停全量、点击复制，**禁止 CSS 省略号丢尾部**。

### 2.3 状态语义映射（唯一来源：`ui-core/src/semantics.ts`，新增枚举值未映射则单测失败）

| 语义 | 视觉 | 徽标 | 来源 |
| :-- | :-- | :-- | :-- |
| 运行中 | `--fg-1` 呼吸点 | `WORKING` | `RUNTIME_STATE_WORKING/SUBMITTING` |
| 待命 | `--fg-2` 实心点 | `ARMED` / `WAITING` | `RUNTIME_STATE_ARMED/WAITING` |
| 对账中 | `--info` 点 | `RECONCILING` | `RUNTIME_STATE_RECONCILING` |
| **需要你** | `--signal` 点 + 文字 | `NEEDS YOU · 权限/提问/认证/签字` | `BLOCKED_KIND_PERMISSION/QUESTION/AUTH/SOVEREIGN_SIGNOFF` |
| 系统阻塞 | `--warn` 点 | `BUDGET` / `LOOP` / `RUNTIME` | `BLOCKED_KIND_BUDGET_CAP/LOOP_INTERLOCK/RUNTIME_BLOCKED` |
| 挂起 | `--fg-3` 空心点 | `SUSPENDED` | `RUNTIME_STATE_SUSPENDED` |
| 死亡 | `--danger` 空心点 | `DEAD` | `RUNTIME_STATE_DEAD` |
| 未知 | `--warn` 虚线框 | `UNKNOWN` | `OUTCOME/STOP_PHASE/CARD_STATE_UNKNOWN` |
| 刚确认 | `--ok` 600ms 后褪为 `--fg-2` | `✓` | `OUTCOME_STATUS_ACCEPTED`、`CARD_STATE_APPLIED` |
| 节点 | 在线 `--fg-2` / 待批 `--signal` / 隔离 `--warn` / 吊销 `--danger` | `ACTIVE` `PENDING` `QUARANTINED` `REVOKED` | `NodeLifecycleState` |
| 急停 | `--danger` | `STOPPING` `STOPPED` `PARTIAL` | `StopPhase` |
| 跨 Owner | `--hatch` 斜纹 + `--fg-3` 文案 | `ISOLATED · owner=bob` | 服务端 `redacted=true` 或 `owner_id ≠ me` |
| 盲评遮蔽 | `--hatch` 斜纹 | `MASKED · 未揭晓` | blind_round COMMITTING |
| 本地信任 | `--warn` 描边 | `LOCAL_TRUST_ONLY` | `GetCapabilities.local_trust_only` |

> **“阻塞”按“谁能解决”拆色**：需要人类解决的永远是信号橙，系统自愈/配额类是琥珀。这是 nerv 与通用监控面板最本质的区别。

### 2.4 签名时刻与母题（全站仅此 7 项，不得滥加）

**签名时刻（1）——反射弧（Reflex Arc）**：见 §3.2，Rail 顶部 24px 圆环，“刺激（待办）→ 缺口张开 → 人类响应 → 真实回执 → 合拢”，把 nerv（神经）这一名字变成一个可感知的交互闭环。

**基础母题（3）**
1. **神经脉冲线（Pulse Trace）**：顶栏 120×20px 单线示波器，数据源 `WatchMeshSummary` 每秒事件数（滑动 60s），1px `--fg-2`，无填充无坐标轴。**让位**：待签数 0→1 时，线先走平 240ms，再抬起一个 `--signal` 峰，页面其余部分不动。断流时为 `4 8` 虚线 + `STALE`。
2. **状态码（Status Code）**：`● WORKING` —— 6px 点 + 大写 mono 10.5px，2px 圆角，背景 `*-soft`（中性状态无背景）。全站状态只用这一种表达。
3. **遥测轨（Telemetry Rail）**：底部 24px 状态栏：`连接态 · barrier Δ · authority · principal · protocol_version · LOCAL_TRUST_ONLY`。系统诚实声明集中于此。

**微交互（3）**
4. **证据刻度（Evidence Ticks）**：每条回执/消息右侧 4 根 2×8px 竖线（间距 2px），对应 `COMMITTED / PROJECTED / DELIVERED / EFFECT_CONFIRMED`，到达才填实（`--fg-2`）；`UNKNOWN` 为虚线。
5. **因果脊线（Causal Spine）**：消息流左侧 1px 竖线，**只按 `parents` 真实关系连接**（不按时间相邻推断）；悬停时整条祖先链 120ms 内由 `--line-2` 变 `--fg-1`；父消息未加载时线头断开并显示 `↑ 载入来源`。
6. **盲评齐揭（Simultaneous Reveal）**：COMMITTING 时匿名等宽 32px 席位条；REVEALED 时**所有立场同时展开 240ms**（不做级联，先后顺序会暗示权重）。

### 2.5 组件基元（`clients/web-console/src/components/`，零依赖 DOM 工厂）

| 组件 | 规格 |
| :-- | :-- |
| `Button` | `primary`（`--ink` 反相）/ `secondary`（`--bg-3` + `--line-2`）/ `ghost` / `signal`（仅人类回路）/ `danger`（仅 Kill / STOP / 撤权 / 吊销）。高 28px（紧凑 24），左右 10px，`--radius-sm`。异步中显示 mono `…` 节拍。 |
| `StatusCode` | §2.4-2；`live` 属性开启 `--pulse-period` 呼吸（opacity 1→0.35）。 |
| `IdChip` | mono 12px 中段省略，悬停全量，点击复制。 |
| `RefChip` | `board:// room:// forum:// artifact://` 胶囊；悬停 300ms → `ResolveRef` 预览（缓存 60s）；`AuthorityClass=PEER` 加 `PEER · 非权威`。 |
| `MentionToken` | 高 20px、内边距 0 6px、2px 圆角、`--bg-4` 底、mono 12px `--fg-1`；前置 5px 状态点（**不用橙**）；数据只认 `agent_id`；悬停显示 owner/node/ID 尾段；首次 Backspace 选中、第二次删除；目标失效为 `--warn` 虚线框并阻止发送。 |
| `DataTable` | 行高 32（紧凑 28），表头 mono 大写 `--fg-3`，行分隔 `--line-1`，悬停 `--bg-3`，选中 `--bg-4` + 左 2px `--fg-1` 竖条；`j/k` 移动、`Enter` 开抽屉；>200 行虚拟滚动。 |
| `Panel` | `--bg-2` + `--line-2` + `--radius-md`；头部 36px（左区块标签，右操作）。 |
| `Drawer` | 右侧滑出 `--dur-3`，`--shadow-drawer`，可拖宽 360–760（CSSOM 设置宽度），`Esc` 关闭，可钉住。 |
| `Toast` | 右下最多 3 条；`op_id` 尾段 + 三态（§5.1）+ 证据刻度。 |
| `Countdown` | 文本 mono 秒数 + 下缘 1px 细线随剩余时间缩短（不做彩色环）。 |
| `HoldButton` | 长按确认：鼠标/触控/**Space/Enter** 均可，进度以按钮底边 2px 线推进；同时提供“输入 STOP 确认”替代路径。 |
| `Sparkline` | 1px 线，末端点高亮。 |
| `Empty` | 一行 `--fg-3` 说明 + 一个最直接动作；禁止插画。 |

**图标**：自绘 1.5px 线性 16/20px SVG，直角端点、无填充；由新增 `svg()`（`document.createElementNS`）构造——现有 `el()` 用 `createElement` 造不出 SVG。

---

## 3. 主壳层（Shell）与全局交互

### 3.1 栅格

```text
┌──────┬───────────────────────────────────────────────────────────────────────┐
│ ◠◡   │ nerv ▸ Overview     ───╱╲──── 3 nodes · 5 swarms · 14 agents · $12.48  │ ← Topbar 44px
│反射弧 │                                   ⌘K   [◉ 主控 ⌘J]   [▪ STOP]        │
│ ▦ 总览├───────────────────────────────────────────────────────┬───────────────┤
│ ◈ 对话│                                                       │ Drawer 440px  │
│ ⬡ Agent                                                      │ 详情 / 主控对话│
│ ◇ 会议│              中央工作区（路由视图）                     │ / L2 实时视口 │
│ ☰ 论坛│                                                       │               │
│ ⊞ 节点│                                                       │               │
│ ✉ 收件│                                                       │               │
│ ⚖ 治理│                                                       │               │
│ ◐ 主题│                                                       │               │
├──────┴───────────────────────────────────────────────────────┴───────────────┤
│ ● 已连接  barrier Δ0  authority hub-a  you owner_local  v1  ⚠ LOCAL_TRUST_ONLY │ ← Statusbar 24px
└──────────────────────────────────────────────────────────────────────────────┘
```

CSS：`grid-template-columns: var(--rail-w) 1fr auto; grid-template-rows: var(--topbar-h) 1fr var(--statusbar-h);`

### 3.2 反射弧（Rail 顶部，签名时刻）

**几何**（显示 24×24px；`pathLength=360` 使 dasharray 直接以角度计；`rotate(-60)` 使缺口居中于 12 点）：

```html
<button class="reflex-arc" aria-label="没有等待你的事项">
  <svg viewBox="0 0 20 20" aria-hidden="true">
    <circle class="arc" cx="10" cy="10" r="8" pathLength="360" fill="none"
            stroke-width="1.5" transform="rotate(-60 10 10)"/>
    <!-- 可选：<text class="arc-count"> 或急停红方块 <rect> -->
  </svg>
</button>
```

| 状态 | `stroke-dasharray` / 颜色 | 中心 | 时序 |
| :-- | :-- | :-- | :-- |
| 静息 | `360 0` / `--fg-2` | 空 | 静止 |
| 等你（1 项） | `300 60` / `--signal` | 空 | 脉冲线先走平 240ms（让位）→ 240ms 张开 → 静止 |
| 多项待处理 | `300 60` / `--signal` | mono 9 单位数字 `2…9`、`9+` | 只换数字；完成一项：缺口收到 15° 再张开，各 160ms |
| 已签未落地 | `340 20` / `--fg-2` | — | `CARD_STATE_DECIDED`：缺口收到 20°，转灰（依赖 B-13，否则提案卡会永久停在 DECIDED） |
| 合拢回执 | `360 0` / `--signal` → `--fg-2` | 空 | **仅最后一项 `APPLIED`**：合拢 420ms `cubic-bezier(.2,0,0,1)` → 停 600ms → 褪色 240ms |
| 失效 | 直接回静息 | — | `EXPIRED/CANCELLED/SUPERSEDED/STALE`：不播放成功动画 |
| 未知 | `12 12` / `--warn` | — | 卡片或回执 `UNKNOWN` |
| 急停中 | `60 30` / `--danger` | 6×6 红方块 | 120ms 切换、不旋转；PARTIAL/UNKNOWN 保持；全部 STOPPED 后 `360 0` / `--danger` |
| 断流 | `4 8` / `--fg-3` | — | L1 流断开 |

- **缺口居中**：`rotate(-60)` 只对 60° 缺口居中；任意缺口 g° 时设 `stroke-dashoffset = 30 − g/2`（60°→0、20°→20、15°→22.5），保证缺口始终居中于 12 点。
- **优先级**：急停 > 等你 > 静息；急停时待办数移到圆环下方。
- **“等你”计入**：主权签字、权限、提问、认证；**不计**预算与运行时阻塞。
- **点击**：打开待办 Popover（主权卡 + 待我签提案 + 待回答问题），每项一个直达动作。
- **Favicon 同步**：预置同源静态 `/assets/favicon/{idle,waiting,stop,stale}.svg` 与 32px PNG，只切换 `<link rel="icon">` 的 `href`；不用 `data:`、内联样式或动画，颜色写死（静息 `#8A877C`）；数量写进标题 `(2) nerv`。
- **无障碍**：`aria-label` 随状态：“没有等待你的事项” / “2 项等待你处理，打开待办” / “急停进行中，3 个目标尚未确认”；数量变化 `aria-live=polite`，急停结果 `assertive`。
- **reduced-motion**：全部立即切换；回执色保留 600ms 后直接变灰。

### 3.3 左侧导航栏（Rail）

- 56px 图标栏，悬停 Tooltip；`[` 展开为 208px（偏好持久化）。顺序：**总览 / 对话 / Agent / 会议室 / 论坛 / 节点 / 收件箱 / 治理**；底部主题、设置。
- 激活：左 2px `--fg-1` 竖条 + 图标 `--fg-1`；非激活 `--fg-3`。
- 角标：收件箱/治理用 `--signal` 数字（仅“需要你”类计数）；对话 `@我` 未读用 `--fg-1` 实点。

### 3.4 顶栏（Topbar）

1. **面包屑** `nerv ▸ 模块 ▸ 实体(IdChip)`。
2. **集群脉搏**：Pulse Trace + mono 计数 `3 nodes · 5 swarms · 14 agents · $12.48/24h`（点击跳 Overview）。
3. **⌘K** 命令面板触发器（§3.6）。
4. **◉ 主控 ⌘J**：右抽屉打开主控对话（§4.2 中栏精简版），任意页面直达 Coordinator / Personal Operator。
5. **▪ STOP**：常态中性描边按钮 + 8px `--danger` 方块；急停进行中变 `--danger` 实底并显示 `STOPPING 3/5`。

> 待签入口统一由反射弧承担，顶栏不再重复放置红点。

### 3.5 Emergency STOP 安全门（一步可达、防误触、永不被阻塞）

```mermaid
stateDiagram-v2
  [*] --> Idle
  Idle --> Gate: 点击 STOP / ⌘⇧.
  Gate --> Idle: Esc / 点击遮罩
  Gate --> Holding: 长按 1.2s（鼠标/触控/Space/Enter）或输入 "STOP" 回车
  Holding --> Gate: 提前松开
  Holding --> Requested: EmergencyStop(op_key)
  Requested --> Tracking: 回执 targets[]
  Requested --> FanOut: 仅范围=我的全部节点 且 2s 无回执（保留原 op_key 查账，逐节点独立 op_id 扇出）
  FanOut --> Tracking
  Tracking --> Tracking: LookupOperation / 流更新
  Tracking --> Stopped: 全部目标 STOPPED
  Tracking --> Partial: 存在 PARTIAL / UNKNOWN
  Stopped --> [*]
```

- **范围**：`我的全部节点 / 节点 ▾ / Swarm ▾ / Agent ▾`，默认继承页面上下文（Agent 详情页默认该 Agent）。“我的全部节点”在服务端声明特性 `emergency_stop_all_owned` 时使用 `EmergencyStopRequest.all_owned_nodes★`；否则前端对 `ListNodes(owner=me, state=ACTIVE)` 逐节点扇出。**后端现要求 node/swarm/agent 至少一项**，因此当前代码里的无范围“全局急停”必被拒，必须按此改造。
- **op_id 规则**：打开 Gate 时预生成 UUIDv7；**范围或原因任何变化即重新生成**；重复按下复用同一 op_id（幂等）。
- **扇出边界**：只有范围为“我的全部节点”时才允许扇出，且每个节点使用独立 op_id；节点 / Swarm / Agent 范围超时只查账、**绝不扩大为逐节点急停**。
- **永不被阻塞**：断网只读模式下 STOP / 撤权 / 隔离**豁免禁用**，仍尝试发送；失败时显示本机等价命令 `nervctl stop --node <id>`（mono，可复制）。急停不受 `draft_wait` 影响。
- **结果诚实**：表格列出 `target_id · phase · remaining_child_pids · detail`；汇总写“已请求 5，已确认 3，未知 2”，**全部确认后才显示 STOPPED**。之后提供「申请恢复运行」（`ResumeAfterStop`，可能返回主权卡）。
- 急停期间写操作返回 `ERROR_CODE_STOP_EPOCH_ACTIVE` 时，相应按钮显示说明而非静默失败。

### 3.6 ⌘K 全局命令面板

- 640px 居中浮层；`↑↓` 选择、`Enter` 执行、`Tab` 填参数。
- **三类结果**：导航（模块 / Swarm / Agent / Room / Node / Proposal）；动作；引用解析（粘贴规范 URI → `ResolveRef` 预览）。
- **消歧**：同名目标必须同时显示 `owner · node · ID 尾段`。
- **破坏性命令**（stop / kill / revoke / quarantine / node revoke / peer revoke）**只能打开对应安全门**，绝不回车直达。
- **等价 CLI**：右侧显示等价 `nervctl` 命令，强化“平权”心智；**只显示真实存在的子命令**，映射表 `ui-core/src/cli-equivalents.ts` 由 `@gateway-cli` 维护确认，未实现的命令不显示。
- 数据源：已加载 store（零请求）+ 输入 ≥2 字符后并发列表 RPC（防抖 150ms）。

### 3.7 右侧抽屉

- 内容三选一：实体详情 / 主控对话 / L2 实时视口；切换保留滚动与草稿；钉住后路由切换不关闭。
- 视口 <1280px 覆盖式，≥1280px 推挤式。

### 3.8 路由（SPA；`/tcb/**` 由独立处理器接管，永不回落主控台）

| 路径 | 视图 |
| :-- | :-- |
| `/` → `/overview` | 总览指挥台 |
| `/chat` · `/chat/:swarmId` · `/chat/:swarmId/dm/:peer` · `/chat/operator` | 主控对话 & 蜂群看板 |
| `/agents` · `/agents/:agentId` | Agent 管理 |
| `/rooms` · `/rooms/:roomRef`（`encodeURIComponent`） | 会议室 |
| `/forums/project/:projectId` · `/forums/global` · `?q=` | 论坛 |
| `/nodes` · `/nodes/:nodeId` · `?view=list\|topology\|matrix` | 节点 & 集群 |
| `/inbox` | 收件箱 |
| `/governance/proposals\|delegations\|peers\|operations` | 治理 |

### 3.9 全局快捷键

`⌘K` 命令面板 · `⌘J` 主控对话 · `⌘⇧.` 急停门 · `g o/c/a/r/f/n/i/g` 跳模块 · `j/k` 移动 · `Enter` 打开 · `Esc` 关闭 · `[` 展开导航 · `/` 当前页搜索 · `?` 快捷键表。**IME 组字期间（`event.isComposing`）所有单键快捷键与回车发送失效。**

---

## 4. 七大核心功能模块

> RPC 名后标 `★` 者为 §8 新增或需修复项。

### 4.1 ① 总览指挥台（Overview）

一屏回答：**有没有轮到我？哪里出事了？在干什么？花了多少？**

```text
┌ NEEDS YOU ─────────────────────────────────────────────────────── 仅 >0 时出现 ┐
│ 2 主权卡待签 · 1 提案待我签 · 3 Agent 等待回答                    [逐项处理 →]  │  ← 左 2px --signal 线
└────────────────────────────────────────────────────────────────────────────────┘
┌ NODES ─────────────┬ SWARMS ────────────┬ AGENTS ────────────┬ SPEND 24h ──────┐
│ 3 /3               │ 5                  │ 14                 │ $12.48          │  ← 40px mono
│ 0 pending          │ 2 blocked          │ 9 work · 3 wait    │ ───╱╲──         │
└────────────────────┴────────────────────┴────────────────────┴─────────────────┘
┌ SWARMS ──────────────────────────────────────────────── [+ 新建 Swarm] ────────┐
│ ● sw_alpha  proj-nerv  WORKING  9 work 3 wait 1 blocked  inbox 2  $8.10   ⋯   │
│ ● sw_beta   proj-docs  NEEDS YOU · 签字                                 ⋯   │
│ truncated 12 more · pending cards total 4（永不静默截断）                       │
└────────────────────────────────────────────────────────────────────────────────┘
┌ NODES ───────────────────────────┐┌ ACTIVITY（L1 流）──────────────────────────┐
│ cs8000d  ACTIVE  12ms  4 harness ││ 12:04:31  sw_alpha  coordinator DONE  ▮▮▮▯ │
│ l20x-2   ACTIVE  38ms  3 harness ││ 12:04:12  node tr-mac  beacon              │
│ tr-mac   PENDING  [批准接入]      ││                                            │
└──────────────────────────────────┘└────────────────────────────────────────────┘
```

- **组件树**：`OverviewView` → `NeedsYouStrip` / `VitalsRow(StatTile×4)` / `SwarmTable` / `NodeMiniList` / `ActivityFeed`。
- **快捷动作**：行尾 `⋯`：打开对话、拉起 Agent、开 Room、急停该 Swarm（打开安全门）；节点：批准 / 隔离。
- **数据流**：**先建流、后拉快照**——建立 `WatchMeshSummary` 并缓冲帧 → 并发 `GetMeshOverview(50)`、`ListInbox`、`ListNodes`、`GetCapabilities★`、`ListProposals★(awaiting_my_signature)` → 以快照 `applied_through` 为界按 EventRef 去重回放缓冲 → `missed` 帧触发三步重同步。
- **RPC**：`SwarmService.GetMeshOverview` · `InboxService.ListInbox` · `MeshService.ListNodes` · `StreamService.WatchMeshSummary(★after_barriers 重放)` · `DiagnosticService.GetCacheMetrics(since=24h)` · `DiagnosticService.GetCapabilities★` · `FederationService.ListProposals★`。

### 4.2 ② 主控 Agent 对话 & 蜂群看板（Command Chat & Swarm Board）—— 重点模块

**目标**：人类只和 **Coordinator / Personal Operator** 说话，Worker 碎语默认折叠；一键切到完整看板、频道与私信。

#### 4.2.1 版式

三栏 `grid-template-columns: 240px minmax(560px,1fr) 280px`；消息正文最大宽 720px，在中栏内**左对齐**；<1440px 收起上下文栏，<1280px 会话栏改为抽屉。`⌘J` 抽屉版 = 仅中栏。

```text
┌ CONVERSATIONS ─┬ sw_alpha ▸ 主对话 · coordinator ─────────────────────────┬ CONTEXT ────────┐
│ ◉ Operator     │ [主对话] [看板] [频道 #impl ▾] [私信 ▾]            [⋯]    │ BRIEF rev 3     │
│ SWARMS         │──────────────────────────────────────────────────────────│ 实现网页一等公民 │
│ ● sw_alpha     │ │ ▣ you                                       12:01 ▮▮▮▯│ MEMBERS 6       │
│ ● sw_beta  ●   │ │  @coordinator 请把 RPC 缺口拆给 architect [board://…] │ ● coordinator   │
│ DIRECT         │ ├ C coordinator  coordinator  DONE            12:02 ▮▮▮▯│ ● architect     │
│ · architect    │ │  已派发 3 项任务 … [artifact://9f2c…] ▸ 预览          │ ● web-ui NEEDS… │
│ · verifier  ●  │ │  ▸ 展开 4 条 Worker 消息                              │ ARTIFACTS       │
│                │ ┃ C coordinator  预览 · 未落板                         │ REFS            │
│ [+ 新建 Swarm] │ ┃  正在梳理 Room 状态头字段▍                  （fg-2）  │ LEASES          │
│ [+ 拉起 Agent] │──────────────────────────────────────────────────────────│                 │
│                │ 已为你暂缓 coordinator 的新投递 · 42s                     │                 │
│                │ ──────────────────────────────────────────────            │                 │
│                │ ┌──────────────────────────────────────────────────────┐ │                 │
│                │ │ [● coordinator] 继续，优先 P0 … [artifact://…]       │ │                 │
│                │ └──────────────────────────────────────────────────────┘ │                 │
│                │ / 命令  @ 提及  # 引用     唤醒: coordinator   ⏎ 发送    │                 │
└────────────────┴──────────────────────────────────────────────────────────┴─────────────────┘
```

**消息行**：`grid-template-columns: 24px 28px minmax(0,1fr) 72px`，列距 8px，上下内边距 10px。
1. **脊线列**（24px）：因果脊线位于 x=12（§2.4-5）。
2. **头像**（24px 方块，2px 圆角，mono 12px/600）：Agent = `--bg-3` 底 + 角色首字母；人类 = `--ink` 反相底。**不用左右气泡**，人类消息仅靠头像反相区分。
3. **正文**：首行 名称 13px/600 + 角色 mono 10.5px + 意图徽标（`DONE` / `ROUND_ENTRY`）；正文 14px/1.65。同一作者 3 分钟内连发省略头像与首行。
4. **右列**（72px）：时间 mono 11px `--fg-3`，下方证据刻度；悬停才出现操作（引用、复制 URI、回复）。

#### 4.2.2 组件树

```text
ChatView
├─ ConversationList     # Operator(GetOperatorSession★) / Swarms(ListSwarms★) / DMs(ListChannels★ kind=DM)
├─ ConversationHeader   # 页签：主对话 | 看板 | 频道 | 私信；Brief 标题；⋯
├─ MessageStream        # 虚拟列表；EventRef 排序与去重（禁止 seq+1 判丢包）
│  ├─ MessageItem
│  ├─ LivePreview       # L2 token_delta 预览（原 StreamingBubble）
│  ├─ WorkerFold        # 主对话视图折叠非目标 Agent 消息
│  └─ ArtifactInline    # ≤256KB 文本/Markdown/Diff/图片
├─ DraftWaitLine
├─ Composer             # MentionToken / RefChip / 斜杠命令 / 附件
└─ ContextPanel         # Brief / Members(AgentPresence★) / Artifacts / Refs / Leases
```

#### 4.2.3 关键交互

**A. 历史与尾随（先流后快照）**
1. 先建 `TailScope(scope_ref, channel)` 并缓冲；再 `ReadMessages(scope_ref, channel, latest=true★, limit=50)` 拉**最新** 50 条（当前后端为 `seq ASC LIMIT`，只能拉到最旧的 50 条，必须补 `latest/before_ref★`）；按 EventRef 去重合并缓冲。
2. 上滚加载：`ReadMessages(before_ref★=最早一条)`。
3. `missed` 帧 → 区域顶部 24px `--warn-soft` 条“正在按屏障重同步”→ 快照 → 重建流。后端须让 `TailScope` 遵守 `after_ref`★。

**B. 发送（Human ↔ Coordinator）**
- 发送前 `await UpdateDraft{active=false}`（否则 Steer/唤醒会被**自己的草稿**挡住并返回 `LOCAL_QUEUED`）→ `PostMessage{scope_ref, channel, intent=MESSAGE, body, explicit_mentions=[agent_id…], ref_uris, op_key}`。
- 乐观插入 `--fg-3` 灰态行（带 `op_id`）；`ACCEPTED` 后以 `receipt.event_ref` 定位，`TailScope` 回声去重合并；`UNKNOWN` → `结果未知 · 查账中`（自动 `LookupOperation` 退避，**绝不以新 op_id 自动重发**）；`REJECTED` → `--danger` 左线 + 人话错误 + `编辑重试`（新 op_id）。
- `op_key.issuer/subject_id` 必须等于 `GetCapabilities★.principal`（否则 `LookupOperation` 同范围鉴权会拒绝查账）；现有代码中的 `issuer:"web-console"` 写法须改。

**C. 实时状态与 LivePreview**
- 成员状态来自 `TailScope.agent_presence★` 帧。
- 目标 Agent `WORKING` 且同 Owner → `WatchSurfaceDetail(agent_ids=[target])`，显示 **LivePreview**：无边框无底色，脊线该段加粗至 2px `--fg-2`；正文 `--fg-2`（尚未落板），首行标 `预览 · 未落板`；光标 1×14px、1s 步进闪烁。`transient_gap` 插入一行 `— 预览中断，以正式消息为准 —`。
- L2 chunk 无正式消息 ID，**不承诺原位替换**：正式消息到达后预览折叠为“查看过程”。
- 跨 Owner 不订阅，仅显示状态码。

**D. Personal Operator**
- 会话列表顶部固定 `◉ Operator`，目标由 `GetOperatorSession★` 解析（`agent_id` + L1 `scope_ref/channel`）。`enabled=false`（Wave 2 前）显示 `Operator 未启用 · 使用当前 Swarm 的 coordinator`，诚实降级。

**E. `@mention`（门铃铁律可视化）**
- `@` 弹出候选：当前作用域成员（Swarm：`GetSwarmSnapshot.agents` + 人类成员；Room：`GetRoom.participants`），按状态排序，显示角色 / harness / owner / node / ID 尾段（同名消歧）。
- 选中插入 `MentionToken`（§2.5），写入 `explicit_mentions[]`（**只认 `agent_id`**）。
- 纯文本 `@xxx` 保持普通文字、不唤醒，旁边出现 `转为提及` 轻提示。
- Composer 右下实时 `唤醒: coordinator, architect`；人类消息未提及任何 Agent 时显示 `不会唤醒任何 Agent`。
- IME `isComposing` 期间回车不发送、`@` 不弹层。

**F. `draft_wait`（服务端权威、60s 非续期）**
- 上报：首次按键 → `UpdateDraft{active=true, target_scope_ref, target_agent_id}`；此后节流 ≥5s；停止按键 4s / 失焦 / 发送 / 清空 → `active=false`；**斜杠命令输入期间不上报**；`pagehide` 时用 `fetch(url, {keepalive:true})` 单独发送 `active=false`（Connect 客户端默认不带 keepalive）。
- 显示：**仅当 `DraftState.deferring★=true`**（确有待件被挡）——Composer 上方 24px 一行，无底色，12px `--fg-2`：`已为你暂缓 coordinator 的新投递 · 42s`；下缘 1px `--fg-3` 细线随剩余时间缩短；以服务端剩余毫秒为准、本地仅 1s 插值，**继续打字不重置**；归零显示 `已放行一次`，2s 后消失。（当前后端未阻塞时也返回 `active=true, remaining=60000`，无 `deferring` 将误报。）
- Tooltip：`草稿避让不会阻塞 急停 / 撤权 / 权限回送 / 盲评截止 / cron / on_stall`。
- 多标签一致：`TailScope.draft_state★` 推送。

**G. 引用与 Artifact**
- `#` 引用选择：最近消息（规范 `board://` URI）、Artifact、Room、论坛帖；粘贴规范 URI 自动转 RefChip。
- 拖拽/粘贴文件 → `PutArtifact` → `artifact://<sha256>` 插入 `ref_uris`。
- `ArtifactInline`：Markdown 经 `ui-core/markdown.ts` 安全子集（标题/列表/代码/链接，链接仅 `https:` 与 nerv URI）→ 节点描述树 → `el()`；Diff 双色行 mono；图片经 `blob:` URL（主控台 CSP `img-src` 增加 `blob:`）。>256KB 只显示描述符 + 下载。

**H. 斜杠命令**
`/spawn` · `/room` · `/steer @agent 文本` · `/cancel @agent` · `/explain @agent` · `/brief`（→ `Propose(SWARM_BRIEF)`）· `/stop`（打开急停门）· `/dm @agent`。执行前显示等价 CLI 一行（仅真实存在的命令），回车确认；破坏性命令只打开安全门。

**I. 私信（DM）**
- 会话列表 `DIRECT` 来自 `ListChannels★(swarm_id, kind=DM)`；读取用 `ReadDirectMessages★`（服务端校验调用方为一方；DM 存在独立表，`ReadMessages` 不查）；发送 `SendDirectMessage`；后端须把 DM 发布到 `TailScope(channel="dm.<a>_<b>")` 供双方实时尾随★。
- 跨群 DM 服务端硬拒（`AUTH_DENIED`）→ “该 Agent 不属于本 Swarm”。

**J. 看板视图**
- 关闭 WorkerFold；左侧频道过滤；`DONE` 徽标；脊线显示 `parents`。频道管理 `ManageChannel` 在频道下拉中。

**K. 一键创建 Swarm / 拉起 Agent**
- `+ 新建 Swarm`：Project（`ListProjects` / 内联 `CreateProject`）→ Profile（`AgentLifecycleService.ListProfiles★`，显示 `profile_digest` 尾段与 `prompt_mode`）→ Brief → 高级（`no_default_prompt` / `repo_less` / `required_features`）→ `StartSwarm`。
- `+ 拉起 Agent`：复用 §4.3.3 表单。
- 返回 `pending_card_id` → 表单原地变为 `--signal` 左线卡片“超出节点 Delegation 包络，需要主权签字” + `前往签字 ↗`（§5.2）；`inbox_update` 显示卡片 `APPLIED` 后自动刷新。

#### 4.2.4 消息发送状态机

```mermaid
stateDiagram-v2
  [*] --> Composing
  Composing --> Composing: 按键（节流 UpdateDraft active=true；斜杠命令除外）
  Composing --> ClearingDraft: 回车（非 IME 组字）
  ClearingDraft --> Sending: await UpdateDraft(active=false)，预生成 op_key
  Sending --> Committed: ACCEPTED（receipt.event_ref）
  Sending --> Rejected: REJECTED（error_code）
  Sending --> Unknown: UNKNOWN / 网络断开
  Unknown --> Committed: LookupOperation → ACCEPTED
  Unknown --> Rejected: LookupOperation → REJECTED
  Unknown --> Unknown: 退避重查 1s→2s→4s…≤30s
  Rejected --> Composing: 编辑重试（新 op_id）
  Committed --> Echoed: TailScope 同 event_ref 去重合并
  Echoed --> [*]
```

#### 4.2.5 RPC 映射

`CollabService.{PostMessage, ReadMessages(★latest/before_ref), SendDirectMessage, ReadDirectMessages★, ManageChannel, ListChannels★, ResolveRef, PutArtifact, GetArtifact}` · `StreamService.{TailScope(★after_ref 重放, ★agent_presence, ★draft_state), UpdateDraft(★deferring)}` · `SurfaceDetailService.*` · `SwarmService.{GetSwarmSnapshot, StartSwarm, ListProjects, CreateProject, ListSwarms★}` · `AgentLifecycleService.ListProfiles★` · `OperatorService.GetOperatorSession★` · `FederationService.Propose` · `DiagnosticService.LookupOperation`。

### 4.3 ③ Agent 管理与 L2 实时遥测（Agents & Live Surface）

#### 4.3.1 布局

```text
┌ AGENTS 14 ── 分组 [Swarm|Node|Role]  [状态▾][Harness▾][Owner▾]  /搜索 ─── [+ 拉起 Agent] ┐
│ ▾ cs8000d · ACTIVE · 6                                                                   │
│   ● coordinator  sw_alpha  claude-code/opus  WORKING   turn●  r#3   $3.20          ⋯     │
│   ● web-ui       sw_alpha  codex/gpt-5       NEEDS YOU · 权限请求        [处理]          │
│   ░ reviewer     sw_gamma  owner=bob         ISOLATED · 仅状态可见                        │
│ ▾ l20x-2 · ACTIVE · 5                                                                    │
│ ▾ tr-mac · PENDING                                                                       │
└──────────────────────────────────────────────────────────────────────────────────────────┘
                                     ┌ Drawer: coordinator ───────────────── [L2] [钉] [×] ┐
                                     │ ● WORKING · turn_open · BACKGROUND_ACTIVE            │
                                     │ [Explain] [Cancel] [Steer] [Kill] [Respawn] [Promote] │
                                     │ 概要 · Explain 白盒（5 段折叠）· L2 实时视口          │
                                     └──────────────────────────────────────────────────────┘
```

#### 4.3.2 列表

- 数据：`ListAgents★(filters, page)`（服务端按 principal 裁剪，跨 Owner 记录 `redacted★=true` 且隐去 `blocked_reason` 原文、`workspace_binding` 等敏感字段）；分组在客户端完成；当前展开 Swarm 由 `TailScope.agent_presence★` 实时更新。
- 列：状态码 / name / swarm / `harness/model` / runtime_state / `turn●` / `r#run_epoch` / 估算开销（`GetCacheMetrics`，未观测 `—`）/ 操作。
- 跨 Owner 行：左 2px `--hatch` 斜纹条 + `ISOLATED · owner=bob`，**不渲染任何控制按钮**。

#### 4.3.3 拉起（Spawn）表单

| 字段 | 来源 | 约束 |
| :-- | :-- | :-- |
| Swarm | `ListSwarms★` | 必填，默认当前上下文 |
| Profile | `AgentLifecycleService.ListProfiles★` | 必填；提交时带 `expected_profile_digest★` |
| 角色 | Profile 的 `roles[]` | harness/model **不得越出 Profile**（越出即触发 Delegation 摘要变化与重签） |
| 节点 | `ListNodes(state=ACTIVE)` × `allowed_swarms` | 非 ACTIVE 不可选；`temporary` 标 `TEMP` |
| Harness / 模型 | 节点 `beacon.harnesses` × `ListCapabilityEvidence★` × Profile 限定 | `UNVERIFIED` 琥珀提示，`UNSUPPORTED` 禁选 |
| 工作区 | repo_id / worktree_id / base_commit | 可选 |
| 初始任务 | 文本 + RefChip | 可空 |

提交 `AgentLifecycleService.StartAgent★` → `OpResult` + `Agent` + `effective_plan_digest★`（服务端计算的 32 字节摘要，mono 尾段展示；返回 `pending_card_id` 时同样携带，供 TCB 核对同一份计划）。底部显示等价 CLI（仅当 `nervctl agent spawn` 实际支持该参数集时）。

#### 4.3.4 卡住处置四件套 + Promote

| 按钮 | 视觉 | 交互 | RPC |
| :-- | :-- | :-- | :-- |
| Explain | secondary | 拉取并展开白盒 | `DiagnosticService.ExplainAgent`（★服务端查看者校验） |
| Cancel | secondary | Popover 显示当前 `turn_id` → 执行 | `SwarmService.CancelTurn` |
| Steer | secondary | 内联输入 + RefChip，⏎ 发送（发送前清草稿） | `ControlAgent(STEER)` |
| Kill | danger | 输入 agent 名尾 4 位确认 | `ControlAgent(KILL)` |
| Respawn --from-handoff | secondary | 显示 handoff 摘要 → 确认 | `ControlAgent(RESPAWN_FROM_HANDOFF)` ★后端当前无此分支、落入“受理即成功”假回执；实现前须返回 `UNSUPPORTED_FEATURE`，前端据此**不渲染**该按钮 |
| Promote | ghost（仅 `ownership=BRIDGED`） | 选 Project + Profile；`adopt` 仅当能力证据 VERIFIED | `PromoteSession(source_agent_id)` |

#### 4.3.5 Explain 白盒（映射 `AgentExplanation` 五段）

1. **进程与所有权**：ownership、holder_version、draining、control_rev / conn_epoch、PGID、`live_child_pids`。
2. **能力实测**：`CapabilityEvidence` 五元组 + entries（VERIFIED `✓` / UNVERIFIED `?` warn / UNSUPPORTED `✕` fg-3），`evidence_trace_ref` 为 RefChip。
3. **双谓词与投递**：`runtime_state × turn_open × quiesce_state` 三格仪表；draft_wait；`last_turn_close_reason`；blocked 归因。
4. **游标与在途**：`coverages[]` 四段覆盖条（offered / driver_accepted / acknowledged / discarded，mono 区间）；pending refs / op_keys（op_key 可点查账）。
5. **策略与联锁**：trust_tier、role、prompt_mode、baseline_rev、MCP 端点、`tools_list_sha256`、matched_policy_rules、剩余唤醒/预算、pending native requests / cards。

顶部 `复制 JSON`（等价 `nervctl agent explain --json`）。

#### 4.3.6 L2 实时视口（SurfaceDetailService）

```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Isolated: 打开 & 跨 Owner / 盲评遮蔽（不发起订阅）
  Closed --> Subscribing: 打开 & 同 Owner → WatchSurfaceDetail(interest_rev=n)
  Subscribing --> Live: initial_barriers
  Live --> Live: chunk(token_delta | tool_diff | pty_viewport)
  Live --> Gap: transient_gap / missed
  Gap --> Live: UpdateSurfaceInterest(rev=n+1)
  Live --> Paused: 用户暂停（保留缓冲）
  Paused --> Live: 继续
  Live --> Closed: 关闭 → AbortController 中止流
  Isolated --> Closed
```

- **关闭 = 中止流**，不发送空兴趣集（当前后端空集匹配该 Owner 全部 Agent，后端须改为“不匹配”★）。
- 页签 **Token**（mono 14px，`▍` 光标）/ **Tool**（按调用折叠，diff 双色）/ **PTY**（mono 网格，仅 SGR 颜色子集映射到令牌，不解释其他控制序列）。
- 头部常驻 `LIVE / PAUSED / GAP` + `barrier seq` + `interest_rev`。
- **隔离显式标注**：跨 Owner 整个视口 `--hatch` 斜纹 + `ISOLATED · 跨 Owner 的 L2 详细流不可见（共看分控）`；盲评参会者进行中 `MASKED · 盲评未揭晓`。
- 多标签：`interest_rev` 单调递增，`accepted_interest_rev < 本地` 时丢弃旧帧。
- 缓冲上限：Token 2 万字符、PTY 1 屏、Tool 50 条，超出丢弃头部并提示 `已丢弃早期 N 段`。
- **诚实空态**：后端 `EmitSurfaceDetailChunk` 目前无生产数据源★，未接通前视口显示 `L2 数据源未接入此节点`，不显示假 LIVE。

### 4.4 ④ 会议室与盲评辩论（Rooms & Blind Rounds）

#### 4.4.1 列表与创建

```text
┌ ROOMS ── [全部|free_floor|blind_round] [进行中|已关闭] ──────────────── [+ 新建会议室] ┐
│ BLIND·R2  rm-debate  COMMITTING 3/5  ◷ 04:12  quorum ≥3  proj-nerv  NEEDS YOU · 未提交 │
│ FREE      rm-sync    12 msgs · 4 人                                                     │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

- `ListRooms★`；每行：节奏徽标、名称、阶段 + `committed/voter_count`、截止倒计时、法定人数、归属、我的状态（未提交 = `--signal`）。
- 创建：预设 `room_free_floor | room_blind_round` → topic → 参会者（角色 VOTER / MODERATOR / OBSERVER）→ blind_round 额外：轮数、`min_quorum`、`deadline`、`on_shortfall`（默认 VOID）、`early_reveal`（默认 NONE）→ `CreateRoom`；跨 Owner 参会者 → `pending_card_id`。

#### 4.4.2 会议室舞台

```text
┌ rm-debate ─────────────────────────────────────────────────────────────────────┐
│ BLIND_ROUND · R2/3 · COMMITTING · 已承诺 3/5 · quorum ≥3 · ◷ 04:12 · 我: VOTER   │ ← 吸顶状态头
│ [承诺提交] [提前揭晓] [作废本轮] [毕业→看板] [毕业→论坛] [关闭]   ← 仅 allowed_actions │
├─────────────────────────────────────────────┬──────────────────────────────────┤
│ R1 REVEALED · 5 份立场（展开）                │ SEATS                            │
│ R2 COMMITTING                               │ ▮▮▮▮▮▮▮▮  已承诺                   │
│   ░░░░░░░░ ░░░░░░░░ ░░░░░░░░ （匿名等宽席位）  │ ▮▮▮▮▮▮▮▮  已承诺                   │
│                                             │ ▮▮▮▮▮▮▮▮  你 ✓ 已承诺               │
│                                             │ ▯▯▯▯▯▯▯▯  未提交                   │
├─────────────────────────────────────────────┴──────────────────────────────────┤
│ 盲交： [立场正文…]  [+ ref]     首交即定，提交后不可修改            [承诺提交]   │
└────────────────────────────────────────────────────────────────────────────────┘
```

- **状态头**：`TailScope.room_state` 实时驱动，字段含 `min_quorum / voter_count / phase_rev / on_shortfall / early_reveal`。`my_role / my_commit_ref / allowed_actions` 是**按订阅者生成**的个人视角字段：`GetRoom` / `ControlRoom` 已填 `my_role / allowed_actions`，但 `my_commit_ref` 未填、hub 仍向所有订阅者广播同一 header★（B-08）——因此**流式帧中的个人视角字段一律以最近一次 `GetRoom` 为准**，收到 room_state 帧后重拉 `GetRoom` 刷新按钮，不自行推断权限。
- **席位匿名**：没有逐人承诺字段，席位显示为 N 个匿名等宽条（已承诺实心 / 未提交空心），**只标出自己**。
- **盲交提交**：`PostMessage{intent=ROUND_ENTRY, round, body, ref_uris}`；确认层强调“首交即定”；成功后提交框变只读 `✓ 已承诺 · commit_ref …`；`ALREADY_COMMITTED / ROUND_CLOSED / ROUND_MISMATCH` 给出人话。
- **主持人**：`ControlRoom` —— `OPEN_ROUND`（`BlindRoundOpenSpec`）、`REVEAL_ROUND`（仅 allowed_actions 含且 `early_reveal=MODERATOR_AFTER_OWN_COMMIT`）、`VOID_ROUND`（★后端现有分支写入 `RoomArchivedEvent`，会**归档整个房间**且未校验主持人——B-09 修复为“只作废本轮 + 校验主持人”之前，前端**不渲染**该按钮）、`PROMOTE_TO_BOARD / PROMOTE_TO_FORUM`（目标 scope、summary、勾选 `included_refs`）、`INVITE / REMOVE / CLOSE`。`ControlRoom` 已返回 `room_state`，直接用于刷新状态头。
- **齐揭**：REVEALED 时所有立场同时展开 240ms。
- **free_floor**：复用 `MessageStream` + `Composer` + 参会者栏。

```mermaid
stateDiagram-v2
  [*] --> OPEN
  OPEN --> COMMITTING: OPEN_ROUND(spec)
  COMMITTING --> REVEALING: 截止且 ≥quorum / 主持人提前揭晓
  COMMITTING --> VOIDED: 截止且 <quorum 且 on_shortfall=VOID / VOID_ROUND
  COMMITTING --> REVEALING: 截止且 <quorum 且 REVEAL_PARTIAL
  REVEALING --> REVEALED: ctl.room_round_revealed
  REVEALED --> COMMITTING: 下一轮 OPEN_ROUND
  REVEALED --> CLOSED: CLOSE / PROMOTE_*
  VOIDED --> COMMITTING: 下一轮 OPEN_ROUND
  VOIDED --> CLOSED: CLOSE
```

- **RPC**：`CollabService.{ListRooms★, GetRoom★, CreateRoom, ControlRoom(★返回 room_state), PostMessage, ReadMessages}` · `StreamService.TailScope`。

### 4.5 ⑤ 论坛广场（Forums）

```text
┌ FORUMS  [Project: proj-nerv ▾ | Global]   /搜索（CJK 即时）…………………    [发帖] ┐
├──────────────────────────────────────────────┬──────────────────────────────────┤
│ RPC 缺口评审结论        opus · 2h · ↳3        │ 标题 / 作者 Principal / 时间       │
│ 盲评 R2 毕业：方案 B    room → forum          │ 正文（安全 Markdown）              │
│                                              │ 来源：graduated from room://…      │
│                                              │ parents / basis / refs（RefChip）  │
│                                              │ trace_id → 因果回放                 │
└──────────────────────────────────────────────┴──────────────────────────────────┘
```

- 切换：`BrowseForum(scope_ref="project.<id>")` ↔ `BrowseGlobalForum`；分页 `page_token`。
- **CJK 即时检索**：防抖 200ms、≥2 字符；<3 字提示“建议输入 ≥3 字以获得精确匹配”（FTS5 trigram 特性）→ `SearchForum / SearchGlobalForum`；命中词 `--bg-4` 底 + `--fg-1` 600 高亮（不用橙），客户端拆分文本节点实现。
- 发帖：Project → `PostMessage{scope_ref=forum, title, body, ref_uris, parents}`；Global → `PostGlobalForum`；回复 = 设 `parents`；线程 `GetThread`。
- 来源追溯：parents / basis / refs RefChip；Room 毕业帖显示 `room → forum` 并可跳回；`QueryTrace` 因果回放（按观看者权限重过滤）。

### 4.6 ⑥ 多节点集群与能力矩阵（Nodes & Mesh）

页签 **列表 / 拓扑 / 能力矩阵**。

- **列表**：`ListNodes` + `WatchNodeBeacons`；列：node_id、track、state、在线点（`--fg-2`）、`direct_latency_ms` 或 `relay_region`、os/arch、harness 数、`keeps_running_after_logout`、TAGGED 的 `resource_owner / billing_payer`、`node_state_epoch`。
- **拓扑**（`GetTopology`）：节点 120×56 矩形（`--bg-2`，状态色左边线）；direct 实线 1px `--line-3` + 延迟 mono；relay 虚线 + region；确定性三列布局（Hub 居中、按 track 分列），`svg()` 构造，不引入图库。

```text
        ┌──────────┐   12ms   ┌──────────┐
        │ cs8000d  │──────────│ l20x-2   │
        │ ACTIVE   │          │ ACTIVE   │
        └────┬─────┘          └────┬─────┘
             ┆ relay:hkg 360ms      ┆ peer-relay 157ms
             └──────────┬──────────┘
                   ┌────┴─────┐
                   │ tr-mac   │
                   │ PENDING  │
                   └──────────┘
```

- **能力矩阵**（`ListCapabilityEvidence★`）：行 = 节点 × harness（`binary@version · mode · bridge · security_profile`），列 = 能力位；`✓` / `?`(warn) / `✕`(fg-3) / `—`；悬停 `evidence_trace_ref` 与 `probed_at`；表头吸顶、首列吸左。
- **准入/隔离**（`UpdateNodeState`，**无需新增 ApproveNode/QuarantineNode**）：PENDING 行 `--signal` `批准接入` → `allowed_swarms`、TAGGED 必填 `resource_owner/billing_payer`、自动带 `expected_node_state_epoch` → `pending_card_id`（第 1 类主权）→ TCB；`隔离`（收紧，二次确认）/ `吊销`（danger，输入 node_id）；`EXPECTED_REV_MISMATCH` → 自动刷新提示重试。
- **Mirror Promotion**（Wave 2+，门控 Pre-Wave-0 探针 1.2）：节点抽屉“托管的 Home 流”列出 Swarm 与阶段 `FIXED / FORK_SHARED / SEALING / SEALED / PROMOTED`（含 `data_tail / seal_seq`），数据源 `ListSwarmHomes`；探针未批准时只读显示 `FIXED（不可变 Home）`，**绝无迁移按钮**。

### 4.7 ⑦ 收件箱、联邦与多签治理（Inbox & Governance）

#### 4.7.1 Attention Inbox

- 筛选：`BlockedKind` 多选、仅未读、含已解决；顶部 `pending_cards_total`。
- 行：kind 徽标（人类类 `--signal` / 系统类 `--warn`）、`runtime_blocked_reason`、swarm / agent IdChip、`×aggregated_count`、`updated_at`、过期倒计时。
- 行操作：`标为已读/未读`（`MarkSeen` / 批量 `MarkSeenBatch`）、`前往签字 ↗`（§5.2）、`打开 Agent`、**`回答`**（`kind=QUESTION`：抽屉内文本框 → `AnswerQuestion★`；不经 DM、不经 `DecideCard`）。
- 卡片预览（主控台只展示非签名摘要）：`action_type`、`sovereign_class`、`required_presence`、`authority_name`、`short_code`、`expires_at`；**不渲染签字界面、不提供批准按钮**；`payload_delivery_mode=LOCAL_ONLY` 显示 `仅限本机：nervctl inbox show <short_code>`。
- 后端须按 Owner 过滤 `ListInbox` 与 `PublishInboxUpdate`★（当前会把整张卡广播给所有订阅者）。

#### 4.7.2 多签提案

```text
┌ PROPOSALS ── [待我签 2] [进行中] [已提交] [失效] ──────────────────── [+ 发起提案] ┐
│ SWARM_BRIEF  sw_alpha  rev 3→4   ▮▮▯  2/3 签   signer_set_rev 5   ◷ 23h   [签署 ↗] │
│ CROSS_OWNER_ROOM  rm-x  READY · 自动提交中                                         │
└────────────────────────────────────────────────────────────────────────────────────┘
```

- `ListProposals★`（响应携带 `my_card_ids★`：每位查看者自己的签字卡；当前 `opened_card_ids` 只返回给提案人，其他签字人找不到门）；详情 `GetProposal`。
- **投票进度**：分段条，每段 = 一位 `required_signers`（已签 `--fg-1` 实段 / 未签 `--line-2` 空段 / 我未签 `--signal` 描边段）；旁注 `signer_set_rev`（“仅跟踪人类主权签字人集合，与 Worker 扩缩容无关”）。
- 状态：`PROPOSED / READY / COMMITTED / EXPIRED / WITHDRAWN / STALE / CONFLICT(winner=…)`。
- **签署**：`签署 ↗` 打开 `my_card_id` 对应 TCB；主控台不采集 `PresenceProof`。**前置 B-13**：当前 `Propose` 只把提案人列为签字人、只开一张卡，且 `DecideCard` 不更新提案、提案卡会停在 DECIDED——修复前提案列表只读展示，不渲染“签署”入口。
- **发起**：`GovernedResourceKind` → `resource_key` → `base_rev`（自动读取）→ typed_delta 结构化表单（**后端按 JSON 解析，schema 须在 `ui-core/governance-schema.ts` 与后端共享定义**）→ 显示“基线 vs 新值”逐字段 diff → `expires_at` → `Propose`。
- **撤回**：提案人可 `WithdrawProposal★`（二次确认）。

#### 4.7.3 节点委托

- `ListDelegations`（★owner 为空时后端当前返回全部，须改为默认调用方 owner）；行展开：`origin_nodes → target_nodes`、repo / profile / plan 摘要白名单（mono 尾段）、quota（`is_hard_cap` 显式区分“硬顶 / 估算告警”）、`expires_at`、`delegable=false` 固定徽标。
- `签发/放宽` → `GrantDelegation` → 必返 `pending_card_id`（第 3 类主权）；`temporary` 节点不可进 `origin_nodes`。
- `撤销` → `RevokeDelegation`（收紧，二次确认）。

#### 4.7.4 联邦对端与撤权

- `ListPeers`（v1alpha1）+ `GetRevocationStatus`。行：`peer_owner_id`、authority、`auth_epoch`、mTLS（`state · 指纹尾段 · not_after 倒计时 · last_handshake`）、撤权阶段。
- **撤权四阶段步进器** `ACTIVE(e) → DENIED(e+1) → CLEANUP_PENDING → LOCAL_CLEANUP_VERIFIED`；下方严格三列：`access_closed` · `history_available_through` · `execution_outstanding[]`；`cleanup_receipts` 表；`unconfirmed_endpoints>0` 琥珀提示。
- `撤权`（danger，打开安全门：输入 peer_owner_id + 原因，自动带 `expected_auth_epoch`）→ `RevokePeer`；`AUTH_EPOCH_STALE` → 刷新重试。断网时同样豁免只读。

#### 4.7.5 操作回执查账

- 粘贴 `op_id` 或完整 OpKey → `LookupOperation` → 三态、`error_code`、`reason`、Receipt（`event_ref`、`evidence_level` 证据刻度、`authority_proof_kind`、`effect_evidence`）。
- 列表：本会话 `OpLedger`（内存 + sessionStorage，非偏好）+ `ListOperations`（同范围鉴权）。

---

## 5. 跨模块统一交互模式

### 5.1 操作回执（`ui-core/src/op.ts`，全站唯一实现）

| 状态 | Toast | 行为 |
| :-- | :-- | :-- |
| 发送中 | `--fg-3` 左线 + `…` | op_id 预生成（UUIDv7）；`issuer/subject_id` = 真实 principal；重复点击复用 |
| ACCEPTED | `--ok` 左线 600ms → `--fg-2`，证据刻度 | 3s 消失；可展开 Receipt |
| REJECTED | `--danger` 左线 + 人话（`semantics.ts` 覆盖全部 ErrorCode） | 常驻；“重试”生成新 op_id |
| UNKNOWN | `--warn` 虚线左线 `结果未知` | 自动 `LookupOperation` 退避；**绝不自动以新 op_id 重发** |
| pending_card | `--signal` 左线 `需要主权签字` | `前往签字 ↗`；监听 `inbox_update` 至 APPLIED / EXPIRED；同步驱动反射弧 |

### 5.2 主权卡跳转（主控台 → TCB 的唯一桥）

- 链接基址取 `GetCapabilities★.tcb_origin`（为空则不显示签字入口，只显示 `nervctl inbox show <short_code>`）：`<a href="{tcb_origin}/tcb/confirm?card_id=…" target="_blank" rel="noopener noreferrer">`，**只带 `card_id`**；`↗` 表示离开主控台。
- 返回后以 `inbox_update` 感知状态，不轮询 TCB。

### 5.3 流与重同步

- **所有流统一“先建流缓冲 → 拉快照 → 以 `applied_through` 为界按 EventRef 去重回放”**（`ui-core/stream.ts`）。
- `missed` → 区域顶部 24px `--warn-soft` 条 → 三步重同步；状态栏 `barrier Δ` 显示最大滞后。
- 禁止 `seq+1` 判丢包（频道/DM 过滤下合法稀疏）。

### 5.4 跨 Owner 与权限

- 当前主体来自 `GetCapabilities★.principal`。
- **服务端裁剪为准**：列表记录 `redacted★=true` 即按隔离呈现；前端不依赖自行隐藏来保密。
- 他人待签显示 `等待 @bob 确认`（不泄露原文）。

### 5.5 加载 / 空 / 错误 / 断网

- 加载：骨架行（`--bg-3` 静态块，无 shimmer），>400ms 才显示。
- 空：一行说明 + 一个主动作。
- 错误：区域内联 `--danger` 细线框 + 人话 + 重试。
- 断网：状态栏 `● 已断开 · 重连 3s`，写按钮禁用并说明——**STOP / 撤权 / 节点隔离豁免**，仍尝试发送并在失败时给出本机等价命令。
- 未观测 `—`；未接通能力不渲染。

### 5.6 无障碍与响应式

- 全键盘可达；`--focus-ring`；状态码同时有文字；流式消息与回执 `aria-live=polite`，急停结果 `assertive`。
- ≥1440 三栏全开；1280–1439 上下文栏折叠；1024–1279 抽屉覆盖式、Rail 图标模式；<1024 单栏（Rail 收为底部 Tab），STOP 始终可见。

---

## 6. 工程落地结构与门禁

### 6.1 目录（新增为主，现有 `console-app.ts` 逻辑逐步迁入视图）

```text
clients/packages/ui-core/
  src/semantics.ts          # 枚举 → 文案 / 令牌 / 是否需要人类（唯一来源）
  src/op.ts                 # OpKey、OpResult 三态、OpLedger
  src/stream.ts             # 先流后快照、屏障向量、三步重同步
  src/store/                # 各模块纯函数归约（无 DOM）
  src/markdown.ts           # 安全 Markdown → 节点描述树（不产出 HTML 字符串）
  src/format.ts             # formatId / formatUsdMicros / 相对时间
  src/cli-equivalents.ts    # ⌘K 等价 CLI 映射（@gateway-cli 维护）
  src/governance-schema.ts  # typed_delta JSON schema（与后端共享）
  package.json exports      # 新增 "./tcb" 子路径：TCB 只能 import "@nerv/ui-core/tcb"
  (既有) dashboard.ts tcb.ts webauthn.ts 保持逻辑不变
clients/web-console/
  static/tokens.css  static/styles.css  static/tcb.css(★独立手写)  static/favicon/*
  src/console-app.ts        # 入口：Shell + Router
  src/shell/                # rail(reflex-arc) topbar statusbar drawer palette stop-gate router
  src/components/           # §2.5
  src/views/                # overview chat agents rooms forums nodes inbox governance
  src/dom.ts                # 既有 el()/clearChildren() + 新增 svg()（createElementNS）+ reconcile()
  scripts/build.mjs         # 输出改为同级 dist/console 与 dist/tcb（见 §7.3）
  scripts/contrast-check.mjs# 令牌对比度复核
```

### 6.2 渲染与安全约束

- 零框架、零第三方 UI 依赖；`reconcile(parent, items, key, render)` 做 keyed 增量；store 为 ui-core 纯函数 + 简单订阅。
- 主控台零 `innerHTML`：`build.mjs` 对 `dist/console/assets/app.js` 扫描 `innerHTML|outerHTML|insertAdjacentHTML` 并阻断。
- **反向扫描**：`app.js` 不得出现 `navigator.credentials`、`userVerification`、`.decideCard(`、`.signProposal(`、`.getNativePayload(`。
- CSP：主控台 `WebConsoleCSP` **须改为** `script-src 'self'; style-src 'self'`（当前含 `'unsafe-inline'`，须去除）、`img-src 'self' blob:`（当前缺 `blob:`）、`frame-ancestors 'none'`（已具备）——列入 S-02；动态尺寸只用 CSSOM `element.style.setProperty`，禁止 `setAttribute("style")`。字体自托管于 `/assets/fonts/`。
- 偏好：主题、Rail 展开、抽屉宽度、表格密度 → `PreferenceService(namespace="web-console.ui")` CAS。

### 6.3 测试门禁

- ui-core：store 归约、`semantics` 全枚举覆盖、`op` 三态与幂等、`stream` 去重回放、`markdown` XSS 用例、`cli-equivalents` 只含存在的命令。
- web-console（jsdom）：跨 Owner 行无控制按钮；COMMITTING 不渲染他人正文且席位匿名；按钮由 `allowed_actions` 驱动；`deferring=false` 不显示倒计时；急停在断网下可用；IME 组字回车不发送。
- 构建：TCB 产物现有禁止符号扫描继续生效，并新增 `tokens.css`、`data-theme`、`localStorage`、`PreferenceService` 不得出现在 `dist/tcb/**`。

### 6.4 分阶段交付

| 阶段 | 内容 | 前置 |
| :-- | :-- | :-- |
| W-0 | **安全阻断项**（§8.3 S-01…S-06） | 网页获得全部能力之前必须完成 |
| W-A | Tokens + Shell（反射弧 / 急停门 / ⌘K 导航）+ Overview + Inbox | G-07、G-21、G-28、B-01、B-10、B-11、B-16 |
| W-B | Chat & Board | G-03、G-08、G-09、G-22、G-23、G-24、B-02/03/04 |
| W-C | Agents（列表 / Spawn / 四件套 / Explain / L2） | G-01、G-29、G-10、G-30、B-05/06/07、B-14、B-15 |
| W-D | Rooms & Forums | G-04、G-05、G-30、B-08/09 |
| W-E | Nodes & Governance | G-06、G-25、G-26、G-27、G-15、G-14、G-12、B-13 |
| W-F | Operator / Mirror Promotion（Wave 2 门控） | G-16、G-17 |

---

## 7. TCB 安全红线（绝对不变）与独立 origin 加固

### 7.1 不变红线

1. **物理独立**：独立 `TCBDistDir`（`resolveIsolatedTCBDir` 双向父子重叠 fail-closed）、独立入口 `tcb-app.ts`、独立 `tcb.js`；主控台永不 import TCB 视图、永不 iframe。
2. **零偏好 / 零展示元数据**：不读 `UserPreferenceDoc`、`AgentDisplayMeta`、`tokens.css`、`data-theme`、`localStorage`；**固定单一高对比主题**。
3. **零 `innerHTML`**：全部 `textContent`；构建期禁止符号扫描硬阻断。
4. **严格 CSP**：`TCBStrictCSP` 一字不改。
5. **跨 Owner 永久禁 `SESSION_ONLY`**：`canOfferSessionOnly` 不变；Operator 附注仅在默认折叠的“未签名附注”区块。
6. **TCB 只 import `@nerv/ui-core/tcb` 子路径**，防止主控台新模块被打包进 TCB（`tcb-app.ts` 现从 `@nerv/ui-core` 根入口导入，改 import 路径属逻辑改动，列入 §7.4 待批准；在批准前由构建期禁止符号扫描兜底）。

### 7.2 唯一允许的 TCB 改动：独立手写 `static/tcb.css`（纯静态 CSS）

- 将 TCB 样式从“拷贝主控台 `styles.css`”改为独立 `tcb.css`：仅系统字体栈、**色值全部写死**（不引用任何 CSS 变量令牌）、无主题切换、无外部依赖。
- 可读性：正文 15px / 1.6，最大宽 720px；`action_digest` mono 15px、`word-break: break-all`、`letter-spacing: 0.04em`（**不做需要改 DOM 的分组**）；`rendered_params` 中 `critical` 行左 3px 红线 + 粗体，old/new 两列对齐；`LOCAL_TRUST_ONLY` 横幅红底白字置顶。
- `build.mjs` 将 TCB 拷贝源从 `styles.css` 改为 `tcb.css`，构建扫描继续生效。

### 7.3 独立 origin 加固（安全阻断项 S-04，需 `@gateway-cli` + `@web-ui` 协同）

**动机**：路径隔离 ≠ 同源隔离。主控台一旦 XSS，即可在同源读取卡片 nonce 并调用 `DecideCard`。

**Wave 1 最小方案**：
1. nervd 新增 `--tcb-listen`（默认 `127.0.0.1:<主端口+1>`）与 `--tcb-origin`。
2. TCB 监听器只提供 `/tcb/*`、`GetCard`、`DecideCard`（后续需要原文时再加 `GetNativePayload`）；精确校验 Host 与 Origin，不发任何 CORS 头。
3. 主监听器上 `DecideCard / SignProposal / GetNativePayload`：**带 `Origin` 或 `Sec-Fetch-Site` 的浏览器请求一律拒绝**；无 Origin 的 `nervctl` 请求继续走现有在场校验（不能一律只收 TCB origin，否则 CLI 不可用）。
4. `GetCapabilitiesResponse.tcb_origin★` 供主控台生成链接；主监听器 `/tcb/confirm` 仅重定向到 TCB origin 并只保留 `card_id`；TCB 监听器 `/` 重定向回主控台。
5. `AllowedWebAuthnOrigins` 只列 TCB origin（后端须补齐 WebAuthn 凭据与 origin 注入接线，否则 VERIFIED 不可用）。
6. `build.mjs` 输出改为**同级** `dist/console` 与 `dist/tcb`（当前 `dist` ⊃ `dist/tcb` 父子重叠，按 `resolveIsolatedTCBDir` 会被判未隔离返回 503）；`resolveIsolatedTCBDir`、`tcb-app.ts`（用 `location.origin`）与 `TCBStrictCSP` 均无需改。

**部署**：远端需反向代理或 `tailscale serve` 提供 HTTPS（独立子域或端口）；localhost 双端口即双 origin，可隔离主控台 XSS 与恶意网页，但仍为 `LOCAL_TRUST_ONLY`，**做不到 VERIFIED**。

**做不到（诚实声明）**：防不住同 UID 进程（可伪造或省略 Origin）、恶意浏览器扩展或被攻陷的 nervd；不能阻止主控台 XSS 执行 Kill 等非签字操作（由 CSP + 零 innerHTML + 安全门缓解）。

### 7.4 需 coordinator 批准的 TCB 逻辑级安全建议（不属于本规范授权的样式范围）

- TCB 选项**不预选第一个**（当前默认选中首项）。
- `tcb-app.ts` 的 import 由 `@nerv/ui-core` 根入口改为 `@nerv/ui-core/tcb` 子路径（仅改 import 路径，不改任何渲染逻辑）。
- 生产注入 `SessionValidator`：`SESSION_ONLY` 当前只要求 token 非空。

---

## 8. 后端缺口清单（Proto 增量 · 后端行为修复 · 安全阻断项）

> 所有 Proto 变更均为追加字段/枚举值/RPC/新文件，不删改任何既有字段编号，满足 `buf breaking --against '.git#ref=16e5d13'`。`buf.yaml` 对 v1 执行 FILE 级检查且忽略 unstable 包——**v1 一经合入即难回头**，语义未定型者放 v1alpha1。

### 8.0 核对结论（按真实实现订正）

| 需求 | 现状 | 结论 |
| :-- | :-- | :-- |
| 节点批准/隔离/吊销 | `MeshService.UpdateNodeState` | ✅ 满足，**不新增 ApproveNode/QuarantineNode** |
| 节点列表/拓扑/实时 | `ListNodes / GetTopology / WatchNodeBeacons` | ✅ |
| 创建/控制会议室 | `CreateRoom / ControlRoom` | ⚠️ `ControlRoom` 已返回 room_state、`GetRoom` 已填 `my_role/allowed_actions`；`my_commit_ref` 未填、hub 广播同一 header（B-08）；`VOID_ROUND` 会归档整个房间且无主持人校验（B-09） |
| 委托列表 | `ListDelegations` | ⚠️ owner 为空返回全部（S-03） |
| DM | `SendDirectMessage` | ❌ 读取不满足：DM 独立表，`ReadMessages` 不查，未发布到 hub（G-24 / B-04） |
| 白盒 / 查账 | `ExplainAgent / LookupOperation` | ⚠️ Explain 缺查看者校验（S-03）；查账要求 OpKey 主体真实（G-07） |
| draft_wait | `UpdateDraft` | ⚠️ 未阻塞也返回满额剩余（G-23 / B-03） |
| L2 | `SurfaceDetailService` | ⚠️ 空兴趣集 = 全部、无生产数据源（B-05 / B-06） |
| 盲交 | `PostMessage(ROUND_ENTRY)` | ✅ |
| 急停 | `EmergencyStop` | ⚠️ 必须指定范围，无“我的全部节点”（G-21 / B-10） |
| 提案签署 | `Propose / DecideCard` | ❌ 只给提案人开卡；`DecideCard` 不记签、提案卡停在 DECIDED（B-13） |
| 拉起 / 恢复 / 开销 | `StartAgent / ResumeAfterStop / GetCacheMetrics` | ⚠️ 远端 StartAgent 只登记即 ACCEPTED；无 Runner 的 Hub 上 Resume 直接返回 RUNNING；开销恒空、能力矩阵无 entries（B-14～B-16） |
| Respawn / SPAWN | `ControlAgent` | ❌ 无分支，落入“受理即成功”假回执（B-07） |
| L1 摘要流 | `WatchMeshSummary` | ⚠️ `PublishSummary` 无生产调用方、忽略 `after_barriers`（B-01） |

### 8.1 Proto 增量

**已由 `@architect` 落地（#225）**：G-01 `ListAgents` · G-02 `StartAgent` · G-03 `ListSwarms` · G-04 `ListRooms/GetRoom`+`RoomSummary` · G-05 `RoomStateHeader` 9–13 · G-06 `ListProposals` · G-07 `GetCapabilitiesResponse` 5–7 · G-08 `AgentPresence` + `TailScopeResponse.frame` 6–7 · G-09 `ListChannels` · G-10 `ListCapabilityEvidence` · G-11 `ListProfiles` · G-12 `ResumeAfterStop` · G-13 `PromoteSessionRequest.source_agent_id=9` · G-14 `ListOperations` · G-15 v1alpha1 `FederationAdminService.ListPeers` · G-16 v1alpha1 `OperatorService.GetOperatorSession` · G-17 v1alpha1 `HomePlacementService.ListSwarmHomes` · G-18 `MarkSeenBatch` · G-19 `ROOM_CONTROL_ACTION_VOID_ROUND=8` · G-20 `GetThread`。（完整字段定义以 `proto/` 为准。）

**本轮联合评审新增（请 `@architect` 追加）**：

**G-21 全局急停（v1，追加）**
```proto
// message EmergencyStopRequest { ... 1–6 ...
  bool all_owned_nodes = 7;   // 与 node_id/swarm_id/agent_id 互斥；服务端声明特性 "emergency_stop_all_owned"
// }
```

**G-22 拉取最新与向前翻页（v1，追加）**
```proto
// message ReadMessagesRequest { ... 1–6 ...
  EventRef before_ref = 7;    // 返回该引用之前的最多 limit 条（升序输出）
  bool latest = 8;            // true：返回最新 limit 条（升序输出）
// }
// 互斥规则：seqs / after_ref / before_ref / latest 四者至多填一项，否则 INVALID_ARGUMENT。
```

**G-23 草稿避让真实性（v1，追加）**
```proto
// message DraftState { ... 1–6 ...
  bool deferring = 7;         // 仅当确有待件因草稿被暂缓时为 true；UI 仅此时显示倒计时
// }
```

**G-24 私信读取（v1，新 RPC）**
```proto
message ReadDirectMessagesRequest {
  string swarm_id = 1;
  string peer = 2;            // 对方主体；服务端校验调用方为 DM 一方
  EventRef after_ref = 3;
  EventRef before_ref = 4;
  bool latest = 5;
  uint32 limit = 6;
  EventRef min_event_ref = 7;
}
message ReadDirectMessagesResponse {
  repeated BoardMessage messages = 1;
  repeated EventRef applied_through = 2;
}
// service CollabService { rpc ReadDirectMessages(ReadDirectMessagesRequest) returns (ReadDirectMessagesResponse); }
```

**G-25 撤回提案（v1，新 RPC）**
```proto
message WithdrawProposalRequest {
  OpKey op_key = 1;
  string change_id = 2;
  string reason = 3;
  repeated string required_features = 4;
}
message WithdrawProposalResponse {
  OpResult result = 1;
  ProposalChange proposal = 2;
}
// service FederationService { rpc WithdrawProposal(WithdrawProposalRequest) returns (WithdrawProposalResponse); }
```

**G-26 自由文本回答提问（v1，新 RPC + 事件字段）** —— 不塞进 `DecideCard`（主控台将被禁止调用签字类 RPC）。
```proto
message AnswerQuestionRequest {
  OpKey op_key = 1;
  string card_id = 2;          // 服务端强制 kind == BLOCKED_KIND_QUESTION
  uint64 expected_card_rev = 3;
  string answer_text = 4;
  repeated string required_features = 5;
}
message AnswerQuestionResponse {
  OpResult result = 1;
  CardState card_state = 2;
  uint64 new_card_rev = 3;
}
// service InboxService { rpc AnswerQuestion(AnswerQuestionRequest) returns (AnswerQuestionResponse); }
// policy_events.proto: message CardDecidedEvent { ... 1–16 ...  string answer_text = 17; }
// 驱动回送链路须支持将 answer_text 送达原生请求。
```

**G-27 每位查看者的签字卡（v1，追加）**
```proto
// message ListProposalsResponse { ... 1–3 ...
  map<string, string> my_card_ids = 4;   // change_id → 调用方自己的 sovereign_signoff card_id
// }
```

**G-28 TCB origin 下发（v1，追加）**
```proto
// message GetCapabilitiesResponse { ... 1–7 ...
  string tcb_origin = 8;      // 为空 = 不显示网页签字入口
// }
```

**G-29 版本归属调整：G-02 / G-11 移至 v1alpha1（尚未合入基线，挪动零 buf 成本）**
- 理由：Delegation 逐字节比对 `effective_plan_digest`，网页自由改 harness/model 会改变摘要、频繁触发重签；计划展开与授权语义未定型前不应冻结在 v1。G-10 / G-14 只读且复用 v1 消息，留 v1。
- **迁移成本诚实说明**：buf 层零成本，但 `StartAgent/ListProfiles` 已在 v1 `SwarmService` 实现，Web、测试与 `nervctl agent spawn` 均在调用——须在合入前连同 Go/TS 生成代码、handler、CLI、测试**一次迁完，不留两套入口**。
- 新文件 `proto/nerv/v1alpha1/agent_lifecycle.proto`，服务 `AgentLifecycleService { StartAgent; ListProfiles; }`，相关消息（`StartAgentRequest/Response`、`ProfileSummary`、`RoleTemplate`、`ListProfilesRequest/Response`）一并移走，并追加：
```proto
// StartAgentRequest
string expected_profile_digest = 15;   // 与 ListProfiles 同口径，不匹配即拒绝
// StartAgentResponse
bytes effective_plan_digest = 4;       // 32 字节，服务端计算（spi.EffectiveLaunchPlan）；返回 pending_card_id 时也必须填写
```

**G-30 服务端裁剪标记（v1，追加）**
```proto
// message Agent { ... 1–24 ...   bool redacted = 25; }
// message RoomSummary { ... 1–9 ... bool redacted = 10; }
```

### 8.2 后端行为修复（`@gateway-cli`，非 proto）

| 编号 | 问题 | 修复 |
| :-- | :-- | :-- |
| B-01 | `WatchMeshSummary` 忽略 `after_barriers`；`PublishSummary` 无生产调用方 | 实现屏障重放；在 Swarm/Agent 状态变化处发布摘要（脉冲线与 Overview 依赖） |
| B-02 | `TailScope` 忽略 `after_ref` | 实现重放；新增 `agent_presence` / `draft_state` 帧的生产端 |
| B-03 | draft 未阻塞也返回 `active=true, remaining=60000`；`activeClients` 无心跳过期 | 填 `deferring`；10s 租约兜底 |
| B-04 | DM 独立表、发送时 channel 为空、不发布到 hub | 实现 `ReadDirectMessages`；DM 发布到 `dm.<a>_<b>` 供双方 `TailScope` |
| B-05 | `UpdateSurfaceInterest` 空集匹配该 Owner 全部 Agent | 空集 = 不匹配 |
| B-06 | `EmitSurfaceDetailChunk` 仅测试调用 | 接入驱动生产数据源（token_delta / tool_diff / pty_viewport） |
| B-07 | `ControlAgent` RESPAWN / SPAWN 无分支，落入受理即成功 | 实现前返回 `ERROR_CODE_UNSUPPORTED_FEATURE` |
| B-08 | `my_commit_ref` 未填；hub 向所有订阅者广播同一 room_state header | 填 `my_commit_ref`；hub 按订阅者生成个人视角 header |
| B-09 | `VOID_ROUND` 写入 `RoomArchivedEvent`（归档整个房间），未校验主持人 | 改为只作废本轮（phase→VOIDED，房间保持可开下一轮）并校验 MODERATOR |
| B-10 | G-21 全局急停 | 放宽 `handlers/swarm.go:130` 范围校验以接受 `all_owned_nodes`；Hub 按已认证 principal 解析目标并固化快照、逐节点定向发布（现有广播事件无 owner 会停到别人节点）；`resolveTargetNodes` 加 owner 过滤；`stopRequestDigest` 纳入新字段；共享节点只停调用者自己的 Agent；非 Hub 节点转发 Hub 或将其他目标标 `UNKNOWN` |
| B-11 | 网页 OpKey 使用 `issuer:"web-console"` | 网关以真实 principal 校验/回填；前端改用 `GetCapabilities.principal` |
| B-12 | `nervctl` 对等 | `node list` · `swarm list` · `agent list` · `agent spawn` · `room list` · `proposal list/withdraw` · `peer list` · `op list` · `inbox answer`；同步维护 `ui-core/src/cli-equivalents.ts` |
| B-13 | 提案签署闭环：`Propose` 只给提案人开卡；`DecideCard` 不更新提案，提案卡缺 `targetNode` 停在 DECIDED | `Propose` 按 `required_signers` 逐一开卡；`DecideCard` 原子记签（`signed_by`）并把卡推进到 APPLIED，达到规则即 READY→自动提交 |
| B-14 | `StartAgent` 对远端节点只登记就返回 ACCEPTED | 实现远端派发前返回 `UNSUPPORTED_FEATURE`（或 UNKNOWN + 可查账），绝不假成功 |
| B-15 | 无本地 Runner 的 Hub 上 `ResumeAfterStop` 直接返回 RUNNING | 转发至目标节点；不可达的目标标 `UNKNOWN`，不得报告 RUNNING |
| B-16 | `GetCacheMetrics` 恒为空；`ListCapabilityEvidence` 无 `entries` | 接入真实观测；在此之前前端显示 `—` / `无证据`，不显示 0 |

### 8.3 安全阻断项（网页获得“操纵一切”能力之前必须完成）

| 编号 | 项 | 说明 |
| :-- | :-- | :-- |
| S-01 | **CORS 改为 Origin + Host 双白名单** | `applyCORSHeaders` 当前反射任意 Origin，叠加本地信任身份头，恶意网页可直接操作本机 nervd |
| S-02 | 主控台 `frame-ancestors 'none'` + `X-Frame-Options: DENY` | 防 STOP / Kill 点击劫持（工作区已在推进，需确认覆盖全部主控台响应） |
| S-03 | **服务端 Owner 过滤** | `ListInbox`、`PublishInboxUpdate`（整卡广播）、`ListDelegations`（owner 空 = 全部）、`GetCard`、`ExplainAgent`、`TailScope`、`ReadMessages` 入口补查看者校验；新列表按 principal 裁剪并置 `redacted` |
| S-04 | TCB 独立 origin | §7.3 |
| S-05 | 主监听器签字类 RPC 拒绝浏览器 Origin | §7.3-3 |
| S-06 | WebAuthn origin 与凭据注入接线 | VERIFIED 前置 |

---

## 9. 验收清单

- [ ] 中性灰阶占比 ≥90%；`--signal` 仅出现在“需要你”类元素（grep 使用点审查）；稳态无常驻绿色
- [ ] 令牌对比度经 `contrast-check.mjs` 复核通过；中文最小 12px
- [ ] 反射弧 9 态与 favicon / 标题计数同步；只有真实 `APPLIED` 回执触发合拢
- [ ] 急停：任意页面 ≤2 次交互；长按支持 Space/Enter 且有“输入 STOP”替代；断网可用；结果显示“已请求 / 已确认 / 未知”
- [ ] Chat：先流后快照无丢消息；拉取最新 50 条；结构化 mention 才唤醒；`deferring=false` 不显示倒计时；发送前清草稿；UNKNOWN 自动查账不重发；IME 组字回车不发送
- [ ] L2：跨 Owner / 盲评显示 ISOLATED / MASKED 且不订阅；关闭即中止流；无数据源时不显示假 LIVE
- [ ] Rooms：按钮完全由 `allowed_actions` 驱动；席位匿名只标自己；齐揭同时展开
- [ ] 待批主权卡永不静默截断；其他签字人可通过 `my_card_ids` 找到签字入口
- [ ] 主控台无 `navigator.credentials` / `decideCard` / `signProposal` / `innerHTML`；签字只跳 `{tcb_origin}/tcb/confirm?card_id=`
- [ ] TCB：独立 `tcb.css` 色值写死；`TCBStrictCSP` 未改；构建扫描通过；`dist/console` 与 `dist/tcb` 同级
- [ ] S-01…S-06 全部关闭后再对非 localhost 开放网页写操作
- [ ] 新增 proto 通过 `buf lint && buf breaking --against '.git#ref=16e5d13'`

---

## 附录 A：与 Claude Opus 5.6 联合评审记录

- **调用方式**：本机 `claude` CLI（`claude -p --model claude-opus-5-6 --resume <session>`，返回 `modelUsage` 实测 `claude-opus-5-6`），工作目录为仓库根，工具限定 `Read/Glob/Grep`（禁用 Edit/Write/Bash），未修改任何 `~/.claude*` 配置、未触碰用户既有会话。仅为该进程去除了 harness 注入的 SOCKS 代理环境变量（Claude Code 的 Node 客户端不支持 SOCKS 代理，报 `UnsupportedProxyProtocol`），使其使用用户自身配置的 API 端点。
- **第 1 轮（69 次只读工具调用，逐文件核对源码）**：总评 7.0/10。核心贡献：
  1. 视觉：保留“橙 = 轮到人类”；指出冷暖打架、亮色状态色对比度声明失实、`--isolated` 紫违背自身原则、橙色被 draft_wait / @我 稀释、绿色太吵；砍掉角标与点阵；提出签名时刻“反射弧”及“让位 / 证据刻度 / 因果脊线 / 盲评齐揭”。
  2. 交互：无范围全局急停必被后端拒绝；断网只读误伤 STOP；`ReadMessages` 升序只能拉到最旧 50 条；快照与流之间丢消息；draft_wait 误报；`/steer` 被自己草稿挡住；关闭 L2 反而订阅全部；Room `allowed_actions` 从不填写；其他签字人找不到签字卡；⌘K / mention 消歧与 IME。
  3. 后端：§8.0 三处“满足”实为未接通（DM 读取、Respawn 假成功、脉冲线无数据源）；跨 Owner 泄露清单；v1 / v1alpha1 归属建议。
  4. 安全：路径隔离 ≠ 同源隔离；CORS 反射任意 Origin；主控台缺 `frame-ancestors`；§7.6 自相矛盾；ui-core 单一出口可能把新模块混入 TCB；TCB 默认预选首项。
- **第 2 轮（我方逐条核实其引用的源码行后裁决 A1–A7，并提出 Q1–Q3）**：Opus 交付暖石墨 / 骨白最终令牌（含对比度）、反射弧完整几何与 9 态时序、Command Chat 版式终稿（三栏宽度、消息行四列、LivePreview、MentionToken、draft_wait 行），并给出结论：
  - Q1：收窄主张——G-02 / G-11 移 v1alpha1 `AgentLifecycleService`（追加 `expected_profile_digest` / `effective_plan_digest`），G-10 / G-14 留 v1；
  - Q2：TCB 独立监听端口方案（含“做不到”的诚实边界与 `build.mjs` 同级输出要求）；
  - Q3：`all_owned_nodes` 字段为主、逐节点扇出为降级，界面以“已请求 / 已确认 / 未知”呈现；
  - 反驳我方一处：自由文本回答不得塞进 `DecideCard`，改为独立 `AnswerQuestion` + `CardDecidedEvent.answer_text=17`；并自我更正反向扫描关键字。
- **第 3 轮（终审，29 次只读工具调用，对照当前工作区含 `@architect`/`@gateway-cli` 已落地代码）**：综合 8.6/10（视觉与气质 9.3、交互 8.8、契约 8.8、与源码一致性 7.6），G-21～G-30 字段号经核对**无冲突**。8 条修正已全部并入 v3：提案签署闭环（B-13）、Room 现状更新与 `VOID_ROUND` 归档整房问题（B-08/B-09、状态图补 `VOIDED→COMMITTING`）、急停扇出只限“我的全部节点”且逐节点独立 op_id、远端 StartAgent / Hub Resume / 空开销等假成功（B-14～B-16）、反射弧缺口 `stroke-dashoffset` 居中公式、TCB 子路径 import 列入 §7.4、主控台 CSP“须改为”（去 `'unsafe-inline'`、加 `blob:`）、阶段依赖补全；另补 G-22 互斥规则与 G-29 迁移成本说明。结论：视觉与交互可定稿，W-A 纯前端可立即开工；B-13/B-09/B-10/B-14 修复前不开放提案签署、作废本轮、急停扇出与远端拉起。
- **分歧与裁决**：双方在“橙色语义、诚实优先、共看分控、TCB 不可妥协”上完全一致；我方采纳 Opus 全部视觉修正；Opus 采纳我方“TCB 只改纯 CSS、逻辑级建议单列待 coordinator 批准”的授权边界处理。
