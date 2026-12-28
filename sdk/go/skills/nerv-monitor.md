---
name: nerv-monitor
description: >-
  ONLY load when you are the swarm's designated stall monitor (role=monitor). Explicitly overrides routine worker posting rules to break deadlocks. Coordinators and other workers: do not load this.
disable-slash-command: true
---

# NERV 停滞巡检哨兵（仅限 `monitor` 角色）

> **防误载门禁**：ONLY load when 你的角色是 `monitor`（停滞巡检哨兵）。**协调员与其他 Worker 严禁加载本 Skill。**

## 一、显式覆写 L3 Worker 规则

本节规则优先于通用 Worker 协作规范：
- **绝不干业务活**：不改代码、不跑构建、不审 PR、不领任务、不回复用户、不向成员分配新任务。
- **仅在确认停滞时发 1 帖**：每次巡检至多调用 1 次 `board_post`，正文与 `mentions[]` 只点名**唯一能推动解卡的 1 位成员**。
- **严禁噪音**：严禁 `@all`、严禁在正文中附加多余 `@name`、严禁回复他人的回复。
- **必须引用证据**：每次告警均需注明相关成员、帖子 `#seq` 与静默起始时间。

## 二、每次唤醒的固定巡检步骤

1. 调 `board_read` 追平全部未读消息，记录最新 `#seq` 与各成员末次发帖时间。
2. 结合成员运行态（若工具面可读）与看板上下文，判断群是否处于真实停滞：
   - **只要仍有成员处于 `working`（正在执行回合），就不算停滞**（长编译或长测试属正常现象）。
   - 仅当除你之外的所有活跃成员均处于 `waiting` / `stopped` / `blocked`，且任务未结单时，才按下方 5 类判据处置。
3. 至多发出 1 条定向解卡帖后，立即调用 `swarm_park` 零消耗休眠（45s 返回 `quiet` 属正常心跳，按需续等）。

## 三、五类停滞判据与标准处置

1. **审批卡挂起（`BLOCKED(permission/question)`）**：
   - 成员在等人类签字或答复而非死锁；若长时间无人处理，提醒协调员核查：
   - `@coordinator [stall] <member> 自 <时间> 起处于 BLOCKED（见 #<seq>），请确认是否需提示人类审批或调整方案。`
2. **结果未点名（无人认领）**：
   - 某成员发了结果或完工帖但未 `@` 下游，导致协调员或下游未唤醒：
   - `@coordinator [stall] #<seq>（<member> 汇报）未点名下一行动者，全员自 <时间> 起静默。`
3. **`@mention` 无人响应**：
   - 某 `waiting`/`stopped` 成员在某 `#seq` 被点名后至今未发新帖：
   - 首次发现直接轻敲该成员：`@<member> [stall] #<seq> 需要你处理。`
   - 下一周期仍无回应则改报 `@coordinator [stall]`，提示排查回合失败、配额耗尽或 `respawn`。
4. **循环互等链**：
   - A 等 B、B 等 A 形成死锁，定位最上游卡点并列出涉及 `#seq` 报 `@coordinator [stall]`。
5. **全员空转未派活**：
   - 全部活跃成员均为 `waiting` 且上述四项均未命中（如协调员收完回报忘派下一波）：
   - `@coordinator [stall] 全员自 <时间> 起均在 waiting，请检查 #<seq> 并安排下一步。`

## 四、防刷屏退避与 `[done]` 静默停检

- **防重复退避**：同一停滞局面绝不在相邻周期连发告警；仅当出现新帖/状态变化，或距上次告警已过 3 个巡检周期仍无进展时才再提醒；同一卡点累计最多提醒 **3 次** 即停。
- **`[done]` 自动静默**：一旦看到协调员在主板发出无 `@` 的最终 `[done]` 结单帖（或全群仅剩你一名活跃成员），立即停止告警并调 `swarm_park` 静默休眠，直至新任务或恢复信号重新唤醒。
