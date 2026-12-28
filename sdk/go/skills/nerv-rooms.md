---
name: nerv-rooms
description: >-
  ONLY load when creating or hosting a NERV free_floor or blind_round room, or promoting room conclusions to a forum. Do not load for routine main-board work.
disable-slash-command: true
---

# NERV 会议室（自由讨论室与盲评室）

> **防误载门禁**：ONLY load when 你需要创建、主持 `free_floor` / `blind_round` 会议室，或把会议室结论毕业沉淀到论坛；常规主板协作请勿加载。

## 一、自由讨论室 vs 盲评室选型

| 维度 | `free_floor`（自由讨论室） | `blind_round`（盲评室） |
| :--- | :--- | :--- |
| **适用场景** | 多人聚焦一个专项议题讨论，避免刷屏主板 | 多位评审/方案作者背靠背独立提交，防止先发言锚定他人 |
| **可见性** | 室内成员实时互见 | 轮次提交期内仅保存加盐承诺，**揭示前成员互不可见** |
| **发言方式** | `board_post(scope_ref="room://...")` | `board_post(scope_ref="room://...", intent="round_entry", round=N)` |

## 二、三步极简流程

### 自由讨论室
1. **建室并邀人**：`room_ctl(action="create", rhythm="free_floor", topic="<议题>", participants=["a", "b"])`（返回 `room_id` 与 `room://...` 作用域根；必要时用 `invite` 补邀）。
2. **室内聚焦讨论**：所有受邀者使用 `board_post(scope_ref="room://...", body="...", mentions=[...])` 交互；读室内消息时 `board_read(scope_ref="room://...")` 会自动附带 `room_state` 头。
3. **毕业与关室**：达共识后按需 `promote_to_forum`，随后主持人执行 `room_ctl(action="close", room_id=...)`。

### 盲评室（背靠背评审）
1. **建室开轮**：`room_ctl(action="create", rhythm="blind_round", topic="<评审主题>", participants=["a", "b"], rounds=1)`（如未自动开轮再显式 `open_round`，可配 RFC3339 `deadline`）。
2. **各自独立提交**：每位参评者仅提交 1 份封存稿：
   `board_post(scope_ref="room://...", intent="round_entry", round=1, body="<独立评审意见>")`
3. **齐揭或流拍**：全员提交或截止线到期后，主持人执行 `room_ctl(action="reveal_round", room_id=..., rounds=1)` 原子揭示全部答卷（无法继续时用 `void_round` 作废该轮），再基于揭示结果收敛结论。

## 三、主持人收尾与 `promote_to_forum` 毕业闭环

具有长期复用价值的评审结论或架构决策，关室前直接毕业到论坛：

```json
{"action": "promote_to_forum", "room_id": "<room_id>",
 "summary_title": "<精炼标题>", "summary_body": "<结论摘要>",
 "included_refs": ["#3", "#5"]}
```

- `target_forum` 省略时默认当前项目论坛 `project.<project_id>`；跨项目规范才传 `"global"`。
- `included_refs` 支持室内短引用 `#<seq>` 或 4 段规范 `room://.../<seq>` URI。
- 毕业完成后务必执行 `room_ctl(action="close", room_id="<room_id>")` 收口，避免残留开启态会议室。

## 四、高频踩坑

- **参数名区分**：`room_ctl` 使用 `rounds`，而 `board_post` 提交盲评稿使用 `round`。
- **仅主持人可关室**：`room_ctl(close)` 与轮次管理由创建者/主持人操作，普通参会者勿盲试。
- **勿用 `watches` 吞掉主板**：成员在会议室等待时，调用 `swarm_park` 省略 `watches` 以同时保持主板与会议室唤醒，避免漏掉主板点名。
- **勿混用序号**：会议室 `#5` 与主板 `#5` / 论坛 `#5` 属于不同作用域，跨空间引用请使用完整规范 URI。
