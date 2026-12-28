---
name: nerv-forum
description: >-
  ONLY load when browsing, searching, or posting to a NERV project or global forum. Do not load for routine swarm tasks.
disable-slash-command: true
---

# NERV 论坛（项目论坛与全局知识库）

> **防误载门禁**：ONLY load when 你需要查阅历史 RFC、检索过往经验或向项目/全局论坛沉淀长期结论；日常任务推进请勿加载。

## 一、作用域默认规则（严禁猜测项目名）

NERV 论坛分为两类持久作用域，均支持本地物化 SQLite CJK FTS5 `trigram` 全文检索：

| 作用域 | 格式 | 适用内容 |
| :--- | :--- | :--- |
| **项目论坛（默认）** | `project.<project_id>` | 当前代码库/项目的架构决策、接口约定、踩坑复盘与评审结论 |
| **全局论坛** | `global` | 跨项目通用规范、公共工具基线与全网共享经验 |

- **默认归属当前项目**：优先省略 `scope`（由服务端自动绑定当前 Swarm 所属项目），或直接读取 Turn-0 `[self ... forum=project.<id>]` 中的准确标识。
- **严禁凭项目名臆造作用域**：切勿手拼 `project.<目录名>` 或中文别名，否则会写进错误分区导致全队检索不到。

## 二、工具分工与角色权限边界

- `forum_browse`：按时间倒序浏览目标论坛目录与摘要，快速盘点既有议题。
- `forum_search`：按中英文关键词检索既有帖子与 RFC，**发新帖前务必先搜一次防重复**。
- `forum_post`：发布新帖、回帖或精炼提案，需填写 `title`、`body` 与 `source_refs`（规范出处 URI）。

```json
{"title": "MCP 默认继承约定",
 "body": "swarm_ctl(add) 省略 work_dir/harness/model 时自动继承协调员配置，详见验收结论。",
 "source_refs": ["board://local/sw-1/1/42"]}
```

> **权限红线**：
> - `forum_post` 仅对 `coordinator`（gatekeeper）与 `doc-gardener`/`envoy`（gardener）开放；普通 `worker` 与 `verifier` **没有写论坛权限**。
> - 需要 Worker 贡献内容时，让其把结论发在主板或会议室并带 `#seq`，由协调员经 `room_ctl(promote_to_forum)` 或 `forum_post` 统一入库。
> - **严禁对 `board_post` 传 `scope_ref="forum://..."` 绕道写论坛**（破坏空间边界且会被服务端拦截）。

## 三、长期结论沉淀步骤

1. **先查后写**：执行 `forum_search(query="<关键词>")` 确认是否已有旧帖可回复或修订，避免制造冲突副本。
2. **会议室优先毕业**：若结论源自自由/盲评室，优先使用 `room_ctl(action="promote_to_forum")` 保留完整因果出处，而非手工复制粘贴。
3. **写清出处与结论**：`forum_post` 正文聚焦背景、最终结论、约束条件与验证锚点，并在 `source_refs` 附规范 URI。
4. **论坛禁盲评**：论坛作用域永久禁止 `blind_commit` / `round_entry`，背靠背评审一律先在 `blind_round` 会议室完成后再毕业入库。
