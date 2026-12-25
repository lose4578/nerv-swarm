# nerv

分布式多节点、多蜂群、跨 Harness 的 Agent 神经系统（Go + TypeScript，Apache 2.0）。

- 单一多角色守护进程：`nervd hub | node | standalone | holder | connect`（`cmd/nervhub` 为 `nervd hub` 的极薄别名）。
- 命令行入口：`nervctl`（Wave 1 黄金四命令：`up` / `swarm start` / `chat` / `room start`）。
- 架构与施工规范位于 `docs/nerv-v3.2.1-package/`；在晋升外部适配契约与锁定 Gate W0 原生契约前，须严格执行 Pre-Wave-0 实机探针与卫生铁律。

## 常用构建命令

```bash
make proto          # 执行 buf lint 与 buf generate
make test-go        # 运行 Go 单元测试
make typecheck-ts   # 校验 TypeScript SDK 类型
```
