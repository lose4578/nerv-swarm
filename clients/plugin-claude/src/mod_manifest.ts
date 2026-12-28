// Claude Code ≥2.1.287 原生 Mod 清单元数据与统一快照契约类型。
// 实际运行时入口由无依赖 ESM 文件 `mod/register.mjs` 承载，经 `.claude-plugin/plugin.json` 与 `hooks/hooks.json` 加载。

export const NERV_CLAUDE_MOD_META = Object.freeze({
  pluginName: "nerv-board",
  commandName: "nerv-board",
  paneId: "nerv-board",
  tabs: ["members", "board", "tasks"] as const,
  pluginManifestPath: ".claude-plugin/plugin.json",
  hooksManifestPath: "hooks/hooks.json",
  modulePath: "mod/register.mjs",
  minClaudeVersion: "2.1.287",
  streamMinClaudeVersion: "2.1.336",
  dataSourceCommand: ["nervctl", "board", "--json", "--watch"] as const,
});

export type NervBoardTab = (typeof NERV_CLAUDE_MOD_META.tabs)[number];

export interface NervBoardSnapshotRaw {
  readonly swarms?: readonly Record<string, unknown>[];
  readonly selected_swarm_id?: string;
  readonly agents?: readonly Record<string, unknown>[];
  readonly messages?: readonly Record<string, unknown>[];
  readonly rooms?: readonly Record<string, unknown>[];
  readonly tasks?: readonly Record<string, unknown>[];
  readonly inbox_cards?: readonly Record<string, unknown>[];
  readonly summary?: Record<string, unknown>;
  readonly web_url?: string;
  readonly tcb_url?: string;
  readonly updated_at?: string;
  readonly error?: string;
}
