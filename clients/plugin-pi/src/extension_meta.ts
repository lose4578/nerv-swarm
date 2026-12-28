// Pi (`@earendil-works/pi-coding-agent`) 原生 Extension 浮层插件元数据与统一快照契约类型。
// 实际运行时入口由无依赖 ESM 文件 `extension/index.mjs`（`export default function nervPiExtension(pi)`）承载。

export const NERV_PI_EXTENSION_META = Object.freeze({
  packageName: "@nerv/plugin-pi",
  hostPackage: "@earendil-works/pi-coding-agent",
  entryPath: "extension/index.mjs",
  shortcut: "alt+n",
  command: "nerv-board",
  statusKey: "nerv",
  widgetKey: "nerv",
  widgetPlacement: "aboveEditor" as const,
  overlayOptions: Object.freeze({
    width: "85%",
    anchor: "center" as const,
  }),
  tabs: ["members", "board", "tasks"] as const,
  dataSourceCommand: ["nervctl", "board", "--json", "--watch"] as const,
});

export type NervPiBoardTab = (typeof NERV_PI_EXTENSION_META.tabs)[number];

export interface NervPiBoardSnapshotRaw {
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
