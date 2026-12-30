// @nerv/app-tauri 公共导出入口：仅暴露精简桌面外壳、Tauri v2 IPC 封装与零注入 DOM 工具。

export {
  DEFAULT_LOCAL_ENDPOINT,
  mountDesktopShell,
  type DesktopShellHandle,
  type DesktopShellOptions,
} from "./desktop-shell";

export {
  createDesktopBridge,
  invokeTauri,
  isTauriRuntime,
  listenEndpointChanged,
  listenTrayAction,
  normalizeEndpointUrl,
  tauriCommands,
  type DaemonProbeResult,
  type DesktopBridge,
  type DesktopStatus,
  type DiscoveredEndpoint,
  type EndpointStatus,
  type StopSwarmResult,
  type TauriGlobalBridge,
} from "./tauri-ipc";

export { clearChildren, el, type DomChild } from "./dom";
