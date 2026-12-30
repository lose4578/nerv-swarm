// Nerv macOS 桌面端极薄外壳（Desktop Shell）：
// 1. 顶部原生连接条：状态灯 + 端点输入框 + 自动发现按钮 + 可选 Bearer Token 抽屉 + 切换/重连按钮 + 停止当前蜂群按钮；
// 2. 主体工作区 100% 内嵌 @nerv/web-console/console-app（embeddedInDesktop: true）；
// 3. 切换端点或更新 Token 时原子 dispose() 旧控制台（关闭旧 SSE）并重建新实例，单调代次防乱序分裂；
// 4. 启动时优先注册托盘与外部端点变更监听，响应 refresh / stop-swarm 动作；零 innerHTML、零 inline style。

import { createNervClient, type NervClient } from "@nerv/api-client";
import {
  mountConsoleApp,
  type ConsoleAppHandle,
  type ConsoleAppMountOptions,
} from "@nerv/web-console/console-app";
import { clearChildren, el } from "./dom";
import {
  createDesktopBridge,
  DEFAULT_LOCAL_ENDPOINT,
  isTauriRuntime,
  listenEndpointChanged,
  listenTrayAction,
  type DaemonProbeResult,
  type DesktopStatus,
  type StopSwarmResult,
} from "./tauri-ipc";

export { DEFAULT_LOCAL_ENDPOINT } from "./tauri-ipc";

type StatusTone = "neutral" | "ok" | "warn" | "danger";

export interface DesktopShellOptions {
  readonly root?: HTMLElement;
  readonly initialEndpoint?: string;
  readonly initialToken?: string;
  readonly disableStreams?: boolean;
  readonly fetch?: typeof globalThis.fetch;
  readonly createClient?: (baseUrl: string, token: string) => NervClient;
}

export interface DesktopShellHandle {
  readonly getEndpoint: () => string;
  readonly getToken: () => string;
  readonly getEpoch: () => number;
  readonly getConsoleHandle: () => ConsoleAppHandle | undefined;
  readonly discoverEndpoint: () => Promise<string>;
  readonly switchEndpoint: (nextUrl: string, nextToken?: string) => Promise<boolean>;
  readonly setAuthToken: (nextToken: string) => Promise<boolean>;
  readonly probeEndpoint: (targetUrl?: string) => Promise<DaemonProbeResult>;
  readonly stopActiveSwarm: () => Promise<StopSwarmResult | null>;
  readonly dispose: () => void;
}

function trimEndpoint(raw: string): string {
  return raw.trim().replace(/\/+$/, "");
}

function canMountWebConsole(): boolean {
  return (
    typeof window !== "undefined" &&
    typeof document !== "undefined" &&
    typeof document.createElementNS === "function" &&
    Boolean(document.documentElement)
  );
}

/** 挂载 Nerv Desktop 极薄外壳并内嵌 @nerv/web-console 全量工作区。 */
export async function mountDesktopShell(
  opts: DesktopShellOptions = {},
): Promise<DesktopShellHandle | undefined> {
  const root = opts.root ?? document.getElementById("app-root");
  if (!root) return undefined;

  const bridge = createDesktopBridge({
    defaultEndpoint: opts.initialEndpoint || DEFAULT_LOCAL_ENDPOINT,
    fetch: opts.fetch,
  });

  let disposed = false;
  let switchEpoch = 0;
  let currentEndpoint = trimEndpoint(opts.initialEndpoint || DEFAULT_LOCAL_ENDPOINT);
  let currentToken = (opts.initialToken || "").trim();
  let pendingSwitchUrl: string | null = null;
  let tokenPanelOpen = false;
  let desktopStatus: DesktopStatus | undefined;
  let activeConsole: ConsoleAppHandle | undefined;
  let unlistenTray: (() => void) | null = null;
  let unlistenEndpoint: (() => void) | null = null;

  // 状态灯与状态文案
  const statusDot = el("span", { class: "desktop-status-dot", "aria-hidden": "true" });
  const statusText = el("span", { "data-desktop-status": "true" }, "正在探测本机 nerv-swarm…");
  const statusPill = el(
    "span",
    { class: "desktop-status-pill tone-neutral", role: "status", "data-desktop-status-pill": "true" },
    statusDot,
    statusText,
  );

  const endpointInput = el("input", {
    class: "input mono desktop-endpoint-input",
    type: "text",
    value: currentEndpoint,
    placeholder: `nerv-swarm 地址（默认 ${DEFAULT_LOCAL_ENDPOINT}）`,
    "aria-label": "nerv-swarm 端点地址",
    "data-desktop-endpoint-input": "true",
  }) as HTMLInputElement;
  endpointInput.value = currentEndpoint;

  const tokenInput = el("input", {
    class: "input mono desktop-token-input",
    type: "password",
    value: currentToken,
    placeholder: "可选 Bearer Token（留空免认证直连）",
    "aria-label": "Bearer Token",
    "data-desktop-token-input": "true",
  }) as HTMLInputElement;
  tokenInput.value = currentToken;

  const tokenToggleBtn = el(
    "button",
    { type: "button", class: "btn btn-sm", "data-desktop-token-toggle": "true" },
    currentToken ? "Token ●" : "Token",
  );

  const tokenPanel = el("section", {
    class: "desktop-token-panel hidden",
    "data-desktop-token-panel": "true",
  });

  const consoleHost = el("div", {
    class: "desktop-console-host",
    "data-desktop-console-host": "true",
  });

  const setStatus = (msg: string, tone: StatusTone = "neutral") => {
    statusText.textContent = msg;
    statusPill.setAttribute("class", `desktop-status-pill tone-${tone}`);
  };

  const syncTokenButtonLabel = () => {
    tokenToggleBtn.textContent = currentToken ? "Token ●" : "Token";
  };

  const remountConsole = (targetEndpoint: string, targetToken: string) => {
    const prev = activeConsole;
    activeConsole = undefined;
    prev?.dispose();
    clearChildren(consoleHost);
    if (disposed || !canMountWebConsole()) return;

    const customClient: NervClient | undefined = opts.createClient
      ? opts.createClient(targetEndpoint, targetToken)
      : opts.fetch
        ? createNervClient({
            baseUrl: targetEndpoint,
            token: targetToken || undefined,
            fetch: opts.fetch,
          })
        : undefined;

    const mountOpts: ConsoleAppMountOptions = {
      root: consoleHost,
      baseUrl: targetEndpoint,
      token: targetToken,
      client: customClient,
      disableStreams: opts.disableStreams,
      embeddedInDesktop: true,
    };
    activeConsole = mountConsoleApp(mountOpts);
  };

  const probeEndpoint = async (
    target = currentEndpoint,
    expectedEpoch = switchEpoch,
  ): Promise<DaemonProbeResult> => {
    const res = await bridge.probeDaemon(target, currentToken || undefined);
    if (disposed || expectedEpoch !== switchEpoch) {
      return res;
    }
    if (res.reachable && !res.error) {
      const ver = res.version || "vNext";
      const node = res.node_id || "local";
      setStatus(
        `${ver} · ${node} · ${res.active_swarms}/${res.total_swarms} swarms · ${res.latency_ms}ms`,
        "ok",
      );
    } else if (res.reachable && res.error) {
      setStatus(`${res.endpoint_url} · ${res.error}`, "warn");
    } else {
      setStatus(
        `未连通 ${res.endpoint_url}：${res.error || "unreachable"}`,
        "danger",
      );
    }
    return res;
  };

  const switchEndpoint = async (
    rawNextUrl: string,
    nextToken?: string,
  ): Promise<boolean> => {
    const normalized = trimEndpoint(rawNextUrl);
    if (!normalized) {
      setStatus("端点地址不能为空", "warn");
      return false;
    }

    const myEpoch = ++switchEpoch;
    pendingSwitchUrl = normalized;
    let committedUrl = normalized;

    try {
      const committed = await bridge.configureEndpoint(normalized, myEpoch);
      if (disposed || myEpoch !== switchEpoch) return false;
      committedUrl = trimEndpoint(committed.endpoint_url) || normalized;
      if (committed.endpoint_epoch > switchEpoch) {
        switchEpoch = committed.endpoint_epoch;
      }
      if (desktopStatus) {
        desktopStatus = { ...desktopStatus, endpoint: committed };
      }
    } catch (err) {
      if (!disposed && myEpoch === switchEpoch) {
        setStatus(
          `切换端点失败：${err instanceof Error ? err.message : String(err)}`,
          "danger",
        );
      }
      return false;
    } finally {
      if (pendingSwitchUrl === normalized) {
        pendingSwitchUrl = null;
      }
    }

    if (disposed || myEpoch !== switchEpoch) return false;

    currentEndpoint = committedUrl;
    endpointInput.value = committedUrl;
    if (nextToken !== undefined) {
      currentToken = nextToken.trim();
      tokenInput.value = currentToken;
      syncTokenButtonLabel();
    }

    remountConsole(currentEndpoint, currentToken);
    setStatus(`正在连接 ${currentEndpoint}…`, "neutral");
    await probeEndpoint(currentEndpoint, switchEpoch);
    return true;
  };

  const setAuthToken = async (rawToken: string): Promise<boolean> => {
    if (disposed) return false;
    currentToken = rawToken.trim();
    tokenInput.value = currentToken;
    syncTokenButtonLabel();
    remountConsole(currentEndpoint, currentToken);
    await probeEndpoint(currentEndpoint, switchEpoch);
    return true;
  };

  const discoverEndpoint = async (): Promise<string> => {
    try {
      const found = await bridge.discoverLocalEndpoint();
      const target = trimEndpoint(found.endpoint_url) || DEFAULT_LOCAL_ENDPOINT;
      endpointInput.value = target;
      if (target !== currentEndpoint) {
        await switchEndpoint(target);
      } else {
        await probeEndpoint(target, switchEpoch);
      }
      return target;
    } catch (err) {
      setStatus(
        `自动发现失败：${err instanceof Error ? err.message : String(err)}`,
        "danger",
      );
      return currentEndpoint;
    }
  };

  const stopActiveSwarm = async (): Promise<StopSwarmResult | null> => {
    const swarmId = activeConsole?.getActiveSwarmId()?.trim();
    if (!swarmId) {
      setStatus("当前未选中可停止的活跃蜂群", "warn");
      return null;
    }
    setStatus(`正在停止蜂群 ${swarmId}…`, "warn");
    try {
      const res = await bridge.stopSwarm(swarmId, currentToken || undefined);
      setStatus(
        `已停止蜂群 ${res.title || res.swarm_id} (${res.status})`,
        "ok",
      );
      await activeConsole?.refreshAll();
      await probeEndpoint(currentEndpoint, switchEpoch);
      return res;
    } catch (err) {
      setStatus(
        `停止蜂群失败：${err instanceof Error ? err.message : String(err)}`,
        "danger",
      );
      return null;
    }
  };

  // 可选 Bearer Token 折叠栏
  const applyTokenBtn = el(
    "button",
    { type: "submit", class: "btn btn-primary btn-sm", "data-desktop-token-apply": "true" },
    "应用 Token",
  );
  const clearTokenBtn = el(
    "button",
    { type: "button", class: "btn btn-ghost btn-sm", "data-desktop-token-clear": "true" },
    "清除",
  );
  clearTokenBtn.addEventListener("click", () => {
    tokenInput.value = "";
    void setAuthToken("");
  });
  const tokenForm = el(
    "form",
    { class: "desktop-bar-group", "data-desktop-token-form": "true" },
    el("span", { class: "caps" }, "BEARER TOKEN"),
    tokenInput,
    applyTokenBtn,
    clearTokenBtn,
  );
  tokenForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void setAuthToken(tokenInput.value);
  });
  tokenPanel.appendChild(tokenForm);

  // 顶部原生连接条
  const connectBtn = el(
    "button",
    { type: "submit", class: "btn btn-primary btn-sm", "data-desktop-connect": "true" },
    "切换 / 重连",
  );
  const discoverBtn = el(
    "button",
    { type: "button", class: "btn btn-sm", "data-desktop-discover": "true" },
    "自动发现",
  );
  discoverBtn.addEventListener("click", () => {
    void discoverEndpoint();
  });

  const endpointForm = el(
    "form",
    { class: "desktop-bar-group", "data-desktop-endpoint-form": "true" },
    el("span", { class: "desktop-brand-badge" }, "DESKTOP"),
    endpointInput,
    connectBtn,
    discoverBtn,
  );
  endpointForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void switchEndpoint(endpointInput.value);
  });

  tokenToggleBtn.addEventListener("click", () => {
    tokenPanelOpen = !tokenPanelOpen;
    tokenPanel.setAttribute(
      "class",
      tokenPanelOpen ? "desktop-token-panel" : "desktop-token-panel hidden",
    );
  });

  const stopSwarmBtn = el(
    "button",
    { type: "button", class: "btn btn-danger btn-sm", "data-desktop-stop-swarm": "true" },
    "停止当前蜂群",
  );
  stopSwarmBtn.addEventListener("click", () => {
    void stopActiveSwarm();
  });

  const topbar = el(
    "header",
    { class: "desktop-bar" },
    endpointForm,
    el("div", { class: "desktop-bar-group" }, statusPill, tokenToggleBtn, stopSwarmBtn),
  );

  const shell = el("div", { class: "desktop-shell" }, topbar, tokenPanel, consoleHost);
  clearChildren(root);
  root.appendChild(shell);

  // 1. 先注册原生托盘与外部端点变更监听，绝不被后续探活或状态拉取阻塞
  unlistenTray = await listenTrayAction((action) => {
    if (disposed) return;
    if (action === "refresh") {
      void activeConsole?.refreshAll();
      void probeEndpoint(currentEndpoint, switchEpoch);
    } else if (action === "stop-swarm") {
      void stopActiveSwarm();
    }
  });

  unlistenEndpoint = await listenEndpointChanged((nextUrl) => {
    if (disposed) return;
    const normalized = trimEndpoint(nextUrl);
    if (!normalized || normalized === currentEndpoint || normalized === pendingSwitchUrl) {
      return;
    }
    switchEpoch += 1;
    currentEndpoint = normalized;
    endpointInput.value = normalized;
    remountConsole(normalized, currentToken);
    void probeEndpoint(normalized, switchEpoch);
  });

  // 2. 同步桌面状态与自动发现本机 nerv-swarm 端点
  let nativeCurrentUrl = "";
  if (isTauriRuntime()) {
    try {
      desktopStatus = await bridge.getDesktopStatus();
      nativeCurrentUrl = trimEndpoint(desktopStatus.endpoint.endpoint_url);
      if (desktopStatus.endpoint.endpoint_epoch > switchEpoch) {
        switchEpoch = desktopStatus.endpoint.endpoint_epoch;
      }
    } catch {
      // 不阻断主界面挂载
    }
  }

  let startupEndpoint = trimEndpoint(opts.initialEndpoint || "");
  if (!startupEndpoint) {
    try {
      const discovered = await bridge.discoverLocalEndpoint();
      startupEndpoint = trimEndpoint(discovered.endpoint_url);
    } catch {
      startupEndpoint = "";
    }
  }
  if (!startupEndpoint) {
    startupEndpoint = nativeCurrentUrl || DEFAULT_LOCAL_ENDPOINT;
  }

  currentEndpoint = startupEndpoint;
  endpointInput.value = currentEndpoint;

  // 若初始发现地址与 Rust 侧当前端点不一致，同步给原生端以防 stop_swarm 错位
  if (isTauriRuntime() && nativeCurrentUrl && currentEndpoint !== nativeCurrentUrl) {
    const syncEpoch = ++switchEpoch;
    pendingSwitchUrl = currentEndpoint;
    try {
      const synced = await bridge.configureEndpoint(currentEndpoint, syncEpoch);
      currentEndpoint = trimEndpoint(synced.endpoint_url) || currentEndpoint;
      endpointInput.value = currentEndpoint;
      if (synced.endpoint_epoch > switchEpoch) {
        switchEpoch = synced.endpoint_epoch;
      }
    } catch {
      // 保留当前端点继续挂载
    } finally {
      pendingSwitchUrl = null;
    }
  }

  // 3. 挂载内嵌主控台并探活
  remountConsole(currentEndpoint, currentToken);
  await probeEndpoint(currentEndpoint, switchEpoch);

  return {
    getEndpoint: () => currentEndpoint,
    getToken: () => currentToken,
    getEpoch: () => switchEpoch,
    getConsoleHandle: () => activeConsole,
    discoverEndpoint,
    switchEndpoint,
    setAuthToken,
    probeEndpoint: (targetUrl?: string) =>
      probeEndpoint(targetUrl ?? currentEndpoint, switchEpoch),
    stopActiveSwarm,
    dispose: () => {
      if (disposed) return;
      disposed = true;
      unlistenTray?.();
      unlistenEndpoint?.();
      activeConsole?.dispose();
      activeConsole = undefined;
    },
  };
}
