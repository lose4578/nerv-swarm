// Nerv 桌面端极薄外壳（Desktop Shell）：
// - 顶部原生连接栏：端点输入/切换、探活、Keychain Ed25519 密钥快捷抽屉、拉起物理隔离 TCB 窗口；
// - 主体工作区 100% 复用 @nerv/web-console 的 mountConsoleApp（全部 8 大视图）；
// - 切端点时联动原生 configureEndpoint（关闭旧权威 TCB 窗）并原子销毁重建主控台实例；
// - 原生托盘监听器在首屏初始化前立即注册，确保 Keychain 锁定或网络挂起时托盘 Emergency STOP 仍立即可用。

import { createNervClients, type NervClients } from "@nerv/sdk-ts";
import { createV1Alpha1Clients, type NervV1Alpha1Clients } from "@nerv/sdk-ts/v1alpha1";
import { detectLocalTrustOnly } from "@nerv/ui-core";
import {
  mountConsoleApp,
  type ConsoleAppMountOptions,
} from "@nerv/web-console/console-app";
import { clearChildren, el } from "./dom";
import { resolveTrayStopTarget } from "./session";
import {
  isTauriRuntime,
  listenEndpointChanged,
  listenTrayAction,
  tauriCommands,
  type DesktopStatus,
  type EmergencyStopTarget,
  type EndpointStatus,
  type EnrolledDeviceInfo,
} from "./tauri-ipc";

export const DEFAULT_LOCAL_HUB = "http://127.0.0.1:7420";
export const DEFAULT_LOCAL_NODE = "http://127.0.0.1:7421";

export interface DesktopShellOptions {
  readonly root?: HTMLElement;
  readonly initialEndpoint?: string;
  readonly disableStreams?: boolean;
  readonly createClients?: (baseUrl: string) => NervClients;
  readonly createV1Alpha1?: (clients: NervClients) => NervV1Alpha1Clients;
}

export interface DesktopShellHandle {
  readonly getEndpoint: () => string;
  readonly getEpoch: () => number;
  readonly getConsoleHandle: () => ReturnType<typeof mountConsoleApp>;
  readonly switchEndpoint: (nextUrl: string) => Promise<boolean>;
  readonly destroy: () => void;
}

function normalizeEndpoint(raw: string): string {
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

/** 挂载极薄桌面外壳，主体直接复用 @nerv/web-console 全部工作区。 */
export async function mountDesktopShell(
  opts: DesktopShellOptions = {},
): Promise<DesktopShellHandle | undefined> {
  const root = opts.root ?? document.getElementById("app-root");
  if (!root) return undefined;

  let disposed = false;
  let switchEpoch = 0;
  let currentEndpoint = normalizeEndpoint(opts.initialEndpoint || DEFAULT_LOCAL_HUB);
  let desktopStatus: DesktopStatus | undefined;
  let currentEndpointStatus: EndpointStatus | undefined;
  let enrolledDevices: readonly EnrolledDeviceInfo[] = [];
  let keychainOpen = false;
  let activeConsole: ReturnType<typeof mountConsoleApp> | undefined;
  let unlistenTray: (() => void) | null = null;
  let unlistenEndpoint: (() => void) | null = null;

  const statusPill = el(
    "span",
    { class: "desktop-status-pill", role: "status", "data-desktop-status": "true" },
    "正在初始化桌面端…",
  );
  const endpointInput = el("input", {
    class: "input mono desktop-endpoint-input",
    type: "text",
    value: currentEndpoint,
    placeholder: "输入 nervd/Hub 地址（例如 http://127.0.0.1:7420）",
    "data-desktop-endpoint-input": "true",
  }) as HTMLInputElement;

  const remoteHintSlot = el("span", { class: "inline-bar" });
  const keychainPanel = el("section", {
    class: "desktop-keychain-panel hidden",
    "data-desktop-keychain-panel": "true",
  });
  const keychainDevicesSlot = el("div", { class: "form-stack" });
  const consoleHost = el("div", {
    class: "desktop-console-host",
    "data-desktop-console-host": "true",
  });

  const setStatus = (msg: string) => {
    statusPill.textContent = msg;
  };

  const describePresenceBadge = (): string => {
    const matched =
      currentEndpointStatus &&
      normalizeEndpoint(currentEndpointStatus.endpointUrl) === currentEndpoint
        ? currentEndpointStatus
        : undefined;
    if (matched) return `${matched.mode} · ${matched.recommendedPresenceTier}`;
    const local = detectLocalTrustOnly(currentEndpoint, false);
    if (!local) return "remote-hub · VERIFIED";
    return enrolledDevices.length > 0 ? "local · DEVICE_BOUND" : "local · LOCAL_TRUST_ONLY";
  };

  const remountConsole = (targetEndpoint: string) => {
    activeConsole?.destroy();
    activeConsole = undefined;
    clearChildren(consoleHost);
    if (disposed || !canMountWebConsole()) return;

    const clients = opts.createClients
      ? opts.createClients(targetEndpoint)
      : createNervClients({ baseUrl: targetEndpoint });
    const v1alpha1 = opts.createV1Alpha1
      ? opts.createV1Alpha1(clients)
      : createV1Alpha1Clients(clients.transport);

    const mountOpts: ConsoleAppMountOptions = {
      origin: targetEndpoint,
      clients,
      v1alpha1,
      disableStreams: opts.disableStreams,
      embedded: true,
      useMemoryRouter: true,
      initialPath: "/overview",
    };
    activeConsole = mountConsoleApp(consoleHost, mountOpts);
  };

  const renderRemoteHintButton = () => {
    clearChildren(remoteHintSlot);
    const hint = desktopStatus?.remoteHubHint?.trim() || "";
    if (!hint) return;
    const btn = el(
      "button",
      { type: "button", class: "btn btn-sm", "data-desktop-remote-hint": hint },
      "远端 Hub (NERV_REMOTE_HUB)",
    );
    btn.addEventListener("click", () => {
      endpointInput.value = hint;
    });
    remoteHintSlot.appendChild(btn);
  };

  const renderKeychainPanel = () => {
    clearChildren(keychainDevicesSlot);
    if (!isTauriRuntime()) {
      keychainDevicesSlot.appendChild(
        el("div", { class: "muted text-12" }, "浏览器预览模式：原生系统 Keychain 仅在 Tauri 桌面运行时可用。"),
      );
      return;
    }
    if (desktopStatus?.keychainError) {
      keychainDevicesSlot.appendChild(
        el("div", { class: "muted text-12" }, `Keychain 暂不可读：${desktopStatus.keychainError}`),
      );
    }
    if (enrolledDevices.length === 0) {
      keychainDevicesSlot.appendChild(
        el("div", { class: "muted text-12" }, "尚未在本机 Keychain 登记 DEVICE_BOUND Ed25519 设备私钥。"),
      );
      return;
    }
    for (const dev of enrolledDevices) {
      const rotateBtn = el(
        "button",
        { type: "button", class: "btn btn-sm", "data-desktop-rotate-device": dev.deviceId },
        "轮换密钥",
      );
      rotateBtn.addEventListener("click", () => {
        void (async () => {
          try {
            const info = await tauriCommands.rotateDeviceKey(dev.deviceId);
            await syncDesktopStatus(true);
            setStatus(`已轮换设备 ${info.deviceId} 密钥 (${info.publicKeyHex.slice(0, 12)}…)`);
            renderKeychainPanel();
          } catch (err) {
            setStatus(`轮换密钥失败：${err instanceof Error ? err.message : String(err)}`);
          }
        })();
      });
      keychainDevicesSlot.appendChild(
        el(
          "div",
          { class: "inline-bar row-between" },
          el(
            "div",
            undefined,
            el("strong", { class: "mono" }, dev.deviceId),
            el("span", { class: "muted mono text-11" }, ` · ${dev.backend} · pub=${dev.publicKeyHex.slice(0, 16)}…`),
          ),
          rotateBtn,
        ),
      );
    }
  };

  const syncDesktopStatus = async (devicesOnly = false): Promise<string | null> => {
    if (!isTauriRuntime()) return currentEndpoint;
    const fetched = await tauriCommands.getDesktopStatus();
    enrolledDevices = fetched.enrolledDevices;
    if (devicesOnly) {
      if (desktopStatus) {
        desktopStatus = {
          ...desktopStatus,
          enrolledDevices: fetched.enrolledDevices,
          keychainError: fetched.keychainError,
        };
      }
      return currentEndpoint;
    }
    desktopStatus = fetched;
    currentEndpointStatus = fetched.endpoint;
    currentEndpoint = normalizeEndpoint(fetched.endpoint.endpointUrl) || currentEndpoint;
    if (typeof fetched.endpoint.endpointEpoch === "number" && fetched.endpoint.endpointEpoch > switchEpoch) {
      switchEpoch = fetched.endpoint.endpointEpoch;
    }
    endpointInput.value = currentEndpoint;
    renderRemoteHintButton();
    renderKeychainPanel();
    return currentEndpoint;
  };

  const probeCurrentEndpoint = async (target = currentEndpoint, expectedEpoch = switchEpoch) => {
    if (!isTauriRuntime()) {
      setStatus(`${describePresenceBadge()} · ${target}`);
      return;
    }
    try {
      const probe = await tauriCommands.probeDaemon(target);
      if (disposed || expectedEpoch !== switchEpoch) return;
      setStatus(
        probe.reachable
          ? `${describePresenceBadge()} · ${probe.latencyMs}ms · ${probe.swarmsCount} Swarm · ${probe.pendingCardsTotal} 待签`
          : `${describePresenceBadge()} · 探活未连通：${probe.error ?? "unreachable"}`,
      );
    } catch (err) {
      if (disposed || expectedEpoch !== switchEpoch) return;
      setStatus(`探活失败：${err instanceof Error ? err.message : String(err)}`);
    }
  };

  const switchEndpoint = async (rawNextUrl: string): Promise<boolean> => {
    const normalized = normalizeEndpoint(rawNextUrl);
    if (!normalized) {
      setStatus("端点地址不能为空");
      return false;
    }
    const myEpoch = ++switchEpoch;
    let committedUrl = normalized;

    if (isTauriRuntime()) {
      const committed = await tauriCommands.configureEndpoint(normalized, myEpoch);
      if (disposed || myEpoch !== switchEpoch) return false;
      committedUrl = normalizeEndpoint(committed.endpointUrl) || normalized;
      currentEndpointStatus = committed;
      if (typeof committed.endpointEpoch === "number" && committed.endpointEpoch > switchEpoch) {
        switchEpoch = committed.endpointEpoch;
      }
      if (desktopStatus) desktopStatus = { ...desktopStatus, endpoint: committed };
    }

    if (disposed || myEpoch !== switchEpoch) return false;
    currentEndpoint = committedUrl;
    endpointInput.value = committedUrl;
    remountConsole(committedUrl);
    setStatus(`已切换端点：${committedUrl} (${describePresenceBadge()})`);
    await probeCurrentEndpoint(committedUrl, switchEpoch);
    return true;
  };

  const triggerTrayEmergencyStop = async (target: EmergencyStopTarget) => {
    setStatus("正在经高优控制通道执行托盘 Emergency STOP…");
    try {
      if (isTauriRuntime()) {
        const receipt = await tauriCommands.triggerEmergencyStop(
          target,
          "desktop tray emergency stop",
        );
        setStatus(
          receipt.confirmedStopped
            ? `Emergency STOP 已确认停止 (${receipt.targetScope} · epoch=${receipt.stopEpoch})`
            : `⚠ Emergency STOP 状态：${receipt.outcomeStatus} / ${receipt.overallPhase}`,
        );
        return;
      }
      activeConsole?.ctx.openStopGate({ kind: "global" });
    } catch (err) {
      setStatus(`Emergency STOP 失败：${err instanceof Error ? err.message : String(err)}`);
    }
  };

  const openTcbWindow = async () => {
    if (isTauriRuntime()) {
      try {
        const label = await tauriCommands.openTcbWindow({});
        setStatus(`已打开隔离 TCB 窗口：${label}`);
      } catch (err) {
        setStatus(`打开 TCB 窗口失败：${err instanceof Error ? err.message : String(err)}`);
      }
      return;
    }
    window.open("/tcb/confirm/index.html", "_blank", "noopener,noreferrer");
  };

  // Keychain 快捷抽屉表单（默认空值，零硬编码个人设备名）
  const deviceIdInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "设备 ID（例如 my-laptop-ed25519）",
    "data-desktop-device-input": "true",
  }) as HTMLInputElement;
  const enrollBtn = el("button", { type: "submit", class: "btn btn-primary btn-sm" }, "登记 Keychain 密钥");
  const enrollForm = el("form", { class: "inline-bar" }, deviceIdInput, enrollBtn);
  enrollForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void (async () => {
      const devId = deviceIdInput.value.trim();
      if (!devId) {
        setStatus("请输入设备 ID 后再登记。");
        return;
      }
      try {
        const info = await tauriCommands.enrollDeviceKey(devId);
        deviceIdInput.value = "";
        await syncDesktopStatus(true);
        renderKeychainPanel();
        setStatus(
          info.newlyCreated
            ? `已新建 Keychain 密钥：${info.deviceId} (${info.publicKeyHex.slice(0, 12)}…)`
            : `已复用既有 Keychain 密钥：${info.deviceId}`,
        );
      } catch (err) {
        setStatus(`登记 Keychain 密钥失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });
  keychainPanel.appendChild(
    el("div", { class: "inline-bar row-between" }, el("span", { class: "caps" }, "KEYCHAIN DEVICE_BOUND 密钥快捷抽屉"), enrollForm),
  );
  keychainPanel.appendChild(keychainDevicesSlot);

  // 顶部极薄连接栏
  const localHubBtn = el("button", { type: "button", class: "btn btn-sm" }, "本机 Hub (7420)");
  localHubBtn.addEventListener("click", () => {
    endpointInput.value = DEFAULT_LOCAL_HUB;
  });
  const localNodeBtn = el("button", { type: "button", class: "btn btn-sm" }, "本机 Node (7421)");
  localNodeBtn.addEventListener("click", () => {
    endpointInput.value = DEFAULT_LOCAL_NODE;
  });
  const connectBtn = el("button", { type: "submit", class: "btn btn-primary btn-sm", "data-desktop-connect": "true" }, "切换端点");
  const endpointForm = el(
    "form",
    { class: "desktop-bar-group", "data-desktop-endpoint-form": "true" },
    el("span", { class: "caps" }, "DESKTOP"),
    endpointInput,
    connectBtn,
    localHubBtn,
    localNodeBtn,
    remoteHintSlot,
  );
  endpointForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void switchEndpoint(endpointInput.value).catch((err: unknown) => {
      setStatus(`切换端点失败：${err instanceof Error ? err.message : String(err)}`);
    });
  });

  const probeBtn = el("button", { type: "button", class: "btn btn-sm", "data-desktop-probe": "true" }, "探活");
  probeBtn.addEventListener("click", () => void probeCurrentEndpoint());

  const keychainBtn = el("button", { type: "button", class: "btn btn-sm", "data-desktop-keychain-toggle": "true" }, "Keychain 密钥");
  keychainBtn.addEventListener("click", () => {
    keychainOpen = !keychainOpen;
    keychainPanel.setAttribute(
      "class",
      keychainOpen ? "desktop-keychain-panel" : "desktop-keychain-panel hidden",
    );
    if (keychainOpen) renderKeychainPanel();
  });

  const tcbBtn = el("button", { type: "button", class: "btn btn-signal btn-sm", "data-desktop-open-tcb": "true" }, "隔离 TCB 窗口");
  tcbBtn.addEventListener("click", () => void openTcbWindow());

  const topbar = el(
    "header",
    { class: "desktop-bar" },
    endpointForm,
    el("div", { class: "desktop-bar-group" }, statusPill, probeBtn, keychainBtn, tcbBtn),
  );

  const shell = el("div", { class: "desktop-shell" }, topbar, keychainPanel, consoleHost);
  clearChildren(root);
  root.appendChild(shell);

  // R2-P0-02：原生托盘与外部端点变更监听器必须在首屏状态同步之前立即注册，绝不被 Keychain 锁定或网络挂起阻断
  unlistenTray = await listenTrayAction((action) => {
    const trayStop = resolveTrayStopTarget(action);
    if (trayStop) {
      void triggerTrayEmergencyStop(trayStop);
    } else if (action === "focus-inbox") {
      activeConsole?.ctx.navigate("/inbox");
    } else if (action === "focus-recovery") {
      activeConsole?.ctx.navigate("/agents");
    }
  });

  unlistenEndpoint = await listenEndpointChanged((nextUrl) => {
    const normalized = normalizeEndpoint(nextUrl);
    if (!normalized || normalized === currentEndpoint) return;
    currentEndpoint = normalized;
    endpointInput.value = normalized;
    remountConsole(normalized);
    setStatus(`外部端点已同步：${normalized}`);
  });

  try {
    await syncDesktopStatus(false);
  } catch (err) {
    setStatus(`初始化桌面状态失败（托盘 Emergency STOP 仍可用）：${err instanceof Error ? err.message : String(err)}`);
  }

  remountConsole(currentEndpoint);
  renderKeychainPanel();
  if (!opts.disableStreams) {
    void probeCurrentEndpoint(currentEndpoint, switchEpoch);
  }

  return {
    getEndpoint: () => currentEndpoint,
    getEpoch: () => switchEpoch,
    getConsoleHandle: () => activeConsole,
    switchEndpoint,
    destroy: () => {
      disposed = true;
      unlistenTray?.();
      unlistenEndpoint?.();
      activeConsole?.destroy();
      activeConsole = undefined;
    },
  };
}
