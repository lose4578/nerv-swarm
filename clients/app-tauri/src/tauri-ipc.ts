// Tauri v2 原生 IPC 类型安全桥接层（消费 Tauri 注入的 __TAURI__ / __TAURI_INTERNALS__）。
// 零第三方原生依赖，同时支持在真实 Tauri WebView 与 Node 单测桩中运行。

export interface EndpointStatus {
  readonly endpointUrl: string;
  readonly endpointEpoch?: number;
  readonly committedSeq?: number;
  readonly mode: string;
  readonly isHttps: boolean;
  readonly isTailscaleIp: boolean;
  readonly localTrustOnly: boolean;
  readonly recommendedPresenceTier: string;
  readonly presenceReason: string;
}

export interface EnrolledDeviceInfo {
  readonly deviceId: string;
  readonly publicKeyHex: string;
  readonly publicKeyBase64: string;
  readonly backend: string;
  readonly newlyCreated?: boolean;
}

export interface DesktopStatus {
  readonly os: string;
  readonly arch: string;
  readonly keychainBackend: string;
  readonly keychainError?: string | null;
  readonly endpoint: EndpointStatus;
  readonly remoteHubHint: string;
  readonly enrolledDevices: readonly EnrolledDeviceInfo[];
}

export interface DaemonProbeResult {
  readonly endpointUrl: string;
  readonly reachable: boolean;
  readonly latencyMs: number;
  readonly swarmsCount: number;
  readonly pendingCardsTotal: number;
  readonly serverLocalTrustOnly: boolean;
  readonly error?: string | null;
}

export interface DeviceBoundProofDto {
  readonly tier: string;
  readonly tierCode: number;
  readonly challengeNonce: string;
  readonly actionDigest: string;
  readonly deviceId: string;
  readonly deviceSignature: string;
  readonly deviceSignatureHex: string;
  readonly signedAtSeconds: number;
  readonly signedAtNanos: number;
}

/** 统一 Emergency STOP 目标模型（对齐 proto/nerv/v1/swarm.proto EmergencyStopRequest 四选一互斥契约）。 */
export type EmergencyStopTarget =
  | { readonly kind: "all_owned_nodes" }
  | { readonly kind: "node"; readonly id: string }
  | { readonly kind: "swarm"; readonly id: string }
  | { readonly kind: "agent"; readonly id: string };

export interface StopTargetReceipt {
  readonly targetId: string;
  readonly targetKind?: string;
  readonly stopEpoch?: string;
  readonly phase: string;
  readonly detail: string;
}

export interface EmergencyStopReceipt {
  readonly endpointUrl: string;
  readonly targetScope: string;
  readonly outcomeStatus: string;
  readonly outcomeReason: string;
  readonly overallPhase: string;
  readonly stopEpoch: string;
  readonly confirmedStopped: boolean;
  readonly partialOrUnknown: boolean;
  readonly emptyTargets?: boolean;
  readonly targetsCount: number;
  readonly targets: readonly StopTargetReceipt[];
}

export interface TauriGlobalBridge {
  core?: {
    invoke: <T>(cmd: string, args?: Record<string, unknown>) => Promise<T>;
  };
  event?: {
    listen: <T>(
      event: string,
      handler: (ev: { payload: T }) => void,
    ) => Promise<() => void>;
  };
}

interface TauriInternals {
  invoke?: <T>(cmd: string, args?: Record<string, unknown>) => Promise<T>;
}

function resolveInvoke(): (<T>(cmd: string, args?: Record<string, unknown>) => Promise<T>) | null {
  const g = globalThis as unknown as {
    __TAURI__?: TauriGlobalBridge;
    __TAURI_INTERNALS__?: TauriInternals;
  };
  if (typeof g.__TAURI__?.core?.invoke === "function") {
    return g.__TAURI__.core.invoke;
  }
  if (typeof g.__TAURI_INTERNALS__?.invoke === "function") {
    return g.__TAURI_INTERNALS__.invoke;
  }
  return null;
}

export function isTauriRuntime(): boolean {
  return resolveInvoke() !== null;
}

export async function invokeTauri<T>(
  cmd: string,
  args?: Record<string, unknown>,
): Promise<T> {
  const fn = resolveInvoke();
  if (!fn) {
    throw new Error(`当前不在 Tauri 原生运行时中，无法调用命令：${cmd}`);
  }
  return fn<T>(cmd, args);
}

export async function listenTrayAction(
  handler: (action: string) => void,
): Promise<(() => void) | null> {
  const g = globalThis as unknown as { __TAURI__?: TauriGlobalBridge };
  const listen = g.__TAURI__?.event?.listen;
  if (typeof listen !== "function") {
    return null;
  }
  return listen<string>("nerv://tray-action", (ev) => {
    handler(ev.payload);
  });
}

export async function listenEndpointChanged(
  handler: (endpointUrl: string) => void,
): Promise<(() => void) | null> {
  const g = globalThis as unknown as { __TAURI__?: TauriGlobalBridge };
  const listen = g.__TAURI__?.event?.listen;
  if (typeof listen !== "function") {
    return null;
  }
  return listen<string>("nerv://endpoint-changed", (ev) => {
    handler(ev.payload);
  });
}

export function bytesToBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]);
  }
  return globalThis.btoa(bin);
}

export function base64ToBytes(b64: string): Uint8Array {
  const bin = globalThis.atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

export const tauriCommands = {
  getDesktopStatus: () => invokeTauri<DesktopStatus>("get_desktop_status"),
  configureEndpoint: (endpointUrl: string, switchEpoch?: number) =>
    invokeTauri<EndpointStatus>("configure_endpoint", {
      endpointUrl,
      switchEpoch: switchEpoch ?? null,
    }),
  probeDaemon: (endpointUrl?: string) =>
    invokeTauri<DaemonProbeResult>("probe_daemon", { endpointUrl: endpointUrl ?? null }),
  enrollDeviceKey: (deviceId: string) =>
    invokeTauri<EnrolledDeviceInfo>("enroll_device_key", { deviceId }),
  rotateDeviceKey: (deviceId: string) =>
    invokeTauri<EnrolledDeviceInfo>("rotate_device_key", { deviceId }),
  listDeviceKeys: () => invokeTauri<EnrolledDeviceInfo[]>("list_device_keys"),
  signCardDeviceBound: (req: {
    deviceId: string;
    actionDigest: string;
    nonceBase64: string;
  }) => invokeTauri<DeviceBoundProofDto>("sign_card_device_bound", { req }),
  openTcbWindow: (req: { cardId?: string; shortCode?: string }) =>
    invokeTauri<string>("open_tcb_window", { req }),
  triggerEmergencyStop: (target: EmergencyStopTarget, reason?: string) =>
    invokeTauri<EmergencyStopReceipt>("trigger_emergency_stop", {
      target,
      reason: reason ?? null,
    }),
};
