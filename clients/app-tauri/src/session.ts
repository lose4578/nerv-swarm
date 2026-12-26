// 桌面端会话与 L1 流订阅控制器：
// 1. 维护单调端点切换代次 epoch，切端点瞬间中止旧流、清空旧状态并丢弃迟到响应；
// 2. 订阅 L1 WatchMeshSummary（忽略 stop_state:* 不污染 Swarm 卡片），断线自动退避重连并刷新服务端权威态；
// 3. 统一构造严格符合 nerv.v1.EmergencyStopRequest 四选一互斥契约的急停请求，隔离托盘全局急停与主窗口目标选择。

import { create } from "@bufbuild/protobuf";
import {
  createNervClients,
  EmergencyStopRequestSchema,
  OpKeySchema,
  type EmergencyStopRequest,
  type NervClients,
  type NervTransportOptions,
} from "@nerv/sdk-ts";
import {
  applyInboxList,
  applyInboxUpdate,
  applyMarkSeen,
  applyMeshOverview,
  applyMissedEvents,
  applySummaryEvent,
  createInitialDashboardState,
  isStopStateSyncCompleteBadge,
  parseStopStateSummaryBadge,
  type DashboardState,
  type StopStateSignal,
} from "@nerv/ui-core";
import type { EmergencyStopTarget, EndpointStatus } from "./tauri-ipc";

/** 托盘菜单“停止全部自有节点”动作解析：永久锁定 all_owned_nodes，严禁被主窗口局部下拉框覆写。 */
export function resolveTrayStopTarget(action: string): EmergencyStopTarget | null {
  if (action === "emergency-stop-all-owned" || action === "emergency-stop") {
    return { kind: "all_owned_nodes" };
  }
  return null;
}

/** 构造严格符合 proto/nerv/v1/swarm.proto 的 EmergencyStopRequest（四选一互斥且附稳定 targetScope）。 */
export function buildEmergencyStopRequest(params: {
  target: EmergencyStopTarget;
  reason?: string;
  subjectId: string;
  opId: string;
}): EmergencyStopRequest {
  const { target, subjectId, opId } = params;
  const reason = params.reason?.trim() || "macOS desktop emergency stop";

  if (target.kind === "all_owned_nodes") {
    return create(EmergencyStopRequestSchema, {
      opKey: create(OpKeySchema, {
        issuer: "nerv-desktop",
        subjectId,
        targetScope: "all_owned_nodes",
        opId,
      }),
      allOwnedNodes: true,
      reason,
    });
  }

  const trimmedId = target.id.trim();
  if (!trimmedId) {
    throw new Error(`Emergency STOP 目标 ${target.kind}_id 不能为空`);
  }

  return create(EmergencyStopRequestSchema, {
    opKey: create(OpKeySchema, {
      issuer: "nerv-desktop",
      subjectId,
      targetScope: `${target.kind}/${trimmedId}`,
      opId,
    }),
    nodeId: target.kind === "node" ? trimmedId : "",
    swarmId: target.kind === "swarm" ? trimmedId : "",
    agentId: target.kind === "agent" ? trimmedId : "",
    allOwnedNodes: false,
    reason,
  });
}

export type ClientFactory = (options: NervTransportOptions) => NervClients;

export interface DesktopSessionCallbacks {
  readonly onStateChange?: (state: DashboardState, endpoint: string, epoch: number) => void;
  readonly onStatus?: (message: string) => void;
  readonly onEndpointStatusApplied?: (status: EndpointStatus | null) => void;
  readonly onStopControlSignal?: (signal: StopStateSignal) => void;
  readonly onStreamInterrupted?: (reason: string) => void;
  readonly onStreamReady?: (endpoint: string) => void;
}

export interface AuthoritativeEndpoint {
  readonly endpointUrl: string;
  readonly endpointEpoch?: number;
  readonly committedSeq?: number;
  readonly endpointStatus?: EndpointStatus;
}

export interface SwitchEndpointHooks {
  readonly beforeConnect?: (
    normalizedEndpoint: string,
    switchEpoch: number,
    signal: AbortSignal,
  ) => Promise<AuthoritativeEndpoint | void>;
  readonly afterCommit?: (
    committedEndpoint: string,
    switchEpoch: number,
    signal: AbortSignal,
  ) => Promise<void>;
  readonly readAuthoritativeNative?: () => Promise<AuthoritativeEndpoint | null>;
}

export class DesktopSessionController {
  readonly clientId: string;
  private readonly createClients: ClientFactory;
  private readonly callbacks: DesktopSessionCallbacks;
  private readonly requireNativeConfirmation: boolean;
  private endpointUrl: string;
  private epoch = 0;
  private hasConfirmedNative = false;
  private activeAbort: AbortController | null = null;
  private streamActive = false;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempt = 0;
  private clients: NervClients | null;
  private state: DashboardState = createInitialDashboardState();

  constructor(params: {
    initialEndpoint: string;
    clientId: string;
    requireNativeConfirmation?: boolean;
    createClients?: ClientFactory;
    callbacks?: DesktopSessionCallbacks;
  }) {
    this.clientId = params.clientId;
    this.createClients = params.createClients ?? createNervClients;
    this.callbacks = params.callbacks ?? {};
    this.requireNativeConfirmation = params.requireNativeConfirmation ?? false;
    this.endpointUrl = params.initialEndpoint.trim().replace(/\/+$/, "");
    this.clients =
      !this.requireNativeConfirmation && this.endpointUrl
        ? this.createClients({ baseUrl: this.endpointUrl })
        : null;
  }

  getEndpoint(): string {
    return this.endpointUrl;
  }

  getEpoch(): number {
    return this.epoch;
  }

  isControlReady(): boolean {
    if (this.requireNativeConfirmation && !this.hasConfirmedNative) return false;
    return Boolean(this.endpointUrl) && this.clients !== null;
  }

  getClientsOrNull(): NervClients | null {
    return this.isControlReady() ? this.clients : null;
  }

  getClients(): NervClients {
    const c = this.getClientsOrNull();
    if (!c) {
      throw new Error("当前端点尚未就绪，请先确认并连接守护进程端点");
    }
    return c;
  }

  getState(): DashboardState {
    return this.state;
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private stopActiveConnection(): void {
    this.clearReconnectTimer();
    this.activeAbort?.abort();
    this.activeAbort = null;
    this.streamActive = false;
    this.reconnectAttempt = 0;
  }

  /** 同步来自原生端确认的权威端点与代次。 */
  syncNativeState(
    endpointUrl: string,
    nativeEpoch?: number,
    opts?: { readonly endpointStatus?: EndpointStatus },
  ): boolean {
    const normalized = endpointUrl.trim().replace(/\/+$/, "");
    if (!normalized) return false;

    this.hasConfirmedNative = true;
    if (typeof nativeEpoch === "number" && Number.isFinite(nativeEpoch)) {
      const e = Math.floor(nativeEpoch);
      if (e > this.epoch) this.epoch = e;
    }

    if (normalized !== this.endpointUrl || !this.clients) {
      if (normalized !== this.endpointUrl) {
        this.stopActiveConnection();
        this.state = createInitialDashboardState();
      }
      this.endpointUrl = normalized;
      this.clients = this.createClients({ baseUrl: normalized });
    }
    if (opts?.endpointStatus) {
      this.callbacks.onEndpointStatusApplied?.(opts.endpointStatus);
    }
    return true;
  }

  /** 切换权威端点：递增代次、立即中止旧流与旧快照，并在提交后刷新快照及重建 L1 订阅。 */
  async switchEndpoint(nextEndpoint: string, hooks?: SwitchEndpointHooks): Promise<boolean> {
    const normalized = nextEndpoint.trim().replace(/\/+$/, "");
    if (!normalized) {
      throw new Error("端点地址不能为空");
    }

    this.epoch += 1;
    const myEpoch = this.epoch;
    this.stopActiveConnection();
    const controller = new AbortController();
    this.activeAbort = controller;

    let committedUrl = normalized;
    let committedEpoch = myEpoch;
    let committedStatus: EndpointStatus | undefined;

    if (hooks?.beforeConnect) {
      try {
        const result = await hooks.beforeConnect(normalized, myEpoch, controller.signal);
        if (myEpoch !== this.epoch || controller.signal.aborted) return false;
        if (result?.endpointUrl) {
          committedUrl = result.endpointUrl.trim().replace(/\/+$/, "");
        }
        if (typeof result?.endpointEpoch === "number" && Number.isFinite(result.endpointEpoch)) {
          committedEpoch = Math.max(myEpoch, Math.floor(result.endpointEpoch));
        }
        committedStatus = result?.endpointStatus;
      } catch (err) {
        if (myEpoch !== this.epoch || controller.signal.aborted) return false;
        if (hooks.readAuthoritativeNative) {
          const auth = await hooks.readAuthoritativeNative().catch(() => null);
          if (auth?.endpointUrl && myEpoch === this.epoch) {
            this.syncNativeState(auth.endpointUrl, auth.endpointEpoch, {
              endpointStatus: auth.endpointStatus,
            });
            this.callbacks.onStateChange?.(this.state, this.endpointUrl, this.epoch);
          }
        }
        throw err;
      }
    }

    if (myEpoch !== this.epoch || controller.signal.aborted) return false;

    this.hasConfirmedNative = true;
    this.epoch = Math.max(this.epoch, committedEpoch);
    const activeEpoch = this.epoch;
    this.endpointUrl = committedUrl;
    this.state = createInitialDashboardState();
    this.clients = this.createClients({ baseUrl: committedUrl });
    if (committedStatus) {
      this.callbacks.onEndpointStatusApplied?.(committedStatus);
    }
    this.callbacks.onStateChange?.(this.state, this.endpointUrl, activeEpoch);

    if (hooks?.afterCommit) {
      try {
        await hooks.afterCommit(committedUrl, activeEpoch, controller.signal);
      } catch {
        // 探活异常不影响已提交端点
      }
      if (activeEpoch !== this.epoch || controller.signal.aborted) return false;
    }

    return this.refreshSnapshot(activeEpoch);
  }

  /** 拉取当前端点 L1 快照（GetMeshOverview + ListInbox），成功后自动确保 L1 实时流已连接。 */
  async refreshSnapshot(expectedEpoch = this.epoch): Promise<boolean> {
    const targetClients = this.getClientsOrNull();
    if (expectedEpoch !== this.epoch || !targetClients) return false;

    const targetEndpoint = this.endpointUrl;
    if (!this.activeAbort || this.activeAbort.signal.aborted) {
      this.activeAbort = new AbortController();
    }
    const signal = this.activeAbort.signal;

    try {
      const [overview, inbox] = await Promise.all([
        targetClients.swarm.getMeshOverview({ pageSize: 50 }, { signal }),
        targetClients.inbox.listInbox({ clientId: this.clientId }, { signal }),
      ]);
      if (expectedEpoch !== this.epoch || targetEndpoint !== this.endpointUrl || signal.aborted) {
        return false;
      }
      this.state = applyInboxList(applyMeshOverview(this.state, overview), inbox);
      this.clearReconnectTimer();
      this.callbacks.onStatus?.(
        `已同步 L1 快照（${targetEndpoint}）：${this.state.swarms.length} 个 Swarm · ${this.state.pendingCardsTotal} 张待批卡片。`,
      );
      this.callbacks.onStateChange?.(this.state, targetEndpoint, expectedEpoch);
      if (!this.streamActive) {
        void this.runL1Stream(expectedEpoch, signal);
      }
      return true;
    } catch (err) {
      if (expectedEpoch !== this.epoch || signal.aborted) return false;
      this.callbacks.onStatus?.(
        `连接 ${targetEndpoint} 失败：${err instanceof Error ? err.message : String(err)}`,
      );
      return false;
    }
  }

  async toggleSeen(itemId: string, seen: boolean): Promise<void> {
    const targetClients = this.getClients();
    const myEpoch = this.epoch;
    await targetClients.inbox.markSeen({ clientId: this.clientId, itemId, seen });
    if (myEpoch !== this.epoch) return;
    this.state = applyMarkSeen(this.state, itemId, seen);
    this.callbacks.onStateChange?.(this.state, this.endpointUrl, myEpoch);
  }

  private scheduleReconnect(myEpoch: number): void {
    this.clearReconnectTimer();
    if (myEpoch !== this.epoch || !this.isControlReady()) return;
    const delayMs = Math.min(10_000, 250 * 2 ** Math.min(this.reconnectAttempt, 5));
    this.reconnectAttempt += 1;
    const timer = setTimeout(() => {
      this.reconnectTimer = null;
      if (myEpoch !== this.epoch || !this.isControlReady()) return;
      void this.refreshSnapshot(myEpoch).then((ok) => {
        if (!ok && myEpoch === this.epoch && !this.streamActive) {
          this.scheduleReconnect(myEpoch);
        }
      });
    }, delayMs);
    (timer as { unref?: () => void }).unref?.();
    this.reconnectTimer = timer;
  }

  private async runL1Stream(myEpoch: number, signal: AbortSignal): Promise<void> {
    const targetClients = this.getClientsOrNull();
    if (myEpoch !== this.epoch || this.streamActive || signal.aborted || !targetClients) {
      return;
    }
    const targetEndpoint = this.endpointUrl;
    this.streamActive = true;
    let exitedViaMissed = false;
    let streamErr: unknown = null;

    try {
      for await (const frame of targetClients.stream.watchMeshSummary(
        {
          clientId: this.clientId,
          afterBarriers: Object.values(this.state.scopeBarriers),
        },
        { signal },
      )) {
        if (myEpoch !== this.epoch || targetEndpoint !== this.endpointUrl || signal.aborted) {
          break;
        }
        if (frame.frame.case === "initialBarriers") {
          this.reconnectAttempt = 0;
          this.callbacks.onStreamReady?.(targetEndpoint);
        } else if (frame.frame.case === "summary") {
          this.reconnectAttempt = 0;
          const ev = frame.frame.value;
          if (isStopStateSyncCompleteBadge(ev.statusBadge)) {
            continue;
          }
          const stopSig = parseStopStateSummaryBadge(ev.statusBadge);
          if (stopSig) {
            this.callbacks.onStopControlSignal?.(stopSig);
          }
          this.state = applySummaryEvent(this.state, ev);
          this.callbacks.onStateChange?.(this.state, targetEndpoint, myEpoch);
        } else if (frame.frame.case === "inboxUpdate") {
          this.reconnectAttempt = 0;
          this.state = applyInboxUpdate(this.state, frame.frame.value);
          this.callbacks.onStateChange?.(this.state, targetEndpoint, myEpoch);
        } else if (frame.frame.case === "missed") {
          exitedViaMissed = true;
          this.state = applyMissedEvents(this.state, frame.frame.value);
          this.callbacks.onStateChange?.(this.state, targetEndpoint, myEpoch);
          break;
        }
      }
    } catch (err) {
      streamErr = err;
    } finally {
      this.streamActive = false;
    }

    if (myEpoch !== this.epoch || signal.aborted || !this.isControlReady()) {
      return;
    }
    if (exitedViaMissed) {
      const ok = await this.refreshSnapshot(myEpoch);
      if (!ok) this.scheduleReconnect(myEpoch);
      return;
    }
    const reason =
      streamErr instanceof Error
        ? streamErr.message
        : streamErr
          ? String(streamErr)
          : "L1 实时流已关闭";
    this.callbacks.onStreamInterrupted?.(reason);
    this.scheduleReconnect(myEpoch);
  }

  dispose(): void {
    this.epoch += 1;
    this.stopActiveConnection();
    this.clients = null;
  }
}
