// Pi Native TS Extension UI 抽屉与上行 Bridge 协议客户端：
// 严格遵循 M5 Pi Bridged 客座边界（仅允许 Detach，禁止 TerminateOwned/SubmitTurn），
// 并提供有界 swarm_park 长轮询（硬上限 <= 55s，防撞 MCP 60s 超时红线）。

import {
  createNervClients,
  ErrorCode,
  NervURIError,
  type NervClients,
  type NervTransportOptions,
} from "@nerv/sdk-ts";
import {
  applyInboxList,
  applyMeshOverview,
  createInitialDashboardState,
  type DashboardState,
} from "@nerv/ui-core";

export const MAX_SWARM_PARK_MS = 55_000;

export interface PiBridgeHandshake {
  readonly sessionId: string;
  readonly nodeId: string;
  readonly ownerId: string;
  readonly ownershipMode: "BRIDGED";
}

export interface SwarmParkResult<T> {
  readonly woke: boolean;
  readonly reason: "event" | "timeout" | "aborted";
  readonly elapsedMs: number;
  readonly payload?: T;
}

/** 严守 M5 Bridged 客座边界的 Pi 上行桥客户端。 */
export class PiUplinkBridgeClient {
  readonly handshake: PiBridgeHandshake;
  private attached = true;

  constructor(params: Omit<PiBridgeHandshake, "ownershipMode">) {
    if (!params.sessionId || !params.nodeId || !params.ownerId) {
      throw new Error("Pi Bridge 握手必须包含 sessionId、nodeId 与 ownerId");
    }
    this.handshake = { ...params, ownershipMode: "BRIDGED" };
  }

  isAttached(): boolean {
    return this.attached;
  }

  /** 客座会话仅允许非破坏性 Detach。 */
  detach(): { detached: true; sessionId: string } {
    this.attached = false;
    return { detached: true, sessionId: this.handshake.sessionId };
  }

  /** 客座边界硬拒绝：严禁向用户自有活 Pi 会话发送 TerminateOwned。 */
  terminateOwned(): never {
    throw new NervURIError(
      ErrorCode.UNSUPPORTED_FEATURE,
      "Pi Bridged 客座会话禁止执行 TerminateOwned，仅允许 Detach",
    );
  }

  /** 客座边界硬拒绝：Bridged 句柄不支持远端 SubmitTurn 驱动。 */
  submitTurn(): never {
    throw new NervURIError(
      ErrorCode.UNSUPPORTED_FEATURE,
      "Pi Bridged 客座会话不支持 SubmitTurn，请改用 nervctl promote 派生受管会话",
    );
  }
}

/** 有界 swarm_park 长轮询（强制 <= 55s，防撞客户端 60s 硬超时）。 */
export async function boundedSwarmPark<T>(
  pollFn: (signal: AbortSignal) => Promise<T | undefined>,
  options: { timeoutMs?: number; intervalMs?: number; signal?: AbortSignal } = {},
): Promise<SwarmParkResult<T>> {
  const timeoutMs = options.timeoutMs ?? 45_000;
  if (timeoutMs <= 0 || timeoutMs > MAX_SWARM_PARK_MS) {
    throw new Error(`swarm_park timeoutMs 必须在 (0, ${MAX_SWARM_PARK_MS}] 范围内`);
  }
  const intervalMs = Math.max(10, options.intervalMs ?? 500);
  const start = Date.now();
  const controller = new AbortController();

  const onAbort = () => controller.abort();
  options.signal?.addEventListener("abort", onAbort, { once: true });

  try {
    while (true) {
      if (controller.signal.aborted) {
        return { woke: false, reason: "aborted", elapsedMs: Date.now() - start };
      }
      const hit = await pollFn(controller.signal);
      if (hit !== undefined) {
        return { woke: true, reason: "event", elapsedMs: Date.now() - start, payload: hit };
      }
      const elapsed = Date.now() - start;
      if (elapsed >= timeoutMs) {
        return { woke: false, reason: "timeout", elapsedMs: elapsed };
      }
      const sleepMs = Math.min(intervalMs, timeoutMs - elapsed);
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, sleepMs);
        controller.signal.addEventListener(
          "abort",
          () => {
            clearTimeout(timer);
            resolve();
          },
          { once: true },
        );
      });
    }
  } finally {
    options.signal?.removeEventListener("abort", onAbort);
  }
}

/** Pi 终端轻量 Swarm 抽屉控制器。 */
export class PiSwarmDrawer {
  readonly clients: NervClients;
  private state: DashboardState = createInitialDashboardState();

  constructor(options: NervTransportOptions) {
    this.clients = createNervClients(options);
  }

  async refresh(clientId: string): Promise<DashboardState> {
    const [overview, inbox] = await Promise.all([
      this.clients.swarm.getMeshOverview({ pageSize: 30 }),
      this.clients.inbox.listInbox({ clientId }),
    ]);
    this.state = applyInboxList(applyMeshOverview(this.state, overview), inbox);
    return this.state;
  }

  getState(): DashboardState {
    return this.state;
  }
}

export { NERV_PI_EXTENSION_META } from "./extension_meta";
export type { NervPiBoardSnapshotRaw, NervPiBoardTab } from "./extension_meta";
