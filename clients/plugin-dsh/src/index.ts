// DeepSeek Harness (dsh) Cordis Plugin 面板与上行 Bridge 协议客户端：
// 1. 按 10 元组 RequestKey 精确去重，严禁重复上报同一权限卡；
// 2. 严守 Bridged 客座边界（仅允许 Detach，禁止 SubmitTurn/TerminateOwned）。

import {
  bytesToHex,
  createNervClients,
  ErrorCode,
  NervURIError,
  type NervClients,
  type NervTransportOptions,
  type RequestKey,
} from "@nerv/sdk-ts";
import {
  applyInboxList,
  applyMeshOverview,
  createInitialDashboardState,
  type DashboardState,
} from "@nerv/ui-core";

/** 基于 10 元组 RequestKey 计算唯一去重键，杜绝 Cordis UI 与后端桥重复上报权限卡。 */
export function requestKeyFingerprint(rk: RequestKey): string {
  if (
    !rk.ownerId ||
    !rk.nodeId ||
    !rk.instanceId ||
    !rk.nativeRequestId ||
    rk.runEpoch === 0n ||
    rk.connEpoch === 0n ||
    rk.requestGeneration === 0n ||
    rk.cardRev === 0n
  ) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      "RequestKey 缺少必要身份或代次字段，无法生成去重键",
    );
  }
  return [
    rk.ownerId,
    rk.nodeId,
    rk.instanceId,
    rk.runEpoch.toString(),
    rk.connEpoch.toString(),
    rk.nativeRequestId,
    rk.requestGeneration.toString(),
    rk.cardRev.toString(),
    bytesToHex(rk.requestDigest),
    bytesToHex(rk.optionsDigest),
  ].join("|");
}

/** 10 元组权限卡去重注册表。 */
export class DshPermissionDeduper {
  private readonly seen = new Set<string>();

  /** 首次见到返回 true（准许上报），重复则返回 false（静默去重，避免双卡）。 */
  claim(rk: RequestKey): boolean {
    const key = requestKeyFingerprint(rk);
    if (this.seen.has(key)) {
      return false;
    }
    this.seen.add(key);
    return true;
  }

  release(rk: RequestKey): void {
    this.seen.delete(requestKeyFingerprint(rk));
  }

  size(): number {
    return this.seen.size;
  }
}

export class DshCordisBridgeClient {
  readonly pluginId = "@nerv/dsh-ui";
  readonly ownershipMode = "BRIDGED" as const;
  readonly deduper = new DshPermissionDeduper();
  readonly clients: NervClients;
  private attached = true;
  private state: DashboardState = createInitialDashboardState();

  constructor(options: NervTransportOptions) {
    this.clients = createNervClients(options);
  }

  isAttached(): boolean {
    return this.attached;
  }

  detach(): { detached: true } {
    this.attached = false;
    return { detached: true };
  }

  submitTurn(): never {
    throw new NervURIError(
      ErrorCode.UNSUPPORTED_FEATURE,
      "dsh Cordis Bridged 客座模式不支持 SubmitTurn",
    );
  }

  terminateOwned(): never {
    throw new NervURIError(
      ErrorCode.UNSUPPORTED_FEATURE,
      "dsh Cordis Bridged 客座模式禁止 TerminateOwned，仅允许 Detach",
    );
  }

  async refreshPanel(clientId: string): Promise<DashboardState> {
    const [overview, inbox] = await Promise.all([
      this.clients.swarm.getMeshOverview({ pageSize: 50 }),
      this.clients.inbox.listInbox({ clientId }),
    ]);
    this.state = applyInboxList(applyMeshOverview(this.state, overview), inbox);
    return this.state;
  }

  getState(): DashboardState {
    return this.state;
  }
}
