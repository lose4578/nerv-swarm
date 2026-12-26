// 独立桌面端（Tauri v2）TypeScript 桥接层：
// 1. DEVICE_BOUND 本地硬件/钥匙串 Ed25519 密钥管理（对 action_digest || nonce 签字）；
// 2. 独立 TCB 确认窗口控制器（严守零偏好、零展示元数据、跨 Owner 禁 SESSION_ONLY 红线）；
// 3. L1 控制台、Emergency STOP 与 Tauri 原生 IPC 桥接。

import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  bytesToHex,
  createNervClients,
  createTcbInboxClient,
  OpKeySchema,
  PresenceProofSchema,
  PresenceTier,
  type DecideCardResponse,
  type NervClients,
  type NervTransportOptions,
  type PendingConfirmationCard,
  type PresenceProof,
} from "@nerv/sdk-ts";
import {
  applyInboxList,
  applyMeshOverview,
  buildTcbCardView,
  createInitialDashboardState,
  type DashboardState,
  type TcbCardView,
} from "@nerv/ui-core";
import {
  base64ToBytes,
  bytesToBase64,
  isTauriRuntime,
  tauriCommands,
} from "./tauri-ipc";

export {
  base64ToBytes,
  bytesToBase64,
  invokeTauri,
  isTauriRuntime,
  listenEndpointChanged,
  listenTrayAction,
  tauriCommands,
  type DaemonProbeResult,
  type DesktopStatus,
  type DeviceBoundProofDto,
  type EmergencyStopReceipt,
  type EmergencyStopTarget,
  type EndpointStatus,
  type EnrolledDeviceInfo,
} from "./tauri-ipc";
export {
  buildEmergencyStopRequest,
  DesktopSessionController,
  resolveTrayStopTarget,
  type AuthoritativeEndpoint,
  type ClientFactory,
  type DesktopSessionCallbacks,
  type SwitchEndpointHooks,
} from "./session";
export { renderDesktopTcbCard, type DesktopTcbSignCallbacks } from "./tcb-app";

export interface EnrolledDeviceKey {
  readonly deviceId: string;
  readonly publicKeyRaw: Uint8Array;
  readonly privateKey: CryptoKey;
  readonly publicKey: CryptoKey;
}

/** 构造 DEVICE_BOUND 待签字节载荷：action_digest (32B) || nonce。 */
export function buildDeviceSignPayload(
  actionDigest: Uint8Array,
  nonce: Uint8Array,
): Uint8Array<ArrayBuffer> {
  if (actionDigest.length !== 32 || nonce.length === 0) {
    throw new Error("DEVICE_BOUND 签字载荷非法：action_digest 必须为 32 字节且 nonce 非空");
  }
  const out = new Uint8Array(new ArrayBuffer(actionDigest.length + nonce.length));
  out.set(actionDigest, 0);
  out.set(nonce, actionDigest.length);
  return out;
}

/** 基于 WebCrypto Ed25519 的本地设备密钥管理器（供 Tauri 钥匙串桥接与无头测试）。 */
export class DeviceBoundKeyManager {
  private readonly keys = new Map<string, EnrolledDeviceKey>();

  async enrollNewDevice(deviceId: string): Promise<EnrolledDeviceKey> {
    if (!deviceId) {
      throw new Error("deviceId 不能为空");
    }
    const pair = (await globalThis.crypto.subtle.generateKey("Ed25519", true, [
      "sign",
      "verify",
    ])) as CryptoKeyPair;
    const pubRaw = new Uint8Array(
      await globalThis.crypto.subtle.exportKey("raw", pair.publicKey),
    );
    const enrolled: EnrolledDeviceKey = {
      deviceId,
      publicKeyRaw: pubRaw,
      privateKey: pair.privateKey,
      publicKey: pair.publicKey,
    };
    this.keys.set(deviceId, enrolled);
    return enrolled;
  }

  getDevice(deviceId: string): EnrolledDeviceKey {
    const k = this.keys.get(deviceId);
    if (!k) {
      throw new Error(`未登记的 DEVICE_BOUND 设备密钥：${deviceId}`);
    }
    return k;
  }

  async signCard(deviceId: string, card: PendingConfirmationCard): Promise<PresenceProof> {
    const device = this.getDevice(deviceId);
    const payload = buildDeviceSignPayload(card.actionDigest, card.nonce);
    const sig = new Uint8Array(
      await globalThis.crypto.subtle.sign("Ed25519", device.privateKey, payload),
    );
    const now = Date.now();
    return create(PresenceProofSchema, {
      tier: PresenceTier.DEVICE_BOUND,
      challengeNonce: card.nonce.slice(),
      actionDigest: card.actionDigest.slice(),
      deviceId,
      deviceSignature: sig,
      signedAt: create(TimestampSchema, {
        seconds: BigInt(Math.floor(now / 1000)),
        nanos: (now % 1000) * 1_000_000,
      }),
    });
  }

  async verifyProof(deviceId: string, card: PendingConfirmationCard, proof: PresenceProof): Promise<boolean> {
    if (proof.tier !== PresenceTier.DEVICE_BOUND || proof.deviceId !== deviceId) {
      return false;
    }
    const device = this.getDevice(deviceId);
    const payload = buildDeviceSignPayload(card.actionDigest, card.nonce);
    const sig = new Uint8Array(proof.deviceSignature);
    return globalThis.crypto.subtle.verify("Ed25519", device.publicKey, sig, payload);
  }
}

/** Tauri 独立 TCB 确认窗口控制器（物理隔离于主控制台与偏好服务）。 */
export class TauriTcbWindowController {
  readonly boundOrigin: string;
  private readonly inbox;
  private readonly keyManager: DeviceBoundKeyManager;

  constructor(options: NervTransportOptions, keyManager: DeviceBoundKeyManager) {
    this.boundOrigin = new URL(options.baseUrl).origin;
    this.inbox = createTcbInboxClient(options);
    this.keyManager = keyManager;
  }

  inspectCard(card: PendingConfirmationCard): TcbCardView {
    return buildTcbCardView(card, this.boundOrigin);
  }

  async approveWithDeviceKey(params: {
    deviceId: string;
    card: PendingConfirmationCard;
    optionId: string;
    opId: string;
    useNativeKeychain?: boolean;
  }): Promise<DecideCardResponse> {
    let proof: PresenceProof;
    if (params.useNativeKeychain && isTauriRuntime()) {
      const dto = await tauriCommands.signCardDeviceBound({
        deviceId: params.deviceId,
        actionDigest: bytesToHex(params.card.actionDigest),
        nonceBase64: bytesToBase64(params.card.nonce),
      });
      proof = create(PresenceProofSchema, {
        tier: PresenceTier.DEVICE_BOUND,
        challengeNonce: base64ToBytes(dto.challengeNonce),
        actionDigest: base64ToBytes(dto.actionDigest),
        deviceId: dto.deviceId,
        deviceSignature: base64ToBytes(dto.deviceSignature),
        signedAt: create(TimestampSchema, {
          seconds: BigInt(dto.signedAtSeconds),
          nanos: dto.signedAtNanos,
        }),
      });
    } else {
      proof = await this.keyManager.signCard(params.deviceId, params.card);
    }

    return this.inbox.decideCard({
      opKey: create(OpKeySchema, {
        issuer: params.card.authorityId,
        subjectId: params.card.ownerId || params.deviceId,
        targetScope: params.card.authorityId,
        opId: params.opId,
      }),
      cardId: params.card.cardId,
      expectedCardRev: params.card.cardRev,
      actionDigest: params.card.actionDigest,
      decisionOptionId: params.optionId,
      presenceProof: proof,
    });
  }
}

/** Tauri 主窗口 L1 控制台与 Emergency STOP 桥接层。 */
export class TauriConsoleBridge {
  readonly clients: NervClients;
  private state: DashboardState = createInitialDashboardState();

  constructor(options: NervTransportOptions) {
    this.clients = createNervClients(options);
  }

  async refreshL1(clientId: string): Promise<DashboardState> {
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
