// 专供 TCB 独立可信页使用的最小 WebAuthn 注册客户端模块（子路径：@nerv/sdk-ts/tcb-webauthn）。
// 物理隔离于 v1alpha1.ts，严禁导入 PreferenceService / FederationAdminService / OperatorService / HomePlacementService / NodeJoinService。

import { createClient, type Client, type Transport } from "@connectrpc/connect";
import { createNervTransport, type NervTransportOptions } from "./client";
import { DeviceAuthService } from "./gen/nerv/v1alpha1/device_auth_pb";

/** TCB 独立 Origin 最小 WebAuthn 注册接口（物理裁剪至仅允许 Begin/Finish 两个 RPC）。 */
export interface TcbWebAuthnClient {
  readonly beginWebAuthnRegister: Client<typeof DeviceAuthService>["beginWebAuthnRegister"];
  readonly finishWebAuthnRegister: Client<typeof DeviceAuthService>["finishWebAuthnRegister"];
}

function isTransport(x: NervTransportOptions | Transport): x is Transport {
  return typeof (x as Transport).unary === "function";
}

/** 创建专供 TCB 独立可信页使用的最小 WebAuthn 注册客户端（仅暴露 BeginWebAuthnRegister 与 FinishWebAuthnRegister）。 */
export function createTcbWebAuthnClient(
  options: NervTransportOptions | Transport,
): TcbWebAuthnClient {
  const transport = isTransport(options) ? options : createNervTransport(options);
  const client = createClient(DeviceAuthService, transport);
  return {
    beginWebAuthnRegister: client.beginWebAuthnRegister.bind(client),
    finishWebAuthnRegister: client.finishWebAuthnRegister.bind(client),
  };
}

export {
  BeginWebAuthnRegisterRequestSchema,
  BeginWebAuthnRegisterResponseSchema,
  FinishWebAuthnRegisterRequestSchema,
  FinishWebAuthnRegisterResponseSchema,
  WebAuthnCredentialRecordSchema,
  type BeginWebAuthnRegisterRequest,
  type BeginWebAuthnRegisterResponse,
  type FinishWebAuthnRegisterRequest,
  type FinishWebAuthnRegisterResponse,
  type WebAuthnCredentialRecord,
} from "./gen/nerv/v1alpha1/device_auth_pb";
