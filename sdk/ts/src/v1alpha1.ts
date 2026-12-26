// Wave 2 v1alpha1 扩展客户端模块（物理隔离于主入口与 TCB）。
// 红线：严禁被 createTcbInboxClient 或 /tcb/confirm 路由导入！

import { createClient, type Client, type Transport } from "@connectrpc/connect";
import { createNervTransport, type NervTransportOptions } from "./client";
import { GlobalForumService } from "./gen/nerv/v1alpha1/global_forum_pb";
import { PreferenceService } from "./gen/nerv/v1alpha1/preference_pb";
import { SurfaceDetailService } from "./gen/nerv/v1alpha1/surface_detail_pb";

/** Wave 2 v1alpha1 扩展服务客户端集合（偏好 CAS / L2 详细流 / 全局论坛）。 */
export interface NervV1Alpha1Clients {
  readonly transport: Transport;
  readonly preference: Client<typeof PreferenceService>;
  readonly surfaceDetail: Client<typeof SurfaceDetailService>;
  readonly globalForum: Client<typeof GlobalForumService>;
}

function isTransport(x: NervTransportOptions | Transport): x is Transport {
  return typeof (x as Transport).unary === "function";
}

/** 创建 Wave 2 v1alpha1 客户端工厂（仅供非 TCB 控制台与宿主插件消费）。 */
export function createV1Alpha1Clients(
  options: NervTransportOptions | Transport,
): NervV1Alpha1Clients {
  const transport = isTransport(options) ? options : createNervTransport(options);
  return {
    transport,
    preference: createClient(PreferenceService, transport),
    surfaceDetail: createClient(SurfaceDetailService, transport),
    globalForum: createClient(GlobalForumService, transport),
  };
}

export * from "./gen/nerv/v1alpha1/global_forum_pb";
export * from "./gen/nerv/v1alpha1/preference_pb";
export * from "./gen/nerv/v1alpha1/surface_detail_pb";
