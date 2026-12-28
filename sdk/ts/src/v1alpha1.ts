// Wave 2 v1alpha1 扩展客户端模块（物理隔离于主入口与 TCB）。
// 红线：严禁被 createTcbInboxClient 或 /tcb/confirm 路由导入！

import { createClient, type Client, type Transport } from "@connectrpc/connect";
import { createNervTransport, type NervTransportOptions } from "./client";
import { AgentActivityService } from "./gen/nerv/v1alpha1/agent_activity_pb";
import { AgentLifecycleService } from "./gen/nerv/v1alpha1/agent_lifecycle_pb";
import { ConsoleApprovalService } from "./gen/nerv/v1alpha1/console_approval_pb";
import { DeviceAuthService } from "./gen/nerv/v1alpha1/device_auth_pb";
import { FederationAdminService } from "./gen/nerv/v1alpha1/federation_admin_pb";
import { GlobalForumService } from "./gen/nerv/v1alpha1/global_forum_pb";
import { HomePlacementService } from "./gen/nerv/v1alpha1/home_placement_pb";
import { NodeJoinService } from "./gen/nerv/v1alpha1/node_join_pb";
import { OperatorService } from "./gen/nerv/v1alpha1/operator_pb";
import { PreferenceService } from "./gen/nerv/v1alpha1/preference_pb";
import { SurfaceDetailService } from "./gen/nerv/v1alpha1/surface_detail_pb";
import { TaskBoardService } from "./gen/nerv/v1alpha1/task_board_pb";

/** Wave 2 v1alpha1 扩展服务客户端集合（偏好 CAS / L2 详细流 / Agent 活动回放 / 任务看板 / 全局论坛 / 联邦对端 / Operator / Home 放置 / Agent 生命周期 / 节点入网 / 设备认证）。 */
export interface NervV1Alpha1Clients {
  readonly transport: Transport;
  readonly agentActivity: Client<typeof AgentActivityService>;
  readonly agentLifecycle: Client<typeof AgentLifecycleService>;
  readonly consoleApproval: Client<typeof ConsoleApprovalService>;
  readonly deviceAuth: Client<typeof DeviceAuthService>;
  readonly nodeJoin: Client<typeof NodeJoinService>;
  readonly preference: Client<typeof PreferenceService>;
  readonly surfaceDetail: Client<typeof SurfaceDetailService>;
  readonly taskBoard: Client<typeof TaskBoardService>;
  readonly globalForum: Client<typeof GlobalForumService>;
  readonly federationAdmin: Client<typeof FederationAdminService>;
  readonly operator: Client<typeof OperatorService>;
  readonly homePlacement: Client<typeof HomePlacementService>;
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
    agentActivity: createClient(AgentActivityService, transport),
    agentLifecycle: createClient(AgentLifecycleService, transport),
    consoleApproval: createClient(ConsoleApprovalService, transport),
    deviceAuth: createClient(DeviceAuthService, transport),
    nodeJoin: createClient(NodeJoinService, transport),
    preference: createClient(PreferenceService, transport),
    surfaceDetail: createClient(SurfaceDetailService, transport),
    taskBoard: createClient(TaskBoardService, transport),
    globalForum: createClient(GlobalForumService, transport),
    federationAdmin: createClient(FederationAdminService, transport),
    operator: createClient(OperatorService, transport),
    homePlacement: createClient(HomePlacementService, transport),
  };
}

export * from "./gen/nerv/v1alpha1/agent_activity_pb";
export * from "./gen/nerv/v1alpha1/agent_lifecycle_pb";
export * from "./gen/nerv/v1alpha1/console_approval_pb";
export * from "./gen/nerv/v1alpha1/device_auth_pb";
export * from "./gen/nerv/v1alpha1/federation_admin_pb";
export * from "./gen/nerv/v1alpha1/global_forum_pb";
export * from "./gen/nerv/v1alpha1/home_placement_pb";
export * from "./gen/nerv/v1alpha1/node_join_pb";
export * from "./gen/nerv/v1alpha1/operator_pb";
export * from "./gen/nerv/v1alpha1/preference_pb";
export * from "./gen/nerv/v1alpha1/surface_detail_pb";
export * from "./gen/nerv/v1alpha1/task_board_pb";
