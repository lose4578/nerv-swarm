// Antigravity Side-Pane MCP App（SEP-1865 风格）：
// 1. 声明 com.google.antigravity/ui 的 aux_pane 与 global 视图，纯 UI 工具严格标 visibility: ["app"]；
// 2. 消费 L1 摘要与 Wave 2 L2 SurfaceInterest；
// 3. 高保障主权签字严格跳转预绑定权威的 /tcb/confirm，绝不透传偏好或外部权威 URL。

import { createNervClients, type NervClients, type NervTransportOptions } from "@nerv/sdk-ts";
import { createV1Alpha1Clients, type NervV1Alpha1Clients } from "@nerv/sdk-ts/v1alpha1";
import {
  applyInboxList,
  applyMeshOverview,
  createInitialDashboardState,
  type DashboardState,
} from "@nerv/ui-core";

export interface Sep1865ToolDescriptor {
  readonly name: string;
  readonly description: string;
  readonly visibility: readonly ["app"];
}

export interface AntigravityAppManifest {
  readonly protocol: "sep-1865";
  readonly extensionKey: "com.google.antigravity/ui";
  readonly surfaces: {
    readonly aux_pane: { readonly uri: "ui://nerv/aux-pane"; readonly title: string };
    readonly global: { readonly uri: "ui://nerv/global"; readonly title: string };
  };
  readonly tools: readonly Sep1865ToolDescriptor[];
}

export function buildAntigravityAppManifest(): AntigravityAppManifest {
  return {
    protocol: "sep-1865",
    extensionKey: "com.google.antigravity/ui",
    surfaces: {
      aux_pane: { uri: "ui://nerv/aux-pane", title: "Nerv Swarm 辅助栏" },
      global: { uri: "ui://nerv/global", title: "Nerv 全局拓扑与收件箱" },
    },
    tools: [
      {
        name: "nerv_ui_refresh_l1",
        description: "刷新 L1 Swarm 总览与 Attention Inbox 摘要（纯 UI，不入模型上下文）",
        visibility: ["app"],
      },
      {
        name: "nerv_ui_focus_surface",
        description: "更新 Wave 2 L2 SurfaceInterest 焦点（纯 UI，不入模型上下文）",
        visibility: ["app"],
      },
      {
        name: "nerv_ui_open_tcb_confirm",
        description: "生成指向预绑定权威 /tcb/confirm 的规范主权确认路径",
        visibility: ["app"],
      },
    ],
  };
}

/** 生成指向预绑定权威 /tcb/confirm 的规范跳转链接（仅允许 card_id，严禁透传权威 URL 或偏好）。 */
export function buildTcbConfirmLink(boundOrigin: string, cardId: string): string {
  if (!cardId || /[/?#&]/.test(cardId)) {
    throw new Error(`非法 card_id：${JSON.stringify(cardId)}`);
  }
  const url = new URL("/tcb/confirm", boundOrigin);
  url.searchParams.set("card_id", cardId);
  return url.toString();
}

export class AntigravityPaneController {
  readonly boundOrigin: string;
  readonly clients: NervClients;
  readonly v1alpha1: NervV1Alpha1Clients;
  private state: DashboardState = createInitialDashboardState();
  private interestRev = 0n;

  constructor(options: NervTransportOptions) {
    this.boundOrigin = new URL(options.baseUrl).origin;
    this.clients = createNervClients(options);
    this.v1alpha1 = createV1Alpha1Clients(this.clients.transport);
  }

  getState(): DashboardState {
    return this.state;
  }

  async refreshL1(clientId: string): Promise<DashboardState> {
    const [overview, inbox] = await Promise.all([
      this.clients.swarm.getMeshOverview({ pageSize: 50 }),
      this.clients.inbox.listInbox({ clientId }),
    ]);
    this.state = applyInboxList(applyMeshOverview(this.state, overview), inbox);
    return this.state;
  }

  async focusSurface(
    subscriptionId: string,
    target: { scopeRefs?: readonly string[]; agentIds?: readonly string[] },
  ): Promise<bigint> {
    if (!subscriptionId) {
      throw new Error("subscriptionId 不能为空");
    }
    this.interestRev += 1n;
    await this.v1alpha1.surfaceDetail.updateSurfaceInterest({
      subscriptionId,
      interestRev: this.interestRev,
      scopeRefs: target.scopeRefs ? [...target.scopeRefs] : [],
      agentIds: target.agentIds ? [...target.agentIds] : [],
    });
    return this.interestRev;
  }

  openTcbConfirmUrl(cardId: string): string {
    return buildTcbConfirmLink(this.boundOrigin, cardId);
  }
}
