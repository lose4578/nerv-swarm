// 主控制台全局运行时上下文（客户端、Store、统一 OpResult 三态账本、偏好 CAS 与 Ref 缓存）。

import {
  createNervClients,
  OutcomeStatus,
  type NervClients,
  type OpKey,
  type OpResult,
  type ResolveRefResponse,
} from "@nerv/sdk-ts";
import { createV1Alpha1Clients, type NervV1Alpha1Clients } from "@nerv/sdk-ts/v1alpha1";
import {
  applyCapabilities,
  applyInboxList,
  applyMeshOverview,
  createInitialConsoleState,
  createOpKey,
  createStore,
  detectLocalTrustOnly,
  isDeterministicRpcRejection,
  OpLedger,
  pushActivity,
  pushPulseSample,
  unknownBackoffMs,
  type ConsoleState,
  type OpRecord,
  type Store,
  type ThemeMode,
} from "@nerv/ui-core";

export interface ToastNotice {
  readonly id: string;
  readonly title: string;
  readonly detail?: string;
  readonly tone: "neutral" | "ok" | "warn" | "danger" | "signal";
  readonly cardId?: string;
  readonly opKey?: OpKey;
}

export interface DrawerRequest {
  readonly title: string;
  readonly render: (body: HTMLElement) => void | (() => void);
  /** Store 更新时可选触发已打开抽屉的就地重绘（如 tcb_origin 清空时立即移除旧签字链接）。 */
  readonly onStoreUpdate?: (body: HTMLElement) => void;
  readonly badge?: string;
  readonly mode?: "detail" | "operator" | "l2";
}

export interface StopGateScope {
  readonly kind: "global" | "node" | "swarm" | "agent";
  readonly targetId?: string;
}

export interface AppContext {
  readonly origin: string;
  readonly clientId: string;
  readonly clients: NervClients;
  readonly v1alpha1: NervV1Alpha1Clients;
  readonly store: Store<ConsoleState>;
  readonly ledger: OpLedger;
  navigate(path: string): void;
  openDrawer(req: DrawerRequest): void;
  closeDrawer(): void;
  openStopGate(scope?: StopGateScope): void;
  openPalette(): void;
  openQuickOperator(): void;
  pushToast(notice: Omit<ToastNotice, "id">): void;
  makeOpKey(targetScope: string, opId?: string): OpKey;
  executeOp<T extends { result?: OpResult; pendingCardId?: string }>(
    label: string,
    opKey: OpKey,
    call: () => Promise<T>,
  ): Promise<T | undefined>;
  lookupOp(opKey: OpKey): Promise<OpRecord | undefined>;
  resolveRefCached(uri: string): Promise<ResolveRefResponse>;
  setTheme(theme: ThemeMode): Promise<void>;
  toggleRail(): Promise<void>;
  setDrawerWidth(width: number): void;
  refreshAll(): Promise<void>;
  dispose(): void;
}

const PREF_STORAGE_KEY = "nerv.web-console.ui.v1";

export function readInitialTheme(): ThemeMode {
  try {
    const raw = window.localStorage.getItem(PREF_STORAGE_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as { theme?: string };
      if (parsed.theme === "light" || parsed.theme === "dark") return parsed.theme;
    }
  } catch {
    // 忽略受限环境 localStorage 不可用
  }
  if (typeof window !== "undefined" && window.matchMedia?.("(prefers-color-scheme: light)").matches) {
    return "light";
  }
  return "dark";
}

export function createAppContext(hooks: {
  navigate: (path: string) => void;
  openDrawer: (req: DrawerRequest) => void;
  closeDrawer: () => void;
  openStopGate: (scope?: StopGateScope) => void;
  openPalette: () => void;
  openQuickOperator: () => void;
  onToast: (toast: ToastNotice) => void;
  origin?: string;
  clients?: NervClients;
  v1alpha1?: NervV1Alpha1Clients;
}): AppContext {
  const origin = hooks.origin ?? window.location.origin;
  const clients = hooks.clients ?? createNervClients({ baseUrl: origin });
  const v1alpha1 = hooks.v1alpha1 ?? createV1Alpha1Clients(clients.transport);
  const initialTheme = readInitialTheme();
  document.documentElement.setAttribute("data-theme", initialTheme);

  const store = createStore<ConsoleState>({
    ...createInitialConsoleState(initialTheme),
    localTrustOnly: detectLocalTrustOnly(origin, false),
  });
  const ledger = new OpLedger(100);
  const clientId = `web-${Date.now().toString(36)}-${Math.random().toString(16).slice(2, 8)}`;
  const refCache = new Map<string, { at: number; res: ResolveRefResponse }>();
  const lookupTimers = new Set<number>();
  let disposed = false;
  let refreshSeq = 0;
  let prefFetched = false;

  const pushToast = (notice: Omit<ToastNotice, "id">) => {
    hooks.onToast({
      ...notice,
      id: `${Date.now()}-${Math.random().toString(16).slice(2, 7)}`,
    });
  };

  const makeOpKey = (targetScope: string, opId?: string): OpKey => {
    const st = store.get();
    return createOpKey({
      issuer: st.principal?.issuer || st.authorityId || "web-console",
      subjectId: st.principal?.subjectId || st.principal?.ownerId || clientId,
      targetScope,
      opId,
    });
  };

  const persistUiPrefs = async () => {
    const st = store.get();
    const payload = JSON.stringify({
      theme: st.theme,
      railExpanded: st.railExpanded,
      drawerWidth: st.drawerWidth,
    });
    try {
      window.localStorage.setItem(PREF_STORAGE_KEY, payload);
    } catch {
      // ignore
    }
    try {
      const res = await v1alpha1.preference.putUserPreferenceDoc({
        namespace: "web-console.ui",
        expectedKvRevision: st.prefRevision,
        contentType: "application/json",
        payload: new TextEncoder().encode(payload),
      });
      if (res.doc) {
        store.update((prev) => ({ ...prev, prefRevision: res.doc!.kvRevision }));
      }
    } catch {
      // PreferenceService 为 Wave 2 可选增强，后端未挂载时静默退回 localStorage
    }
  };

  const scheduleUnknownLookup = (opKey: OpKey, attempt: number) => {
    if (disposed || attempt >= 5) return;
    const timer = window.setTimeout(() => {
      lookupTimers.delete(timer);
      if (disposed) return;
      void (async () => {
        const rec = await lookupOp(opKey);
        if (!disposed && rec?.lifecycle === "unknown") {
          scheduleUnknownLookup(opKey, attempt + 1);
        }
      })();
    }, unknownBackoffMs(attempt));
    lookupTimers.add(timer);
  };

  const lookupOp = async (opKey: OpKey): Promise<OpRecord | undefined> => {
    try {
      const res = await clients.diagnostic.lookupOperation({ key: opKey });
      const settled = ledger.settle(opKey.opId, res.result);
      if (settled && settled.lifecycle !== "unknown") {
        pushToast({
          title: `${settled.label} 查账完成`,
          detail: settled.lifecycle === "accepted" ? "已确认生效" : settled.errorMessage,
          tone: settled.lifecycle === "accepted" ? "ok" : "danger",
          opKey,
        });
      }
      return settled;
    } catch {
      return ledger.get(opKey.opId);
    }
  };

  const executeOp = async <T extends { result?: OpResult; pendingCardId?: string }>(
    label: string,
    opKey: OpKey,
    call: () => Promise<T>,
  ): Promise<T | undefined> => {
    ledger.begin(opKey, label);
    try {
      const res = await call();
      const settled = ledger.settle(opKey.opId, res.result, res.pendingCardId);
      if (settled?.lifecycle === "pending_card") {
        const directEnabled = store.get().supportedFeatures.includes("console_direct_approval");
        pushToast({
          title: directEnabled ? `${label} · 待批复` : `${label} · 需要主权签字`,
          detail: directEnabled
            ? `卡片 ${res.pendingCardId} 已创建，可直接点击同意/拒绝批复。`
            : `卡片 ${res.pendingCardId} 已创建，请前往独立 TCB 确认页签署。`,
          tone: "signal",
          cardId: res.pendingCardId,
          opKey,
        });
      } else if (settled?.lifecycle === "accepted") {
        pushToast({
          title: `${label} · 已接受`,
          detail: `op ${opKey.opId.slice(-6)}`,
          tone: "ok",
          opKey,
        });
      } else if (settled?.lifecycle === "rejected") {
        pushToast({
          title: `${label} · 已拒绝`,
          detail: settled.errorMessage,
          tone: "danger",
          opKey,
        });
      } else {
        pushToast({
          title: `${label} · 结果未知 (UNKNOWN)`,
          detail: "已启动自动查账，严禁盲目换 op_id 重发。",
          tone: "warn",
          opKey,
        });
        scheduleUnknownLookup(opKey, 0);
      }
      store.update((prev) =>
        pushActivity(prev, {
          scope: opKey.targetScope,
          summary: `${label} → ${settled?.lifecycle ?? "unknown"}`,
          tone:
            settled?.lifecycle === "accepted"
              ? "ok"
              : settled?.lifecycle === "pending_card"
                ? "signal"
                : settled?.lifecycle === "rejected"
                  ? "danger"
                  : "warn",
        }),
      );
      return res;
    } catch (err) {
      if (isDeterministicRpcRejection(err)) {
        const rejected = ledger.markDeterministicRejection(opKey.opId, err);
        pushToast({
          title: `${label} · 已拒绝`,
          detail: rejected?.errorMessage ?? (err instanceof Error ? err.message : String(err)),
          tone: "danger",
          opKey,
        });
        store.update((prev) =>
          pushActivity(prev, {
            scope: opKey.targetScope,
            summary: `${label} → rejected`,
            tone: "danger",
          }),
        );
        return undefined;
      }
      ledger.markNetworkUnknown(opKey.opId, err);
      pushToast({
        title: `${label} · 结果未知 (网络异常)`,
        detail: err instanceof Error ? err.message : String(err),
        tone: "warn",
        opKey,
      });
      store.update((prev) =>
        pushActivity(prev, {
          scope: opKey.targetScope,
          summary: `${label} → unknown`,
          tone: "warn",
        }),
      );
      scheduleUnknownLookup(opKey, 0);
      return undefined;
    }
  };

  const resolveRefCached = async (uri: string): Promise<ResolveRefResponse> => {
    const hit = refCache.get(uri);
    if (hit && Date.now() - hit.at < 60_000) return hit.res;
    const res = await clients.collab.resolveRef({ uri });
    refCache.set(uri, { at: Date.now(), res });
    return res;
  };

  const refreshAll = async (): Promise<void> => {
    const mySeq = ++refreshSeq;
    const settle = <T>(p: Promise<T>): Promise<T | undefined> => p.catch(() => undefined);

    const [
      cap,
      overview,
      inbox,
      nodesRes,
      topoRes,
      swarmsRes,
      agentsRes,
      projectsRes,
      profilesRes,
      roomsRes,
      proposalsRes,
      delegationsRes,
      capsRes,
      opsRes,
      cacheRes,
      peersRes,
      homesRes,
    ] = await Promise.all([
      settle(clients.diagnostic.getCapabilities({})),
      settle(clients.swarm.getMeshOverview({ pageSize: 50 })),
      settle(clients.inbox.listInbox({ clientId })),
      settle(clients.mesh.listNodes({})),
      settle(clients.mesh.getTopology({})),
      settle(clients.swarm.listSwarms({ pageSize: 100 })),
      settle(clients.swarm.listAgents({ pageSize: 200 })),
      settle(clients.swarm.listProjects({})),
      settle(v1alpha1.agentLifecycle.listProfiles({})),
      settle(clients.collab.listRooms({ includeClosed: true, pageSize: 100 })),
      settle(clients.federation.listProposals({ pageSize: 100 })),
      settle(clients.federation.listDelegations({})),
      settle(clients.diagnostic.listCapabilityEvidence({})),
      settle(clients.diagnostic.listOperations({ pageSize: 0 })),
      settle(clients.diagnostic.getCacheMetrics({})),
      settle(v1alpha1.federationAdmin.listPeers({})),
      settle(v1alpha1.homePlacement.listSwarmHomes({})),
    ]);

    if (disposed || mySeq !== refreshSeq) return;

    store.update((prev) => {
      let next = cap ? applyCapabilities(prev, cap) : prev;
      if (overview) {
        next = {
          ...next,
          dashboard: applyMeshOverview(next.dashboard, overview),
          truncatedSwarms: overview.truncatedCount,
          localTrustOnly: next.localTrustOnly || overview.localTrustOnly,
          connection: "live",
        };
      } else if (!cap) {
        next = { ...next, connection: "disconnected" };
      }
      if (inbox) {
        next = {
          ...next,
          dashboard: applyInboxList(next.dashboard, inbox),
        };
      }
      return {
        ...next,
        pulseBins: pushPulseSample(next.pulseBins, overview ? 1 : 0),
        nodes: nodesRes?.nodes ?? next.nodes,
        topologyEdges: topoRes?.edges ?? next.topologyEdges,
        swarms: swarmsRes?.swarms ?? next.swarms,
        agents: agentsRes?.agents ?? next.agents,
        projects: projectsRes?.projects ?? next.projects,
        profiles: profilesRes?.profiles ?? next.profiles,
        rooms: roomsRes?.rooms ?? next.rooms,
        proposals: proposalsRes?.proposals ?? next.proposals,
        proposalCardIds: proposalsRes?.myCardIds ?? next.proposalCardIds,
        delegations: delegationsRes?.delegations ?? next.delegations,
        capabilities: capsRes?.items ?? next.capabilities,
        serverOperations: opsRes?.results ?? next.serverOperations,
        cacheMetrics: cacheRes?.metrics ?? next.cacheMetrics,
        peers: peersRes?.peers ?? next.peers,
        swarmHomes: homesRes?.homes ?? next.swarmHomes,
      };
    });

    // 加载云端偏好（仅非 TCB 主控台；每个 SPA 会话最多探测一次，避免新账号无文档时反复触发 NotFound 404）
    if (mySeq === refreshSeq && !prefFetched && store.get().prefRevision === 0n) {
      prefFetched = true;
      const prefRes = await settle(
        v1alpha1.preference.getUserPreferenceDoc({ namespace: "web-console.ui" }),
      );
      if (disposed || mySeq !== refreshSeq) return;
      if (prefRes?.doc && prefRes.doc.payload.length > 0) {
        try {
          const doc = JSON.parse(new TextDecoder().decode(prefRes.doc.payload)) as {
            theme?: ThemeMode;
            railExpanded?: boolean;
            drawerWidth?: number;
          };
          store.update((prev) => ({
            ...prev,
            theme: doc.theme === "light" || doc.theme === "dark" ? doc.theme : prev.theme,
            railExpanded: typeof doc.railExpanded === "boolean" ? doc.railExpanded : prev.railExpanded,
            drawerWidth:
              typeof doc.drawerWidth === "number"
                ? Math.min(760, Math.max(360, doc.drawerWidth))
                : prev.drawerWidth,
            prefRevision: prefRes.doc!.kvRevision,
          }));
          document.documentElement.setAttribute("data-theme", store.get().theme);
        } catch {
          // 忽略非 JSON 偏好
        }
      }
    }
  };

  return {
    origin,
    clientId,
    clients,
    v1alpha1,
    store,
    ledger,
    navigate: hooks.navigate,
    openDrawer: hooks.openDrawer,
    closeDrawer: hooks.closeDrawer,
    openStopGate: hooks.openStopGate,
    openPalette: hooks.openPalette,
    openQuickOperator: hooks.openQuickOperator,
    pushToast,
    makeOpKey,
    executeOp,
    lookupOp,
    resolveRefCached,
    setTheme: async (theme) => {
      document.documentElement.setAttribute("data-theme", theme);
      store.update((prev) => ({ ...prev, theme }));
      await persistUiPrefs();
    },
    toggleRail: async () => {
      store.update((prev) => ({ ...prev, railExpanded: !prev.railExpanded }));
      await persistUiPrefs();
    },
    setDrawerWidth: (width) => {
      const clamped = Math.min(760, Math.max(360, Math.round(width)));
      store.update((prev) => ({ ...prev, drawerWidth: clamped }));
      void persistUiPrefs();
    },
    refreshAll,
    dispose: () => {
      disposed = true;
      for (const t of lookupTimers) window.clearTimeout(t);
      lookupTimers.clear();
    },
  };
}

export { OutcomeStatus };
