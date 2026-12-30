// vNext 主控制台全局运行时上下文（NervClient、Store<ConsoleState>、SSE 实时流、连接配置与统一 Ref/Artifact 抽屉）。

import {
  createNervClient,
  isNervApiError,
  tryParseNervURI,
  type ArbiterEscalation,
  type ArtifactPayload,
  type ChatRequest,
  type ChatResponse,
  type NervClient,
  type NervSSEEvent,
  type ResolveEscalationResponse,
  type SSESubscription,
} from "@nerv/api-client";
import {
  applyMessagesPage,
  applySSEEvent,
  applyStatusSnapshot,
  applySwarmDetail,
  applySwarmsList,
  createInitialConsoleState,
  createStore,
  describeApiErrorCode,
  describeForumCategory,
  describeForumThreadStatus,
  describeRoomMode,
  describeRoomStatus,
  formatBytes,
  formatChannelLabel,
  formatClockTime,
  formatDigestGroups,
  resolveRefRoute,
  type ConsoleState,
  type Store,
  type ThemeMode,
} from "@nerv/ui-core";
import {
  createRefCallbacks,
  renderIdChip,
  renderMarkdown,
  renderRefChip,
  renderStatusCode,
  renderUnifiedDiff,
} from "./components/primitives";
import { clearChildren, el } from "./dom";
import type { ToastAction, ToastNotice } from "./shell/toasts";

export interface ConnectionConfig {
  readonly baseUrl: string;
  readonly token: string;
}

export interface DrawerRequest {
  readonly title: string;
  readonly render: (body: HTMLElement) => void | (() => void);
  readonly onStoreUpdate?: (body: HTMLElement) => void;
  readonly badge?: string;
}

export interface AppContext {
  readonly store: Store<ConsoleState>;
  readonly getClient: () => NervClient;
  readonly getConnectionConfig: () => ConnectionConfig;
  readonly getPulseBins: () => readonly number[];
  readonly isCustomClient: boolean;
  navigate(path: string): void;
  openDrawer(req: DrawerRequest): void;
  closeDrawer(): void;
  openPalette(): void;
  openConnectModal(): void;
  openRefDrawer(uri: string): void;
  pushToast(notice: Omit<ToastNotice, "id">): void;
  reportError(title: string, err: unknown): void;
  setTheme(theme: ThemeMode): void;
  toggleRail(): void;
  setDrawerWidth(width: number): void;
  setConnection(config: ConnectionConfig): Promise<void>;
  resetConnection(): Promise<void>;
  selectSwarm(swarmId: string, opts?: { readonly forceReloadMessages?: boolean }): Promise<void>;
  postChat(swarmId: string, req: ChatRequest): Promise<ChatResponse>;
  resolveEscalation(swarmId: string, escId: string): Promise<ResolveEscalationResponse>;
  refreshAll(): Promise<void>;
  startStreams(): void;
  stopStreams(): void;
  dispose(): void;
}

const UI_PREF_KEY = "nerv.web-console.ui.v2";
const CONN_PREF_KEY = "nerv.web-console.connection.v2";
const DEFAULT_FALLBACK_BASE_URL = "http://127.0.0.1:7620";

export function detectDefaultBaseUrl(): string {
  if (typeof window !== "undefined" && window.location) {
    const proto = window.location.protocol;
    if (proto === "http:" || proto === "https:") {
      return "";
    }
  }
  return DEFAULT_FALLBACK_BASE_URL;
}

function readStoredUiPrefs(): { theme?: ThemeMode; railCollapsed?: boolean; drawerWidth?: number } {
  try {
    const raw = window.localStorage?.getItem(UI_PREF_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw) as {
      theme?: string;
      railCollapsed?: boolean;
      drawerWidth?: number;
    };
    return {
      theme: parsed.theme === "light" || parsed.theme === "dark" ? parsed.theme : undefined,
      railCollapsed: typeof parsed.railCollapsed === "boolean" ? parsed.railCollapsed : undefined,
      drawerWidth:
        typeof parsed.drawerWidth === "number" && Number.isFinite(parsed.drawerWidth)
          ? Math.min(760, Math.max(360, Math.round(parsed.drawerWidth)))
          : undefined,
    };
  } catch {
    return {};
  }
}

function readStoredConnection(): Partial<ConnectionConfig> {
  try {
    const raw = window.localStorage?.getItem(CONN_PREF_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw) as { baseUrl?: string; token?: string };
    return {
      baseUrl: typeof parsed.baseUrl === "string" ? parsed.baseUrl : undefined,
      token: typeof parsed.token === "string" ? parsed.token : undefined,
    };
  } catch {
    return {};
  }
}

function resolveInitialTheme(stored?: ThemeMode): ThemeMode {
  if (stored === "light" || stored === "dark") return stored;
  if (typeof window !== "undefined" && window.matchMedia?.("(prefers-color-scheme: light)").matches) {
    return "light";
  }
  return "dark";
}

export function formatApiErrorMessage(err: unknown): string {
  if (isNervApiError(err)) {
    const hint = describeApiErrorCode(err.code);
    return err.message && err.message !== hint ? `${err.message} (${err.code})` : hint;
  }
  return err instanceof Error ? err.message : String(err);
}

function looksLikeUnifiedDiff(text: string, contentType: string, filename?: string): boolean {
  const ct = contentType.toLowerCase();
  if (ct.includes("diff") || ct.includes("patch")) return true;
  if (filename && /\.(diff|patch)$/i.test(filename)) return true;
  return /^(?:diff --git |--- .+\n\+\+\+ |@@ -\d+)/m.test(text);
}

export function createAppContext(hooks: {
  readonly navigate: (path: string) => void;
  readonly openDrawer: (req: DrawerRequest) => void;
  readonly closeDrawer: () => void;
  readonly openPalette: () => void;
  readonly openConnectModal: () => void;
  readonly onToast: (toast: ToastNotice) => void;
  readonly onPulse?: () => void;
  readonly baseUrl?: string;
  readonly token?: string;
  readonly client?: NervClient;
  readonly disableStreams?: boolean;
}): AppContext {
  const uiPrefs = readStoredUiPrefs();
  const storedConn = readStoredConnection();
  const initialTheme = resolveInitialTheme(uiPrefs.theme);
  document.documentElement?.setAttribute?.("data-theme", initialTheme);

  let connConfig: ConnectionConfig = {
    baseUrl:
      hooks.baseUrl !== undefined
        ? hooks.baseUrl.trim()
        : storedConn.baseUrl !== undefined
          ? storedConn.baseUrl.trim()
          : detectDefaultBaseUrl(),
    token:
      hooks.token !== undefined
        ? hooks.token.trim()
        : storedConn.token !== undefined
          ? storedConn.token.trim()
          : "",
  };

  let client: NervClient =
    hooks.client ??
    createNervClient({
      baseUrl: connConfig.baseUrl,
      getToken: () => connConfig.token || undefined,
    });
  const isCustomClient = Boolean(hooks.client);

  const store = createStore<ConsoleState>(
    createInitialConsoleState({
      theme: initialTheme,
      railCollapsed: uiPrefs.railCollapsed ?? false,
      drawerWidth: uiPrefs.drawerWidth ?? 460,
    }),
  );

  const pulseBins: number[] = Array.from({ length: 24 }, () => 0);
  const artifactCache = new Map<string, ArtifactPayload>();
  let globalStream: SSESubscription | null = null;
  let swarmStream: SSESubscription | null = null;
  let subscribedSwarmId: string | null = null;
  let streamsActive = false;
  let disposed = false;
  let refreshEpoch = 0;
  let selectEpoch = 0;
  let deferredRefreshTimer = 0;

  const recordPulse = (weight: number) => {
    pulseBins.shift();
    pulseBins.push(weight);
    hooks.onPulse?.();
  };

  const persistUiPrefs = () => {
    try {
      const st = store.get();
      window.localStorage?.setItem(
        UI_PREF_KEY,
        JSON.stringify({
          theme: st.theme,
          railCollapsed: st.railCollapsed,
          drawerWidth: st.drawerWidth,
        }),
      );
    } catch {
      // 受限环境忽略本地持久化失败
    }
  };

  const persistConnection = (cfg: ConnectionConfig) => {
    try {
      window.localStorage?.setItem(CONN_PREF_KEY, JSON.stringify(cfg));
    } catch {
      // 受限环境忽略本地持久化失败
    }
  };

  const pushToast = (notice: Omit<ToastNotice, "id">) => {
    hooks.onToast({
      ...notice,
      id: `${Date.now()}-${Math.random().toString(16).slice(2, 7)}`,
    });
  };

  const reportError = (title: string, err: unknown) => {
    const detail = formatApiErrorMessage(err);
    const action: ToastAction | undefined =
      isNervApiError(err) && err.status === 401
        ? { label: "配置连接", onClick: () => hooks.openConnectModal() }
        : undefined;
    pushToast({ title, detail, tone: "danger", action });
  };

  const scheduleLightRefresh = () => {
    window.clearTimeout(deferredRefreshTimer);
    deferredRefreshTimer = window.setTimeout(() => {
      if (disposed) return;
      void client
        .getStatus()
        .then((status) => {
          if (!disposed) store.update((prev) => applyStatusSnapshot(prev, status));
        })
        .catch(() => {});
    }, 350);
  };

  const handleSSEEvent = (ev: NervSSEEvent) => {
    if (disposed) return;
    recordPulse(ev.event === "snapshot" ? 1 : 2);
    store.update((prev) => applySSEEvent(prev, ev));

    // 新蜂群或 Arbiter 升级到达时，轻量同步一次状态摘要或活跃详情
    if (ev.event === "arbiter") {
      const sid = ev.data.swarm_id;
      if (sid && store.get().activeSwarmId === sid) {
        void client
          .getSwarm(sid, { include_resolved: true })
          .then((detail) => {
            if (!disposed && store.get().activeSwarmId === sid) {
              store.update((prev) => applySwarmDetail(prev, detail));
            }
          })
          .catch(() => {});
      }
      scheduleLightRefresh();
    } else if (ev.event === "message" || ev.event === "agent_state") {
      const sid = ev.data.swarm_id;
      if (sid && !store.get().swarms.some((s) => s.id === sid)) {
        scheduleLightRefresh();
      }
    }
  };

  const stopSwarmStream = () => {
    swarmStream?.close();
    swarmStream = null;
    subscribedSwarmId = null;
  };

  const ensureSwarmStream = (swarmId: string, lastSeq?: number) => {
    if (disposed || hooks.disableStreams || !streamsActive || !swarmId) return;
    if (subscribedSwarmId === swarmId && swarmStream) return;
    stopSwarmStream();
    subscribedSwarmId = swarmId;
    swarmStream = client.subscribeSwarmEvents(swarmId, {
      lastEventId: lastSeq && lastSeq > 0 ? lastSeq : undefined,
      reconnect: true,
      onEvent: handleSSEEvent,
      onHeartbeat: () => recordPulse(1),
      onError: () => {
        // 全局流统一反映连接健康态，单蜂群流自动按退避重连
      },
    });
  };

  const startStreams = () => {
    if (disposed || hooks.disableStreams || streamsActive) return;
    streamsActive = true;
    globalStream?.close();
    globalStream = client.subscribeEvents({
      reconnect: true,
      onEvent: handleSSEEvent,
      onHeartbeat: () => recordPulse(1),
      onStateChange: (sseState) => {
        if (disposed) return;
        const mapped =
          sseState === "open"
            ? "live"
            : sseState === "reconnecting"
              ? "reconnecting"
              : sseState === "connecting"
                ? "connecting"
                : "disconnected";
        store.update((prev) => (prev.connection === mapped ? prev : { ...prev, connection: mapped }));
      },
      onError: (err) => {
        if (disposed) return;
        if (isNervApiError(err) && err.status === 401) {
          reportError("实时事件流认证失败", err);
        }
      },
    });
    const curSwarmId = store.get().activeSwarmId;
    if (curSwarmId) {
      ensureSwarmStream(curSwarmId, store.get().messagesHead);
    }
  };

  const stopStreams = () => {
    streamsActive = false;
    globalStream?.close();
    globalStream = null;
    stopSwarmStream();
    if (!disposed) {
      store.update((prev) => ({ ...prev, connection: "disconnected" }));
    }
  };

  const selectSwarm = async (
    swarmId: string,
    opts?: { readonly forceReloadMessages?: boolean },
  ): Promise<void> => {
    const sid = swarmId.trim();
    if (!sid || disposed) return;
    const myEpoch = ++selectEpoch;
    const prevSwarmId = store.get().activeSwarmId;
    const switching = prevSwarmId !== sid;

    if (switching) {
      store.update((prev) => ({
        ...prev,
        activeSwarmId: sid,
        messages: [],
        messagesHead: 0,
      }));
    }

    try {
      const detail = await client.getSwarm(sid, { include_resolved: true });
      if (disposed || myEpoch !== selectEpoch) return;
      store.update((prev) => applySwarmDetail(prev, detail));

      const needMsgs =
        switching ||
        Boolean(opts?.forceReloadMessages) ||
        store.get().messages.length === 0 ||
        detail.head > store.get().messagesHead;

      if (needMsgs) {
        const msgRes = await client.getMessages(
          sid,
          switching || opts?.forceReloadMessages || store.get().messages.length === 0
            ? { tail: 200 }
            : { since: store.get().messagesHead },
        );
        if (disposed || myEpoch !== selectEpoch) return;
        store.update((prev) =>
          applyMessagesPage(prev, msgRes, {
            replace: switching || Boolean(opts?.forceReloadMessages),
          }),
        );
      }

      ensureSwarmStream(sid, store.get().messagesHead);
    } catch (err) {
      if (!disposed && myEpoch === selectEpoch) {
        reportError(`加载蜂群 ${sid} 失败`, err);
      }
    }
  };

  const syncSwarmEscalationState = async (swarmId: string): Promise<void> => {
    if (disposed) return;
    const isCurrentDetail =
      store.get().activeSwarmId === swarmId || store.get().swarmDetail?.swarm.id === swarmId;
    const [detailRes, statusRes] = await Promise.all([
      isCurrentDetail
        ? client.getSwarm(swarmId, { include_resolved: true }).catch(() => undefined)
        : Promise.resolve(undefined),
      client.getStatus().catch(() => undefined),
    ]);
    if (disposed) return;
    store.update((prev) => {
      let next = prev;
      if (statusRes) next = applyStatusSnapshot(next, statusRes);
      if (detailRes && (next.activeSwarmId === swarmId || next.swarmDetail?.swarm.id === swarmId)) {
        next = applySwarmDetail(next, detailRes);
      }
      return next;
    });
  };

  const applyResolvedEscalationsLocally = (
    prev: ConsoleState,
    swarmId: string,
    resolvedIds: readonly string[],
    updatedEsc?: ArbiterEscalation,
  ): ConsoleState => {
    const idSet = new Set(resolvedIds.map((id) => id.trim()).filter(Boolean));
    if (idSet.size === 0) return prev;
    const nowIso = new Date().toISOString();

    let nextDetail = prev.swarmDetail;
    let newlyResolvedCount = 0;
    if (nextDetail && nextDetail.swarm.id === swarmId) {
      let changed = false;
      const nextEscs = nextDetail.escalations.map((esc) => {
        if (!idSet.has(esc.id)) return esc;
        if (updatedEsc && updatedEsc.id === esc.id) {
          if (!esc.resolved && updatedEsc.resolved) newlyResolvedCount += 1;
          changed = true;
          return updatedEsc;
        }
        if (esc.resolved) return esc;
        newlyResolvedCount += 1;
        changed = true;
        return { ...esc, resolved: true, resolved_at: esc.resolved_at ?? nowIso };
      });
      if (changed) {
        nextDetail = { ...nextDetail, escalations: nextEscs };
      }
    }

    let nextSwarms = prev.swarms;
    const swIdx = prev.swarms.findIndex((s) => s.id === swarmId);
    if (swIdx >= 0) {
      const targetPending =
        nextDetail && nextDetail.swarm.id === swarmId
          ? nextDetail.escalations.filter((e) => !e.resolved).length
          : Math.max(0, prev.swarms[swIdx].pending_escalations - Math.max(newlyResolvedCount, idSet.size));
      if (prev.swarms[swIdx].pending_escalations !== targetPending) {
        const copy = prev.swarms.slice();
        copy[swIdx] = { ...copy[swIdx], pending_escalations: targetPending };
        nextSwarms = copy;
      }
    }

    if (nextDetail === prev.swarmDetail && nextSwarms === prev.swarms) return prev;
    return { ...prev, swarmDetail: nextDetail, swarms: nextSwarms };
  };

  const postChat = async (swarmId: string, req: ChatRequest): Promise<ChatResponse> => {
    const cleanRefs = req.refs?.map((r) => r.trim()).filter(Boolean);
    const cleanResolveIds = req.resolve_escalation_ids?.map((id) => id.trim()).filter(Boolean);
    const payload: ChatRequest = {
      text: req.text,
      refs: cleanRefs && cleanRefs.length > 0 ? cleanRefs : undefined,
      resolve_escalation_ids:
        cleanResolveIds && cleanResolveIds.length > 0 ? cleanResolveIds : undefined,
    };
    const res = await client.postChat(swarmId, payload);
    if (disposed) return res;

    store.update((prev) => {
      let next = applyMessagesPage(prev, {
        messages: [res.message],
        head: res.head,
        truncated: false,
      });
      if (cleanResolveIds && cleanResolveIds.length > 0) {
        next = applyResolvedEscalationsLocally(next, swarmId, cleanResolveIds);
      }
      return next;
    });

    if (cleanResolveIds && cleanResolveIds.length > 0) {
      await syncSwarmEscalationState(swarmId);
    }
    return res;
  };

  const resolveEscalation = async (
    swarmId: string,
    escId: string,
  ): Promise<ResolveEscalationResponse> => {
    const res = await client.resolveEscalation(swarmId, escId);
    if (disposed) return res;
    store.update((prev) =>
      applyResolvedEscalationsLocally(prev, swarmId, [escId], res.escalation),
    );
    await syncSwarmEscalationState(swarmId);
    return res;
  };

  const refreshAll = async (): Promise<void> => {
    if (disposed) return;
    const myEpoch = ++refreshEpoch;
    const settle = <T>(p: Promise<T>): Promise<T | undefined> => p.catch(() => undefined);

    const [statusRes, swarmsRes, roomsRes, forumRes, memRes] = await Promise.all([
      settle(client.getStatus()),
      settle(client.listSwarms({ include: "agents" })),
      settle(client.listRooms()),
      settle(client.listForumThreads({ limit: 100 })),
      settle(client.searchMemory({ limit: 50 })),
    ]);

    if (disposed || myEpoch !== refreshEpoch) return;

    store.update((prev) => {
      let next = prev;
      if (statusRes) next = applyStatusSnapshot(next, statusRes);
      if (swarmsRes) next = applySwarmsList(next, swarmsRes);
      if (roomsRes) next = { ...next, rooms: roomsRes.rooms };
      if (forumRes) next = { ...next, forumThreads: forumRes.threads };
      if (memRes) next = { ...next, memories: memRes.entries };
      if (statusRes || swarmsRes) {
        if (next.connection === "connecting" && hooks.disableStreams) {
          next = { ...next, connection: "live" };
        }
      } else if (!statusRes && !swarmsRes && hooks.disableStreams) {
        next = { ...next, connection: "disconnected" };
      }
      return next;
    });
    recordPulse(statusRes || swarmsRes ? 1 : 0);

    const cur = store.get();
    let targetSwarmId = cur.activeSwarmId;
    if (targetSwarmId && !cur.swarms.some((s) => s.id === targetSwarmId)) {
      targetSwarmId = null;
    }
    if (!targetSwarmId && cur.swarms.length > 0) {
      const firstActive = cur.swarms.find((s) => s.status === "active") ?? cur.swarms[0];
      targetSwarmId = firstActive.id;
    }
    if (targetSwarmId) {
      await selectSwarm(targetSwarmId);
    }
  };

  const setConnection = async (nextCfg: ConnectionConfig): Promise<void> => {
    connConfig = {
      baseUrl: nextCfg.baseUrl.trim(),
      token: nextCfg.token.trim(),
    };
    persistConnection(connConfig);
    artifactCache.clear();
    if (!isCustomClient) {
      client = createNervClient({
        baseUrl: connConfig.baseUrl,
        getToken: () => connConfig.token || undefined,
      });
    }
    const wasActive = streamsActive;
    stopStreams();
    store.update((prev) => ({
      ...prev,
      activeSwarmId: null,
      swarmDetail: null,
      messages: [],
      messagesHead: 0,
      activeRoom: null,
      activeForumThread: null,
      connection: "connecting",
    }));
    await refreshAll();
    if (wasActive && !hooks.disableStreams) {
      startStreams();
    }
  };

  const resetConnection = async (): Promise<void> => {
    try {
      window.localStorage?.removeItem(CONN_PREF_KEY);
    } catch {
      // 忽略受限环境
    }
    await setConnection({ baseUrl: detectDefaultBaseUrl(), token: "" });
  };

  const openRefDrawer = (uri: string) => {
    const parsed = tryParseNervURI(uri);
    if (!parsed) {
      pushToast({ title: "无法识别的引用 URI", detail: uri, tone: "warn" });
      return;
    }

    const activeSwarmId = store.get().activeSwarmId ?? undefined;
    const route = resolveRefRoute(parsed.raw, { swarmId: activeSwarmId });
    const refCb = createRefCallbacks({
      openRefDrawer,
      navigate: hooks.navigate,
      pushToast,
    });

    if (parsed.scheme === "artifact") {
      hooks.openDrawer({
        title: `制品 ${parsed.sha256.slice(0, 12)}…`,
        badge: "ARTIFACT",
        render: (body) => {
          let closed = false;
          let objectUrl: string | null = null;
          let rawMode = false;
          let loaded: ArtifactPayload | null = artifactCache.get(parsed.sha256) ?? null;

          const renderPayload = () => {
            clearChildren(body);
            if (!loaded) return;
            const art = loaded;

            const copyBtn = el("button", { type: "button", class: "btn btn-sm" }, "复制 URI");
            copyBtn.addEventListener("click", () => {
              if (navigator.clipboard) void navigator.clipboard.writeText(art.uri);
              pushToast({ title: "已复制 artifact:// URI", tone: "neutral" });
            });

            const toggleRawBtn =
              art.encoding === "utf-8"
                ? (() => {
                    const b = el(
                      "button",
                      { type: "button", class: "btn btn-ghost btn-sm" },
                      rawMode ? "格式化预览" : "原始文本",
                    );
                    b.addEventListener("click", () => {
                      rawMode = !rawMode;
                      renderPayload();
                    });
                    return b;
                  })()
                : null;

            body.append(
              el(
                "div",
                { class: "inline-bar row-between" },
                el("span", { class: "mono fg2" }, `${art.content_type} · ${formatBytes(art.size)}`),
                el("div", { class: "inline-bar" }, toggleRawBtn, copyBtn),
              ),
              el(
                "dl",
                { class: "kv-grid" },
                el("dt", undefined, "URI"),
                el("dd", { class: "mono" }, art.uri),
                el("dt", undefined, "SHA-256"),
                el("dd", { class: "mono" }, formatDigestGroups(art.sha256)),
                art.filename ? el("dt", undefined, "文件名") : null,
                art.filename ? el("dd", { class: "mono" }, art.filename) : null,
              ),
            );

            if (art.encoding === "utf-8") {
              const text = art.text ?? art.content;
              if (rawMode) {
                body.appendChild(el("pre", { class: "md-pre" }, text));
              } else if (looksLikeUnifiedDiff(text, art.content_type, art.filename)) {
                body.appendChild(renderUnifiedDiff(text));
              } else {
                body.appendChild(renderMarkdown(text, refCb));
              }
            } else {
              if (!objectUrl && typeof URL !== "undefined" && typeof URL.createObjectURL === "function") {
                const copyBytes = new Uint8Array(art.bytes.byteLength);
                copyBytes.set(art.bytes);
                objectUrl = URL.createObjectURL(
                  new Blob([copyBytes], { type: art.content_type || "application/octet-stream" }),
                );
              }
              if (objectUrl && art.content_type.toLowerCase().startsWith("image/")) {
                body.appendChild(el("img", { src: objectUrl, alt: art.filename || art.uri }));
              }
              if (objectUrl) {
                body.appendChild(
                  el(
                    "a",
                    {
                      href: objectUrl,
                      download: art.filename || `${art.sha256.slice(0, 12)}.bin`,
                      class: "btn btn-primary btn-sm",
                    },
                    `下载二进制制品 (${formatBytes(art.size)})`,
                  ),
                );
              } else {
                body.appendChild(
                  el("div", { class: "muted text-12" }, `二进制载荷 (${formatBytes(art.size)})，编码 base64。`),
                );
              }
            }
          };

          if (loaded) {
            renderPayload();
          } else {
            body.appendChild(el("div", { class: "muted mono" }, `正在读取 ${parsed.raw}…`));
            void client
              .getArtifact(parsed.sha256)
              .then((payload) => {
                if (closed) return;
                artifactCache.set(parsed.sha256, payload);
                loaded = payload;
                renderPayload();
              })
              .catch((err) => {
                if (closed) return;
                clearChildren(body);
                body.appendChild(
                  el("div", { class: "modal-error" }, `读取制品失败：${formatApiErrorMessage(err)}`),
                );
              });
          }

          return () => {
            closed = true;
            if (objectUrl && typeof URL !== "undefined" && typeof URL.revokeObjectURL === "function") {
              URL.revokeObjectURL(objectUrl);
              objectUrl = null;
            }
          };
        },
      });
      return;
    }

    if (parsed.scheme === "msg") {
      hooks.openDrawer({
        title: `消息 #${parsed.seq}`,
        badge: "MESSAGE REF",
        render: (body) => {
          let closed = false;
          const renderMsg = (msg: {
            seq: number;
            sender_name: string;
            channel?: string;
            text: string;
            spilled_uri?: string;
            refs?: readonly string[];
            created_at: string;
          }) => {
            clearChildren(body);
            const jumpBtn = route
              ? (() => {
                  const b = el("button", { type: "button", class: "btn btn-primary btn-sm" }, route.label);
                  b.addEventListener("click", () => hooks.navigate(route.path));
                  return b;
                })()
              : null;
            body.append(
              el(
                "div",
                { class: "inline-bar row-between" },
                el(
                  "div",
                  { class: "inline-bar" },
                  el("span", { class: "room-seq-badge mono" }, `#${msg.seq}`),
                  el("strong", { class: "mono" }, msg.sender_name),
                  el("span", { class: "muted text-11" }, formatChannelLabel(msg.channel)),
                ),
                jumpBtn,
              ),
              el("div", { class: "mono muted text-11" }, formatClockTime(msg.created_at)),
              renderMarkdown(msg.text, refCb),
            );
            if (msg.spilled_uri) {
              body.appendChild(
                el(
                  "div",
                  { class: "spill-banner" },
                  el("span", { class: "muted text-12" }, "正文已溢出保存为完整制品"),
                  renderRefChip(msg.spilled_uri, refCb, activeSwarmId),
                ),
              );
            }
            if (msg.refs && msg.refs.length > 0) {
              body.appendChild(
                el("div", { class: "inline-bar mt-6" }, ...msg.refs.map((r) => renderRefChip(r, refCb, activeSwarmId))),
              );
            }
          };

          const cached = store.get().messages.find((m) => m.seq === parsed.seq);
          if (cached) {
            renderMsg(cached);
          } else if (activeSwarmId) {
            body.appendChild(el("div", { class: "muted mono" }, `正在读取 msg://${parsed.seq}…`));
            void client
              .getMessages(activeSwarmId, { seqs: [parsed.seq] })
              .then((res) => {
                if (closed) return;
                const hit = res.messages.find((m) => m.seq === parsed.seq);
                if (hit) {
                  renderMsg(hit);
                } else {
                  clearChildren(body);
                  body.appendChild(el("div", { class: "muted" }, `未在当前蜂群找到消息 #${parsed.seq}。`));
                }
              })
              .catch((err) => {
                if (closed) return;
                clearChildren(body);
                body.appendChild(el("div", { class: "modal-error" }, formatApiErrorMessage(err)));
              });
          } else {
            body.appendChild(el("div", { class: "muted" }, "当前尚未选中活跃蜂群，无法解析消息序号。"));
          }

          return () => {
            closed = true;
          };
        },
      });
      return;
    }

    if (parsed.scheme === "room") {
      hooks.openDrawer({
        title: `会议室 ${parsed.id}`,
        badge: "ROOM REF",
        render: (body) => {
          let closed = false;
          body.appendChild(el("div", { class: "muted mono" }, `正在加载 ${parsed.raw}…`));
          void client
            .getRoom(parsed.id)
            .then((res) => {
              if (closed) return;
              clearChildren(body);
              const navBtn = route
                ? (() => {
                    const b = el("button", { type: "button", class: "btn btn-primary btn-sm" }, route.label);
                    b.addEventListener("click", () => hooks.navigate(route.path));
                    return b;
                  })()
                : null;
              body.append(
                el(
                  "div",
                  { class: "inline-bar row-between" },
                  el(
                    "div",
                    { class: "inline-bar" },
                    renderStatusCode(describeRoomMode(res.room.mode)),
                    renderStatusCode(describeRoomStatus(res.room.status)),
                  ),
                  navBtn,
                ),
                el("h2", { class: "text-16" }, res.room.topic),
              );
              const targetMsg =
                parsed.seq !== undefined ? res.messages.find((m) => m.seq === parsed.seq) : undefined;
              const previewMsgs = targetMsg ? [targetMsg] : res.messages.slice(-5);
              if (previewMsgs.length === 0) {
                body.appendChild(el("div", { class: "muted text-12" }, "会议室暂无发言记录。"));
              } else {
                for (const m of previewMsgs) {
                  body.appendChild(
                    el(
                      "div",
                      { class: "forum-reply-card" },
                      el(
                        "div",
                        { class: "inline-bar row-between" },
                        el("strong", { class: "mono" }, `#${m.seq} · ${m.author}`),
                        el("span", { class: "mono muted text-11" }, formatClockTime(m.created_at)),
                      ),
                      renderMarkdown(m.body, refCb),
                    ),
                  );
                }
              }
            })
            .catch((err) => {
              if (closed) return;
              clearChildren(body);
              body.appendChild(el("div", { class: "modal-error" }, formatApiErrorMessage(err)));
            });
          return () => {
            closed = true;
          };
        },
      });
      return;
    }

    if (parsed.scheme === "forum") {
      hooks.openDrawer({
        title: `论坛帖 ${parsed.id}`,
        badge: "FORUM REF",
        render: (body) => {
          let closed = false;
          body.appendChild(el("div", { class: "muted mono" }, `正在加载 ${parsed.raw}…`));
          void client
            .getForumThread(parsed.id)
            .then((res) => {
              if (closed) return;
              clearChildren(body);
              const navBtn = route
                ? (() => {
                    const b = el("button", { type: "button", class: "btn btn-primary btn-sm" }, route.label);
                    b.addEventListener("click", () => hooks.navigate(route.path));
                    return b;
                  })()
                : null;
              body.append(
                el(
                  "div",
                  { class: "inline-bar row-between" },
                  el(
                    "div",
                    { class: "inline-bar" },
                    renderStatusCode(describeForumCategory(res.thread.category)),
                    renderStatusCode(describeForumThreadStatus(res.thread.status)),
                  ),
                  navBtn,
                ),
                el("h2", { class: "text-16" }, res.thread.title),
                el("div", { class: "mono muted text-11" }, `${res.thread.author} · ${formatClockTime(res.thread.created_at)}`),
              );
              const targetReply =
                parsed.seq !== undefined ? res.replies.find((r) => r.seq === parsed.seq) : undefined;
              if (targetReply) {
                body.appendChild(
                  el(
                    "div",
                    { class: "forum-reply-card forum-reply-highlight" },
                    el("strong", { class: "mono" }, `回复 #${targetReply.seq} · ${targetReply.author}`),
                    renderMarkdown(targetReply.body, refCb),
                  ),
                );
              } else {
                body.appendChild(renderMarkdown(res.thread.body, refCb));
              }
            })
            .catch((err) => {
              if (closed) return;
              clearChildren(body);
              body.appendChild(el("div", { class: "modal-error" }, formatApiErrorMessage(err)));
            });
          return () => {
            closed = true;
          };
        },
      });
      return;
    }

    // mem://<id>
    hooks.openDrawer({
      title: `项目活记忆 ${parsed.id}`,
      badge: "MEMORY REF",
      render: (body) => {
        let closed = false;
        const renderEntry = (entry: {
          id: string;
          project_id: string;
          author?: string;
          note: string;
          source_refs?: readonly string[];
          created_at: string;
        }) => {
          clearChildren(body);
          const navBtn = route
            ? (() => {
                const b = el("button", { type: "button", class: "btn btn-primary btn-sm" }, route.label);
                b.addEventListener("click", () => hooks.navigate(route.path));
                return b;
              })()
            : null;
          body.append(
            el(
              "div",
              { class: "inline-bar row-between" },
              renderIdChip(`mem://${entry.id}`, () => pushToast({ title: "已复制记忆 URI", tone: "neutral" }), 10, 6),
              navBtn,
            ),
            el(
              "div",
              { class: "mono muted text-11" },
              `project=${entry.project_id} · ${entry.author || "system"} · ${formatClockTime(entry.created_at)}`,
            ),
            renderMarkdown(entry.note, refCb),
          );
          if (entry.source_refs && entry.source_refs.length > 0) {
            body.appendChild(
              el(
                "div",
                { class: "form-stack mt-6" },
                el("span", { class: "caps" }, "溯源引用 SOURCE REFS"),
                el("div", { class: "inline-bar" }, ...entry.source_refs.map((r) => renderRefChip(r, refCb, activeSwarmId))),
              ),
            );
          }
        };

        const hit = store.get().memories.find((m) => m.id === parsed.id);
        if (hit) {
          renderEntry(hit);
        } else {
          body.appendChild(el("div", { class: "muted mono" }, `正在检索 ${parsed.raw}…`));
          void client
            .searchMemory({ limit: 100 })
            .then((res) => {
              if (closed) return;
              const found = res.entries.find((m) => m.id === parsed.id);
              if (found) renderEntry(found);
              else {
                clearChildren(body);
                body.appendChild(el("div", { class: "muted" }, `未找到记忆条目 ${parsed.id}。`));
              }
            })
            .catch((err) => {
              if (closed) return;
              clearChildren(body);
              body.appendChild(el("div", { class: "modal-error" }, formatApiErrorMessage(err)));
            });
        }
        return () => {
          closed = true;
        };
      },
    });
  };

  return {
    store,
    getClient: () => client,
    getConnectionConfig: () => ({ ...connConfig }),
    getPulseBins: () => pulseBins,
    isCustomClient,
    navigate: hooks.navigate,
    openDrawer: hooks.openDrawer,
    closeDrawer: hooks.closeDrawer,
    openPalette: hooks.openPalette,
    openConnectModal: hooks.openConnectModal,
    openRefDrawer,
    pushToast,
    reportError,
    setTheme: (theme) => {
      document.documentElement?.setAttribute?.("data-theme", theme);
      store.update((prev) => (prev.theme === theme ? prev : { ...prev, theme }));
      persistUiPrefs();
    },
    toggleRail: () => {
      store.update((prev) => ({ ...prev, railCollapsed: !prev.railCollapsed }));
      persistUiPrefs();
    },
    setDrawerWidth: (width) => {
      const clamped = Math.min(760, Math.max(360, Math.round(width)));
      store.update((prev) => (prev.drawerWidth === clamped ? prev : { ...prev, drawerWidth: clamped }));
      persistUiPrefs();
    },
    setConnection,
    resetConnection,
    selectSwarm,
    postChat,
    resolveEscalation,
    refreshAll,
    startStreams,
    stopStreams,
    dispose: () => {
      disposed = true;
      window.clearTimeout(deferredRefreshTimer);
      stopStreams();
    },
  };
}
