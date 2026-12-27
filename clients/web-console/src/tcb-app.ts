// TCB 独立可信确认页入口（路由：/tcb/confirm）。
// 最高安全红线（Doc 03 & Doc 04）：
// 1. 永久严禁消费任何 UserPreferenceDoc、主题偏好或未经签名的展示元数据；
// 2. 严禁使用任何非安全 HTML 注入；所有内容仅经 textContent 渲染；
// 3. 展示规范 action_digest、结构化 typed_params 与权威名；非公信源/本地强制标红 LOCAL_TRUST_ONLY；
// 4. 跨 Owner 动作永久禁止渲染 SESSION_ONLY 降级按钮；Operator 附注仅置于默认折叠的未签名区块。

import { create } from "@bufbuild/protobuf";
import {
  CardState,
  createTcbInboxClient,
  OpKeySchema,
  type PendingConfirmationCard,
} from "@nerv/sdk-ts";
import {
  createTcbWebAuthnClient,
  type FinishWebAuthnRegisterResponse,
  type TcbWebAuthnClient,
} from "@nerv/sdk-ts/tcb-webauthn";
import {
  buildSessionOnlyPresenceProof,
  buildTcbCardView,
  detectLocalTrustOnly,
  formatPresenceTier,
  requestWebAuthnPresenceProof,
  type TcbCardView,
} from "@nerv/ui-core/tcb";
import { clearChildren, el } from "./dom";

function randomOpId(): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  return `tcb-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

/** 渲染单个 TCB 待确认卡片（纯确定性、零偏好、零未签名主文），导出供单测验证。 */
export function renderTcbCardSection(
  container: HTMLElement,
  card: PendingConfirmationCard,
  origin: string,
  callbacks: {
    onSignVerified: (optionId: string) => Promise<void>;
    onSignSessionOnly: (optionId: string) => Promise<void>;
  },
): TcbCardView {
  clearChildren(container);
  const view = buildTcbCardView(card, origin);

  if (view.localTrustOnly) {
    container.appendChild(
      el(
        "div",
        { class: "banner-danger", role: "alert", "data-tcb-banner": "LOCAL_TRUST_ONLY" },
        "LOCAL_TRUST_ONLY — 当前处于本机/非公信 HTTPS 源，对本机同 UID Agent 无物理隔离防护。",
      ),
    );
  }

  const metaList = el(
    "dl",
    { class: "kv-grid" },
    el("dt", undefined, "权威域 (Authority)"),
    el("dd", { "data-tcb-field": "authority" }, `${view.authorityName} (${view.authorityId})`),
    el("dt", undefined, "动作类型 (action_type)"),
    el("dd", { "data-tcb-field": "action-type" }, view.actionType),
    el("dt", undefined, "卡片 ID / 版本"),
    el("dd", undefined, `${view.cardId} · rev ${view.cardRev.toString()}`),
    el("dt", undefined, "资源 / 策略版本"),
    el(
      "dd",
      undefined,
      `resource_rev=${view.resourceRev.toString()} · policy_rev=${view.policyRev.toString()}`,
    ),
    el("dt", undefined, "要求在场等级"),
    el("dd", undefined, formatPresenceTier(view.requiredPresence)),
    el("dt", undefined, "跨 Owner 主权动作"),
    el(
      "dd",
      { class: view.crossOwner ? "badge-danger" : "badge-neutral" },
      view.crossOwner ? "是（永久禁止 SESSION_ONLY 降级）" : "否（同主权动作）",
    ),
    el("dt", undefined, "过期时间"),
    el("dd", undefined, view.expiresAtIso || "未指定"),
  );

  const digestBox = el(
    "div",
    { class: "digest-box" },
    el("div", { class: "label" }, "规范签名摘要 (action_digest · SHA-256)"),
    el("code", { class: "mono-block", "data-tcb-field": "action-digest" }, view.actionDigestHex),
  );

  const paramTable = el(
    "table",
    { class: "data-table" },
    el(
      "thead",
      undefined,
      el(
        "tr",
        undefined,
        el("th", undefined, "参数字段"),
        el("th", undefined, "原值"),
        el("th", undefined, "新值"),
        el("th", undefined, "级别"),
      ),
    ),
    el(
      "tbody",
      undefined,
      ...(view.renderedParams.length > 0
        ? view.renderedParams.map((line) =>
            el(
              "tr",
              { class: line.critical ? "row-critical" : undefined },
              el("td", undefined, line.label),
              el("td", { class: "mono" }, line.oldValue || "—"),
              el("td", { class: "mono" }, line.newValue || "—"),
              el("td", undefined, line.critical ? "关键" : "常规"),
            ),
          )
        : [
            el(
              "tr",
              undefined,
              el("td", { colspan: "4", class: "muted" }, "服务端未附带额外参数对比行"),
            ),
          ]),
    ),
  );

  const cardBody = el(
    "section",
    { class: "panel", "data-tcb-card-id": view.cardId },
    el("h2", undefined, "后端渲染规范参数（绑定 action_digest）"),
    metaList,
    digestBox,
    paramTable,
  );

  // Operator 摘要严格隔离在默认折叠的未签名附注区块内
  if (view.unsignedOperatorSummary) {
    cardBody.appendChild(
      el(
        "details",
        { class: "unsigned-details", "data-tcb-unsigned-operator": "true" },
        el("summary", undefined, "Operator 摘要（未参与签名，请以服务端参数为准）"),
        el("p", { class: "unsigned-note" }, view.unsignedOperatorSummary),
      ),
    );
  }

  // §7.4 安全加固：存在多选项时绝不预选第一项，强制人类显式勾选决策选项
  const requiresExplicitSelection = view.options.length > 0;
  let selectedOptionId = requiresExplicitSelection ? "" : "approve";

  const actions = el("div", { class: "action-bar" });
  const webauthnBtn = el(
    "button",
    {
      type: "button",
      class: "btn btn-primary",
      "data-tcb-action": "verified-webauthn",
      disabled: view.localTrustOnly || requiresExplicitSelection ? true : undefined,
    },
    view.localTrustOnly
      ? "WebAuthn VERIFIED 不可用（需公信 HTTPS 源）"
      : "使用 WebAuthn (VERIFIED) 物理签字",
  ) as HTMLButtonElement;

  let sessionBtn: HTMLButtonElement | undefined;
  // 红线：跨 Owner 动作永久不渲染 SESSION_ONLY 按钮
  if (view.allowSessionOnly && !view.crossOwner) {
    sessionBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-warn",
        "data-tcb-action": "session-only",
        disabled: requiresExplicitSelection ? true : undefined,
      },
      "仅会话确认 (SESSION_ONLY · LOCAL_TRUST_ONLY)",
    ) as HTMLButtonElement;
    sessionBtn.addEventListener("click", () => {
      if (!selectedOptionId) return;
      void callbacks.onSignSessionOnly(selectedOptionId);
    });
  }

  webauthnBtn.addEventListener("click", () => {
    if (!selectedOptionId) return;
    void callbacks.onSignVerified(selectedOptionId);
  });

  if (requiresExplicitSelection) {
    const select = el(
      "select",
      { id: "tcb-option-select", class: "input", "data-tcb-option-select": "true" },
      el("option", { value: "", selected: true, disabled: true }, "— 请明确选择决策选项 —"),
      ...view.options.map((opt) =>
        el(
          "option",
          { value: opt.optionId },
          opt.requiresSovereignSignoff
            ? `${opt.label} [${opt.optionId}]（需主权在场签字）`
            : `${opt.label} [${opt.optionId}]`,
        ),
      ),
    ) as HTMLSelectElement;
    select.addEventListener("change", () => {
      selectedOptionId = select.value;
      const missing = selectedOptionId === "";
      webauthnBtn.disabled = view.localTrustOnly || missing;
      if (sessionBtn) sessionBtn.disabled = missing;
    });
    cardBody.appendChild(
      el(
        "div",
        { class: "form-row" },
        el("label", { for: "tcb-option-select" }, "结构化决策选项（必选）"),
        select,
      ),
    );
  }

  actions.appendChild(webauthnBtn);
  if (sessionBtn) actions.appendChild(sessionBtn);

  cardBody.appendChild(actions);

  // DEVICE_BOUND 异机签字引导（仅印权威名与卡 ID，绝不印 URL）
  cardBody.appendChild(
    el(
      "div",
      { class: "device-guide", "data-tcb-device-bound": "true" },
      el("div", { class: "label" }, "无公信 HTTPS 源或无头环境 · 异机 DEVICE_BOUND 签字命令"),
      el("code", { class: "mono-block" }, view.deviceBoundCommand),
    ),
  );

  container.appendChild(cardBody);
  return view;
}

/** S2-P1-04：/tcb/confirm URL 严格白名单仅读取 card_id（绝不透传 short_code 或其他参数）。 */
export function readTcbCardIdFromSearch(search: string): string {
  const params = new URLSearchParams(search);
  return (params.get("card_id") ?? "").trim();
}

/** 严格白名单解析 TCB 路由模式：仅放行默认 confirm 与 Passkey 注册模式 register_passkey。 */
export function readTcbModeFromSearch(search: string): "confirm" | "register_passkey" {
  const params = new URLSearchParams(search);
  return params.get("mode") === "register_passkey" ? "register_passkey" : "confirm";
}

export function base64UrlToBytes(input: string): Uint8Array<ArrayBuffer> {
  const normalized = input.trim().replace(/-/g, "+").replace(/_/g, "/");
  const padLen = (4 - (normalized.length % 4)) % 4;
  const bin = globalThis.atob(normalized + "=".repeat(padLen));
  const out = new Uint8Array(new ArrayBuffer(bin.length));
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

export interface WebAuthnCreateProvider {
  create(options?: CredentialCreationOptions): Promise<Credential | null>;
}

/**
 * 在隔离 TCB Origin 内执行完整的 WebAuthn Passkey 注册仪式：
 * beginWebAuthnRegister → navigator.credentials.create → response.getPublicKey() SPKI DER → finishWebAuthnRegister。
 */
export async function registerPasskeyInTcb(params: {
  readonly webauthn: TcbWebAuthnClient;
  readonly origin: string;
  readonly label?: string;
  readonly ownerId?: string;
  readonly credentials?: WebAuthnCreateProvider;
  readonly enforceVerifiedHttpsOrigin?: boolean;
}): Promise<FinishWebAuthnRegisterResponse> {
  if (params.enforceVerifiedHttpsOrigin !== false && detectLocalTrustOnly(params.origin, false)) {
    throw new Error(
      "当前源为 LOCAL_TRUST_ONLY（非公信 HTTPS 源），严禁注册 VERIFIED Passkey；请切换至公信 HTTPS TCB 源或使用独立 Ed25519 设备。",
    );
  }

  const provider =
    params.credentials ??
    (typeof globalThis.navigator !== "undefined" ? globalThis.navigator.credentials : undefined);
  if (!provider || typeof provider.create !== "function") {
    throw new Error("当前浏览器环境不支持 WebAuthn Passkey 创建接口");
  }

  const label = (params.label ?? "").trim();
  const beginRes = await params.webauthn.beginWebAuthnRegister({
    ownerId: params.ownerId ?? "",
    origin: params.origin,
    label,
  });

  if (!beginRes.challengeId || beginRes.challenge.length === 0) {
    throw new Error("服务端未返回合法的 WebAuthn 注册挑战");
  }

  const challengeBuf = new Uint8Array(new ArrayBuffer(beginRes.challenge.length));
  challengeBuf.set(beginRes.challenge);
  const userIdSrc = beginRes.userId.length > 0 ? beginRes.userId : new TextEncoder().encode("nerv-owner");
  const userIdBuf = new Uint8Array(new ArrayBuffer(userIdSrc.length));
  userIdBuf.set(userIdSrc);

  const algs = beginRes.pubKeyCredParams.length > 0 ? beginRes.pubKeyCredParams : [-7, -8];
  const publicKey: PublicKeyCredentialCreationOptions = {
    challenge: challengeBuf,
    rp: {
      id: beginRes.rpId || new URL(params.origin).hostname,
      name: beginRes.rpName || "Nerv Authority",
    },
    user: {
      id: userIdBuf,
      name: beginRes.userName || "owner",
      displayName: beginRes.userName || "owner",
    },
    pubKeyCredParams: algs.map((alg) => ({ type: "public-key", alg })),
    excludeCredentials: beginRes.excludeCredentialIds
      .filter((id) => id.trim() !== "")
      .map((id) => ({ type: "public-key", id: base64UrlToBytes(id) })),
    authenticatorSelection: {
      userVerification: "required",
    },
    timeout: 60_000,
    attestation: "none",
  };

  const created = await provider.create({ publicKey });
  if (!created) {
    throw new Error("Passkey 注册已取消或认证器未返回凭据");
  }

  const pkCred = created as PublicKeyCredential;
  const resp = pkCred.response as AuthenticatorAttestationResponse | undefined;
  if (!resp || !(resp.clientDataJSON instanceof ArrayBuffer)) {
    throw new Error("认证器响应缺少合法的 clientDataJSON");
  }
  if (typeof resp.getPublicKey !== "function") {
    throw new Error("当前浏览器不支持 WebAuthn L2 response.getPublicKey() SPKI DER 导出");
  }
  const spkiBuf = resp.getPublicKey();
  if (!spkiBuf || spkiBuf.byteLength === 0) {
    throw new Error("认证器未返回有效的 X.509 SPKI DER 公钥");
  }

  const resolvedOrigin = beginRes.origin || params.origin;
  return params.webauthn.finishWebAuthnRegister({
    opKey: create(OpKeySchema, {
      issuer: beginRes.rpId || "tcb-webauthn",
      subjectId: params.ownerId || beginRes.userName || "owner-web",
      targetScope: "webauthn-register",
      opId: randomOpId(),
    }),
    challengeId: beginRes.challengeId,
    credentialId: pkCred.id,
    publicKeySpkiDer: new Uint8Array(spkiBuf),
    clientDataJson: new Uint8Array(resp.clientDataJSON),
    label,
    origin: resolvedOrigin,
  });
}

/** 渲染 TCB 独立 Origin 内的 Passkey 注册视图（零偏好、零未签名主文，导出供单测验证）。 */
export function renderTcbPasskeyRegisterSection(
  container: HTMLElement,
  origin: string,
  webauthn: TcbWebAuthnClient,
  opts?: { readonly credentials?: WebAuthnCreateProvider; readonly enforceVerifiedHttpsOrigin?: boolean },
): void {
  clearChildren(container);
  const isLocalOrigin = detectLocalTrustOnly(origin, false);

  const labelInput = el("input", {
    id: "tcb-passkey-label",
    class: "input",
    type: "text",
    placeholder: "安全密钥名称（例如 YubiKey 5C / Touch ID）",
    "data-tcb-passkey-label": "true",
  }) as HTMLInputElement;

  const submitBtn = el(
    "button",
    {
      type: "submit",
      class: "btn btn-primary",
      "data-tcb-action": "register-passkey",
      disabled: isLocalOrigin && opts?.enforceVerifiedHttpsOrigin !== false ? true : undefined,
    },
    isLocalOrigin && opts?.enforceVerifiedHttpsOrigin !== false
      ? "Passkey 注册不可用（需公信 HTTPS TCB 源）"
      : "使用 WebAuthn (UV=required) 注册 Passkey",
  ) as HTMLButtonElement;

  const statusBox = el(
    "div",
    { class: "status-box", role: "status", "data-tcb-passkey-status": "true" },
    isLocalOrigin
      ? "当前处于 LOCAL_TRUST_ONLY 非公信源，VERIFIED Passkey 注册已阻断；请使用公信 HTTPS TCB 源。"
      : "点击下方按钮唤醒平台 Passkey 或硬件安全密钥完成 VERIFIED 凭证注册。",
  );
  const resultSlot = el("div");

  const form = el(
    "form",
    { class: "lookup-form" },
    el("label", { for: "tcb-passkey-label" }, "Passkey 备注名称"),
    labelInput,
    submitBtn,
  );

  form.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void (async () => {
      submitBtn.disabled = true;
      statusBox.textContent = "正在请求注册挑战并唤醒物理认证器 (UV=required)…";
      clearChildren(resultSlot);
      try {
        const res = await registerPasskeyInTcb({
          webauthn,
          origin,
          label: labelInput.value,
          credentials: opts?.credentials,
          enforceVerifiedHttpsOrigin: opts?.enforceVerifiedHttpsOrigin,
        });
        const cred = res.credential;
        statusBox.textContent = cred
          ? `Passkey 注册成功：${cred.label || cred.credentialId} (${cred.algorithm || "WebAuthn"})`
          : "Passkey 注册已提交并生效。";
        if (cred) {
          resultSlot.appendChild(
            el(
              "dl",
              { class: "kv-grid", "data-tcb-passkey-result": cred.credentialId },
              el("dt", undefined, "凭证 ID"),
              el("dd", { class: "mono" }, cred.credentialId),
              el("dt", undefined, "算法 / RP ID"),
              el("dd", { class: "mono" }, `${cred.algorithm || "—"} · ${cred.rpId || "—"}`),
              el("dt", undefined, "公钥指纹"),
              el("dd", { class: "mono" }, cred.publicKeyFingerprint || "—"),
            ),
          );
        }
      } catch (err) {
        statusBox.textContent = `Passkey 注册失败：${err instanceof Error ? err.message : String(err)}`;
      } finally {
        submitBtn.disabled = isLocalOrigin && opts?.enforceVerifiedHttpsOrigin !== false;
      }
    })();
  });

  container.appendChild(
    el(
      "section",
      { class: "panel", "data-tcb-passkey-section": "true" },
      el("h2", undefined, "注册 WebAuthn Passkey（VERIFIED 物理在场凭证）"),
      el(
        "p",
        { class: "muted" },
        "注册仪式完全在物理隔离的 TCB 源内完成，仅向网关上报 X.509 SPKI DER 公钥与 clientDataJSON。",
      ),
      form,
      statusBox,
      resultSlot,
    ),
  );
}

function mountTcbApp(): void {
  const root = document.getElementById("tcb-root");
  if (!root) return;

  const origin = window.location.origin;
  const mode = readTcbModeFromSearch(window.location.search);
  const inbox = createTcbInboxClient({ baseUrl: origin });
  const isLocalOrigin = detectLocalTrustOnly(origin, false);

  const headerBanner = isLocalOrigin
    ? el(
        "div",
        { class: "banner-danger", role: "alert", "data-tcb-banner": "LOCAL_TRUST_ONLY" },
        `LOCAL_TRUST_ONLY — 绑定源 ${origin} 非公信 HTTPS 源，仅限本机开发确认，对本机同 UID Agent 无防护。`,
      )
    : el("div", { class: "banner-ok" }, `可信绑定权威源：${origin}（HTTPS）`);

  if (mode === "register_passkey") {
    const webauthn = createTcbWebAuthnClient({ baseUrl: origin });
    const registerSlot = el("div", { id: "tcb-passkey-slot" });
    renderTcbPasskeyRegisterSection(registerSlot, origin, webauthn);

    clearChildren(root);
    root.appendChild(
      el(
        "main",
        { class: "container tcb-container" },
        el(
          "header",
          { class: "page-header" },
          el("h1", undefined, "Nerv TCB · Passkey 注册"),
          el("a", { href: "/tcb/confirm", class: "nav-link" }, "前往主权签字确认"),
        ),
        headerBanner,
        registerSlot,
      ),
    );
    return;
  }

  const codeInput = el("input", {
    id: "tcb-lookup-input",
    class: "input mono",
    type: "text",
    placeholder: "输入 SSH 短码 (short_code) 或 card_id",
  }) as HTMLInputElement;

  const lookupBtn = el("button", { type: "submit", class: "btn btn-primary" }, "拉取待确认卡");
  const statusBox = el("div", { class: "status-box", role: "status" }, "请核对权威源并输入短码。");
  const cardSlot = el("div", { id: "tcb-card-slot" });

  let activeCard: PendingConfirmationCard | undefined;

  async function loadCard(query: string): Promise<void> {
    const trimmed = query.trim();
    if (!trimmed) {
      statusBox.textContent = "请输入 short_code 或 card_id。";
      return;
    }
    statusBox.textContent = "正在向绑定权威拉取待确认卡片…";
    try {
      const isShortCode = /^[A-Z0-9]{4}-[A-Z0-9]{4}$/i.test(trimmed);
      const res = await inbox.getCard(
        isShortCode ? { shortCode: trimmed } : { cardId: trimmed },
      );
      if (!res.card) {
        statusBox.textContent = "未找到对应待确认卡片。";
        clearChildren(cardSlot);
        return;
      }
      activeCard = res.card;
      statusBox.textContent = `已加载卡片 ${res.card.cardId}，请逐项核对参数与 action_digest。`;
      renderTcbCardSection(cardSlot, res.card, origin, {
        onSignVerified: async (optionId) => {
          if (!activeCard) return;
          statusBox.textContent = "等待 WebAuthn (UV=required) 物理认证器签字…";
          try {
            const proof = await requestWebAuthnPresenceProof({
              card: activeCard,
              origin,
            });
            await submitDecision(activeCard, optionId, proof);
          } catch (err) {
            statusBox.textContent = `WebAuthn 签字失败：${err instanceof Error ? err.message : String(err)}`;
          }
        },
        onSignSessionOnly: async (optionId) => {
          if (!activeCard) return;
          try {
            const proof = buildSessionOnlyPresenceProof(activeCard, `web-local-${Date.now()}`);
            await submitDecision(activeCard, optionId, proof);
          } catch (err) {
            statusBox.textContent = `SESSION_ONLY 签字被拒绝：${err instanceof Error ? err.message : String(err)}`;
          }
        },
      });
    } catch (err) {
      statusBox.textContent = `拉取卡片失败：${err instanceof Error ? err.message : String(err)}`;
    }
  }

  async function submitDecision(
    card: PendingConfirmationCard,
    optionId: string,
    presenceProof: ReturnType<typeof buildSessionOnlyPresenceProof>,
  ): Promise<void> {
    statusBox.textContent = "正在向权威提交签字凭证…";
    try {
      const res = await inbox.decideCard({
        opKey: create(OpKeySchema, {
          issuer: card.authorityId,
          subjectId: card.ownerId || "owner-web",
          targetScope: card.authorityId,
          opId: randomOpId(),
        }),
        cardId: card.cardId,
        expectedCardRev: card.cardRev,
        actionDigest: card.actionDigest,
        decisionOptionId: optionId,
        presenceProof,
      });
      statusBox.textContent = `已提交签字回执：card_state=${CardState[res.cardState] ?? res.cardState} · new_card_rev=${res.newCardRev.toString()}`;
    } catch (err) {
      statusBox.textContent = `提交签字失败：${err instanceof Error ? err.message : String(err)}`;
    }
  }

  const form = el(
    "form",
    { class: "lookup-form" },
    el("label", { for: "tcb-lookup-input" }, "短码 / 卡片 ID"),
    codeInput,
    lookupBtn,
  );
  form.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void loadCard(codeInput.value);
  });

  clearChildren(root);
  root.appendChild(
    el(
      "main",
      { class: "container tcb-container" },
      el(
        "header",
        { class: "page-header" },
        el("h1", undefined, "Nerv TCB 可信主权确认"),
        el("a", { href: "/", class: "nav-link" }, "返回 L1 看板"),
      ),
      headerBanner,
      form,
      statusBox,
      cardSlot,
    ),
  );

  // S2-P1-04：URL 严格仅读 card_id；严禁从 URL 读取 short_code、权威地址或展示元数据（short_code 仅限人工键入）
  const initialCardId = readTcbCardIdFromSearch(window.location.search);
  if (initialCardId) {
    codeInput.value = initialCardId;
    void loadCard(initialCardId);
  }
}

if (typeof document !== "undefined") {
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", mountTcbApp);
  } else {
    mountTcbApp();
  }
}
