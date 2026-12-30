// 极轻连接配置弹窗（配置后端地址与可选 Bearer Token；默认免认证直连，无重型登录墙）。

import { createNervClient } from "@nerv/api-client";
import { mountModalShell } from "../components/modal";
import { detectDefaultBaseUrl, formatApiErrorMessage, type AppContext } from "../context";
import { clearChildren, el } from "../dom";

export function openConnectModal(ctx: AppContext): void {
  const current = ctx.getConnectionConfig();
  const defaultUrl = detectDefaultBaseUrl();

  const shell = mountModalShell({
    title: "后端连接配置",
    badge: "CONNECTION",
    onCancel: () => shell.close(),
  });

  const urlInput = el("input", {
    id: "nerv-conn-url",
    type: "text",
    class: "input mono",
    value: current.baseUrl,
    placeholder: defaultUrl || "留空使用当前同源，或如 http://127.0.0.1:7620",
    "data-connect-field": "baseUrl",
  }) as HTMLInputElement;
  urlInput.value = current.baseUrl;

  const tokenInput = el("input", {
    id: "nerv-conn-token",
    type: "password",
    class: "input mono",
    value: current.token,
    placeholder: "可选 Bearer Token（默认免认证直连）",
    "data-connect-field": "token",
  }) as HTMLInputElement;
  tokenInput.value = current.token;

  const statusSlot = el("div", { class: "text-12 mono muted", "data-connect-status": "true" });

  const testBtn = el(
    "button",
    { type: "button", class: "btn btn-sm", "data-connect-action": "probe" },
    "测试连通性",
  ) as HTMLButtonElement;

  const resetBtn = el(
    "button",
    { type: "button", class: "btn btn-ghost btn-sm", "data-connect-action": "reset" },
    "恢复默认",
  ) as HTMLButtonElement;

  const cancelBtn = el("button", { type: "button", class: "btn btn-ghost" }, "取消");
  const saveBtn = el(
    "button",
    { type: "submit", class: "btn btn-primary", "data-connect-action": "save" },
    "保存并连接",
  ) as HTMLButtonElement;

  const setStatus = (text: string, isErr = false) => {
    clearChildren(statusSlot);
    statusSlot.className = isErr ? "modal-error" : "text-12 mono fg2";
    statusSlot.appendChild(document.createTextNode(text));
  };

  testBtn.addEventListener("click", () => {
    void (async () => {
      testBtn.disabled = true;
      setStatus("正在探测 /healthz …");
      const start = Date.now();
      try {
        const probeClient = createNervClient({
          baseUrl: urlInput.value.trim(),
          token: tokenInput.value.trim() || undefined,
        });
        const health = await probeClient.healthz();
        const ms = Date.now() - start;
        setStatus(
          `✓ 连通正常 (${ms}ms) · node=${health.node_id || "local"} · ver=${health.version || "dev"}`,
        );
      } catch (err) {
        setStatus(`✕ 探测失败：${formatApiErrorMessage(err)}`, true);
      } finally {
        testBtn.disabled = false;
      }
    })();
  });

  resetBtn.addEventListener("click", () => {
    void (async () => {
      resetBtn.disabled = true;
      await ctx.resetConnection();
      ctx.pushToast({ title: "已恢复默认后端连接", tone: "neutral" });
      shell.close();
    })();
  });

  const submit = async () => {
    saveBtn.disabled = true;
    try {
      await ctx.setConnection({
        baseUrl: urlInput.value.trim(),
        token: tokenInput.value.trim(),
      });
      ctx.pushToast({
        title: "连接配置已更新",
        detail: urlInput.value.trim() || "当前同源",
        tone: "ok",
      });
      shell.close();
    } catch (err) {
      setStatus(`连接失败：${formatApiErrorMessage(err)}`, true);
      saveBtn.disabled = false;
    }
  };

  const form = el(
    "form",
    { class: "form-stack" },
    el(
      "div",
      { class: "muted text-12" },
      "默认免认证直连当前同源服务（桌面/本地独立打开时回退 http://127.0.0.1:7620）。仅当服务端开启鉴权或跨节点观察时需填写。",
    ),
    el(
      "div",
      { class: "field" },
      el("label", { for: "nerv-conn-url" }, "后端地址 (baseUrl)"),
      urlInput,
      el("span", { class: "muted text-11" }, "留空 = 同源相对路径 /v1/*"),
    ),
    el(
      "div",
      { class: "field" },
      el("label", { for: "nerv-conn-token" }, "Bearer Token（可选）"),
      tokenInput,
    ),
    el("div", { class: "inline-bar" }, testBtn, resetBtn),
    statusSlot,
  );

  form.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void submit();
  });

  cancelBtn.addEventListener("click", () => shell.close());
  saveBtn.addEventListener("click", () => void submit());

  shell.body.appendChild(form);
  shell.footer.append(cancelBtn, saveBtn);
  if (typeof urlInput.focus === "function") urlInput.focus();
}
