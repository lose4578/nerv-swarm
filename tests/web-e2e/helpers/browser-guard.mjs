// 全局浏览器健康断言守护：
// - 捕获一切 uncaught pageerror；
// - 捕获一切非预期 console.error；
// - 捕获一切 5xx、非预期 404 及非预期 401/403 HTTP 响应；
// - 注入 window.prompt / window.confirm / window.alert 监听哨兵，强制断言零原生弹窗调用；
// - 提供桌面宽屏/窄屏零横向溢出断言。

/**
 * 为指定 Page 安装全局错误、网络异常与原生弹窗守护。
 * 允许用例通过 allowHttp(predicate) 显式放行预期中的 401/403（如刻意测试未登录或错误令牌）。
 */
export async function attachBrowserGuard(page) {
  const pageErrors = [];
  const consoleErrors = [];
  const badResponses = [];
  const nativeDialogs = [];

  /** @type {Array<(res: { url: string; status: number }) => boolean>} */
  const allowedHttpMatchers = [];
  /** @type {Array<(text: string) => boolean>} */
  const allowedConsoleMatchers = [];
  // 每次文档加载最多允许 1 次首次拉取未创建云端偏好的标准 Connect NotFound(404)，超过 1 次立即报警（防 refreshAll 回归）
  let prefNotFoundInDoc = 0;

  page.on("framenavigated", (frame) => {
    if (frame === page.mainFrame()) {
      prefNotFoundInDoc = 0;
    }
  });

  await page.addInitScript(() => {
    window.__nervNativeDialogCalls = [];
    for (const fnName of ["alert", "confirm", "prompt"]) {
      const orig = window[fnName];
      window[fnName] = function (...args) {
        window.__nervNativeDialogCalls.push({ fn: fnName, args: args.map(String) });
        if (typeof orig === "function") {
          return fnName === "confirm" ? false : null;
        }
        return null;
      };
    }
  });

  page.on("dialog", (dialog) => {
    nativeDialogs.push({ type: dialog.type(), message: dialog.message() });
    void dialog.dismiss();
  });

  page.on("pageerror", (err) => {
    pageErrors.push(err instanceof Error ? `${err.name}: ${err.message}` : String(err));
  });

  page.on("console", (msg) => {
    if (msg.type() !== "error") return;
    const text = msg.text();
    if (allowedConsoleMatchers.some((fn) => fn(text))) return;
    consoleErrors.push(text);
  });

  page.on("response", (res) => {
    const status = res.status();
    if (status < 400) return;
    const url = res.url();
    const record = { url, status, method: res.request().method() };
    if (status >= 500) {
      badResponses.push(record);
      return;
    }
    if (status === 401 || status === 403 || status === 404) {
      if (
        status === 404 &&
        record.method === "POST" &&
        url.endsWith("/nerv.v1alpha1.PreferenceService/GetUserPreferenceDoc")
      ) {
        prefNotFoundInDoc += 1;
        if (prefNotFoundInDoc <= 1) return;
      }
      if (allowedHttpMatchers.some((fn) => fn(record))) return;
      badResponses.push(record);
    }
  });

  return {
    allowHttp(matcher) {
      allowedHttpMatchers.push(matcher);
    },
    allowConsole(matcher) {
      allowedConsoleMatchers.push(matcher);
    },
    clearAllowed() {
      allowedHttpMatchers.length = 0;
      allowedConsoleMatchers.length = 0;
    },
    resetLogs() {
      pageErrors.length = 0;
      consoleErrors.length = 0;
      badResponses.length = 0;
      nativeDialogs.length = 0;
    },
    async assertClean(contextLabel = "") {
      const prefix = contextLabel ? `[${contextLabel}] ` : "";
      let injectedCalls = [];
      try {
        injectedCalls = await page.evaluate(() => window.__nervNativeDialogCalls || []);
      } catch {
        // 页面已导航或关闭时忽略
      }

      const problems = [];
      if (pageErrors.length > 0) {
        problems.push(`uncaught pageerror (${pageErrors.length}): ${pageErrors.join(" | ")}`);
      }
      if (consoleErrors.length > 0) {
        problems.push(`console.error (${consoleErrors.length}): ${consoleErrors.join(" | ")}`);
      }
      if (badResponses.length > 0) {
        problems.push(
          `unexpected HTTP errors (${badResponses.length}): ${badResponses
            .map((r) => `${r.method} ${r.status} ${r.url}`)
            .join(" | ")}`,
        );
      }
      if (nativeDialogs.length > 0 || injectedCalls.length > 0) {
        problems.push(
          `forbidden native dialog calls: ${JSON.stringify([...nativeDialogs, ...injectedCalls])}`,
        );
      }
      if (problems.length > 0) {
        throw new Error(`${prefix}浏览器健康守卫失败:\n- ${problems.join("\n- ")}`);
      }
    },
    snapshot() {
      return {
        pageErrors: [...pageErrors],
        consoleErrors: [...consoleErrors],
        badResponses: [...badResponses],
        nativeDialogs: [...nativeDialogs],
      };
    },
  };
}

/** 校验当前视口下不存在横向溢出截断。 */
export async function assertNoHorizontalOverflow(page, routeLabel = "") {
  const metrics = await page.evaluate(() => {
    const doc = document.documentElement;
    return {
      innerWidth: window.innerWidth,
      scrollWidth: doc.scrollWidth,
      bodyScrollWidth: document.body ? document.body.scrollWidth : 0,
    };
  });
  const maxWidth = Math.max(metrics.scrollWidth, metrics.bodyScrollWidth);
  if (maxWidth > metrics.innerWidth + 2) {
    throw new Error(
      `路由 ${routeLabel} 存在横向溢出：scrollWidth=${maxWidth} > innerWidth=${metrics.innerWidth}`,
    );
  }
}
