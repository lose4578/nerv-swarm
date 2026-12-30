// Nerv Desktop 主窗口入口：挂载极薄桌面壳并内嵌 @nerv/web-console。

import {
  mountDesktopShell,
  type DesktopShellHandle,
  type DesktopShellOptions,
} from "./desktop-shell";

export {
  DEFAULT_LOCAL_ENDPOINT,
  mountDesktopShell,
  type DesktopShellHandle,
  type DesktopShellOptions,
} from "./desktop-shell";

export async function mountDesktopMainApp(
  opts?: DesktopShellOptions,
): Promise<DesktopShellHandle | undefined> {
  return mountDesktopShell(opts);
}

if (typeof document !== "undefined" && typeof document.getElementById === "function") {
  const autoMount = () => {
    const root = document.getElementById("app-root");
    if (!root || root.getAttribute?.("data-desktop-shell") !== "true") return;
    void mountDesktopMainApp({ root });
  };
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", autoMount);
  } else {
    autoMount();
  }
}
