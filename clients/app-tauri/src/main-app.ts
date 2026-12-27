// Nerv 桌面端主窗口入口：委托极薄外壳 mountDesktopShell 统一复用 @nerv/web-console 全量工作区。

import { mountDesktopShell, type DesktopShellHandle, type DesktopShellOptions } from "./desktop-shell";

export { mountDesktopShell, type DesktopShellHandle, type DesktopShellOptions } from "./desktop-shell";

export async function mountDesktopMainApp(
  opts?: DesktopShellOptions,
): Promise<DesktopShellHandle | undefined> {
  return mountDesktopShell(opts);
}

if (typeof document !== "undefined") {
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", () => {
      void mountDesktopMainApp();
    });
  } else {
    void mountDesktopMainApp();
  }
}
