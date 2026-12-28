import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig } from "@playwright/test";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
// V8 Sandbox 需 >= 1.5 TiB 虚拟地址空间；当宿主机 RLIMIT_AS 低于 1600 GiB 时 Chromium 渲染进程会触发 SIGSEGV
const MIN_CHROMIUM_RLIMIT_AS_BYTES = 1600n * 1024n * 1024n * 1024n;

function detectBrowserName() {
  const forced = (process.env.NERV_E2E_BROWSER || "").trim().toLowerCase();
  if (forced === "chromium" || forced === "firefox") {
    return forced;
  }
  try {
    const limits = fs.readFileSync("/proc/self/limits", "utf8");
    const line = limits.split(/\r?\n/).find((l) => l.startsWith("Max address space"));
    if (line) {
      const m = line.match(/Max address space\s+(\S+)/);
      if (m && m[1] !== "unlimited") {
        const curBytes = BigInt(m[1]);
        if (curBytes < MIN_CHROMIUM_RLIMIT_AS_BYTES) {
          console.warn(
            `[web-e2e] 检测到 RLIMIT_AS=${(Number(curBytes) / 1024 ** 3).toFixed(1)} GiB < 1600 GiB（Chromium V8 Sandbox 会 SIGSEGV），自动切换至 Playwright Firefox 执行真实浏览器测试（可通过 NERV_E2E_BROWSER 强制指定）。`,
          );
          return "firefox";
        }
      }
    }
  } catch {
    // 非 Linux 或无法读取 /proc/self/limits 时默认使用 chromium
  }
  return "chromium";
}

const browserName = detectBrowserName();

export default defineConfig({
  testDir: path.join(__dirname, "specs"),
  fullyParallel: false,
  workers: 1,
  retries: 0,
  timeout: 90_000,
  expect: {
    timeout: 15_000,
  },
  reporter: [["list"]],
  outputDir: path.join(__dirname, "test-results"),
  use: {
    browserName,
    headless: true,
    viewport: { width: 1440, height: 900 },
    actionTimeout: 15_000,
    navigationTimeout: 20_000,
    ignoreHTTPSErrors: true,
    locale: "zh-CN",
  },
});
