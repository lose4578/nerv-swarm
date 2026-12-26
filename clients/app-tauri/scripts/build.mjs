import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");
const repoRoot = path.resolve(rootDir, "../..");
const distDir = path.join(rootDir, "dist");
const assetsDir = path.join(distDir, "assets");
const tcbRootDir = path.join(distDir, "tcb");
const tcbAssetsDir = path.join(tcbRootDir, "assets");
const tcbRouteDir = path.join(tcbRootDir, "confirm");

// TCB 独立窗口构建红线门禁：以下任一符号进入 TCB 产物即硬阻断构建。
const TCB_FORBIDDEN = [
  "UserPreferenceDoc",
  "PreferenceService",
  "GetUserPreferenceDoc",
  "PutUserPreferenceDoc",
  "displayMeta",
  "display_meta",
  "displayTitle",
  "display_title",
  "dangerouslySetInnerHTML",
  "innerHTML",
  "outerHTML",
  "tokens.css",
  "data-theme",
  "localStorage",
];

async function loadEsbuildWasm() {
  try {
    return await import("esbuild-wasm");
  } catch {
    // 复用 workspace 已锁定的纯 WASM esbuild，无需改写根 pnpm-lock.yaml
    const pnpmDir = path.join(repoRoot, "node_modules", ".pnpm");
    if (fs.existsSync(pnpmDir)) {
      const entry = fs
        .readdirSync(pnpmDir)
        .find((name) => name.startsWith("esbuild-wasm@"));
      if (entry) {
        const mainPath = path.join(
          pnpmDir,
          entry,
          "node_modules",
          "esbuild-wasm",
          "lib",
          "main.js",
        );
        if (fs.existsSync(mainPath)) {
          return await import(pathToFileURL(mainPath).href);
        }
      }
    }
    const fallback = path.join(
      repoRoot,
      "clients",
      "web-console",
      "node_modules",
      "esbuild-wasm",
      "lib",
      "main.js",
    );
    if (fs.existsSync(fallback)) {
      return await import(pathToFileURL(fallback).href);
    }
    throw new Error("未找到 workspace esbuild-wasm，请先在仓库根目录执行 pnpm install");
  }
}

const { build } = await loadEsbuildWasm();

fs.rmSync(distDir, { recursive: true, force: true });
fs.mkdirSync(assetsDir, { recursive: true });
fs.mkdirSync(tcbAssetsDir, { recursive: true });
fs.mkdirSync(tcbRouteDir, { recursive: true });

// 物理分离构建：主控制台落盘 dist/assets/app.js，TCB 独立落盘 dist/tcb/assets/tcb.js
await Promise.all([
  build({
    entryPoints: [path.join(rootDir, "src", "main-app.ts")],
    outfile: path.join(assetsDir, "app.js"),
    bundle: true,
    format: "esm",
    platform: "browser",
    target: ["es2022"],
    minify: true,
    sourcemap: false,
    legalComments: "none",
  }),
  build({
    entryPoints: [path.join(rootDir, "src", "tcb-app.ts")],
    outfile: path.join(tcbAssetsDir, "tcb.js"),
    bundle: true,
    format: "esm",
    platform: "browser",
    target: ["es2022"],
    minify: true,
    sourcemap: false,
    legalComments: "none",
  }),
]);

fs.copyFileSync(
  path.join(rootDir, "static", "styles.css"),
  path.join(assetsDir, "styles.css"),
);
fs.copyFileSync(
  path.join(rootDir, "static", "tcb.css"),
  path.join(tcbAssetsDir, "tcb.css"),
);

// 主窗口 HTML：改写指向 /assets/app.js 与 /assets/styles.css
const mainHtmlSrc = fs.readFileSync(path.join(rootDir, "index.html"), "utf8");
const mainHtmlBuilt = mainHtmlSrc
  .replace('href="/static/styles.css"', 'href="/assets/styles.css"')
  .replace('src="/src/main-app.ts"', 'src="/assets/app.js"');
fs.writeFileSync(path.join(distDir, "index.html"), mainHtmlBuilt, "utf8");

// TCB 独立窗口 HTML：严格仅引用 /tcb/assets/tcb.css 与 /tcb/assets/tcb.js，零落回 /assets/
const tcbHtmlSrc = fs.readFileSync(path.join(rootDir, "tcb.html"), "utf8");
const tcbHtmlBuilt = tcbHtmlSrc
  .replace('href="/static/tcb.css"', 'href="/tcb/assets/tcb.css"')
  .replace('src="/src/tcb-app.ts"', 'src="/tcb/assets/tcb.js"');

const tcbConfirmIndexPath = path.join(tcbRouteDir, "index.html");
const tcbRootHtmlPath = path.join(distDir, "tcb.html");
fs.writeFileSync(tcbConfirmIndexPath, tcbHtmlBuilt, "utf8");
fs.writeFileSync(tcbRootHtmlPath, tcbHtmlBuilt, "utf8");

// 构建后 TCB 红线与物理隔离静态门禁
for (const htmlFile of [tcbConfirmIndexPath, tcbRootHtmlPath]) {
  const html = fs.readFileSync(htmlFile, "utf8");
  if (/(?:src|href)=["']\/assets\//.test(html)) {
    throw new Error(`TCB 红线违规：${htmlFile} 严禁引用普通 /assets/ 路径`);
  }
  if (!html.includes('src="/tcb/assets/tcb.js"') || !html.includes('href="/tcb/assets/tcb.css"')) {
    throw new Error(`TCB 红线违规：${htmlFile} 必须显式引用 /tcb/assets/tcb.js 与 /tcb/assets/tcb.css`);
  }
  if (html.includes("unsafe-inline") || html.includes("unsafe-eval")) {
    throw new Error(`TCB 红线违规：${htmlFile} 严禁 unsafe-inline / unsafe-eval`);
  }
}

if (fs.existsSync(path.join(assetsDir, "tcb.js"))) {
  throw new Error("TCB 红线违规：普通 dist/assets/ 目录下不得存在 tcb.js");
}

// §7.4 源码边界门禁：src/tcb-app.ts 仅允许从 @nerv/ui-core/tcb 子路径导入，严禁导入主 @nerv/ui-core
const tcbSource = fs.readFileSync(path.join(rootDir, "src", "tcb-app.ts"), "utf8");
if (/from\s+["']@nerv\/ui-core["']/.test(tcbSource)) {
  throw new Error("TCB 红线违规：src/tcb-app.ts 仅允许从 @nerv/ui-core/tcb 子路径导入");
}
if (!/from\s+["']@nerv\/ui-core\/tcb["']/.test(tcbSource)) {
  throw new Error("TCB 红线违规：src/tcb-app.ts 必须显式从 @nerv/ui-core/tcb 子路径导入");
}

for (const file of [
  path.join(tcbAssetsDir, "tcb.js"),
  path.join(tcbAssetsDir, "tcb.css"),
  tcbConfirmIndexPath,
  tcbRootHtmlPath,
]) {
  const content = fs.readFileSync(file, "utf8");
  for (const sym of TCB_FORBIDDEN) {
    if (content.includes(sym)) {
      throw new Error(`TCB 红线违规：构建产物 ${file} 包含禁止符号 ${sym}`);
    }
  }
}

console.log(`app-tauri 桌面前端构建完成：dist=${distDir} · tcb=${tcbRootDir}`);
