import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild-wasm";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");
const distDir = path.join(rootDir, "dist");
// RFC-0003 §7.3：同级物理隔离输出 dist/console（WebDistDir）与 dist/tcb（TCBDistDir），零父子重叠；
// 同时在 dist/ 保留主控台文件与 dist-tcb/ 同级镜像，兼容既有测试与 --web-dist .../dist/console --tcb-dist .../dist/tcb。
const consoleDir = path.join(distDir, "console");
const consoleAssetsDir = path.join(consoleDir, "assets");
const consoleFaviconDir = path.join(consoleAssetsDir, "favicon");
const rootAssetsDir = path.join(distDir, "assets");
const rootFaviconDir = path.join(rootAssetsDir, "favicon");
const tcbRootDir = path.join(distDir, "tcb");
const tcbAssetsDir = path.join(tcbRootDir, "assets");
const tcbRouteDir = path.join(tcbRootDir, "confirm");
const isolatedTcbDir = path.join(rootDir, "dist-tcb");

// TCB 独立路由静态构建门禁：以下任一标识落入 dist/tcb/** 即硬阻断构建。
const TCB_FORBIDDEN = [
  "UserPreferenceDoc",
  "PreferenceService",
  "GetUserPreferenceDoc",
  "PutUserPreferenceDoc",
  "FederationAdminService",
  "OperatorService",
  "HomePlacementService",
  "displayMeta",
  "display_meta",
  "displayTitle",
  "display_title",
  "dangerouslySetInnerHTML",
  "innerHTML",
  "outerHTML",
  "insertAdjacentHTML",
  "tokens.css",
  "data-theme",
  "localStorage",
];

// 主控制台反向安全门禁（RFC-0003 §6.2）：严禁 DOM 注入与任何签字/认证器 API 进入主控台包。
const CONSOLE_FORBIDDEN = [
  "dangerouslySetInnerHTML",
  "innerHTML",
  "outerHTML",
  "insertAdjacentHTML",
  "navigator.credentials",
  "userVerification",
  ".decideCard(",
  ".signProposal(",
  ".getNativePayload(",
];

// 自动展开 prefers-color-scheme: light（单源生成，避免手抄漂移）
function buildTokensWithSystemMedia(rawTokensCss) {
  const lightMatch = rawTokensCss.match(/:root\[data-theme="light"\]\s*\{([\s\S]*?)\}/);
  if (!lightMatch) return rawTokensCss;
  return `${rawTokensCss}\n@media (prefers-color-scheme: light) {\n  :root:not([data-theme]) {${lightMatch[1]}}\n}\n`;
}

// 静态扫描 src/ 禁止向 el()/svgEl() 传递 inline style 属性（严格遵守 style-src 'self'）
function assertZeroInlineStyleAttributes(srcDir) {
  const stack = [srcDir];
  while (stack.length > 0) {
    const dir = stack.pop();
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        stack.push(full);
      } else if (entry.name.endsWith(".ts")) {
        const text = fs.readFileSync(full, "utf8");
        if (/\bstyle\s*:\s*["'`]/.test(text) || /setAttribute\(\s*["']style["']/.test(text)) {
          throw new Error(`CSP 红线违规：${path.relative(rootDir, full)} 包含内联 style 属性（会被 style-src 'self' 拦截）`);
        }
      }
    }
  }
}

assertZeroInlineStyleAttributes(path.join(rootDir, "src"));

fs.rmSync(distDir, { recursive: true, force: true });
fs.rmSync(isolatedTcbDir, { recursive: true, force: true });
fs.mkdirSync(consoleFaviconDir, { recursive: true });
fs.mkdirSync(rootFaviconDir, { recursive: true });
fs.mkdirSync(tcbAssetsDir, { recursive: true });
fs.mkdirSync(tcbRouteDir, { recursive: true });

await Promise.all([
  build({
    entryPoints: [path.join(rootDir, "src", "console-app.ts")],
    outfile: path.join(consoleAssetsDir, "app.js"),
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

// 主控制台静态资源（dist/console 物理同级目录 + dist/ 兼容层）
const tokensExpanded = buildTokensWithSystemMedia(
  fs.readFileSync(path.join(rootDir, "static", "tokens.css"), "utf8"),
);
const stylesRaw = fs.readFileSync(path.join(rootDir, "static", "styles.css"), "utf8");
const indexRaw = fs.readFileSync(path.join(rootDir, "static", "index.html"), "utf8");

for (const [targetRoot, targetAssets, targetFav] of [
  [consoleDir, consoleAssetsDir, consoleFaviconDir],
  [distDir, rootAssetsDir, rootFaviconDir],
]) {
  fs.writeFileSync(path.join(targetAssets, "tokens.css"), tokensExpanded, "utf8");
  fs.writeFileSync(path.join(targetAssets, "styles.css"), stylesRaw, "utf8");
  fs.writeFileSync(path.join(targetRoot, "index.html"), indexRaw, "utf8");
  for (const fav of ["idle.svg", "waiting.svg", "stop.svg", "stale.svg"]) {
    fs.copyFileSync(
      path.join(rootDir, "static", "favicon", fav),
      path.join(targetFav, fav),
    );
  }
}
fs.copyFileSync(
  path.join(consoleAssetsDir, "app.js"),
  path.join(rootAssetsDir, "app.js"),
);

// TCB 独占静态资源（dist/tcb 与 dist-tcb 同级目录，独立手写 tcb.css）
fs.copyFileSync(
  path.join(rootDir, "static", "tcb.css"),
  path.join(tcbAssetsDir, "tcb.css"),
);
fs.copyFileSync(
  path.join(rootDir, "static", "tcb-confirm.html"),
  path.join(tcbRouteDir, "index.html"),
);

// 构建后 TCB 红线与路径隔离静态扫描
const tcbHtmlPath = path.join(tcbRouteDir, "index.html");
const tcbHtml = fs.readFileSync(tcbHtmlPath, "utf8");
if (/(?:src|href)=["']\/assets\//.test(tcbHtml)) {
  throw new Error("TCB 红线违规：/tcb/confirm HTML 严禁引用普通 /assets/ 路径，必须全部走 /tcb/assets/");
}
if (!tcbHtml.includes('src="/tcb/assets/tcb.js"') || !tcbHtml.includes('href="/tcb/assets/tcb.css"')) {
  throw new Error("TCB 红线违规：/tcb/confirm HTML 必须显式引用 /tcb/assets/tcb.js 与 /tcb/assets/tcb.css");
}
if (fs.existsSync(path.join(consoleAssetsDir, "tcb.js")) || fs.existsSync(path.join(rootAssetsDir, "tcb.js"))) {
  throw new Error("TCB 红线违规：主控制台 assets 目录下不得存在 tcb.js");
}

for (const file of [
  path.join(tcbAssetsDir, "tcb.js"),
  path.join(tcbAssetsDir, "tcb.css"),
  tcbHtmlPath,
]) {
  const content = fs.readFileSync(file, "utf8");
  for (const sym of TCB_FORBIDDEN) {
    if (content.includes(sym)) {
      throw new Error(`TCB 红线违规：构建产物 ${file} 包含禁止符号 ${sym}`);
    }
  }
}

// 主控制台反向安全扫描
const appBundle = fs.readFileSync(path.join(consoleAssetsDir, "app.js"), "utf8");
for (const sym of CONSOLE_FORBIDDEN) {
  if (appBundle.includes(sym)) {
    throw new Error(`安全红线违规：主控制台产物 app.js 包含禁止符号 ${sym}`);
  }
}

fs.cpSync(tcbRootDir, isolatedTcbDir, { recursive: true });

// 全部安全门禁通过后，将物理隔离的双目录产物同步镜像至 Go go:embed 嵌入目录（保留 .gitkeep）
const embedRoot = path.resolve(rootDir, "..", "..", "internal", "gateway", "webembed");
const embedConsoleDir = path.join(embedRoot, "console");
const embedTcbDir = path.join(embedRoot, "tcb");

function mirrorEmbeddedDir(srcDir, dstDir) {
  fs.rmSync(dstDir, { recursive: true, force: true });
  fs.mkdirSync(dstDir, { recursive: true });
  fs.writeFileSync(path.join(dstDir, ".gitkeep"), "", "utf8");
  fs.cpSync(srcDir, dstDir, { recursive: true });
}

mirrorEmbeddedDir(consoleDir, embedConsoleDir);
mirrorEmbeddedDir(tcbRootDir, embedTcbDir);

console.log(`web-console 构建完成：WebDistDir=${consoleDir} · TCBDistDir=${tcbRootDir} · Embedded=${embedRoot}`);
