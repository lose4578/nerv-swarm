// @nerv/app-tauri 桌面前端单包构建与静态安全门禁（esbuild-wasm，零 innerHTML / 零 inline style / 零 unsafe-inline）。

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild-wasm";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");
const clientsDir = path.resolve(rootDir, "..");
const webConsoleStaticDir = path.join(clientsDir, "web-console", "static");
const srcDir = path.join(rootDir, "src");
const staticDir = path.join(rootDir, "static");
const distDir = path.join(rootDir, "dist");
const assetsDir = path.join(distDir, "assets");
const faviconDir = path.join(assetsDir, "favicon");

// 安全红线禁止符号：零 DOM HTML 注入、零旧 ConnectRPC/Protobuf/TCB/Keychain 残留
const FORBIDDEN_SYMBOLS = [
  "dangerouslySetInnerHTML",
  "innerHTML",
  "outerHTML",
  "insertAdjacentHTML",
  "document.write",
  "@nerv/sdk-ts",
  "@bufbuild/protobuf",
  "navigator.credentials",
  "unsafe-inline",
  "unsafe-eval",
];

// 自动展开 prefers-color-scheme: light（与 @nerv/web-console 保持单源一致）
function buildTokensWithSystemMedia(rawTokensCss) {
  const lightMatch = rawTokensCss.match(/:root\[data-theme="light"\]\s*\{([\s\S]*?)\}/);
  if (!lightMatch) return rawTokensCss;
  return `${rawTokensCss}\n@media (prefers-color-scheme: light) {\n  :root:not([data-theme]) {${lightMatch[1]}}\n}\n`;
}

function stripComments(code) {
  return code.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");
}

// 静态扫描 src/ 禁止 inline style 属性与 DOM HTML 注入 API
function scanSourceSecurityGates(dirRoot) {
  const stack = [dirRoot];
  while (stack.length > 0) {
    const dir = stack.pop();
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        stack.push(full);
      } else if (entry.name.endsWith(".ts")) {
        const raw = fs.readFileSync(full, "utf8");
        const rel = path.relative(rootDir, full);
        const code = stripComments(raw);
        if (/\bstyle\s*:\s*["'`]/.test(code) || /setAttribute\(\s*["']style["']/.test(code)) {
          throw new Error(
            `CSP 红线违规：${rel} 包含内联 style 属性（会被 style-src 'self' 拦截）`,
          );
        }
        for (const sym of FORBIDDEN_SYMBOLS) {
          if (code.includes(sym)) {
            throw new Error(`安全红线违规：${rel} 包含禁止符号 ${sym}`);
          }
        }
      }
    }
  }
}

scanSourceSecurityGates(srcDir);

const indexSrc = fs.readFileSync(path.join(rootDir, "index.html"), "utf8");
if (/\sstyle\s*=\s*["']/.test(indexSrc)) {
  throw new Error("CSP 红线违规：index.html 禁止包含内联 style 属性");
}
if (indexSrc.includes("unsafe-inline") || indexSrc.includes("unsafe-eval")) {
  throw new Error("CSP 红线违规：index.html 严禁 unsafe-inline / unsafe-eval");
}

const tauriConfRaw = fs.readFileSync(
  path.join(rootDir, "src-tauri", "tauri.conf.json"),
  "utf8",
);
if (tauriConfRaw.includes("unsafe-inline") || tauriConfRaw.includes("unsafe-eval")) {
  throw new Error("CSP 红线违规：src-tauri/tauri.conf.json 严禁 unsafe-inline / unsafe-eval");
}

fs.rmSync(distDir, { recursive: true, force: true });
fs.mkdirSync(faviconDir, { recursive: true });

await build({
  entryPoints: [path.join(srcDir, "main-app.ts")],
  outfile: path.join(assetsDir, "app.js"),
  bundle: true,
  format: "esm",
  platform: "browser",
  target: ["es2022"],
  minify: true,
  sourcemap: false,
  legalComments: "none",
});

// 单源复用 @nerv/web-console 令牌、样式表与反射弧图标，并追加桌面连接栏样式
const tokensExpanded = buildTokensWithSystemMedia(
  fs.readFileSync(path.join(webConsoleStaticDir, "tokens.css"), "utf8"),
);
const webConsoleStyles = fs.readFileSync(path.join(webConsoleStaticDir, "styles.css"), "utf8");
const desktopStyles = fs.readFileSync(path.join(staticDir, "styles.css"), "utf8");
const mergedStyles = `${webConsoleStyles}\n\n${desktopStyles}`;

fs.writeFileSync(path.join(assetsDir, "tokens.css"), tokensExpanded, "utf8");
fs.writeFileSync(path.join(assetsDir, "styles.css"), mergedStyles, "utf8");

for (const fav of ["idle.svg", "waiting.svg", "stop.svg", "stale.svg"]) {
  fs.copyFileSync(path.join(webConsoleStaticDir, "favicon", fav), path.join(faviconDir, fav));
}

const indexBuilt = indexSrc
  .replace('href="/static/tokens.css"', 'href="/assets/tokens.css"')
  .replace('href="/static/styles.css"', 'href="/assets/styles.css"')
  .replace('src="/src/main-app.ts"', 'src="/assets/app.js"');
fs.writeFileSync(path.join(distDir, "index.html"), indexBuilt, "utf8");

// 构建后全量产物扫描，确保零禁止 API 与 CSP 合规
for (const outFile of [path.join(assetsDir, "app.js"), path.join(distDir, "index.html")]) {
  const content = fs.readFileSync(outFile, "utf8");
  for (const sym of FORBIDDEN_SYMBOLS) {
    if (content.includes(sym)) {
      throw new Error(
        `安全红线违规：构建产物 ${path.relative(rootDir, outFile)} 包含禁止符号 ${sym}`,
      );
    }
  }
}

const appBytes = fs.statSync(path.join(assetsDir, "app.js")).size;
const cssBytes =
  fs.statSync(path.join(assetsDir, "tokens.css")).size +
  fs.statSync(path.join(assetsDir, "styles.css")).size;

console.log(
  `app-tauri 桌面前端构建完成：dist=${distDir} · app.js=${(appBytes / 1024).toFixed(1)} KB · css=${(cssBytes / 1024).toFixed(1)} KB`,
);
