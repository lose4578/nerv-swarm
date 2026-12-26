import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild-wasm";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");
const distDir = path.join(rootDir, "dist");
const assetsDir = path.join(distDir, "assets");
const tcbRootDir = path.join(distDir, "tcb");
const tcbAssetsDir = path.join(tcbRootDir, "assets");
const tcbRouteDir = path.join(tcbRootDir, "confirm");

// TCB 独立路由静态构建门禁：以下任一标识落入 /tcb/** 产物即硬阻断构建。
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
];

fs.rmSync(distDir, { recursive: true, force: true });
fs.mkdirSync(assetsDir, { recursive: true });
fs.mkdirSync(tcbAssetsDir, { recursive: true });
fs.mkdirSync(tcbRouteDir, { recursive: true });

// 物理分离构建：主控制台落盘 dist/assets/app.js，TCB 独立落盘 dist/tcb/assets/tcb.js
await Promise.all([
  build({
    entryPoints: [path.join(rootDir, "src", "console-app.ts")],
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

// 主控制台静态资源（WebDistDir）
fs.copyFileSync(
  path.join(rootDir, "static", "styles.css"),
  path.join(assetsDir, "styles.css"),
);
fs.copyFileSync(
  path.join(rootDir, "static", "index.html"),
  path.join(distDir, "index.html"),
);

// TCB 独占静态资源（TCBDistDir = dist/tcb/，全部路径锁定 /tcb/**，零落回普通 WebDistDir）
fs.copyFileSync(
  path.join(rootDir, "static", "styles.css"),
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
if (fs.existsSync(path.join(assetsDir, "tcb.js"))) {
  throw new Error("TCB 红线违规：普通 dist/assets/ 目录下不得存在 tcb.js");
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

console.log(`web-console 构建完成：WebDistDir=${distDir} · TCBDistDir=${tcbRootDir}`);
