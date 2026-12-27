import { register } from "node:module";
import { pathToFileURL } from "node:url";

// 为 Node 24 原生 TS 运行时提供无后缀相对路径与 workspace 源码映射，零第三方测试框架依赖。
const loaderSource = `
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const WORKSPACE_MAP = {
  "@nerv/sdk-ts": path.resolve(process.cwd(), "sdk/ts/src/index.ts"),
  "@nerv/sdk-ts/v1alpha1": path.resolve(process.cwd(), "sdk/ts/src/v1alpha1.ts"),
  "@nerv/sdk-ts/tcb-webauthn": path.resolve(process.cwd(), "sdk/ts/src/tcb_webauthn.ts"),
  "@nerv/ui-core": path.resolve(process.cwd(), "clients/packages/ui-core/src/index.ts"),
  "@nerv/ui-core/tcb": path.resolve(process.cwd(), "clients/packages/ui-core/src/tcb-entry.ts"),
};

function tryResolveTs(basePath) {
  const candidates = [basePath + ".ts", path.join(basePath, "index.ts")];
  for (const c of candidates) {
    if (fs.existsSync(c)) return pathToFileURL(c).href;
  }
  return null;
}

export async function resolve(specifier, context, nextResolve) {
  if (WORKSPACE_MAP[specifier] && fs.existsSync(WORKSPACE_MAP[specifier])) {
    return { url: pathToFileURL(WORKSPACE_MAP[specifier]).href, shortCircuit: true };
  }
  if ((specifier.startsWith("./") || specifier.startsWith("../")) && !path.extname(specifier) && context.parentURL?.startsWith("file:")) {
    const parentDir = path.dirname(fileURLToPath(context.parentURL));
    const hit = tryResolveTs(path.resolve(parentDir, specifier));
    if (hit) return { url: hit, shortCircuit: true };
  }
  return nextResolve(specifier, context);
}
`;

register("data:text/javascript," + encodeURIComponent(loaderSource), pathToFileURL("./"));
