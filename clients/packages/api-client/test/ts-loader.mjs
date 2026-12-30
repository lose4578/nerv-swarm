import { register } from "node:module";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

// 为 Node v24 原生 TS 测试运行时提供无后缀相对路径与 workspace 源码映射，零第三方测试框架依赖。
const packagesDir = fileURLToPath(new URL("../../", import.meta.url));
const apiClientEntry = path.join(packagesDir, "api-client", "src", "index.ts");
const uiCoreEntry = path.join(packagesDir, "ui-core", "src", "index.ts");

const loaderSource = `
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const WORKSPACE_MAP = {
  "@nerv/api-client": ${JSON.stringify(apiClientEntry)},
  "@nerv/ui-core": ${JSON.stringify(uiCoreEntry)},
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
  if (
    (specifier.startsWith("./") || specifier.startsWith("../")) &&
    !path.extname(specifier) &&
    context.parentURL?.startsWith("file:")
  ) {
    const parentDir = path.dirname(fileURLToPath(context.parentURL));
    const hit = tryResolveTs(path.resolve(parentDir, specifier));
    if (hit) return { url: hit, shortCircuit: true };
  }
  return nextResolve(specifier, context);
}
`;

register("data:text/javascript," + encodeURIComponent(loaderSource), pathToFileURL("./"));
