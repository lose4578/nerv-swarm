// 多页面 Vite 配置（主窗口 index.html + 物理隔离 TCB 窗口 tcb.html）。
// 生产构建亦支持零原生依赖的 scripts/build.mjs（基于 workspace esbuild-wasm）并附带 TCB 红线门禁。

import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

export default {
  clearScreen: false,
  server: {
    port: 1420,
    strictPort: true,
  },
  build: {
    target: "es2022",
    outDir: "dist",
    rollupOptions: {
      input: {
        main: path.resolve(__dirname, "index.html"),
        tcb: path.resolve(__dirname, "tcb.html"),
      },
    },
  },
};
