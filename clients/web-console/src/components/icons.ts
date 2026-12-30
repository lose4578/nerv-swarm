// 自绘 1.5px 线性直角 SVG 图标集（零外部图标库、零 emoji）。

import { svgEl } from "../dom";

export type IconName =
  | "overview"
  | "map"
  | "board"
  | "agents"
  | "rooms"
  | "forums"
  | "nodes"
  | "theme"
  | "search"
  | "stop"
  | "external"
  | "pin"
  | "close"
  | "plus"
  | "refresh"
  | "sidebar"
  | "folder"
  | "launch"
  | "plug"
  | "diff"
  | "memory"
  | "arbiter";

const PATHS: Record<IconName, readonly string[]> = {
  overview: ["M3 3h7v7H3z", "M14 3h7v4h-7z", "M14 11h7v10h-7z", "M3 14h7v7H3z"],
  map: [
    "M12 4a2.5 2.5 0 1 0 0 5a2.5 2.5 0 1 0 0-5z",
    "M5 15a2.5 2.5 0 1 0 0 5a2.5 2.5 0 1 0 0-5z",
    "M19 15a2.5 2.5 0 1 0 0 5a2.5 2.5 0 1 0 0-5z",
    "M10.5 8.5L6.5 15.5",
    "M13.5 8.5l4 7",
    "M7.5 17.5h9",
  ],
  board: ["M4 5h16v11H8l-4 3V5z"],
  agents: ["M12 3l8 4.5v9L12 21l-8-4.5v-9L12 3z", "M12 12l8-4.5", "M12 12v9", "M12 12L4 7.5"],
  rooms: ["M12 3l9 9-9 9-9-9 9-9z", "M12 8v8", "M8 12h8"],
  forums: ["M4 6h16", "M4 12h16", "M4 18h10"],
  nodes: ["M5 5h5v5H5z", "M14 5h5v5h-5z", "M9.5 14h5v5h-5z", "M10 7.5h4", "M7.5 10l3 4", "M16.5 10l-3 4"],
  theme: ["M12 3a9 9 0 1 0 0 18a9 9 0 0 0 0-18z", "M12 3v18"],
  search: ["M11 4a7 7 0 1 0 0 14a7 7 0 0 0 0-14z", "M20 20l-3.8-3.8"],
  stop: ["M6 6h12v12H6z"],
  external: ["M14 4h6v6", "M10 14L20 4", "M20 14v6H4V4h6"],
  pin: ["M9 4h6l-1 6 3 3v1H7v-1l3-3-1-6z", "M12 14v7"],
  close: ["M6 6l12 12", "M18 6L6 18"],
  plus: ["M12 5v14", "M5 12h14"],
  refresh: ["M20 12a8 8 0 1 1-2.3-5.6", "M20 4v5h-5"],
  sidebar: ["M4 4h16v16H4z", "M9 4v16"],
  folder: ["M3 6h6l2 2h10v11H3z"],
  launch: ["M13 3L4 14h7l-1 7 9-11h-7l1-7z"],
  plug: ["M9 3v5", "M15 3v5", "M6 8h12v4a6 6 0 0 1-12 0V8z", "M12 18v3"],
  diff: ["M6 4h12v16H6z", "M9 9h6", "M12 6v6", "M9 16h6"],
  memory: ["M4 6h16v12H4z", "M8 10h8", "M8 14h5"],
  arbiter: ["M12 4v16", "M5 8h14", "M7 8l-3 6h6l-3-6z", "M17 8l-3 6h6l-3-6z"],
};

export function icon(name: IconName, size = 16): SVGSVGElement {
  return svgEl(
    "svg",
    {
      width: size,
      height: size,
      viewBox: "0 0 24 24",
      fill: "none",
      stroke: "currentColor",
      "stroke-width": 1.5,
      "stroke-linecap": "square",
      "stroke-linejoin": "miter",
      "aria-hidden": "true",
    },
    ...PATHS[name].map((d) => svgEl("path", { d })),
  );
}
