// 签名时刻：Rail 顶部「反射弧 (Reflex Arc)」+ Favicon / 文档标题同步。

import type { ConsoleState } from "@nerv/ui-core";
import { el, svgEl } from "../dom";

export type ReflexArcMode = "idle" | "waiting_one" | "waiting_multi" | "stale";

export interface ReflexArcSpec {
  readonly mode: ReflexArcMode;
  readonly waitingCount: number;
  readonly dashArray: string;
  readonly dashOffset: number;
  readonly strokeClass: string;
  readonly ariaLabel: string;
  readonly favicon: "idle" | "waiting" | "stop" | "stale";
}

/** 汇总全站待人类处理的未决升级事项数（结合蜂群摘要与当前蜂群详情，避免重复计数）。 */
export function countPendingEscalations(state: ConsoleState): number {
  const activeDetail = state.swarmDetail;
  const activeDetailUnresolved = activeDetail
    ? activeDetail.escalations.filter((e) => !e.resolved).length
    : 0;
  const activeDetailId = activeDetail?.swarm.id;

  let total = 0;
  let seenActiveDetail = false;
  for (const sw of state.swarms) {
    if (sw.id === activeDetailId) {
      seenActiveDetail = true;
      total += Math.max(sw.pending_escalations, activeDetailUnresolved);
    } else {
      total += sw.pending_escalations;
    }
  }
  if (activeDetail && !seenActiveDetail) {
    total += activeDetailUnresolved;
  }
  return total;
}

/** 根据连接态与 Arbiter 未决升级数计算反射弧几何参数。 */
export function computeReflexArcSpec(state: ConsoleState): ReflexArcSpec {
  const waitingCount = countPendingEscalations(state);

  if (state.connection === "disconnected") {
    return {
      mode: "stale",
      waitingCount,
      dashArray: "4 8",
      dashOffset: 0,
      strokeClass: "arc-stale",
      ariaLabel: "SSE 实时流已断开",
      favicon: "stale",
    };
  }
  if (waitingCount === 1) {
    return {
      mode: "waiting_one",
      waitingCount: 1,
      dashArray: "300 60",
      dashOffset: 0,
      strokeClass: "arc-signal",
      ariaLabel: "1 项 Arbiter 升级待你处理",
      favicon: "waiting",
    };
  }
  if (waitingCount > 1) {
    return {
      mode: "waiting_multi",
      waitingCount,
      dashArray: "300 60",
      dashOffset: 0,
      strokeClass: "arc-signal",
      ariaLabel: `${waitingCount} 项 Arbiter 升级待你处理`,
      favicon: "waiting",
    };
  }
  return {
    mode: "idle",
    waitingCount: 0,
    dashArray: "360 0",
    dashOffset: 0,
    strokeClass: "arc-idle",
    ariaLabel: "运行平稳，无待处理升级事项",
    favicon: "idle",
  };
}

export function renderReflexArcButton(
  spec: ReflexArcSpec,
  onClick: () => void,
): HTMLButtonElement {
  const circle = svgEl("circle", {
    class: `arc ${spec.strokeClass}`,
    cx: 10,
    cy: 10,
    r: 8,
    pathLength: 360,
    fill: "none",
    "stroke-width": 1.6,
    "stroke-dasharray": spec.dashArray,
    "stroke-dashoffset": spec.dashOffset,
    transform: "rotate(-60 10 10)",
  });

  const svg = svgEl(
    "svg",
    { viewBox: "0 0 20 20", class: "reflex-arc-svg", "aria-hidden": "true" },
    circle,
  );

  if (spec.waitingCount > 1) {
    const label = spec.waitingCount > 9 ? "9+" : String(spec.waitingCount);
    svg.appendChild(
      svgEl("text", { x: 10, y: 13, "text-anchor": "middle", class: "arc-count" }, label),
    );
  }

  const btn = el(
    "button",
    {
      type: "button",
      class: "reflex-arc",
      "aria-label": spec.ariaLabel,
      title: spec.ariaLabel,
      "data-reflex-mode": spec.mode,
    },
    svg,
  );
  btn.addEventListener("click", onClick);
  return btn;
}

/** 同步同源静态 favicon 与文档标题计数（零 data: URI）。 */
export function syncFaviconAndTitle(spec: ReflexArcSpec): void {
  if (typeof document === "undefined") return;
  document.title = spec.waitingCount > 0 ? `(${spec.waitingCount}) nerv` : "nerv · Console";
  const link = document.querySelector<HTMLLinkElement>('link[rel="icon"]');
  if (link) {
    const desired = `/assets/favicon/${spec.favicon}.svg`;
    if (link.getAttribute("href") !== desired) {
      link.setAttribute("href", desired);
    }
  }
}
