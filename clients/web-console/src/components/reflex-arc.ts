// 签名时刻：Rail 顶部 9 态「反射弧 (Reflex Arc)」+ Favicon/标题同步 — RFC-0003 §3.2。

import { StopPhase } from "@nerv/sdk-ts";
import { countPendingMyProposals, isHumanActionBlocked, type ConsoleState } from "@nerv/ui-core";
import { el, svgEl } from "../dom";

export type ReflexArcMode =
  | "idle"
  | "waiting_one"
  | "waiting_multi"
  | "decided"
  | "closing"
  | "unknown"
  | "stopping"
  | "stopped"
  | "stale";

export interface ReflexArcSpec {
  readonly mode: ReflexArcMode;
  readonly waitingCount: number;
  readonly dashArray: string;
  readonly dashOffset: number;
  readonly strokeClass: string;
  readonly ariaLabel: string;
  readonly favicon: "idle" | "waiting" | "stop" | "stale";
  readonly showStopSquare: boolean;
}

/** 根据 RFC-0003 §3.2 优先级（急停 > 断流 > 未知 > 等你 > 静息）与居中公式计算反射弧几何参数。 */
export function computeReflexArcSpec(
  state: ConsoleState,
  closingApplied = false,
): ReflexArcSpec {
  const waitingCount =
    state.dashboard.pendingCardsTotal +
    countPendingMyProposals(state) +
    state.dashboard.inboxItems.filter((i) => !i.seen && !i.card && isHumanActionBlocked(i.kind))
      .length;

  const isStopping =
    state.stopPhase === StopPhase.STOP_REQUESTED ||
    state.stopPhase === StopPhase.LOCAL_ADMISSION_CLOSED ||
    state.stopPhase === StopPhase.STOPPING ||
    state.stopPhase === StopPhase.PARTIAL ||
    state.stopPhase === StopPhase.UNKNOWN;

  if (isStopping) {
    return {
      mode: "stopping",
      waitingCount,
      dashArray: "60 30",
      dashOffset: 0,
      strokeClass: "arc-danger",
      ariaLabel: "急停进行中，查看目标确认状态",
      favicon: "stop",
      showStopSquare: true,
    };
  }
  if (state.stopPhase === StopPhase.STOPPED) {
    return {
      mode: "stopped",
      waitingCount,
      dashArray: "360 0",
      dashOffset: 0,
      strokeClass: "arc-danger",
      ariaLabel: `已处于停止态 (stop_epoch=${state.stopEpoch.toString()})`,
      favicon: "stop",
      showStopSquare: true,
    };
  }
  if (state.connection === "disconnected") {
    return {
      mode: "stale",
      waitingCount,
      dashArray: "4 8",
      dashOffset: 0,
      strokeClass: "arc-stale",
      ariaLabel: "L1 流已断开",
      favicon: "stale",
      showStopSquare: false,
    };
  }
  if (closingApplied && waitingCount === 0) {
    return {
      mode: "closing",
      waitingCount: 0,
      dashArray: "360 0",
      dashOffset: 0,
      strokeClass: "arc-signal",
      ariaLabel: "待办已确认完成",
      favicon: "idle",
      showStopSquare: false,
    };
  }
  if (waitingCount === 1) {
    // 缺口 60° → dashoffset = 30 - 60/2 = 0，精确居中于 12 点
    return {
      mode: "waiting_one",
      waitingCount: 1,
      dashArray: "300 60",
      dashOffset: 0,
      strokeClass: "arc-signal",
      ariaLabel: "1 项等待你处理，打开待办",
      favicon: "waiting",
      showStopSquare: false,
    };
  }
  if (waitingCount > 1) {
    return {
      mode: "waiting_multi",
      waitingCount,
      dashArray: "300 60",
      dashOffset: 0,
      strokeClass: "arc-signal",
      ariaLabel: `${waitingCount} 项等待你处理，打开待办`,
      favicon: "waiting",
      showStopSquare: false,
    };
  }
  return {
    mode: "idle",
    waitingCount: 0,
    dashArray: "360 0",
    dashOffset: 0,
    strokeClass: "arc-idle",
    ariaLabel: "没有等待你的事项",
    favicon: "idle",
    showStopSquare: false,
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

  const svg = svgEl("svg", { viewBox: "0 0 20 20", class: "reflex-arc-svg", "aria-hidden": "true" }, circle);

  if (spec.showStopSquare) {
    svg.appendChild(svgEl("rect", { x: 7, y: 7, width: 6, height: 6, class: "arc-stop-sq" }));
  } else if (spec.waitingCount > 1) {
    const label = spec.waitingCount > 9 ? "9+" : String(spec.waitingCount);
    svg.appendChild(
      svgEl(
        "text",
        { x: 10, y: 13, "text-anchor": "middle", class: "arc-count" },
        label,
      ),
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
