// 复用级联启动字段组件：节点 → 远端目录 → 已装驱动 → 模型下拉（+自定义兜底）→ 思考强度 Effort → 4 档人话权限。
// 供「一键开干（quick-start.ts）」与「手动拉起 Agent（agents.ts）」单源共享。

import { create } from "@bufbuild/protobuf";
import { NodeLifecycleState, NodeTrack, type Node } from "@nerv/sdk-ts";
import {
  HarnessModelCatalogSchema,
  PermissionMode,
  type HarnessModelCatalog,
  type ModelOption,
} from "@nerv/sdk-ts/v1alpha1";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { openDirBrowserModal } from "./dir-browser";
import { icon } from "./icons";

/** 驱动自动预选优先级（仅在目标节点真实已装驱动中按此顺序优选）。 */
export const HARNESS_PRIORITY = [
  "codex",
  "claude",
  "antigravity",
  "opencode",
  "acp",
  "sdk",
] as const;

export const CUSTOM_MODEL_VALUE = "__custom__";

export interface PermissionModeOption {
  readonly mode: PermissionMode;
  readonly code: "READ_ONLY" | "ASK" | "AUTO_WORKSPACE" | "FULL_AUTO";
  readonly title: string;
  readonly description: string;
  readonly highRisk?: boolean;
}

/** 4 档人话权限定义（默认选中 AUTO_WORKSPACE「工作区自动」）。 */
export const PERMISSION_MODE_OPTIONS: readonly PermissionModeOption[] = [
  {
    mode: PermissionMode.READ_ONLY,
    code: "READ_ONLY",
    title: "只读调研",
    description: "仅读取与分析代码，禁止修改文件与执行写入命令",
  },
  {
    mode: PermissionMode.ASK,
    code: "ASK",
    title: "敏感操作确认",
    description: "写文件或执行命令前请求确认",
  },
  {
    mode: PermissionMode.AUTO_WORKSPACE,
    code: "AUTO_WORKSPACE",
    title: "工作区自动",
    description: "工作目录内自动改代码与跑测试（推荐默认）",
  },
  {
    mode: PermissionMode.FULL_AUTO,
    code: "FULL_AUTO",
    title: "完全放行",
    description: "跳过沙箱与审批限制，仅限完全可信环境",
    highRisk: true,
  },
];

const EFFORT_LABELS: Record<string, string> = {
  none: "none · 关闭思考",
  low: "low · 低（快速）",
  medium: "medium · 中（均衡）",
  high: "high · 高（深入）",
  xhigh: "xhigh · 极高",
  max: "max · 最大",
  ultra: "ultra · 超深度",
  persistent: "persistent · 持续深思",
};

/** 筛选可选节点：仅允许 ACTIVE 且 online 的节点。 */
export function selectEligibleNodes(nodes: readonly Node[]): Node[] {
  return nodes.filter((n) => n.state === NodeLifecycleState.ACTIVE && n.online);
}

/** 从节点心跳 beacon.harnesses 构造回退驱动目录（当模型探测 RPC 不可用时使用）。 */
export function buildFallbackCatalogsFromNode(node?: Node): HarnessModelCatalog[] {
  const names = Array.from(
    new Set((node?.beacon?.harnesses ?? []).map((h) => h.trim()).filter(Boolean)),
  );
  return names.map((harness) =>
    create(HarnessModelCatalogSchema, {
      harness,
      installed: true,
      models: [],
    }),
  );
}

function harnessRank(name: string): number {
  const idx = (HARNESS_PRIORITY as readonly string[]).indexOf(name.toLowerCase());
  return idx >= 0 ? idx : HARNESS_PRIORITY.length + 1;
}

/** 过滤已安装驱动、按既定优先级排序并决定默认选中项。 */
export function sortAndPickDefaultHarness(
  catalogs: readonly HarnessModelCatalog[],
  preferred?: string,
): { installed: HarnessModelCatalog[]; selected: string } {
  const installed = catalogs
    .filter((c) => c.installed && c.harness.trim() !== "")
    .slice()
    .sort((a, b) => {
      const diff = harnessRank(a.harness) - harnessRank(b.harness);
      return diff !== 0 ? diff : a.harness.localeCompare(b.harness);
    });
  if (installed.length === 0) {
    return { installed: [], selected: "" };
  }
  const pref = preferred?.trim();
  if (pref && installed.some((c) => c.harness === pref)) {
    return { installed, selected: pref };
  }
  return { installed, selected: installed[0].harness };
}

/** 计算当前驱动的模型下拉默认选中项与是否落入自定义兜底。 */
export function resolveModelSelection(
  catalog?: HarnessModelCatalog,
  preferredModel?: string,
): {
  models: ModelOption[];
  selectedOption: string;
  customModel: string;
} {
  const models = catalog?.models ?? [];
  const pref = preferredModel?.trim() ?? "";

  if (models.length === 0) {
    if (pref) {
      return { models: [], selectedOption: CUSTOM_MODEL_VALUE, customModel: pref };
    }
    return { models: [], selectedOption: "", customModel: "" };
  }

  if (pref) {
    if (models.some((m) => m.id === pref)) {
      return { models, selectedOption: pref, customModel: "" };
    }
    return { models, selectedOption: CUSTOM_MODEL_VALUE, customModel: pref };
  }

  const def = catalog?.defaultModel?.trim() ?? "";
  if (def && models.some((m) => m.id === def)) {
    return { models, selectedOption: def, customModel: "" };
  }
  return { models, selectedOption: models[0].id, customModel: "" };
}

/** 计算当前选中模型的思考强度（Effort）选项与默认值。 */
export function resolveEffortSelection(
  catalog?: HarnessModelCatalog,
  selectedOption?: string,
  preferredEffort?: string,
): {
  levels: string[];
  defaultEffort: string;
  hasEffort: boolean;
} {
  if (!catalog || !selectedOption || selectedOption === CUSTOM_MODEL_VALUE) {
    return { levels: [], defaultEffort: "", hasEffort: false };
  }
  const model = catalog.models.find((m) => m.id === selectedOption);
  const levels = (model?.effortLevels ?? []).filter((lvl) => lvl.trim() !== "");
  if (levels.length === 0) {
    return { levels: [], defaultEffort: "", hasEffort: false };
  }
  const pref = preferredEffort?.trim() ?? "";
  if (pref && levels.includes(pref)) {
    return { levels, defaultEffort: pref, hasEffort: true };
  }
  const modelDef = model?.defaultEffort?.trim() ?? "";
  if (modelDef && levels.includes(modelDef)) {
    return { levels, defaultEffort: modelDef, hasEffort: true };
  }
  const catalogDef = catalog.defaultEffort?.trim() ?? "";
  if (catalogDef && levels.includes(catalogDef)) {
    return { levels, defaultEffort: catalogDef, hasEffort: true };
  }
  return { levels, defaultEffort: levels[0], hasEffort: true };
}

export interface AgentLaunchValues {
  readonly nodeId: string;
  readonly workDir: string;
  readonly harness: string;
  readonly model: string;
  readonly effort: string;
  readonly permissionMode: PermissionMode;
}

export interface AgentLaunchFieldsOptions {
  readonly idPrefix?: string;
  readonly initialNodeId?: string;
  readonly initialWorkDir?: string;
  readonly initialPermissionMode?: PermissionMode;
  readonly onChange?: (values: AgentLaunchValues) => void;
}

export interface AgentLaunchFieldsHandle {
  readonly element: HTMLDivElement;
  readonly getValues: () => AgentLaunchValues;
  readonly refreshModels: (refresh?: boolean) => Promise<void>;
  readonly destroy: () => void;
}

let fieldsSeq = 0;

/** 构建复用级联启动控件组（节点 → 远端目录 → 已装驱动 → 模型 → Effort → 4 档权限）。 */
export function createAgentLaunchFields(
  ctx: AppContext,
  opts: AgentLaunchFieldsOptions = {},
): AgentLaunchFieldsHandle {
  const prefix = `${opts.idPrefix ?? "launch"}-${++fieldsSeq}`;
  const nodes = ctx.store.get().nodes;
  const eligible = selectEligibleNodes(nodes);
  const ineligible = nodes.filter((n) => !(n.state === NodeLifecycleState.ACTIVE && n.online));

  let disposed = false;
  let probeSeq = 0;
  let userSelectedHarness = false;
  let catalogs: HarnessModelCatalog[] = [];
  let selectedPermissionMode: PermissionMode =
    opts.initialPermissionMode ?? PermissionMode.AUTO_WORKSPACE;

  // 1. 节点选择（仅 ACTIVE && online 可选，默认首个在线节点）
  const initialNode =
    (opts.initialNodeId && eligible.find((n) => n.nodeId === opts.initialNodeId)?.nodeId) ||
    eligible[0]?.nodeId ||
    "";

  const nodeSelect = el("select", {
    id: `${prefix}-node`,
    class: "select flex-1",
    "data-launch-field": "nodeId",
  }) as HTMLSelectElement;

  if (eligible.length === 0) {
    nodeSelect.appendChild(
      el("option", { value: "", disabled: true, selected: true }, "暂无在线 ACTIVE 节点"),
    );
  }
  for (const n of eligible) {
    const trackLabel = n.track === NodeTrack.TEMPORARY ? "TEMP" : "ACTIVE";
    const latency = n.directLatencyMs ? `${n.directLatencyMs}ms` : n.relayRegion || "online";
    nodeSelect.appendChild(
      el(
        "option",
        { value: n.nodeId, selected: n.nodeId === initialNode },
        `${n.nodeId} (${trackLabel} · ${latency})`,
      ),
    );
  }
  for (const n of ineligible) {
    const reason = n.state !== NodeLifecycleState.ACTIVE ? "非 ACTIVE" : "离线";
    nodeSelect.appendChild(
      el(
        "option",
        { value: n.nodeId, disabled: true },
        `${n.nodeId} (${reason} · 不可选)`,
      ),
    );
  }
  nodeSelect.value = initialNode;

  const refreshProbeBtn = el(
    "button",
    {
      type: "button",
      class: "btn btn-sm",
      title: "强制重新探测该节点已安装的驱动与模型列表",
      "data-launch-action": "refresh-models",
    },
    icon("refresh", 13),
    "刷新探测",
  ) as HTMLButtonElement;

  const probeStatusEl = el("div", {
    class: "muted text-11",
    "data-launch-probe-status": "true",
  });

  // 2. 远端工作目录 + 浏览节点目录弹窗
  const workDirInput = el("input", {
    id: `${prefix}-workdir`,
    type: "text",
    class: "input mono flex-1",
    value: opts.initialWorkDir ?? "",
    placeholder: "例如 ~/projects/app（留空沿用驱动默认目录）",
    "data-launch-field": "workDir",
  }) as HTMLInputElement;
  workDirInput.value = opts.initialWorkDir ?? "";

  const browseDirBtn = el(
    "button",
    {
      type: "button",
      class: "btn btn-sm",
      "data-launch-action": "browse-dir",
    },
    icon("folder", 13),
    "浏览节点目录…",
  ) as HTMLButtonElement;

  // 3. 已装驱动下拉
  const harnessSelect = el("select", {
    id: `${prefix}-harness`,
    class: "select mono",
    "data-launch-field": "harness",
  }) as HTMLSelectElement;

  // 4. 模型下拉 + 自定义模型兜底输入
  const modelSelect = el("select", {
    id: `${prefix}-model`,
    class: "select mono",
    "data-launch-field": "model",
  }) as HTMLSelectElement;

  const customModelInput = el("input", {
    id: `${prefix}-custom-model`,
    type: "text",
    class: "input mono",
    placeholder: "输入自定义模型 ID（留空使用驱动默认）",
    "data-launch-field": "customModel",
  }) as HTMLInputElement;

  const customModelWrap = el(
    "div",
    { class: "field hidden", "data-launch-custom-model-wrap": "true" },
    el("label", { for: `${prefix}-custom-model` }, "自定义模型 ID"),
    customModelInput,
  );

  // 5. 思考强度 Effort 下拉（无 effort 选项时隐藏下拉并显示提示）
  const effortSelect = el("select", {
    id: `${prefix}-effort`,
    class: "select mono",
    "data-launch-field": "effort",
  }) as HTMLSelectElement;

  const effortHint = el(
    "div",
    { class: "muted text-12 launch-effort-hint hidden", "data-launch-effort-hint": "true" },
    "该模型使用默认推理强度",
  );

  // 6. 4 档人话权限卡片/单选
  const permGrid = el("div", { class: "perm-grid", "data-launch-field": "permissionMode" });
  const radioName = `${prefix}-permission`;
  const permCardNodes: Array<{ mode: PermissionMode; card: HTMLLabelElement; radio: HTMLInputElement }> = [];

  const syncPermissionCards = () => {
    for (const item of permCardNodes) {
      const active = item.mode === selectedPermissionMode;
      item.radio.checked = active;
      if (active) item.radio.setAttribute("checked", "");
      else item.radio.removeAttribute("checked");
      item.card.classList.toggle("selected", active);
    }
  };

  for (const opt of PERMISSION_MODE_OPTIONS) {
    const radio = el("input", {
      type: "radio",
      name: radioName,
      value: String(opt.mode),
      class: "perm-radio",
      "data-permission-radio": opt.code,
    }) as HTMLInputElement;
    const card = el(
      "label",
      {
        class: opt.highRisk ? "perm-card perm-card-risk" : "perm-card",
        "data-permission-mode": opt.code,
      },
      el(
        "div",
        { class: "perm-card-head" },
        radio,
        el("span", { class: "perm-card-title" }, opt.title),
        opt.highRisk ? el("span", { class: "caps perm-risk-tag" }, "HIGH RISK") : null,
      ),
      el("div", { class: "perm-card-desc" }, opt.description),
    ) as HTMLLabelElement;

    radio.addEventListener("change", () => {
      if (radio.checked) {
        selectedPermissionMode = opt.mode;
        syncPermissionCards();
        emitChange();
      }
    });
    card.addEventListener("click", () => {
      if (selectedPermissionMode !== opt.mode) {
        selectedPermissionMode = opt.mode;
        syncPermissionCards();
        emitChange();
      }
    });
    permCardNodes.push({ mode: opt.mode, card, radio });
    permGrid.appendChild(card);
  }
  syncPermissionCards();

  const currentCatalog = (): HarnessModelCatalog | undefined =>
    catalogs.find((c) => c.harness === harnessSelect.value);

  const getValues = (): AgentLaunchValues => {
    const isCustom = modelSelect.value === CUSTOM_MODEL_VALUE;
    const model = isCustom ? customModelInput.value.trim() : modelSelect.value.trim();
    const effortHidden = effortSelect.classList.contains("hidden");
    const effort = effortHidden ? "" : effortSelect.value.trim();
    return {
      nodeId: nodeSelect.value.trim(),
      workDir: workDirInput.value.trim(),
      harness: harnessSelect.value.trim(),
      model,
      effort,
      permissionMode: selectedPermissionMode,
    };
  };

  const emitChange = () => {
    opts.onChange?.(getValues());
  };

  const renderEffortForCurrentModel = (preferredEffort?: string) => {
    const cat = currentCatalog();
    const { levels, defaultEffort, hasEffort } = resolveEffortSelection(
      cat,
      modelSelect.value,
      preferredEffort,
    );
    clearChildren(effortSelect);
    if (!hasEffort) {
      effortSelect.value = "";
      effortSelect.classList.add("hidden");
      effortHint.classList.remove("hidden");
      return;
    }
    for (const lvl of levels) {
      const label = EFFORT_LABELS[lvl] ?? lvl;
      effortSelect.appendChild(
        el(
          "option",
          { value: lvl, selected: lvl === defaultEffort },
          lvl === defaultEffort ? `${label}（默认）` : label,
        ),
      );
    }
    effortSelect.value = defaultEffort;
    effortSelect.classList.remove("hidden");
    effortHint.classList.add("hidden");
  };

  const renderModelsForCurrentHarness = (preferredModel?: string) => {
    const cat = currentCatalog();
    const { models, selectedOption, customModel } = resolveModelSelection(cat, preferredModel);
    clearChildren(modelSelect);

    if (models.length === 0) {
      const defLabel = cat?.defaultModel
        ? `驱动默认 (${cat.defaultModel})`
        : "驱动默认模型";
      modelSelect.appendChild(
        el("option", { value: "", selected: selectedOption === "" }, defLabel),
      );
    } else {
      for (const m of models) {
        const display =
          m.displayName && m.displayName !== m.id ? `${m.displayName} (${m.id})` : m.id;
        const withProvider = m.provider ? `[${m.provider}] ${display}` : display;
        const label = m.id === cat?.defaultModel ? `${withProvider} · 默认` : withProvider;
        modelSelect.appendChild(
          el("option", { value: m.id, selected: m.id === selectedOption }, label),
        );
      }
    }

    modelSelect.appendChild(
      el(
        "option",
        { value: CUSTOM_MODEL_VALUE, selected: selectedOption === CUSTOM_MODEL_VALUE },
        "自定义模型…",
      ),
    );

    modelSelect.value = selectedOption;
    if (selectedOption === CUSTOM_MODEL_VALUE) {
      customModelInput.value = customModel;
      customModelWrap.classList.remove("hidden");
    } else {
      customModelInput.value = "";
      customModelWrap.classList.add("hidden");
    }
    renderEffortForCurrentModel();
  };

  const applyCatalogs = (
    nextCatalogs: HarnessModelCatalog[],
    sourceHint: string,
    preserveHarness = false,
  ) => {
    const prevHarness = preserveHarness ? harnessSelect.value : undefined;
    const { installed, selected } = sortAndPickDefaultHarness(nextCatalogs, prevHarness);
    catalogs = installed;
    clearChildren(harnessSelect);

    if (installed.length === 0) {
      harnessSelect.appendChild(
        el("option", { value: "", disabled: true, selected: true }, "该节点未探测到已安装驱动"),
      );
      harnessSelect.value = "";
    } else {
      for (const c of installed) {
        const ver = c.version ? ` v${c.version}` : "";
        const count = c.models.length > 0 ? ` · ${c.models.length} 模型` : "";
        harnessSelect.appendChild(
          el(
            "option",
            { value: c.harness, selected: c.harness === selected },
            `${c.harness}${ver}${count}`,
          ),
        );
      }
      harnessSelect.value = selected;
    }

    probeStatusEl.textContent = sourceHint;
    renderModelsForCurrentHarness();
    emitChange();
  };

  const syncNodeControls = () => {
    const hasNode = nodeSelect.value.trim() !== "";
    browseDirBtn.disabled = !hasNode;
    refreshProbeBtn.disabled = !hasNode;
    if (hasNode) {
      browseDirBtn.removeAttribute("disabled");
      refreshProbeBtn.removeAttribute("disabled");
    } else {
      browseDirBtn.setAttribute("disabled", "");
      refreshProbeBtn.setAttribute("disabled", "");
    }
  };

  const refreshModels = async (refresh = false): Promise<void> => {
    const nodeId = nodeSelect.value.trim();
    syncNodeControls();
    if (!nodeId) {
      applyCatalogs([], "请先上线并审批至少一个 ACTIVE 节点。");
      return;
    }

    const seq = ++probeSeq;
    const nodeObj = ctx.store.get().nodes.find((n) => n.nodeId === nodeId);
    const fallback = buildFallbackCatalogsFromNode(nodeObj);

    probeStatusEl.textContent = refresh
      ? `正在强制重新探测 ${nodeId} 的驱动与模型…`
      : `正在探测 ${nodeId} 的可用驱动与模型…`;
    refreshProbeBtn.disabled = true;

    try {
      const res = await ctx.v1alpha1.agentLifecycle.listNodeHarnessModels({
        nodeId,
        refresh,
      });
      if (disposed || seq !== probeSeq) return;
      const installedFromRpc = (res?.harnesses ?? []).filter((h) => h.installed);
      const preserveHarness = refresh || (userSelectedHarness && harnessSelect.value.trim() !== "");
      if (installedFromRpc.length > 0) {
        applyCatalogs(
          installedFromRpc,
          `已探测 ${installedFromRpc.length} 个已安装驱动（节点 ${nodeId}）`,
          preserveHarness,
        );
      } else if (fallback.length > 0) {
        applyCatalogs(
          fallback,
          `节点 ${nodeId} 探测为空，已回退心跳上报的 ${fallback.length} 个驱动`,
          preserveHarness,
        );
      } else {
        applyCatalogs([], `节点 ${nodeId} 暂未检测到已安装驱动`, false);
      }
    } catch {
      if (disposed || seq !== probeSeq) return;
      const preserveHarness = refresh || (userSelectedHarness && harnessSelect.value.trim() !== "");
      if (fallback.length > 0) {
        applyCatalogs(
          fallback,
          `模型探测暂不可用，已回退节点 ${nodeId} 心跳驱动列表（${fallback.length} 个）`,
          preserveHarness,
        );
      } else {
        applyCatalogs([], `节点 ${nodeId} 驱动探测失败且无心跳驱动记录`, false);
      }
    } finally {
      if (!disposed && seq === probeSeq) {
        syncNodeControls();
      }
    }
  };

  // 事件绑定
  nodeSelect.addEventListener("change", () => {
    userSelectedHarness = false;
    void refreshModels(false);
  });

  refreshProbeBtn.addEventListener("click", () => {
    void refreshModels(true);
  });

  browseDirBtn.addEventListener("click", () => {
    const nodeId = nodeSelect.value.trim();
    if (!nodeId) return;
    void (async () => {
      const picked = await openDirBrowserModal({
        ctx,
        nodeId,
        initialPath: workDirInput.value.trim(),
      });
      if (disposed || picked === null) return;
      workDirInput.value = picked;
      emitChange();
    })();
  });

  workDirInput.addEventListener("input", emitChange);

  harnessSelect.addEventListener("change", () => {
    userSelectedHarness = harnessSelect.value.trim() !== "";
    renderModelsForCurrentHarness();
    emitChange();
  });

  modelSelect.addEventListener("change", () => {
    const isCustom = modelSelect.value === CUSTOM_MODEL_VALUE;
    customModelWrap.classList.toggle("hidden", !isCustom);
    if (!isCustom) customModelInput.value = "";
    renderEffortForCurrentModel();
    emitChange();
    if (isCustom && typeof customModelInput.focus === "function") {
      customModelInput.focus();
    }
  });

  customModelInput.addEventListener("input", emitChange);
  effortSelect.addEventListener("change", emitChange);

  const element = el(
    "div",
    { class: "form-stack", "data-agent-launch-fields": "true" },
    el(
      "div",
      { class: "field" },
      el("label", { for: `${prefix}-node` }, "运行节点（仅在线 ACTIVE 可选）"),
      el("div", { class: "inline-bar" }, nodeSelect, refreshProbeBtn),
      probeStatusEl,
    ),
    el(
      "div",
      { class: "field" },
      el("label", { for: `${prefix}-workdir` }, "远端工作目录"),
      el("div", { class: "inline-bar" }, workDirInput, browseDirBtn),
    ),
    el(
      "div",
      { class: "launch-two-col" },
      el(
        "div",
        { class: "field" },
        el("label", { for: `${prefix}-harness` }, "已安装驱动 (Harness)"),
        harnessSelect,
      ),
      el(
        "div",
        { class: "field" },
        el("label", { for: `${prefix}-model` }, "模型"),
        modelSelect,
      ),
    ),
    customModelWrap,
    el(
      "div",
      { class: "field" },
      el("label", { for: `${prefix}-effort` }, "思考强度 (Effort)"),
      effortSelect,
      effortHint,
    ),
    el(
      "fieldset",
      { class: "perm-fieldset" },
      el("legend", { class: "perm-legend" }, "权限档位"),
      permGrid,
    ),
  );

  // 初始化时立即以心跳回退填充一次避免闪烁，同时触发实时模型探测
  const initNodeObj = eligible.find((n) => n.nodeId === initialNode);
  if (initNodeObj) {
    const initialFallback = buildFallbackCatalogsFromNode(initNodeObj);
    if (initialFallback.length > 0) {
      applyCatalogs(initialFallback, `正在探测 ${initialNode} 的详细模型目录…`);
    }
  }
  syncNodeControls();
  void refreshModels(false);

  return {
    element,
    getValues,
    refreshModels,
    destroy: () => {
      disposed = true;
      probeSeq += 1;
    },
  };
}
