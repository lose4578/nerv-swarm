// 远端节点目录浏览器弹窗（基于 components/modal.ts 与 v1alpha1.agentLifecycle.browseNodeDirectories）。
// 严守零 innerHTML、零内联 style、零原生弹窗红线。

import type { BrowseNodeDirectoriesResponse, DirectoryEntry } from "@nerv/sdk-ts/v1alpha1";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { icon } from "./icons";
import { mountModalShell } from "./modal";

export interface PathBreadcrumb {
  readonly label: string;
  readonly path: string;
}

export interface DirBrowserOptions {
  readonly ctx: AppContext;
  readonly nodeId: string;
  readonly initialPath?: string;
  readonly container?: HTMLElement;
}

/** 将远端绝对路径拆分为可点击面包屑数组（兼容 POSIX 与 Windows 盘符路径）。 */
export function splitPathBreadcrumbs(resolvedPath: string): PathBreadcrumb[] {
  const trimmed = resolvedPath.trim();
  if (!trimmed) return [];

  // Windows 盘符路径（例如 C:\Users\dev）
  const winDrive = trimmed.match(/^([A-Za-z]:)[\\/]*(.*)$/);
  if (winDrive) {
    const driveRoot = `${winDrive[1]}\\`;
    const crumbs: PathBreadcrumb[] = [{ label: driveRoot, path: driveRoot }];
    const parts = winDrive[2].split(/[\\/]+/).filter(Boolean);
    let acc = driveRoot;
    for (const part of parts) {
      acc = acc.endsWith("\\") ? `${acc}${part}` : `${acc}\\${part}`;
      crumbs.push({ label: part, path: acc });
    }
    return crumbs;
  }

  // POSIX 路径
  if (trimmed.startsWith("/")) {
    const crumbs: PathBreadcrumb[] = [{ label: "/", path: "/" }];
    const parts = trimmed.split("/").filter(Boolean);
    let acc = "";
    for (const part of parts) {
      acc += `/${part}`;
      crumbs.push({ label: part, path: acc });
    }
    return crumbs;
  }

  // 相对路径（如 ~ 或自定义路径）
  const parts = trimmed.split(/[\\/]+/).filter(Boolean);
  const crumbs: PathBreadcrumb[] = [];
  let acc = "";
  for (const part of parts) {
    acc = acc ? `${acc}/${part}` : part;
    crumbs.push({ label: part, path: acc });
  }
  return crumbs;
}

/** 校验单层新建文件夹名称（与服务端口径对齐，拦截空名、. / .. 与路径分隔符）。 */
export function validateNewFolderName(raw: string): string | null {
  const name = raw.trim();
  if (!name) return "请输入新文件夹名称";
  if (name === "." || name === "..") return "新文件夹名称不能为 . 或 ..";
  if (/[\\/\0]/.test(name)) return "新文件夹名称禁止包含路径分隔符（/、\\）或空字符";
  return null;
}

/** 打开远端节点目录选择弹窗，返回选中的绝对路径（取消返回 null）。 */
export function openDirBrowserModal(opts: DirBrowserOptions): Promise<string | null> {
  return new Promise((resolve) => {
    let settled = false;
    let loadSeq = 0;
    let currentPath = (opts.initialPath ?? "").trim();
    let showHidden = false;
    let lastResponse: BrowseNodeDirectoriesResponse | undefined;
    let mkdirOpen = false;
    let mkdirBusy = false;

    const finish = (selectedPath: string | null) => {
      if (settled) return;
      settled = true;
      loadSeq += 1;
      shell.close();
      resolve(selectedPath);
    };

    const shell = mountModalShell({
      title: "选择节点工作目录",
      badge: opts.nodeId,
      boxClass: "dir-browser-modal",
      container: opts.container,
      onEscape: () => {
        if (!mkdirOpen) return false;
        closeMkdirForm(true);
        return true;
      },
      onCancel: () => finish(null),
    });

    // 手动路径跳转、新建文件夹与隐藏目录开关
    const pathInput = el("input", {
      type: "text",
      class: "input mono flex-1",
      value: currentPath,
      placeholder: "输入远端目录路径（支持 ~ 或绝对路径）",
      "data-dir-field": "pathInput",
    }) as HTMLInputElement;
    pathInput.value = currentPath;

    const goBtn = el(
      "button",
      { type: "button", class: "btn btn-sm", "data-dir-action": "go" },
      "前往",
    );
    const homeBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost btn-sm", "data-dir-action": "home" },
      "主目录 ~",
    );
    const newFolderBtn = el(
      "button",
      { type: "button", class: "btn btn-sm", "data-dir-action": "new-folder" },
      "+ 新建文件夹",
    );

    // 内联新建文件夹栏（点击「+ 新建文件夹」展开，绝不使用原生 window.prompt）
    const newFolderInput = el("input", {
      type: "text",
      class: "input mono flex-1",
      placeholder: "输入新文件夹名称（回车创建，Esc 取消）",
      "data-dir-field": "newFolderName",
    }) as HTMLInputElement;
    const mkdirSubmitBtn = el(
      "button",
      { type: "button", class: "btn btn-primary btn-sm", "data-dir-action": "mkdir-submit" },
      "创建",
    ) as HTMLButtonElement;
    const mkdirCancelBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost btn-sm", "data-dir-action": "mkdir-cancel" },
      "取消",
    ) as HTMLButtonElement;
    const mkdirForm = el(
      "form",
      { class: "inline-bar dir-browser-mkdir-bar hidden", "data-dir-mkdir-form": "true" },
      newFolderInput,
      mkdirSubmitBtn,
      mkdirCancelBtn,
    );

    const hiddenCheck = el("input", {
      type: "checkbox",
      "data-dir-field": "showHidden",
    }) as HTMLInputElement;
    hiddenCheck.checked = false;

    const errorSlot = el("div", { class: "modal-error hidden", role: "alert", "data-dir-error": "true" });
    const recommendedSlot = el("div", { class: "dir-browser-section hidden", "data-dir-recommended": "true" });
    const breadcrumbSlot = el("div", { class: "dir-browser-breadcrumbs", "data-dir-breadcrumbs": "true" });
    const listSlot = el("div", { class: "dir-browser-list", "data-dir-entries": "true" });
    const truncatedSlot = el("div", { class: "muted text-11 hidden", "data-dir-truncated": "true" });

    // 底部确认区
    const selectedPreview = el(
      "span",
      { class: "mono text-11 fg2 dir-browser-selected-path", "data-dir-current": "true" },
      currentPath || "正在加载目录…",
    );
    const cancelBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost", "data-dir-action": "cancel" },
      "取消",
    );
    const selectCurrentBtn = el(
      "button",
      { type: "button", class: "btn btn-primary", "data-dir-action": "confirm" },
      "选择当前目录",
    ) as HTMLButtonElement;

    const syncSelectButton = () => {
      const target = (lastResponse?.resolvedPath || pathInput.value).trim();
      selectedPreview.textContent = target || "未解析路径";
      selectCurrentBtn.disabled = !target;
      if (target) selectCurrentBtn.removeAttribute("disabled");
      else selectCurrentBtn.setAttribute("disabled", "");
    };

    const showError = (msg: string) => {
      clearChildren(errorSlot);
      errorSlot.appendChild(document.createTextNode(msg));
      errorSlot.classList.remove("hidden");
    };

    const clearError = () => {
      clearChildren(errorSlot);
      errorSlot.classList.add("hidden");
    };

    const renderEntryRow = (entry: DirectoryEntry) => {
      const row = el(
        "button",
        {
          type: "button",
          class: "dir-browser-item",
          title: entry.path,
          "data-dir-entry": entry.path,
        },
        el(
          "span",
          { class: "dir-browser-item-name" },
          icon("folder", 14),
          el("span", { class: "mono" }, entry.name || entry.path),
        ),
        entry.isGitRepo
          ? el("span", { class: "dir-git-badge", "data-dir-git": "true" }, "git")
          : null,
      );
      row.addEventListener("click", () => void loadDirectory(entry.path));
      return row;
    };

    const renderDirectoryState = (res: BrowseNodeDirectoriesResponse) => {
      lastResponse = res;
      currentPath = res.resolvedPath || currentPath;
      pathInput.value = currentPath;
      clearError();

      // 快捷推荐代码目录
      clearChildren(recommendedSlot);
      if (res.recommended.length > 0) {
        recommendedSlot.classList.remove("hidden");
        const chips = el("div", { class: "dir-browser-chips" });
        for (const rec of res.recommended) {
          const chip = el(
            "button",
            {
              type: "button",
              class: rec.path === currentPath ? "dir-rec-chip active" : "dir-rec-chip",
              title: rec.path,
              "data-dir-rec": rec.path,
            },
            el("span", { class: "mono" }, rec.name || rec.path),
            rec.isGitRepo
              ? el("span", { class: "dir-git-badge", "data-dir-git": "true" }, "git")
              : null,
          );
          chip.addEventListener("click", () => void loadDirectory(rec.path));
          chips.appendChild(chip);
        }
        recommendedSlot.append(el("div", { class: "caps" }, "快捷推荐目录"), chips);
      } else {
        recommendedSlot.classList.add("hidden");
      }

      // 面包屑导航
      clearChildren(breadcrumbSlot);
      const crumbs = splitPathBreadcrumbs(currentPath);
      crumbs.forEach((crumb, idx) => {
        if (idx > 0) {
          breadcrumbSlot.appendChild(el("span", { class: "dir-crumb-sep" }, "/"));
        }
        const btn = el(
          "button",
          {
            type: "button",
            class: idx === crumbs.length - 1 ? "dir-crumb active" : "dir-crumb",
            title: crumb.path,
            "data-dir-crumb": crumb.path,
          },
          crumb.label,
        );
        btn.addEventListener("click", () => void loadDirectory(crumb.path));
        breadcrumbSlot.appendChild(btn);
      });

      // 上级目录 + 子目录列表
      clearChildren(listSlot);
      const parentPath = res.parentPath.trim();
      if (parentPath && parentPath !== currentPath) {
        const upBtn = el(
          "button",
          {
            type: "button",
            class: "dir-browser-item dir-browser-parent",
            title: parentPath,
            "data-dir-entry": "..",
            "data-dir-parent-path": parentPath,
          },
          el("span", { class: "dir-browser-item-name mono" }, "↑ ..（返回上级目录）"),
          el("span", { class: "muted mono text-11" }, parentPath),
        );
        upBtn.addEventListener("click", () => void loadDirectory(parentPath));
        listSlot.appendChild(upBtn);
      }

      if (res.entries.length === 0) {
        listSlot.appendChild(el("div", { class: "dir-browser-empty muted text-12" }, "当前目录下无子目录"));
      } else {
        for (const entry of res.entries) {
          listSlot.appendChild(renderEntryRow(entry));
        }
      }

      // 截断提示
      clearChildren(truncatedSlot);
      if (res.truncated) {
        truncatedSlot.appendChild(
          document.createTextNode("目录条目较多，已截断显示；可在上方输入完整路径直达。"),
        );
        truncatedSlot.classList.remove("hidden");
      } else {
        truncatedSlot.classList.add("hidden");
      }

      syncSelectButton();
    };

    const loadDirectory = async (targetPath: string) => {
      const seq = ++loadSeq;
      clearError();
      clearChildren(listSlot);
      listSlot.appendChild(el("div", { class: "dir-browser-empty muted mono text-12" }, "正在读取远端节点目录…"));
      try {
        const res = await opts.ctx.v1alpha1.agentLifecycle.browseNodeDirectories({
          nodeId: opts.nodeId,
          path: targetPath.trim(),
          showHidden,
        });
        if (settled || seq !== loadSeq) return;
        renderDirectoryState(res);
      } catch (err) {
        if (settled || seq !== loadSeq) return;
        clearChildren(listSlot);
        listSlot.appendChild(el("div", { class: "dir-browser-empty muted text-12" }, "无法读取该目录"));
        showError(`读取目录失败：${err instanceof Error ? err.message : String(err)}`);
        syncSelectButton();
      }
    };

    const setMkdirBusy = (busy: boolean) => {
      mkdirBusy = busy;
      for (const ctrl of [newFolderInput, mkdirSubmitBtn, mkdirCancelBtn]) {
        ctrl.disabled = busy;
        if (busy) ctrl.setAttribute("disabled", "");
        else ctrl.removeAttribute("disabled");
      }
      mkdirSubmitBtn.textContent = busy ? "创建中…" : "创建";
    };

    const openMkdirForm = () => {
      clearError();
      mkdirOpen = true;
      mkdirForm.classList.remove("hidden");
      if (typeof newFolderInput.focus === "function") newFolderInput.focus();
    };

    const closeMkdirForm = (shouldClearError = false) => {
      if (mkdirBusy) return;
      mkdirOpen = false;
      newFolderInput.value = "";
      mkdirForm.classList.add("hidden");
      if (shouldClearError) clearError();
    };

    const submitMkdir = async () => {
      if (settled || mkdirBusy) return;
      const rawName = newFolderInput.value;
      const validationErr = validateNewFolderName(rawName);
      if (validationErr) {
        showError(validationErr);
        if (typeof newFolderInput.focus === "function") newFolderInput.focus();
        return;
      }
      const name = rawName.trim();
      clearError();
      setMkdirBusy(true);
      try {
        const res = await opts.ctx.v1alpha1.agentLifecycle.createNodeDirectory({
          nodeId: opts.nodeId,
          parentPath: currentPath,
          name,
        });
        if (settled) return;
        setMkdirBusy(false);
        closeMkdirForm(true);
        const createdPath = (res.createdPath || res.entry?.path || "").trim();
        await loadDirectory(createdPath || currentPath);
      } catch (err) {
        if (settled) return;
        setMkdirBusy(false);
        showError(`新建文件夹失败：${err instanceof Error ? err.message : String(err)}`);
        if (typeof newFolderInput.focus === "function") newFolderInput.focus();
      }
    };

    goBtn.addEventListener("click", () => void loadDirectory(pathInput.value));
    homeBtn.addEventListener("click", () => void loadDirectory(lastResponse?.homeDir || "~"));
    newFolderBtn.addEventListener("click", openMkdirForm);
    mkdirSubmitBtn.addEventListener("click", () => void submitMkdir());
    mkdirCancelBtn.addEventListener("click", () => closeMkdirForm(true));
    mkdirForm.addEventListener("submit", (ev) => {
      ev.preventDefault();
      void submitMkdir();
    });
    newFolderInput.addEventListener("keydown", (ev) => {
      if (ev.isComposing) return;
      if (ev.key === "Enter") {
        ev.preventDefault();
        void submitMkdir();
      } else if (ev.key === "Escape") {
        ev.preventDefault();
        ev.stopPropagation();
        closeMkdirForm(true);
      }
    });
    pathInput.addEventListener("input", syncSelectButton);
    pathInput.addEventListener("keydown", (ev) => {
      if (ev.isComposing) return;
      if (ev.key === "Enter") {
        ev.preventDefault();
        void loadDirectory(pathInput.value);
      }
    });
    hiddenCheck.addEventListener("change", () => {
      showHidden = hiddenCheck.checked;
      void loadDirectory(currentPath || pathInput.value);
    });

    cancelBtn.addEventListener("click", () => finish(null));
    selectCurrentBtn.addEventListener("click", () => {
      const chosen = (lastResponse?.resolvedPath || pathInput.value).trim();
      if (!chosen) return;
      finish(chosen);
    });

    shell.body.append(
      el(
        "div",
        { class: "inline-bar dir-browser-pathbar" },
        pathInput,
        goBtn,
        homeBtn,
        newFolderBtn,
      ),
      el(
        "div",
        { class: "inline-bar row-between" },
        breadcrumbSlot,
        el("label", { class: "inline-bar text-12 fg2 cursor-pointer" }, hiddenCheck, "显示隐藏目录"),
      ),
      errorSlot,
      recommendedSlot,
      mkdirForm,
      listSlot,
      truncatedSlot,
    );

    shell.footer.classList.add("row-between");
    shell.footer.append(
      selectedPreview,
      el("div", { class: "inline-bar" }, cancelBtn, selectCurrentBtn),
    );

    syncSelectButton();
    void loadDirectory(currentPath);
  });
}
