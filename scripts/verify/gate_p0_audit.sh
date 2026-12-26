#!/usr/bin/env bash
# Gate P0 + M0 独立自动化审计脚本（Lane V / verifier）
# 用法：
#   gate_p0_audit.sh [--repo <路径>] [--section all|secrets|skeleton|traces|harnesses|nats|netos|m0]
# 返回码：0 表示所选审计项全部通过；非 0 表示存在至少 1 项阻断缺陷。

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SECTION="all"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo)
      REPO_ROOT="$2"
      shift 2
      ;;
    --section)
      SECTION="$2"
      shift 2
      ;;
    -h|--help)
      echo "用法: $0 [--repo <仓库路径>] [--section all|secrets|skeleton|traces|harnesses|nats|netos|m0]"
      exit 0
      ;;
    *)
      echo "未知参数: $1" >&2
      exit 2
      ;;
  esac
done

# 确保用户空间常见 Go/Buf/Node 工具路径在 PATH 中
export PATH="$HOME/go/bin:/usr/local/go/bin:$HOME/.local/bin:$PATH"

if ! command -v python3 >/dev/null 2>&1; then
  echo "[致命错误] 缺少 python3，无法执行结构化审计。" >&2
  exit 2
fi

python3 - "$REPO_ROOT" "$SECTION" <<'PYEOF'
import json
import os
import re
import subprocess
import sys
from pathlib import Path

repo = Path(sys.argv[1]).resolve()
section = sys.argv[2]

failures: list[str] = []
warnings: list[str] = []
passes: list[str] = []


def ok(msg: str) -> None:
    passes.append(msg)
    print(f"  [通过] {msg}")


def fail(msg: str) -> None:
    failures.append(msg)
    print(f"  [失败] {msg}")


def warn(msg: str) -> None:
    warnings.append(msg)
    print(f"  [警告] {msg}")


def run_cmd(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd or repo),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=180,
        )
        return proc.returncode, proc.stdout, proc.stderr
    except FileNotFoundError:
        return 127, "", f"命令未找到: {cmd[0]}"
    except subprocess.TimeoutExpired:
        return 124, "", f"命令超时: {' '.join(cmd)}"


def want(name: str) -> bool:
    if section == "all":
        return True
    if section == "traces" and name in ("harnesses", "nats", "netos", "traces_common"):
        return True
    return section == name


# ---------------------------------------------------------------------------
# 1. 密文、金丝雀与规范文档完好性扫描
# ---------------------------------------------------------------------------
def audit_secrets() -> None:
    print("\n=== [1] 密文、金丝雀与卫生铁律扫描 ===")

    # 1.1 校验规范文档包 SHA256 与只读保护
    docs_dir = repo / "docs" / "nerv-v3.2.1-package"
    sums_file = docs_dir / "SHA256SUMS.txt"
    if sums_file.exists():
        rc, out, err = run_cmd(["sha256sum", "-c", "SHA256SUMS.txt"], cwd=docs_dir)
        if rc == 0:
            ok("docs/nerv-v3.2.1-package/ 全部文档 SHA-256 完好未篡改")
        else:
            fail(f"docs/nerv-v3.2.1-package/ 校验失败:\n{out}{err}")
    else:
        fail("缺少 docs/nerv-v3.2.1-package/SHA256SUMS.txt")

    # 1.2 检查仓库中是否残留本地数据库，并按当前里程碑阶段（Wave 0-1 vs Gate W1+）校验 SDK 跟踪规则
    gitignore_path = repo / ".gitignore"
    active_ig_lines: list[str] = []
    if gitignore_path.is_file():
        active_ig_lines = [
            ln.strip()
            for ln in gitignore_path.read_text(encoding="utf-8", errors="ignore").splitlines()
            if ln.strip() and not ln.strip().startswith("#")
        ]
    sdk_ignored = any(pat in ln for ln in active_ig_lines for pat in ("sdk/go", "sdk/ts/src/gen"))

    rc, tracked_out, _ = run_cmd(["git", "ls-files"])
    tracked_files = tracked_out.splitlines() if rc == 0 else []
    bad_db_tracked = [f for f in tracked_files if f.endswith((".db", ".db-wal", ".db-shm"))]
    bad_sdk_tracked = [
        f for f in tracked_files
        if sdk_ignored and (f.startswith("sdk/go/") or f.startswith("sdk/ts/src/gen/"))
    ]
    if bad_db_tracked or bad_sdk_tracked:
        fail(f"检测到禁止入库的本地数据库或未解锁 SDK 生成物被 Git 跟踪: {(bad_db_tracked + bad_sdk_tracked)[:10]}")
    elif sdk_ignored:
        ok("Git 跟踪文件无 sdk/go、sdk/ts/src/gen 或 *.db 违规入库（Wave 0-1 模式）")
    else:
        ok("Git 跟踪文件无 *.db 违规入库（Gate W1+ 模式：sdk/go 与 sdk/ts/src/gen 已纳入零漂移基线）")

    # 检查磁盘上是否残留 *.db 文件在 testdata/traces/ 下
    traces_dir = repo / "testdata" / "traces"
    if traces_dir.exists():
        bad_trace_exts = [
            str(p.relative_to(repo))
            for p in traces_dir.rglob("*")
            if p.is_file() and p.suffix not in (".json", ".jsonl", ".md", ".txt")
        ]
        if bad_trace_exts:
            fail(f"testdata/traces/ 存在非常规文件（疑似原始抓包或二进制）: {bad_trace_exts[:10]}")
        else:
            ok("testdata/traces/ 文件类型合规（仅含脱敏 json/jsonl/文本）")

    # 1.3 全仓密文与金丝雀扫描
    # 高置信度密钥/私钥/凭据正则
    secret_patterns = [
        ("私钥头", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")),
        ("OpenAI/Anthropic Key", re.compile(r"\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{24,}\b")),
        ("GitHub Token", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{24,}\b")),
        ("AWS Access Key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
        ("Google API Key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b")),
        ("Slack Token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{14,}\b")),
        ("Tailscale Auth Key", re.compile(r"\btskey-[a-z]+-[A-Za-z0-9-]{12,}\b")),
        ("Bearer Token", re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{24,}\b")),
    ]
    # 针对 testdata/traces/ 额外严禁任何金丝雀字面量、常见金丝雀值或裸鉴权头值
    canary_env_val = os.environ.get("NERV_PROBE_CANARY_SECRET", "").strip()
    trace_canary_patterns = [
        ("金丝雀变量名", re.compile(r"NERV_PROBE_CANARY_SECRET")),
        ("金丝雀值标记", re.compile(r"nerv[-_]probe[-_]canary|CANARY_SECRET_VALUE", re.IGNORECASE)),
    ]
    if canary_env_val and len(canary_env_val) >= 6:
        trace_canary_patterns.append(("环境变量金丝雀实值", re.compile(re.escape(canary_env_val))))

    ignore_dirs = {".git", "node_modules", ".pnpm-store", "dist", "build", "target"}
    secret_hits: list[str] = []
    canary_hits: list[str] = []

    for root, dirs, files in os.walk(repo):
        dirs[:] = [d for d in dirs if d not in ignore_dirs]
        rel_root = Path(root).relative_to(repo)
        # 跳过规范原文包与本验证脚本自身（正则字面量）
        if str(rel_root).startswith("docs/nerv-v3.2.1-package") or str(rel_root).startswith("scripts/verify"):
            continue
        in_traces = str(rel_root).startswith("testdata/traces")
        for fname in files:
            fpath = Path(root) / fname
            rel_path = str(fpath.relative_to(repo))
            try:
                raw = fpath.read_bytes()
            except OSError:
                continue
            if b"\x00" in raw[:4096]:
                continue
            text = raw.decode("utf-8", errors="ignore")
            for idx, line in enumerate(text.splitlines(), 1):
                for label, pat in secret_patterns:
                    m = pat.search(line)
                    if m:
                        matched = m.group(0)
                        # 排除明确的脱敏占位符
                        if any(tok in matched.lower() for tok in ("redacted", "example", "dummy", "placeholder", "xxxx")):
                            continue
                        secret_hits.append(f"{rel_path}:{idx} [{label}]")
                if in_traces:
                    for label, pat in trace_canary_patterns:
                        if pat.search(line):
                            canary_hits.append(f"{rel_path}:{idx} [{label}]")

    if canary_hits:
        fail(f"testdata/traces/ 检测到金丝雀标记泄露（要求严格为 0，实测 {len(canary_hits)}）: {canary_hits[:10]}")
    else:
        ok("testdata/traces/ 金丝雀扫描严格为 0")

    if secret_hits:
        fail(f"全仓检测到疑似密文/凭据泄露（要求严格为 0，实测 {len(secret_hits)}）: {secret_hits[:10]}")
    else:
        ok("全仓高置信度密文/私钥/Token 扫描严格为 0")


# ---------------------------------------------------------------------------
# 2. 目录与骨架合规审计（@bootstrap）
# ---------------------------------------------------------------------------
def audit_skeleton() -> None:
    print("\n=== [2] Monorepo 骨架与无僵尸目录审计 ===")

    zombies = [
        "internal/mesh/via",
        "internal/mesh/mtls",
        "internal/drivers/herdr",
        "internal/drivers/shared/osc7501",
        "clients/plugin-herdr-app",
        "pkg/spi/hooks.go",
        "proto/nerv/v1alpha1/biscuit.proto",
        "internal/policy/hooks",
    ]
    found_zombies = [z for z in zombies if (repo / z).exists()]
    if found_zombies:
        fail(f"检测到禁止的 Day-1 僵尸目录/空壳文件: {found_zombies}")
    else:
        ok("无任何 Day-1 僵尸目录或空壳文件")

    req_files = [
        "go.mod",
        "pnpm-workspace.yaml",
        "buf.yaml",
        "buf.gen.yaml",
        ".gitignore",
        "LICENSE",
        "README.md",
    ]
    missing_files = [f for f in req_files if not (repo / f).is_file()]
    if missing_files:
        fail(f"缺少根目录必需文件: {missing_files}")
    else:
        ok("根目录必需骨架文件齐全")

    req_dirs = [
        "proto/nerv/v1",
        "proto/nerv/v1alpha1",
        "proto/nerv/holder/v1",
        "pkg/nervpb",
        "pkg/spi",
        "testkit/fakes/transport",
        "testkit/fakes/collab",
        "testkit/fakes/policy",
        "testkit/fakes/runtime",
        "testkit/fakes/driver",
        "testkit/compliance",
        "testkit/harness",
        "testkit/chaos",
        "testdata/traces/harnesses",
        "testdata/traces/nats",
        "testdata/traces/mcp",
        "testdata/traces/network",
        "testdata/traces/os-keepalive",
        "internal/platform/localstore",
        "internal/app",
        "internal/mesh",
        "internal/policy",
        "internal/collab",
        "internal/runtime",
        "internal/gateway",
        "internal/drivers/shared",
        "cmd/nervd",
        "cmd/nervhub",
        "cmd/nervctl",
        "cmd/probe",
        "clients/cli-tui",
        "clients/web-console",
    ]
    missing_dirs = [d for d in req_dirs if not (repo / d).is_dir()]
    if missing_dirs:
        fail(f"缺少规范必需目录: {missing_dirs}")
    else:
        ok(f"全部 {len(req_dirs)} 个核心规范目录结构完备")

    # 校验 go.mod
    go_mod = repo / "go.mod"
    go_module = ""
    if go_mod.is_file():
        txt = go_mod.read_text(encoding="utf-8", errors="ignore")
        m = re.search(r"^module\s+(\S+)", txt, re.M)
        if not m:
            fail("go.mod 缺少 module 声明")
        else:
            go_module = m.group(1)
            if "<" in go_module or ">" in go_module:
                fail(f"go.mod 包含非法占位符: {go_module}")
            else:
                ok(f"go.mod 模块路径合法: {go_module}")

    # 校验 buf.yaml
    buf_yaml = repo / "buf.yaml"
    if buf_yaml.is_file():
        txt = buf_yaml.read_text(encoding="utf-8", errors="ignore")
        errs = []
        if "version: v2" not in txt:
            errs.append("未声明 version: v2")
        if "STANDARD" not in txt:
            errs.append("未启用 STANDARD lint")
        if "ignore_unstable_packages: true" not in txt:
            errs.append("未配置 ignore_unstable_packages: true")
        if errs:
            fail(f"buf.yaml 不合规: {'; '.join(errs)}")
        else:
            ok("buf.yaml 合规（v2 + STANDARD + ignore_unstable_packages）")

    # 校验 buf.gen.yaml（核心红线：pkg/nervpb 与 sdk/go 分离）
    buf_gen = repo / "buf.gen.yaml"
    if buf_gen.is_file():
        txt = buf_gen.read_text(encoding="utf-8", errors="ignore")
        errs = []
        if "version: v2" not in txt:
            errs.append("未声明 version: v2")
        if "pkg/nervpb" not in txt:
            errs.append("未将纯消息输出到 pkg/nervpb")
        if "sdk/go" not in txt:
            errs.append("未将 connect-go 桩输出到 sdk/go")
        if "sdk/ts/src/gen" not in txt:
            errs.append("未将 TS 桩输出到 sdk/ts/src/gen")
        if go_module and f"{go_module}/pkg/nervpb" not in txt:
            errs.append(f"go_package_prefix 未指向 {go_module}/pkg/nervpb")
        if errs:
            fail(f"buf.gen.yaml 不合规: {'; '.join(errs)}")
        else:
            ok("buf.gen.yaml 符合 pkg/nervpb（纯消息）与 sdk/go、sdk/ts/src/gen 分离规则")

    # 校验 .gitignore（兼容 Wave 0-1 忽略 SDK 与 Gate W1+ 跟踪 SDK 两种合规阶段）
    gitignore = repo / ".gitignore"
    if gitignore.is_file():
        active_lines = [
            ln.strip()
            for ln in gitignore.read_text(encoding="utf-8", errors="ignore").splitlines()
            if ln.strip() and not ln.strip().startswith("#")
        ]
        has_db_ignore = any("*.db" in ln for ln in active_lines)
        has_go_sdk_ignore = any("sdk/go" in ln for ln in active_lines)
        has_ts_sdk_ignore = any("sdk/ts/src/gen" in ln for ln in active_lines)
        if not has_db_ignore:
            fail(".gitignore 缺少必备忽略项: *.db")
        elif has_go_sdk_ignore != has_ts_sdk_ignore:
            fail(".gitignore 对 sdk/go 与 sdk/ts/src/gen 忽略策略不一致")
        elif has_go_sdk_ignore:
            ok(".gitignore 包含 Wave 0-1 SDK 与 *.db 忽略规则")
        else:
            ok(".gitignore 合规（包含 *.db 忽略规则，已切换至 Gate W1+ SDK 零漂移跟踪模式）")

    # 校验 LICENSE 为真实 Apache 2.0 文本
    lic = repo / "LICENSE"
    if lic.is_file():
        txt = lic.read_text(encoding="utf-8", errors="ignore")
        if (
            len(txt) >= 10000
            and "Apache License" in txt
            and "Version 2.0, January 2004" in txt
            and "http://www.apache.org/licenses/" in txt
        ):
            ok(f"LICENSE 为完整真实的 Apache 2.0 文本（{len(txt)} 字节）")
        else:
            fail(f"LICENSE 疑似占位符或不完整（长度 {len(txt)} 字节）")

    # 校验 pnpm-workspace.yaml
    pnpm_ws = repo / "pnpm-workspace.yaml"
    if pnpm_ws.is_file():
        txt = pnpm_ws.read_text(encoding="utf-8", errors="ignore")
        if "sdk/ts" in txt and "clients/web-console" in txt:
            ok("pnpm-workspace.yaml 配置合法")
        else:
            fail("pnpm-workspace.yaml 缺少 sdk/ts 或 clients/web-console")


# ---------------------------------------------------------------------------
# 3. 四域轨迹通用格式检查与各域完备性审计
# ---------------------------------------------------------------------------
def validate_jsonl_file(path: Path, require_mode: bool = False) -> tuple[bool, list[dict]]:
    rel = str(path.relative_to(repo))
    records: list[dict] = []
    try:
        lines = [ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    except Exception as e:
        fail(f"无法读取轨迹文件 {rel}: {e}")
        return False, []
    if len(lines) < 2:
        fail(f"轨迹文件 {rel} 行数不足（至少需 trace_header + 1 条事件/结论，当前 {len(lines)} 行）")
        return False, []
    for idx, line in enumerate(lines, 1):
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as e:
            fail(f"轨迹文件 {rel}:{idx} JSON 解析失败: {e}")
            return False, []
        if not isinstance(obj, dict):
            fail(f"轨迹文件 {rel}:{idx} 非 JSON 对象")
            return False, []
        records.append(obj)

    hdr = records[0]
    hdr_errs = []
    if hdr.get("kind") != "trace_header":
        hdr_errs.append(f"首行 kind 须为 trace_header（实测 {hdr.get('kind')!r}）")
    if hdr.get("scrubbed") is not True:
        hdr_errs.append(f"首行 scrubbed 须严格为布尔 true（实测 {hdr.get('scrubbed')!r}）")
    for k in ("domain", "os", "run_id", "recorded_at"):
        if not hdr.get(k):
            hdr_errs.append(f"缺少元数据字段 {k}")
    if require_mode and not hdr.get("mode"):
        hdr_errs.append("缺少元数据字段 mode")
    if hdr_errs:
        fail(f"轨迹头不合规 {rel}: {'; '.join(hdr_errs)}")
        return False, records
    return True, records


def validate_json_file(path: Path) -> tuple[bool, object]:
    rel = str(path.relative_to(repo))
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:
        fail(f"JSON 文件无效 {rel}: {e}")
        return False, None
    if isinstance(data, dict) and data.get("scrubbed") is False:
        fail(f"JSON 文件显式标记 scrubbed=false: {rel}")
        return False, data
    return True, data


def audit_harnesses() -> None:
    print("\n=== [3A] 探针域 1：Harnesses + MCP 客户端轨迹完备性审计 ===")
    h_dir = repo / "testdata" / "traces" / "harnesses"
    mcp_dir = repo / "testdata" / "traces" / "mcp"

    # capability-matrix.json（逐项结构化核验五元组、轨迹引用与 Gate P0 必过集）
    cm_path = h_dir / "capability-matrix.json"
    if not cm_path.is_file():
        fail("缺少 testdata/traces/harnesses/capability-matrix.json")
    else:
        valid, cm = validate_json_file(cm_path)
        if valid and isinstance(cm, dict):
            ok("capability-matrix.json 格式有效")
            entries = cm.get("entries")
            if not isinstance(entries, list) or not entries:
                fail("capability-matrix.json 缺少非空 entries 列表")
            else:
                req_entry_keys = ("component", "binary_version", "os", "mode", "bridge", "security_profile", "run_id", "trace_file", "probes")
                entry_index: dict[tuple[str, str], dict] = {}
                bad_entries: list[str] = []
                missing_refs: list[str] = []
                for idx, ent in enumerate(entries):
                    if not isinstance(ent, dict):
                        bad_entries.append(f"entries[{idx}] 非对象")
                        continue
                    miss_k = [k for k in req_entry_keys if k not in ent]
                    if miss_k:
                        bad_entries.append(f"{ent.get('component','?')}/{ent.get('mode','?')} 缺字段 {miss_k}")
                    comp = str(ent.get("component", "")).lower()
                    mode = str(ent.get("mode", "")).lower()
                    entry_index[(comp, mode)] = ent
                    for ref_k in ("trace_file", "mcp_trace_file"):
                        ref_v = ent.get(ref_k)
                        if ref_v and not (repo / ref_v).is_file():
                            missing_refs.append(f"{comp}/{mode} {ref_k} 不存在: {ref_v}")
                if bad_entries:
                    fail(f"capability-matrix.json 条目元数据不完整: {bad_entries[:8]}")
                else:
                    ok(f"capability-matrix.json 全部 {len(entries)} 条目具备完整五元组与元数据")
                if missing_refs:
                    fail(f"capability-matrix.json 引用了不存在的轨迹文件: {missing_refs[:8]}")
                else:
                    ok("capability-matrix.json 全部轨迹引用文件均真实存在")

                # 交叉核验能力矩阵顶层 run_id、每项元数据头与声明结论同对应 JSONL 轨迹完全一致（防元数据/run_id 或 verdict 漂移，对齐 NEW-P1-03）
                top_run_id = str(cm.get("run_id", "")).strip()
                trace_mismatches: list[str] = []
                header_mismatches: list[str] = []
                if not top_run_id:
                    header_mismatches.append("capability-matrix.json 缺少顶层 run_id")
                for ent in entries:
                    if not isinstance(ent, dict):
                        continue
                    comp = str(ent.get("component", "")).lower()
                    mode = str(ent.get("mode", "")).lower()
                    ent_run_id = str(ent.get("run_id", "")).strip()
                    if top_run_id and ent_run_id != top_run_id:
                        header_mismatches.append(
                            f"{comp}/{mode} 条目 run_id({ent_run_id!r}) 与矩阵顶层 run_id({top_run_id!r}) 不一致"
                        )
                    verdicts_in_trace: dict[str, str] = {}
                    for ref_k in ("trace_file", "mcp_trace_file"):
                        ref_v = ent.get(ref_k)
                        if not ref_v:
                            continue
                        tf = repo / ref_v
                        if not tf.is_file():
                            continue
                        try:
                            lines = [ln for ln in tf.read_text(encoding="utf-8").splitlines() if ln.strip()]
                            if not lines:
                                header_mismatches.append(f"{comp}/{mode} {ref_k} 为空文件")
                                continue
                            hdr = json.loads(lines[0])
                            if hdr.get("kind") != "trace_header":
                                header_mismatches.append(f"{comp}/{mode} {ref_k} 首行非 trace_header")
                            else:
                                match_keys = ["component", "binary_version", "os", "mode", "run_id", "security_profile"]
                                if ref_k == "trace_file":
                                    match_keys.append("bridge")
                                for mk in match_keys:
                                    ev = str(ent.get(mk, "")).strip()
                                    hv = str(hdr.get(mk, "")).strip()
                                    if ev != hv:
                                        header_mismatches.append(
                                            f"{comp}/{mode} {ref_k} 元数据 {mk} 不一致（矩阵={ev!r} vs 轨迹头={hv!r}）"
                                        )
                            for ln in lines:
                                rec = json.loads(ln)
                                if rec.get("kind") == "verdict" and rec.get("op"):
                                    verdicts_in_trace[str(rec["op"])] = str(rec.get("outcome", "")).upper()
                        except Exception as e:
                            trace_mismatches.append(f"{comp}/{mode} 读取轨迹失败: {e}")
                    for op_name, pinfo in (ent.get("probes") or {}).items():
                        decl = str((pinfo or {}).get("outcome", "")).upper()
                        actual = verdicts_in_trace.get(op_name)
                        if actual is None:
                            trace_mismatches.append(f"{comp}/{mode}.{op_name} 轨迹中缺少 verdict 行")
                        elif decl != actual:
                            trace_mismatches.append(f"{comp}/{mode}.{op_name} 矩阵声明={decl} 与轨迹真实 verdict={actual} 不一致")
                if header_mismatches:
                    fail(f"capability-matrix.json 与真实轨迹 trace_header 元数据不一致: {header_mismatches[:8]}")
                else:
                    ok("capability-matrix.json 全部条目五元组与 run_id 与对应轨迹 trace_header 100% 一致")
                if trace_mismatches:
                    fail(f"capability-matrix.json 与真实轨迹 verdict 不一致: {trace_mismatches[:8]}")
                else:
                    ok("capability-matrix.json 全部条目能力声明与对应脱敏 JSONL 真实 verdict 行 100% 一致")

                # 核验 Gate P0 最低启动必过集合：{codex/app-server, opencode/serve, >=1 ACP 参照}
                gate_p0_ok = True
                for req_pair in (("codex", "app-server"), ("opencode", "serve")):
                    ent = entry_index.get(req_pair)
                    if not ent or not ent.get("installed"):
                        fail(f"capability-matrix.json 缺少已实测的 Gate P0 必过项: {req_pair[0]}/{req_pair[1]}")
                        gate_p0_ok = False
                        continue
                    probes = ent.get("probes") or {}
                    for core_op in ("Spawn", "SubmitTurn", "CancelTurn", "PermissionCallback", "TurnClosed"):
                        outc = str((probes.get(core_op) or {}).get("outcome", "")).upper()
                        if outc not in ("PASS", "SUPPORTED"):
                            fail(f"Gate P0 必过项 {req_pair[0]}/{req_pair[1]} 核心探针 {core_op} 未通过（实测 {outc!r}）")
                            gate_p0_ok = False
                acp_verified = [
                    f"{c}/{m}" for (c, m), e in entry_index.items()
                    if "acp" in m and e.get("installed")
                    and str(((e.get("probes") or {}).get("PermissionCallback") or {}).get("outcome", "")).upper() in ("PASS", "SUPPORTED")
                    and str(((e.get("probes") or {}).get("CancelTurn") or {}).get("outcome", "")).upper() in ("PASS", "SUPPORTED")
                ]
                if not acp_verified:
                    fail("capability-matrix.json 缺少实测通过 PermissionCallback+CancelTurn 的 ACP 参照项")
                    gate_p0_ok = False
                if gate_p0_ok:
                    ok(f"capability-matrix.json 满足 Gate P0 最低启动必过集（codex/app-server + opencode/serve + ACP 参照 {acp_verified}）")

                # 诚实标注 PARTIAL 项作为警告（区分最低启动集与全量稳定认证，对齐 NEW-P1-03）
                for (c, m), e in sorted(entry_index.items()):
                    if not e.get("installed"):
                        continue
                    for op_name, pinfo in (e.get("probes") or {}).items():
                        outc = str((pinfo or {}).get("outcome", "")).upper()
                        if outc == "PARTIAL":
                            warn(f"能力矩阵 {c}/{m} 的 {op_name} 为 PARTIAL（不阻断 Gate P0 最低启动集，正式稳定认证前须补齐或声明限制）")
        elif valid:
            fail("capability-matrix.json 顶层必须为 JSON 对象")

    # sandbox-nesting-report.json
    snr_path = h_dir / "sandbox-nesting-report.json"
    if not snr_path.is_file():
        fail("缺少 testdata/traces/harnesses/sandbox-nesting-report.json")
    else:
        valid, _ = validate_json_file(snr_path)
        if valid:
            ok("sandbox-nesting-report.json 格式有效")

    # 检查 harnesses/*.jsonl
    h_jsonls = sorted(h_dir.rglob("*.jsonl")) if h_dir.exists() else []
    if not h_jsonls:
        fail("testdata/traces/harnesses/ 下未找到任何 .jsonl 脱敏轨迹")
    else:
        all_valid = True
        found_components: set[str] = set()
        found_acp = False
        for jf in h_jsonls:
            v, recs = validate_jsonl_file(jf, require_mode=True)
            if not v:
                all_valid = False
            if recs:
                hdr = recs[0]
                comp = str(hdr.get("component", "")).lower()
                mode = str(hdr.get("mode", "")).lower()
                rel = str(jf.relative_to(h_dir)).lower()
                if comp:
                    found_components.add(comp)
                if "acp" in mode or "acp" in rel:
                    found_acp = True
        if all_valid:
            ok(f"harnesses 全部 {len(h_jsonls)} 份 JSONL 轨迹头与格式合规")
        for req_h in ("codex", "opencode"):
            if not any(req_h in str(p.relative_to(h_dir)).lower() for p in h_jsonls):
                fail(f"缺少 Gate P0 必过 Harness 轨迹目录/文件: {req_h}")
        if not found_acp:
            fail("缺少至少 1 个 ACP 模式实测轨迹（mode/路径含 acp）")
        else:
            ok(f"harnesses 轨迹覆盖组件: {sorted(found_components)}（含 ACP 参照）")

    # 检查 mcp/*.jsonl
    mcp_jsonls = sorted(mcp_dir.rglob("*.jsonl")) if mcp_dir.exists() else []
    if not mcp_jsonls:
        fail("testdata/traces/mcp/ 下未找到任何探针 11 MCP 客户端 .jsonl 轨迹")
    else:
        all_valid = True
        for jf in mcp_jsonls:
            v, _ = validate_jsonl_file(jf, require_mode=False)
            if not v:
                all_valid = False
        if all_valid:
            ok(f"mcp 全部 {len(mcp_jsonls)} 份探针 11 轨迹头与格式合规")


def audit_nats() -> None:
    print("\n=== [3B] 探针域 2 & 4：NATS 2.12 + Hub DR 轨迹完备性审计 ===")
    n_dir = repo / "testdata" / "traces" / "nats"
    required_jsonl = [
        "sync-interval-fsync.jsonl",
        "expected-last-seq.jsonl",
        "mirror-promotion.jsonl",
        "truncation-divergence.jsonl",
    ]
    required_json = ["hub-dr-drill.json"]

    for fname in required_jsonl:
        matches = sorted(n_dir.rglob(fname)) if n_dir.exists() else []
        if not matches:
            fail(f"缺少 NATS 必交付轨迹: {fname}")
            continue
        for jf in matches:
            v, recs = validate_jsonl_file(jf, require_mode=False)
            if not v:
                continue
            full_text = jf.read_text(encoding="utf-8")
            if fname == "mirror-promotion.jsonl":
                if ("121" in full_text and "122" in full_text) or "verdict" in full_text.lower():
                    ok(f"{jf.relative_to(repo)} 格式合规且包含 Mirror Promotion 续号/裁决记录")
                else:
                    fail(f"{jf.relative_to(repo)} 缺少 #121/#122 续号或裁决记录")
            elif fname == "truncation-divergence.jsonl":
                if "RECOVERY_REQUIRED" in full_text:
                    ok(f"{jf.relative_to(repo)} 格式合规且包含 RECOVERY_REQUIRED 裁决")
                else:
                    fail(f"{jf.relative_to(repo)} 缺少 RECOVERY_REQUIRED 证据")
            else:
                ok(f"{jf.relative_to(repo)} 格式与 trace_header 合规")

    for fname in required_json:
        matches = sorted(n_dir.rglob(fname)) if n_dir.exists() else []
        if not matches:
            fail(f"缺少探针域 4 必交付 DR 演练记录: {fname}")
            continue
        for jf in matches:
            v, _ = validate_json_file(jf)
            if not v:
                continue
            full_text = jf.read_text(encoding="utf-8")
            if "state_generation" in full_text and ("rto" in full_text.lower()):
                ok(f"{jf.relative_to(repo)} 格式合规且包含 state_generation 防回滚与 RTO 实测")
            else:
                fail(f"{jf.relative_to(repo)} 缺少 state_generation 防旧备复活或 RTO 实测字段")


def audit_netos() -> None:
    print("\n=== [3C] 探针域 3：网络/WebAuthn + OS Keepalive 轨迹与环境卫生审计 ===")
    net_dir = repo / "testdata" / "traces" / "network"
    os_dir = repo / "testdata" / "traces" / "os-keepalive"

    for base_dir, fname in [
        (net_dir, "headscale-https-webauthn.json"),
        (net_dir, "tailscale-acl-reachability.json"),
        (os_dir, "linux-linger.json"),
        (os_dir, "service-manager-holder-survival.json"),
    ]:
        matches = sorted(base_dir.rglob(fname)) if base_dir.exists() else []
        if not matches:
            fail(f"缺少探针域 3 必交付文件: {base_dir.relative_to(repo)}/**/{fname}")
            continue
        for jf in matches:
            v, _ = validate_json_file(jf)
            if v:
                ok(f"{jf.relative_to(repo)} JSON 格式有效")

    # 额外直接遍历 /proc 检查系统中无残留 nervd-probe / nerv-probe-keepalive 孤儿进程（不依赖 pgrep）
    leftover_procs: list[str] = []
    my_pid = os.getpid()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == my_pid:
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", errors="ignore").strip()
        except OSError:
            continue
        if "nervd-probe" in cmdline or "nerv-probe-keepalive" in cmdline:
            leftover_procs.append(f"pid={pid} cmd={cmdline[:120]}")
    if leftover_procs:
        fail(f"检测到探针遗留测试进程未清理: {leftover_procs}")
    else:
        ok("系统 /proc 扫描无残留 nervd-probe / nerv-probe-keepalive 进程")

    probe_unit = Path.home() / ".config" / "systemd" / "user" / "nervd-probe.service"
    if probe_unit.exists():
        fail(f"检测到临时 systemd unit 未清理: {probe_unit}")
    else:
        ok("无残留临时 systemd unit (nervd-probe.service)")


# ---------------------------------------------------------------------------
# 4. M0 架构守卫审计（@architect）
# ---------------------------------------------------------------------------
def audit_m0() -> None:
    print("\n=== [4] M0 契约、生成物隔离与架构守卫审计 ===")

    # 4.1 Proto 目录与核心文件
    v1_dir = repo / "proto" / "nerv" / "v1"
    holder_dir = repo / "proto" / "nerv" / "holder" / "v1"
    v1_protos = sorted(v1_dir.glob("*.proto")) if v1_dir.exists() else []
    holder_protos = sorted(holder_dir.glob("*.proto")) if holder_dir.exists() else []

    if not v1_protos:
        fail("proto/nerv/v1/ 下无任何 .proto 文件")
    else:
        ok(f"proto/nerv/v1/ 包含 {len(v1_protos)} 个 proto 文件")
        v1_concat = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in v1_protos)
        required_tokens = [
            "required_features",
            "payload_type",
            "Principal",
            "OpKey",
            "OpResult",
            "intent_digest",
            "event_digest",
            "StreamKey",
            "EventRef",
            "auth_epoch",
            "proof_kind",
            "proof_bytes",
            "parents",
            "basis",
            "SignedIntent",
            "Receipt",
            "COMMITTED",
            "PROJECTED",
            "DELIVERED",
            "EFFECT_CONFIRMED",
        ]
        missing_tokens = [t for t in required_tokens if t not in v1_concat]
        if missing_tokens:
            fail(f"proto/nerv/v1/ 缺少 Day-1 零重写核心字段/符号: {missing_tokens}")
        else:
            ok("proto/nerv/v1/ 包含全部 Day-1 零重写字段与四级证据模型")

    if not holder_protos:
        fail("proto/nerv/holder/v1/ 下无任何 .proto 文件")
    else:
        ok(f"proto/nerv/holder/v1/ 包含 {len(holder_protos)} 个 holder IPC proto 文件")

    # 4.2 buf lint & buf breaking & buf generate
    rc, out, err = run_cmd(["buf", "lint"])
    if rc == 0:
        ok("buf lint 零告警通过")
    else:
        fail(f"buf lint 失败 (rc={rc}):\n{out}{err}")

    # 若 Milestone 1 历史基线提交 16e5d13 存在，强验 buf breaking 零破坏性漂移
    rc_ref, _, _ = run_cmd(["git", "rev-parse", "--verify", "16e5d13^{commit}"])
    if rc_ref == 0:
        rc_brk, out_brk, err_brk = run_cmd(["buf", "breaking", "--against", ".git#ref=16e5d13"])
        if rc_brk == 0:
            ok("buf breaking --against '.git#ref=16e5d13' 零破坏性变更通过")
        else:
            fail(f"buf breaking 检测到不兼容契约变更 (rc={rc_brk}):\n{out_brk}{err_brk}")

    rc, out, err = run_cmd(["buf", "generate"])
    if rc == 0:
        ok("buf generate 成功")
    else:
        fail(f"buf generate 失败 (rc={rc}):\n{out}{err}")

    # 读取当前 Go module 路径，用于精确匹配仓内越层依赖（避免误伤 Go stdlib 的 crypto/internal/*）
    go_module = ""
    go_mod_path = repo / "go.mod"
    if go_mod_path.is_file():
        mm = re.search(r"^module\s+(\S+)", go_mod_path.read_text(encoding="utf-8", errors="ignore"), re.M)
        if mm:
            go_module = mm.group(1)

    def is_forbidden_m0_dep(dep: str, allow_spi: bool) -> bool:
        if "connectrpc.com" in dep or "nats-io" in dep or "sqlite" in dep:
            return True
        if go_module:
            if dep.startswith(f"{go_module}/internal/") or dep.startswith(f"{go_module}/sdk/") or dep.startswith(f"{go_module}/testkit/") or dep.startswith(f"{go_module}/cmd/") or dep.startswith(f"{go_module}/clients/"):
                return True
            if not allow_spi and dep.startswith(f"{go_module}/pkg/spi"):
                return True
        return False

    # 4.3 校验 pkg/nervpb（零 Connect 依赖，纯 Protobuf 消息）
    pb_files = list((repo / "pkg" / "nervpb").rglob("*.pb.go"))
    if not pb_files:
        fail("pkg/nervpb/ 下未生成任何 *.pb.go 文件")
    else:
        ok(f"pkg/nervpb/ 已生成 {len(pb_files)} 个 .pb.go 文件")
        rc, out, err = run_cmd(["go", "list", "-deps", "./pkg/nervpb/..."])
        if rc != 0:
            fail(f"go list -deps ./pkg/nervpb/... 失败:\n{out}{err}")
        else:
            deps = [d.strip() for d in out.splitlines() if d.strip()]
            forbidden_pb = [d for d in deps if is_forbidden_m0_dep(d, allow_spi=False)]
            if forbidden_pb:
                fail(f"pkg/nervpb 存在越层依赖（违反 Rule G1）: {forbidden_pb}")
            else:
                ok("pkg/nervpb 依赖纯净（零 ConnectRPC / 仓内 internal / NATS / SQLite 依赖）")

    # 4.4 校验 pkg/spi
    spi_dir = repo / "pkg" / "spi"
    spi_files = [p for p in spi_dir.glob("*.go") if not p.name.endswith("_test.go")]
    if not spi_files:
        fail("pkg/spi/ 下无任何非测试 Go 源文件")
    else:
        spi_concat = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in spi_files)
        # 禁止旧废弃接口
        for banned in ("ApprovalRouter", "EventStream", "AttachExisting"):
            if re.search(rf"\b{banned}\b", spi_concat):
                fail(f"pkg/spi/ 仍包含已废除符号: {banned}")
        # 必须存在的新 SPI 接口与 16 方法 HarnessDriver
        req_spi_symbols = [
            "AuthorityLog",
            "KVStore",
            "MeshTransport",
            "PolicyEngine",
            "Decide",
            "Apply",
            "HarnessDriver",
            "RequestKey",
            "Probe",
            "Spawn",
            "Adopt",
            "Bridge",
            "ForkFromHandoff",
            "Observe",
            "Resume",
            "SubmitTurn",
            "Steer",
            "CancelTurn",
            "StreamEvents",
            "ListPending",
            "ForwardPermissionReply",
            "Quiesce",
            "Close",
            "Lookup",
        ]
        missing_spi = [s for s in req_spi_symbols if not re.search(rf"\b{s}\b", spi_concat)]
        if missing_spi:
            fail(f"pkg/spi/ 缺少必需接口或 HarnessDriver 16 方法: {missing_spi}")
        else:
            ok("pkg/spi/ 完整包含 AuthorityLog、KVStore、纯 Decide/Apply 与 16 方法 HarnessDriver（无 ApprovalRouter/EventStream/AttachExisting）")

        # 校验三类端口标注
        missing_ports = [p for p in ("inproc", "submit", "consume") if p not in spi_concat]
        if missing_ports:
            fail(f"pkg/spi/ 缺少端口分类标注: {missing_ports}")
        else:
            ok("pkg/spi/ 包含 inproc / submit / consume 端口分类标注")

        # 校验 pkg/spi 依赖纯净（Rule G1）
        rc, out, err = run_cmd(["go", "list", "-deps", "./pkg/spi/..."])
        if rc != 0:
            fail(f"go list -deps ./pkg/spi/... 失败:\n{out}{err}")
        else:
            deps = [d.strip() for d in out.splitlines() if d.strip()]
            forbidden_spi = [d for d in deps if is_forbidden_m0_dep(d, allow_spi=True)]
            if forbidden_spi:
                fail(f"pkg/spi 存在越层依赖（违反 Rule G1）: {forbidden_spi}")
            else:
                ok("pkg/spi 依赖纯净（零 ConnectRPC / 仓内 internal / NATS / SQLite 依赖）")

    # 4.5 检查 CODEOWNERS 与 SPEC.md
    if (repo / ".github" / "CODEOWNERS").is_file() or (repo / "CODEOWNERS").is_file():
        ok("CODEOWNERS 文件已落盘")
    else:
        fail("缺少 .github/CODEOWNERS（或根目录 CODEOWNERS）")

    if (repo / "SPEC.md").is_file():
        ok("SPEC.md 已落盘")
    else:
        fail("缺少 SPEC.md")

    # 4.6 运行 pkg/... 与架构守护测试
    test_targets = ["./pkg/..."]
    if (repo / "internal" / "archtest").is_dir():
        test_targets.append("./internal/archtest/...")
    rc, out, err = run_cmd(["go", "test", "-race", "-count=1"] + test_targets)
    if rc == 0:
        ok(f"go test -race {' '.join(test_targets)} 全部通过")
    else:
        fail(f"go test 失败 (rc={rc}):\n{out}{err}")


if want("secrets"):
    audit_secrets()
if want("skeleton"):
    audit_skeleton()
if want("harnesses"):
    audit_harnesses()
if want("nats"):
    audit_nats()
if want("netos"):
    audit_netos()
if want("m0"):
    audit_m0()

print("\n========================================")
print(f"Gate P0 审计汇总 (section={section}): 通过 {len(passes)} | 警告 {len(warnings)} | 失败 {len(failures)}")
print("========================================")
if failures:
    sys.exit(1)
sys.exit(0)
PYEOF
