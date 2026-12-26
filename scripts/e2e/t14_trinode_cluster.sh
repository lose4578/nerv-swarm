#!/usr/bin/env bash
# T14 + T15 三节点异构集群互联（cs8000d Linux Hub ↔ ssh l20x-2 Linux 容器 Worker ↔ ssh tr-mac macOS Apple Silicon Worker）
# 一键端到端验收脚本。
# 红线：三机全局 Harness 配置（~/.codex/*、~/.claude*、~/.gemini/*、~/.config/opencode/*）100% 零污染，
#       所有临时文件严格限定于 /tmp/nerv-t14-* 与 /tmp/nerv-trmac-*，
#       结束前经 trap 彻底清理三机残留进程、临时目录与 macOS 临时 launchd 作业并终审三机 SHA-256。

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
L20_HOST="${NERV_T14_L20_HOST:-l20x-2}"
MAC_HOST="${NERV_T14_MAC_HOST:-tr-mac}"
RUN_TAG="t14-tri-$(date -u +%Y%m%dT%H%M%SZ)-$$"
export NERV_T14_RUN_TAG="${RUN_TAG}"
LOCAL_RUN_DIR="/tmp/nerv-${RUN_TAG}"
L20_RUN_DIR="/tmp/nerv-${RUN_TAG}"
MAC_RUN_DIR="/tmp/nerv-trmac-${RUN_TAG}"
MAC_LAUNCHD_LABEL="dev.nerv.probe.daemon.${RUN_TAG}"
# 独立于本次工作目录的专用快照目录，杜绝清理误删基线快照（S2-P1-13）
SNAPSHOT_DIR="/tmp/nerv-t15-snap-${RUN_TAG}"
SSH_CTRL_L20="/tmp/nerv-ssh-l20-${RUN_TAG}.sock"
SSH_CTRL_MAC="/tmp/nerv-ssh-mac-${RUN_TAG}.sock"
export NERV_T14_SSH_CTRL="${SSH_CTRL_L20}"
export NERV_T14_SSH_CTRL_TRMAC="${SSH_CTRL_MAC}"

SSH_OPTS_L20=(-o ConnectTimeout=30 -o ServerAliveInterval=30 -o ServerAliveCountMax=8 -o BatchMode=yes -o ControlMaster=auto -o ControlPersist=300 -o "ControlPath=${SSH_CTRL_L20}")
SSH_OPTS_MAC=(-o ConnectTimeout=30 -o ServerAliveInterval=30 -o ServerAliveCountMax=8 -o BatchMode=yes -o ControlMaster=auto -o ControlPersist=300 -o "ControlPath=${SSH_CTRL_MAC}")
mkdir -p "${SNAPSHOT_DIR}"

snapshot_configs_py='
import hashlib, json, os
home = os.path.expanduser("~")
paths = [
    ".codex/config.toml",
    ".codex/AGENTS.md",
    ".codex/hooks.json",
    ".claude/settings.json",
    ".claude/settings.local.json",
    ".claude/CLAUDE.md",
    ".claude/config.json",
    ".claude/.claude.json",
    ".gemini/settings.json",
    ".gemini/GEMINI.md",
    ".config/opencode/opencode.json",
    ".config/opencode/package.json",
]
files = {}
for rel in paths:
    p = os.path.join(home, rel)
    files[rel] = "<ABSENT>" if not os.path.exists(p) else hashlib.sha256(open(p, "rb").read()).hexdigest()
cj = {"present": False, "mcp_servers_sha": ""}
cjp = os.path.join(home, ".claude.json")
if os.path.exists(cjp):
    doc = json.load(open(cjp))
    mcp_raw = json.dumps(doc.get("mcpServers"), sort_keys=True, separators=(",", ":")).encode()
    cj = {"present": True, "mcp_servers_sha": hashlib.sha256(mcp_raw).hexdigest()}
print(json.dumps({"files": files, "claude_json": cj}, sort_keys=True))
'

cleanup_and_audit() {
    local exit_code=$?
    echo ""
    echo "=== [T15 三机清理与全局配置零污染终审] ==="

    # 1. 按路径边界精确匹配清理本次 RUN_TAG 归属的 l20x-2 进程与目录（严禁前缀子串跨任务误杀）
    if ! ssh "${SSH_OPTS_L20[@]}" "${L20_HOST}" \
        "python3 -c $(printf '%q' "import os, re, signal, shutil, sys
target = sys.argv[1].rstrip('/')
pat = re.compile(r'(?:^|[\x00\s=:\x27\x22\x60])' + re.escape(target) + r'(?=/|$|[\x00\s\x27\x22\x60:,;])')
skip = {os.getpid(), os.getppid()}
for p in os.listdir('/proc'):
    if p.isdigit() and int(p) not in skip:
        try:
            cmd = open(f'/proc/{p}/cmdline', 'rb').read().decode('latin-1')
            if pat.search(cmd):
                os.kill(int(p), signal.SIGKILL)
        except Exception:
            pass
if os.path.exists(target):
    shutil.rmtree(target)
") $(printf '%q' "${L20_RUN_DIR}")"; then
        echo "[FAIL] 清理 ${L20_HOST} (${L20_RUN_DIR}) 失败！" >&2
        exit_code=1
    fi

    # 2. 精准清理本次 RUN_TAG 归属的 tr-mac launchd 作业、进程与目录，严格双检 launchctl bootout + print 真实失败
    if ! ssh "${SSH_OPTS_MAC[@]}" "${MAC_HOST}" \
        "python3 -c $(printf '%q' "import os, re, signal, shutil, subprocess, sys
def is_not_found(rc, msg):
    return (rc in (3, 113)) and (('Could not find service' in msg) or ('No such process' in msg))
target_dir = sys.argv[1].rstrip('/')
label = sys.argv[2]
uid = os.getuid()
service = f'gui/{uid}/{label}'
res = subprocess.run(['/bin/launchctl', 'bootout', service], capture_output=True, text=True)
if res.returncode != 0:
    msg = (res.stdout + '\n' + res.stderr).strip()
    if not is_not_found(res.returncode, msg):
        raise SystemExit(f'launchctl bootout {service} failed (rc={res.returncode}): {msg}')
    pres = subprocess.run(['/bin/launchctl', 'print', service], capture_output=True, text=True)
    pmsg = (pres.stdout + '\n' + pres.stderr).strip()
    if pres.returncode == 0 or not is_not_found(pres.returncode, pmsg):
        raise SystemExit(f'launchctl print {service} verify failed (rc={pres.returncode}): {pmsg}')
out = subprocess.check_output(['/bin/ps', '-axo', 'pid=,command='], text=True)
skip = {os.getpid(), os.getppid()}
pat = re.compile(r'(?:^|[\s=:\x27\x22\x60])' + re.escape(target_dir) + r'(?=/|$|[\s\x27\x22\x60:,;])')
for line in out.splitlines():
    parts = line.strip().split(None, 1)
    if len(parts) == 2 and parts[0].isdigit():
        pid = int(parts[0])
        if pid not in skip and pat.search(parts[1]):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
if os.path.exists(target_dir):
    shutil.rmtree(target_dir)
") $(printf '%q' "${MAC_RUN_DIR}") $(printf '%q' "${MAC_LAUNCHD_LABEL}")"; then
        echo "[FAIL] 清理 ${MAC_HOST} (${MAC_RUN_DIR} / ${MAC_LAUNCHD_LABEL}) 失败！" >&2
        exit_code=1
    fi

    if [[ -e "${LOCAL_RUN_DIR}" ]]; then
        if ! rm -rf "${LOCAL_RUN_DIR}"; then
            echo "[FAIL] 清理本机目录 ${LOCAL_RUN_DIR} 失败！" >&2
            exit_code=1
        fi
    fi

    # S2-P1-13 强约束：三机 before 快照必须齐全，任一缺失或采集失败立即 fail-closed 判失败（绝不静默跳过），比对完再删 SNAPSHOT_DIR
    local missing_before=0
    for key in local l20 mac; do
        if [[ ! -s "${SNAPSHOT_DIR}/${key}.before.json" ]]; then
            echo "[FAIL] 缺少基线配置快照 ${SNAPSHOT_DIR}/${key}.before.json，禁止跳过 T15 审计！" >&2
            missing_before=1
            exit_code=1
        fi
    done

    if [[ "${missing_before}" -eq 0 ]]; then
        if ! python3 -c "${snapshot_configs_py}" > "${SNAPSHOT_DIR}/local.after.json"; then
            echo "[FAIL] 采集 cs8000d 终审配置快照失败！" >&2
            exit_code=1
        fi
        if ! ssh "${SSH_OPTS_L20[@]}" "${L20_HOST}" "python3 -c $(printf '%q' "${snapshot_configs_py}")" > "${SNAPSHOT_DIR}/l20.after.json"; then
            echo "[FAIL] 采集 ${L20_HOST} 终审配置快照失败！" >&2
            exit_code=1
        fi
        if ! ssh "${SSH_OPTS_MAC[@]}" "${MAC_HOST}" "python3 -c $(printf '%q' "${snapshot_configs_py}")" > "${SNAPSHOT_DIR}/mac.after.json"; then
            echo "[FAIL] 采集 ${MAC_HOST} 终审配置快照失败！" >&2
            exit_code=1
        fi

        for pair in "cs8000d:local" "${L20_HOST}:l20" "${MAC_HOST}:mac"; do
            host_label="${pair%%:*}"
            key="${pair##*:}"
            if [[ ! -s "${SNAPSHOT_DIR}/${key}.after.json" ]]; then
                echo "[FAIL] ${host_label} 终审配置快照为空！" >&2
                exit_code=1
            elif ! diff -u "${SNAPSHOT_DIR}/${key}.before.json" "${SNAPSHOT_DIR}/${key}.after.json"; then
                echo "[FAIL] ${host_label} 全局 Harness 配置 SHA-256 发生变动！" >&2
                exit_code=1
            else
                echo "[PASS] ${host_label} 全局 Harness 配置 SHA-256 100% 一致"
            fi
        done
    fi

    ssh -o "ControlPath=${SSH_CTRL_L20}" -O exit "${L20_HOST}" 2>/dev/null || true
    ssh -o "ControlPath=${SSH_CTRL_MAC}" -O exit "${MAC_HOST}" 2>/dev/null || true
    rm -rf "${SNAPSHOT_DIR}" "${SSH_CTRL_L20}" "${SSH_CTRL_MAC}"
    exit "${exit_code}"
}
trap cleanup_and_audit EXIT

echo "=== [Step 0] 采集 cs8000d / ${L20_HOST} / ${MAC_HOST} 三机全局 Harness 配置 SHA-256 基线 ==="
python3 -c "${snapshot_configs_py}" > "${SNAPSHOT_DIR}/local.before.json"
ssh "${SSH_OPTS_L20[@]}" "${L20_HOST}" "python3 -c $(printf '%q' "${snapshot_configs_py}")" > "${SNAPSHOT_DIR}/l20.before.json"
ssh "${SSH_OPTS_MAC[@]}" "${MAC_HOST}" "python3 -c $(printf '%q' "${snapshot_configs_py}")" > "${SNAPSHOT_DIR}/mac.before.json"

echo "=== [Step 1] 运行三节点异构集群端到端实机验收（go test -tags=multinode） ==="
cd "${REPO_ROOT}"
TEST_PATTERN="${1:-^TestT14TriNodeClusterEndToEnd$}"
go test -tags=multinode -v -count=1 -timeout 20m -run "${TEST_PATTERN}" ./testkit/chaos/...
