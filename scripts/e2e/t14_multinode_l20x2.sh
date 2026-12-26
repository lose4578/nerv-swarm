#!/usr/bin/env bash
# T14 + T15 真实跨机多节点（cs8000d Hub ↔ ssh l20x-2 Worker Node）与真实异构 Harness 一键端到端验收脚本。
# 红线：双机全局 Harness 配置（~/.codex/*、~/.claude*、~/.gemini/*、~/.config/opencode/*）100% 零污染，
#       所有临时文件严格限定于 /tmp/nerv-t14-*，结束前经 trap 彻底清理双机残留进程与目录。

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
REMOTE_HOST="${NERV_T14_REMOTE_HOST:-l20x-2}"
RUN_TAG="t14-script-$(date -u +%Y%m%dT%H%M%SZ)-$$"
SNAPSHOT_DIR="/tmp/nerv-${RUN_TAG}"
SSH_CTRL="/tmp/nerv-ssh-${RUN_TAG}.sock"
export NERV_T14_SSH_CTRL="${SSH_CTRL}"
SSH_OPTS=(-o ConnectTimeout=30 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 -o BatchMode=yes -o ControlMaster=auto -o ControlPersist=300 -o "ControlPath=${SSH_CTRL}")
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
    echo "=== [T15 清理与双机零污染终审] ==="
    ssh "${SSH_OPTS[@]}" "${REMOTE_HOST}" \
        'python3 -c "import os,signal,shutil,glob
for p in os.listdir(\"/proc\"):
 if p.isdigit() and int(p)!=os.getpid():
  try:
   if b\"/tmp/nerv-t14-\" in open(f\"/proc/{p}/cmdline\",\"rb\").read(): os.kill(int(p),signal.SIGKILL)
  except Exception: pass
for d in glob.glob(\"/tmp/nerv-t14-*\"): shutil.rmtree(d,ignore_errors=True)"' 2>/dev/null || true
    rm -rf /tmp/nerv-t14-* 2>/dev/null || true

    if [[ -f "${SNAPSHOT_DIR}/local.before.json" && -f "${SNAPSHOT_DIR}/remote.before.json" ]]; then
        python3 -c "${snapshot_configs_py}" > "${SNAPSHOT_DIR}/local.after.json"
        ssh "${SSH_OPTS[@]}" "${REMOTE_HOST}" "python3 -c $(printf '%q' "${snapshot_configs_py}")" > "${SNAPSHOT_DIR}/remote.after.json"

        if ! diff -u "${SNAPSHOT_DIR}/local.before.json" "${SNAPSHOT_DIR}/local.after.json"; then
            echo "[FAIL] cs8000d 全局 Harness 配置 SHA-256 发生变动！" >&2
            exit_code=1
        else
            echo "[PASS] cs8000d 全局 Harness 配置 SHA-256 100% 一致"
        fi
        if ! diff -u "${SNAPSHOT_DIR}/remote.before.json" "${SNAPSHOT_DIR}/remote.after.json"; then
            echo "[FAIL] ${REMOTE_HOST} 全局 Harness 配置 SHA-256 发生变动！" >&2
            exit_code=1
        else
            echo "[PASS] ${REMOTE_HOST} 全局 Harness 配置 SHA-256 100% 一致"
        fi
    fi

    ssh -o "ControlPath=${SSH_CTRL}" -O exit "${REMOTE_HOST}" 2>/dev/null || true
    rm -rf "${SNAPSHOT_DIR}" "${SSH_CTRL}"
    exit "${exit_code}"
}
trap cleanup_and_audit EXIT

echo "=== [Step 0] 采集 cs8000d 与 ${REMOTE_HOST} 全局 Harness 配置 SHA-256 基线 ==="
python3 -c "${snapshot_configs_py}" > "${SNAPSHOT_DIR}/local.before.json"
ssh "${SSH_OPTS[@]}" "${REMOTE_HOST}" "python3 -c $(printf '%q' "${snapshot_configs_py}")" > "${SNAPSHOT_DIR}/remote.before.json"

echo "=== [Step 1] 运行真实跨机多节点与双机真实异构 Harness 端到端验收（go test -tags=multinode） ==="
cd "${REPO_ROOT}"
TEST_PATTERN="${1:-^TestT14CrossNodeEndToEnd$}"
go test -tags=multinode -v -count=1 -timeout 15m -run "${TEST_PATTERN}" ./testkit/chaos/...
