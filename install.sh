#!/bin/sh
# nerv-swarm 一键安装脚本：
#   1. 安装基础双二进制（无头内核 nerv-swarm + 可选 3D 观察窗 nerv-board）
#   2. 自动检测本机已安装的 Agent 后端（Claude Code / Codex / Antigravity / OpenCode / Pi），
#      默认全选已检测项，交互式允许用户取消或勾选并自动写入对应 MCP 配置。
#
# 用法：
#   curl -fsSL https://raw.githubusercontent.com/lose4578/nerv-swarm/main/install.sh | sh
#   curl -fsSL https://raw.githubusercontent.com/lose4578/nerv-swarm/main/install.sh | sh -s -- --yes
#   curl -fsSL https://raw.githubusercontent.com/lose4578/nerv-swarm/main/install.sh | sh -s -- --agents claude,codex
#   curl -fsSL https://raw.githubusercontent.com/lose4578/nerv-swarm/main/install.sh | sh -s -- --no-mcp
#   curl -fsSL https://raw.githubusercontent.com/lose4578/nerv-swarm/main/install.sh | sh -s -- --uninstall

set -eu

REPO="${NERV_SWARM_REPO:-lose4578/nerv-swarm}"
PREFIX="${PREFIX:-$HOME/.local/bin}"
VERSION="${NERV_SWARM_VERSION:-latest}"
FROM_SOURCE="${NERV_SWARM_FROM_SOURCE:-0}"
UNINSTALL=0
SKIP_MCP=0
AUTO_YES=0
AGENTS=""

# 终端彩色样式（非 TTY 或设置 NO_COLOR 时自动降级纯文本）
if [ -t 1 ] && [ -z "${NO_COLOR:-}" ]; then
  C_RESET="$(printf '\033[0m')"
  C_BOLD="$(printf '\033[1m')"
  C_DIM="$(printf '\033[2m')"
  C_CYAN="$(printf '\033[36m')"
  C_GREEN="$(printf '\033[32m')"
else
  C_RESET="" C_BOLD="" C_DIM="" C_CYAN="" C_GREEN=""
fi

step() { printf "%s▸%s %s\n" "$C_CYAN" "$C_RESET" "$1"; }
ok()   { printf "%s✓%s %s\n" "$C_GREEN" "$C_RESET" "$1"; }

usage() {
  cat <<EOF
Usage: install.sh [options]

Options:
  --prefix <dir>       Install directory (default: \$HOME/.local/bin)
  --version <tag>      Release version tag, e.g. v0.1.0 (default: latest)
  --agents <list>      Explicit agent MCP targets (claude,codex,antigravity,opencode,pi,all,none)
  -y, --yes            Non-interactive: configure MCP for all auto-detected agents
  --no-mcp             Install binaries only; skip agent MCP setup
  --from-source        Build and install with 'go install' instead of prebuilt binaries
  --uninstall          Remove nerv-swarm MCP entries and uninstall binaries
  -h, --help           Show this help message
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --prefix)
      [ "$#" -ge 2 ] || { echo "Error: --prefix requires a directory" >&2; exit 1; }
      PREFIX="$2"
      shift 2
      ;;
    --version)
      [ "$#" -ge 2 ] || { echo "Error: --version requires a tag" >&2; exit 1; }
      VERSION="$2"
      shift 2
      ;;
    --agents)
      [ "$#" -ge 2 ] || { echo "Error: --agents requires a comma-separated list" >&2; exit 1; }
      AGENTS="$2"
      shift 2
      ;;
    -y|--yes)
      AUTO_YES=1
      shift
      ;;
    --no-mcp)
      SKIP_MCP=1
      shift
      ;;
    --from-source)
      FROM_SOURCE=1
      shift
      ;;
    --uninstall)
      UNINSTALL=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Error: unknown option '$1'" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [ "$UNINSTALL" -eq 1 ]; then
  if [ "$SKIP_MCP" -eq 0 ] && [ -x "${PREFIX}/nerv-swarm" ]; then
    "${PREFIX}/nerv-swarm" setup --uninstall --yes --binary "${PREFIX}/nerv-swarm" || true
  fi
  rm -f "${PREFIX}/nerv-swarm" "${PREFIX}/nerv-board"
  echo "Removed nerv-swarm and nerv-board from ${PREFIX}"
  exit 0
fi

install_from_source() {
  if ! command -v go >/dev/null 2>&1; then
    echo "Error: 'go' is required for --from-source (Go 1.27+)" >&2
    exit 1
  fi
  ref="$VERSION"
  mkdir -p "$PREFIX"
  echo "Building nerv-swarm and nerv-board from source (${ref})..."
  GOBIN="$PREFIX" go install "github.com/${REPO}/cmd/nerv-swarm@${ref}"
  GOBIN="$PREFIX" go install "github.com/${REPO}/cmd/nerv-board@${ref}"
}

detect_platform() {
  raw_os="$(uname -s)"
  raw_arch="$(uname -m)"
  case "$raw_os" in
    Linux)  OS="linux" ;;
    Darwin) OS="darwin" ;;
    *)
      echo "Error: unsupported OS '${raw_os}' (supported: Linux, macOS)" >&2
      exit 1
      ;;
  esac
  case "$raw_arch" in
    x86_64|amd64)  ARCH="amd64" ;;
    aarch64|arm64) ARCH="arm64" ;;
    *)
      echo "Error: unsupported architecture '${raw_arch}' (supported: amd64, arm64)" >&2
      exit 1
      ;;
  esac
}

# 通过 HTTP 重定向解析最新 Release Tag，规避 GitHub API 匿名限流
resolve_latest_tag() {
  effective_url="$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")"
  tag="${effective_url##*/}"
  if [ -z "$tag" ] || [ "$tag" = "releases" ] || [ "$tag" = "latest" ]; then
    return 1
  fi
  printf '%s' "$tag"
}

verify_sha256() {
  file="$1"
  expected="$2"
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$file" | awk '{print $1}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "$file" | awk '{print $1}')"
  else
    echo "Error: neither sha256sum nor shasum found to verify download" >&2
    exit 1
  fi
  if [ "$actual" != "$expected" ]; then
    echo "Error: SHA-256 mismatch for $(basename "$file")" >&2
    echo "  expected: $expected" >&2
    echo "  actual:   $actual" >&2
    exit 1
  fi
}

install_prebuilt() {
  command -v curl >/dev/null 2>&1 || { echo "Error: 'curl' is required" >&2; exit 1; }
  command -v tar >/dev/null 2>&1 || { echo "Error: 'tar' is required" >&2; exit 1; }

  detect_platform
  if [ "$VERSION" = "latest" ]; then
    VERSION="$(resolve_latest_tag)" || {
      echo "Error: failed to resolve latest release for https://github.com/${REPO}" >&2
      exit 1
    }
  fi

  archive="nerv-swarm_${VERSION}_${OS}_${ARCH}.tar.gz"
  base_url="https://github.com/${REPO}/releases/download/${VERSION}"

  tmpdir="$(mktemp -d)"
  trap 'rm -rf "$tmpdir"' EXIT INT TERM

  echo ""
  step "Downloading nerv-swarm ${VERSION} (${OS}/${ARCH})..."
  curl -fsSL "${base_url}/${archive}" -o "${tmpdir}/${archive}"
  curl -fsSL "${base_url}/checksums.txt" -o "${tmpdir}/checksums.txt"

  expected_sum="$(awk -v name="$archive" '$2 == name {print $1}' "${tmpdir}/checksums.txt")"
  if [ -z "$expected_sum" ]; then
    echo "Error: checksum entry for ${archive} not found in checksums.txt" >&2
    exit 1
  fi
  verify_sha256 "${tmpdir}/${archive}" "$expected_sum"

  tar -xzf "${tmpdir}/${archive}" -C "$tmpdir"
  mkdir -p "$PREFIX"
  install -m 755 "${tmpdir}/nerv-swarm" "${PREFIX}/nerv-swarm"
  install -m 755 "${tmpdir}/nerv-board" "${PREFIX}/nerv-board"
}

if [ "$FROM_SOURCE" = "1" ]; then
  install_from_source
else
  install_prebuilt
fi

ok "Installed nerv-swarm and nerv-board to ${PREFIX}"

# 第二步：自动探测本机 Agent 后端并启动原生方向键多选界面（↑/↓ 移动、Space 切换、Enter 确认）
if [ "$SKIP_MCP" -eq 0 ]; then
  if [ -n "$AGENTS" ]; then
    "${PREFIX}/nerv-swarm" setup --binary "${PREFIX}/nerv-swarm" --agents "$AGENTS"
  elif [ "$AUTO_YES" -eq 1 ]; then
    "${PREFIX}/nerv-swarm" setup --binary "${PREFIX}/nerv-swarm" --yes
  elif [ -t 0 ]; then
    "${PREFIX}/nerv-swarm" setup --binary "${PREFIX}/nerv-swarm"
  elif (exec </dev/tty >/dev/tty) 2>/dev/null; then
    "${PREFIX}/nerv-swarm" setup --binary "${PREFIX}/nerv-swarm" </dev/tty >/dev/tty
  else
    echo ""
    printf "%sNon-interactive terminal detected; run '%s/nerv-swarm setup' (or pass --yes) to configure agent MCPs.%s\n" "$C_DIM" "$PREFIX" "$C_RESET"
  fi
fi

case ":${PATH}:" in
  *":${PREFIX}:"*) ;;
  *)
    echo ""
    step "Add ${PREFIX} to your PATH:"
    printf "  export PATH=\"%s:\$PATH\"\n" "$PREFIX"
    ;;
esac

echo ""
step "Next steps:"
printf "  %snerv-swarm serve%s          %s# Start headless swarm kernel%s\n" "$C_BOLD" "$C_RESET" "$C_DIM" "$C_RESET"
printf "  %snerv-board%s                %s# Optional: open 3D terminal glass window%s\n" "$C_BOLD" "$C_RESET" "$C_DIM" "$C_RESET"
printf "  %snerv-swarm setup%s          %s# Re-run agent MCP setup anytime%s\n" "$C_BOLD" "$C_RESET" "$C_DIM" "$C_RESET"
