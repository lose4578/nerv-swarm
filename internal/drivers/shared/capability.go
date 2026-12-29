package shared

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MatrixRow 表示 capability-matrix.json 中按六元组 (os, binary, version, mode, bridge, security_profile) 绑定的单行能力证据。
type MatrixRow struct {
	Binary          string                       `json:"binary"`
	Component       string                       `json:"component"`
	Version         string                       `json:"version"`
	BinaryVersion   string                       `json:"binary_version"`
	OS              string                       `json:"os"`
	Mode            string                       `json:"mode"`
	Bridge          string                       `json:"bridge"`
	SecurityProfile string                       `json:"security_profile"`
	Installed       *bool                        `json:"installed"`
	TraceRef        string                       `json:"trace_ref"`
	TraceFile       string                       `json:"trace_file"`
	MCPTraceFile    string                       `json:"mcp_trace_file"`
	Capabilities    map[string]MatrixCapEvidence `json:"capabilities"`
	Verdicts        map[string]MatrixCapEvidence `json:"verdicts"`
	Probes          map[string]MatrixCapEvidence `json:"probes"`
}

// MatrixCapEvidence 表示单项能力的探针结论与证据说明。
type MatrixCapEvidence struct {
	Status   string `json:"status"`
	Outcome  string `json:"outcome"`
	TraceRef string `json:"trace_ref"`
	Notes    string `json:"notes"`
	Note     string `json:"note"`
}

// CapabilityMatrix 封装已落盘的实机能力矩阵。
type CapabilityMatrix struct {
	Rows []MatrixRow
}

// LoadCapabilityMatrix 从 JSON 文件加载能力矩阵（兼容 entries / rows / harnesses 数组或对象映射格式）。
func LoadCapabilityMatrix(path string) (*CapabilityMatrix, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取能力矩阵失败 %s: %w", path, err)
	}
	return ParseCapabilityMatrix(data)
}

// ParseCapabilityMatrix 解析 capability-matrix.json 原始字节。
func ParseCapabilityMatrix(data []byte) (*CapabilityMatrix, error) {
	var wrapper struct {
		Rows      []MatrixRow `json:"rows"`
		Entries   []MatrixRow `json:"entries"`
		Harnesses []MatrixRow `json:"harnesses"`
	}
	if err := json.Unmarshal(data, &wrapper); err == nil {
		rows := append([]MatrixRow(nil), wrapper.Rows...)
		rows = append(rows, wrapper.Entries...)
		rows = append(rows, wrapper.Harnesses...)
		if len(rows) > 0 {
			return &CapabilityMatrix{Rows: rows}, nil
		}
	}
	var direct []MatrixRow
	if err := json.Unmarshal(data, &direct); err == nil && len(direct) > 0 {
		return &CapabilityMatrix{Rows: direct}, nil
	}
	return &CapabilityMatrix{}, nil
}

// LookupEvidence 按当前运行平台 (GOOS/GOARCH) 与五元组 (binary, version, mode, bridge, security_profile) 严格查找对应实测证据。
// 若平台、版本、模式、桥接或安全配置任一维度未精确匹配，返回 nil，严禁跨 OS/跨版本/跨模式拼装假表。
func (m *CapabilityMatrix) LookupEvidence(binary, version, mode, bridge, securityProfile string) *nervv1.CapabilityEvidence {
	return m.LookupEvidenceForOS(runtime.GOOS+"/"+runtime.GOARCH, binary, version, mode, bridge, securityProfile)
}

// LookupEvidenceForOS 按显式目标平台 osArch（如 "linux/amd64"）与五元组精确查找能力证据。
func (m *CapabilityMatrix) LookupEvidenceForOS(osArch, binary, version, mode, bridge, securityProfile string) *nervv1.CapabilityEvidence {
	if m == nil || osArch == "" || binary == "" || mode == "" {
		return nil
	}
	if bridge == "" {
		bridge = "none"
	}
	if securityProfile == "" {
		securityProfile = "open"
	}
	normQueryVer := normalizeExactVersion(version)
	for _, row := range m.Rows {
		// 1. 严格绑定 OS/Arch（缺 os 字段或平台不一致一律拒绝匹配）
		if row.OS == "" || !strings.EqualFold(row.OS, osArch) {
			continue
		}
		rowBin := row.Binary
		if rowBin == "" {
			rowBin = row.Component
		}
		rowVer := row.Version
		if rowVer == "" {
			rowVer = row.BinaryVersion
		}
		rowBridge := row.Bridge
		if rowBridge == "" {
			rowBridge = "none"
		}
		rowSec := row.SecurityProfile
		if rowSec == "" {
			rowSec = "open"
		}
		if !strings.EqualFold(rowBin, binary) {
			continue
		}
		if row.Mode != mode {
			continue
		}
		if rowBridge != bridge || rowSec != securityProfile {
			continue
		}
		// 2. 严格版本精确匹配（禁用宽松子串匹配，且 not-installed 仅匹配 not-installed）
		if rowVer == "" || normQueryVer == "" || normalizeExactVersion(rowVer) != normQueryVer {
			continue
		}
		ev := &nervv1.CapabilityEvidence{
			Binary:          binary,
			Version:         rowVer,
			Mode:            row.Mode,
			Bridge:          rowBridge,
			SecurityProfile: rowSec,
			ProbedAt:        timestamppb.Now(),
		}
		caps := row.Capabilities
		if len(caps) == 0 {
			caps = row.Verdicts
		}
		if len(caps) == 0 {
			caps = row.Probes
		}
		for capName, detail := range caps {
			rawStatus := detail.Status
			if rawStatus == "" {
				rawStatus = detail.Outcome
			}
			status := ParseCapabilityStatus(rawStatus)
			note := detail.Note
			if note == "" {
				note = detail.Notes
			}
			// 3. 禁止无条件回退到通用轨迹引用：优先使用单项显式 trace_ref；否则仅对已验/已证伪项绑定对应域轨迹文件与操作锚点
			traceRef := detail.TraceRef
			if traceRef == "" && status != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED {
				if capName == "MCPClient" && row.MCPTraceFile != "" {
					traceRef = row.MCPTraceFile + "#op=" + capName
				} else if capName != "MCPClient" && row.TraceFile != "" {
					traceRef = row.TraceFile + "#op=" + capName
				}
			}
			ev.Entries = append(ev.Entries, &nervv1.CapabilityEntry{
				Capability:       capName,
				Status:           status,
				EvidenceTraceRef: traceRef,
				Note:             note,
			})
		}
		return ev
	}
	return nil
}

// normalizeExactVersion 从单行版本输出中提取严格语义化版本号 token（绝不做宽松子串包含匹配）。
// 例："codex-cli 0.180.0" -> "0.180.0"；"2.1.337 (Claude Code)" -> "2.1.337"；"not-installed" -> "not-installed"。
func normalizeExactVersion(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.EqualFold(s, "not-installed") {
		return "not-installed"
	}
	for _, tok := range strings.Fields(s) {
		cand := strings.TrimPrefix(tok, "v")
		if isStrictSemverToken(cand) {
			return cand
		}
	}
	return s
}

func isStrictSemverToken(s string) bool {
	if s == "" {
		return false
	}
	mainPart, _, _ := strings.Cut(s, "-")
	parts := strings.Split(mainPart, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return false
	}
	for _, p := range parts {
		if p == "" {
			return false
		}
		for i := 0; i < len(p); i++ {
			if p[i] < '0' || p[i] > '9' {
				return false
			}
		}
	}
	return true
}

// ParseCapabilityStatus 将探针文本结论映射为规范 CapabilityStatus 枚举。
func ParseCapabilityStatus(raw string) nervv1.CapabilityStatus {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "PASS", "SUPPORTED", "VERIFIED":
		return nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	case "UNSUPPORTED", "FAIL", "REJECTED", "PARTIAL", "FALSIFIED_NO_ADOPT":
		return nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED
	default:
		return nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
	}
}

// DetectBinaryVersion 只读探测二进制是否存在及其版本字符串（绝不修改任何用户配置）。
func DetectBinaryVersion(ctx context.Context, binary string, versionArgs ...string) (path string, version string, installed bool) {
	return DetectBinaryVersionWithEnv(ctx, binary, nil, versionArgs...)
}

// DetectBinaryVersionWithEnv 使用指定环境变量只读探测二进制版本（优先取 stdout，避免 stderr 告警污染版本号）。
func DetectBinaryVersionWithEnv(ctx context.Context, binary string, env []string, versionArgs ...string) (path string, version string, installed bool) {
	if binary == "" {
		return "", "not-installed", false
	}
	resolved, err := exec.LookPath(binary)
	if err != nil {
		return "", "not-installed", false
	}
	if len(versionArgs) == 0 {
		versionArgs = []string{"--version"}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, resolved, versionArgs...)
	if len(env) > 0 {
		cmd.Env = env
	}
	// 优先仅读 stdout，防止 stderr 代理/插件警告污染版本号（如 opencode 遇 socks5 代理）
	out, err := cmd.Output()
	if err != nil && len(out) == 0 {
		cmd2 := exec.CommandContext(probeCtx, resolved, versionArgs...)
		if len(env) > 0 {
			cmd2.Env = env
		}
		out, err = cmd2.CombinedOutput()
		if err != nil && len(out) == 0 {
			return resolved, "unknown", true
		}
	}
	for _, line := range strings.Split(string(out), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			return resolved, trimmed, true
		}
	}
	return resolved, "unknown", true
}

// BuildCapabilityEvidence 按统一五元组构造能力证据清单。
func BuildCapabilityEvidence(spec spi.ProbeSpec, defaultBinary, version, defaultMode string, entries []*nervv1.CapabilityEntry) *nervv1.CapabilityEvidence {
	bin := spec.Binary
	if bin == "" {
		bin = defaultBinary
	}
	mode := spec.Mode
	if mode == "" {
		mode = defaultMode
	}
	bridge := spec.Bridge
	if bridge == "" {
		bridge = "none"
	}
	sec := spec.SecurityProfile
	if sec == "" {
		sec = "open"
	}
	return &nervv1.CapabilityEvidence{
		Binary:          bin,
		Version:         version,
		Mode:            mode,
		Bridge:          bridge,
		SecurityProfile: sec,
		Entries:         entries,
		ProbedAt:        timestamppb.Now(),
	}
}

// CapEntry 便捷构造单项 CapabilityEntry。
func CapEntry(name string, status nervv1.CapabilityStatus, traceRef, note string) *nervv1.CapabilityEntry {
	return &nervv1.CapabilityEntry{
		Capability:       name,
		Status:           status,
		EvidenceTraceRef: traceRef,
		Note:             note,
	}
}
