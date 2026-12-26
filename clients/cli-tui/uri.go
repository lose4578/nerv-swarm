package clitui

import (
	"fmt"
	"strconv"
	"strings"
)

// parseScopeRefLocal 在 Headless 客户端侧按规范路径段格式校验 scope_ref（零 pkg/spi 导入，严格遵守 Rule G4）。
// 格式：<board|room|forum>://<authority>/<scope>/<epoch>（禁止 #seq 与查询参数）。
func parseScopeRefLocal(raw string) (authority, scopeKind, scopeID string, err error) {
	if raw == "" || strings.ContainsAny(raw, "#?") {
		return "", "", "", fmt.Errorf("规范 URI 不能为空且严禁包含 # 或 ?: %q", raw)
	}
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok || rest == "" {
		return "", "", "", fmt.Errorf("缺少合法协议头: %q", raw)
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return "", "", "", fmt.Errorf("scope_ref 必须为 3 段 <authority>/<scope>/<epoch>: %q", raw)
	}
	authority, scopeSeg, epochSeg := parts[0], parts[1], parts[2]
	if !isSafeURISegment(authority) || !isSafeURISegment(scopeSeg) {
		return "", "", "", fmt.Errorf("scope_ref 包含非法路径段: %q", raw)
	}
	epoch, perr := strconv.ParseUint(epochSeg, 10, 64)
	if perr != nil || epoch == 0 || (len(epochSeg) > 1 && epochSeg[0] == '0') {
		return "", "", "", fmt.Errorf("scope_ref 代次必须为正整数: %q", raw)
	}

	switch scheme {
	case "board":
		return authority, "swarm", scopeSeg, nil
	case "room":
		return authority, "room", scopeSeg, nil
	case "forum":
		if scopeSeg == "global" {
			return authority, "forum_global", "global", nil
		}
		if proj, ok := strings.CutPrefix(scopeSeg, "project."); ok && isSafeURISegment(proj) {
			return authority, "forum_project", proj, nil
		}
		return "", "", "", fmt.Errorf("forum 作用域段必须为 project.<id> 或 global: %q", raw)
	default:
		return "", "", "", fmt.Errorf("不支持的 scope_ref 协议头: %q", scheme)
	}
}

// stableScopeFromURILocal 将含易变 home_epoch 的 scope_ref/event_ref URI 归一化为稳定 target_scope：
// <authority>/<scope_kind>/<scope_id>（与 pkg/spi.StableScopeFromURI 逐字节一致）。
func stableScopeFromURILocal(raw string) (string, error) {
	if raw == "" || strings.ContainsAny(raw, "#?") {
		return "", fmt.Errorf("规范 URI 不能为空且严禁包含 # 或 ?: %q", raw)
	}
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok || rest == "" {
		return "", fmt.Errorf("缺少合法协议头: %q", raw)
	}
	parts := strings.Split(rest, "/")
	if len(parts) == 4 {
		// 剥离尾部 /<seq>
		if seq, err := strconv.ParseUint(parts[3], 10, 64); err != nil || seq == 0 {
			return "", fmt.Errorf("非法 event_ref 序号段: %q", raw)
		}
		raw = scheme + "://" + strings.Join(parts[:3], "/")
	}
	authority, kind, scopeID, err := parseScopeRefLocal(raw)
	if err != nil {
		return "", err
	}
	return authority + "/" + kind + "/" + scopeID, nil
}

func isSafeURISegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.'
		if !ok {
			return false
		}
	}
	return true
}
