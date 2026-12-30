package core

import "strings"

// IsDMChannel 报告给定频道名是否带有私聊前缀 dm:（忽略大小写与首尾空白）。
func IsDMChannel(ch string) bool {
	trimmed := strings.TrimSpace(ch)
	return len(trimmed) >= 3 && strings.EqualFold(trimmed[:3], "dm:")
}

// CanonicalDMChannel 将两位参与者归一化为双向规范私聊频道键 dm:<min>:<max>（小写字典序）。
// 任一参与者为空时返回空字符串。
func CanonicalDMChannel(a, b string) string {
	na := strings.ToLower(strings.TrimSpace(a))
	nb := strings.ToLower(strings.TrimSpace(b))
	if na == "" || nb == "" {
		return ""
	}
	if na > nb {
		na, nb = nb, na
	}
	return "dm:" + na + ":" + nb
}

// ParseDMChannel 解析私聊频道键，同时兼容规范双段 dm:<a>:<b> 与历史单段 dm:<peer>：
//   - 规范双段：返回按字典序排列的小写参与者 (a, b, true)；
//   - 历史单段：返回 (peer, "", false)；
//   - 非私聊或非法格式（如 dm:、dm::b、dm:a:、dm:a:b:c）：返回 ("", "", false)。
func ParseDMChannel(ch string) (a, b string, canonical bool) {
	trimmed := strings.TrimSpace(ch)
	if len(trimmed) < 3 || !strings.EqualFold(trimmed[:3], "dm:") {
		return "", "", false
	}
	rest := strings.TrimSpace(trimmed[3:])
	if rest == "" {
		return "", "", false
	}
	if left, right, hasColon := strings.Cut(rest, ":"); hasColon {
		left = strings.ToLower(strings.TrimSpace(left))
		right = strings.ToLower(strings.TrimSpace(right))
		if left == "" || right == "" || strings.Contains(right, ":") {
			return "", "", false
		}
		if left > right {
			left, right = right, left
		}
		return left, right, true
	}
	return strings.ToLower(rest), "", false
}

// DMChannelInvolves 统一判定一条落在 ch、由 sender 发出的消息，对 member 而言是否属于其参与的私聊。
// 规范双段 dm:<a>:<b> 要求 member 为 a 或 b；历史单段 dm:<peer> 兼容接收方 peer 与发送方 sender。
func DMChannelInvolves(ch, sender, member string) bool {
	m := strings.ToLower(strings.TrimSpace(member))
	if m == "" {
		return false
	}
	a, b, canonical := ParseDMChannel(ch)
	if a == "" {
		return false
	}
	if canonical {
		return m == a || m == b
	}
	s := strings.ToLower(strings.TrimSpace(sender))
	return m == a || (s != "" && m == s)
}
