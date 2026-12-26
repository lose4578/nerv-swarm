package dlp

import (
	"regexp"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// Finding 描述单条 Egress DLP 凭据/密文命中记录（Match 仅存脱敏摘要，不回显完整秘钥）。
type Finding struct {
	RuleID  string
	Preview string
	Start   int
	End     int
}

// ScanResult 是 Egress DLP 扫描与路径虚拟化的结果。
type ScanResult struct {
	Blocked         bool
	Tainted         bool
	Findings        []Finding
	Sanitized       []byte
	VirtualizedText string
}

type secretPattern struct {
	id string
	re *regexp.Regexp
}

var defaultSecretPatterns = []secretPattern{
	{id: "dlp.pem_private_key", re: regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`)},
	{id: "dlp.anthropic_key", re: regexp.MustCompile(`\bsk-ant-[A-Za-z0-9_-]{16,}\b`)},
	{id: "dlp.openai_key", re: regexp.MustCompile(`\bsk-(?:proj-)?[A-Za-z0-9_-]{20,}\b`)},
	{id: "dlp.aws_access_key", re: regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)},
	{id: "dlp.github_token", re: regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs)_[A-Za-z0-9]{20,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b`)},
	{id: "dlp.google_api_key", re: regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`)},
	{id: "dlp.tailscale_key", re: regexp.MustCompile(`\btskey-(?:auth|api|client)-[A-Za-z0-9_-]{10,}\b`)},
	{id: "dlp.nats_nkey_seed", re: regexp.MustCompile(`\bS[AUO][A-Z2-7]{54}\b`)},
	{id: "dlp.bearer_jwt", re: regexp.MustCompile(`(?i)Bearer\s+eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}`)},
	{id: "dlp.dotenv_secret", re: regexp.MustCompile(`(?im)^[ \t]*(?:export[ \t]+)?[A-Z0-9_]*(?:API_KEY|SECRET_KEY|ACCESS_TOKEN|PRIVATE_KEY|PASSWORD|AUTH_TOKEN)[ \t]*=[ \t]*["']?[^\s"'#]{8,}["']?`)},
}

var (
	unixAbsPathRe = regexp.MustCompile(`(?:/home/[A-Za-z0-9._-]+|/Users/[A-Za-z0-9._-]+|/root|/etc|/var/lib)/[A-Za-z0-9._/\-]+`)
	winAbsPathRe  = regexp.MustCompile(`[A-Za-z]:\\Users\\[A-Za-z0-9._-]+\\[A-Za-z0-9._\\\-]+`)
)

// Scanner 实现尽力而为的防误发 Egress DLP 扫描器与本机路径虚拟化器（Doc 03 §1.4）。
type Scanner struct {
	workspaceRoots []string
	// EnableInOpen 允许在 open 档显式开启（默认 false：同主权低摩擦）。
	EnableInOpen bool
}

// NewScanner 创建出站 DLP 扫描器。
func NewScanner(workspaceRoots ...string) *Scanner {
	cleaned := make([]string, 0, len(workspaceRoots))
	for _, r := range workspaceRoots {
		if r != "" {
			cleaned = append(cleaned, strings.TrimRight(r, "/\\"))
		}
	}
	return &Scanner{workspaceRoots: cleaned}
}

// ScanEgress 按 TrustMode 与是否跨主体执行密文/凭据扫描与路径虚拟化。
// 跨主权/federated 档位命中凭据硬阻断（不可卸载底线）；open 档默认放行。
func (s *Scanner) ScanEgress(mode nervv1.TrustMode, crossOwner bool, payload []byte) ScanResult {
	text := string(payload)
	if mode == nervv1.TrustMode_TRUST_MODE_OPEN && !crossOwner && !s.EnableInOpen {
		return ScanResult{
			Blocked:         false,
			Tainted:         false,
			Sanitized:       payload,
			VirtualizedText: text,
		}
	}

	var findings []Finding
	redacted := text
	for _, pat := range defaultSecretPatterns {
		locs := pat.re.FindAllStringIndex(text, -1)
		for _, loc := range locs {
			findings = append(findings, Finding{
				RuleID:  pat.id,
				Preview: maskPreview(text[loc[0]:loc[1]]),
				Start:   loc[0],
				End:     loc[1],
			})
		}
		if len(locs) > 0 {
			redacted = pat.re.ReplaceAllString(redacted, "[REDACTED:"+pat.id+"]")
		}
	}

	virtualized := s.VirtualizePaths(redacted)
	// federated 或跨主体出站命中任意密文/凭据必须硬拦截（Layer A 不可卸载底线）
	blocked := len(findings) > 0 && (crossOwner || mode == nervv1.TrustMode_TRUST_MODE_FEDERATED || mode == nervv1.TrustMode_TRUST_MODE_GUARDED)

	return ScanResult{
		Blocked:         blocked,
		Tainted:         crossOwner || len(findings) > 0,
		Findings:        findings,
		Sanitized:       []byte(virtualized),
		VirtualizedText: virtualized,
	}
}

// VirtualizePaths 将本机绝对路径虚拟化为 workspace://...，防止泄露宿主机目录布局。
func (s *Scanner) VirtualizePaths(input string) string {
	out := input
	for _, root := range s.workspaceRoots {
		if root != "" {
			out = strings.ReplaceAll(out, root+"/", "workspace://")
			out = strings.ReplaceAll(out, root+`\`, "workspace://")
			out = strings.ReplaceAll(out, root, "workspace://")
		}
	}
	out = unixAbsPathRe.ReplaceAllStringFunc(out, func(m string) string {
		parts := strings.Split(strings.TrimPrefix(m, "/"), "/")
		if len(parts) >= 3 && (parts[0] == "home" || parts[0] == "Users") {
			return "workspace://" + strings.Join(parts[2:], "/")
		}
		return "workspace://redacted"
	})
	out = winAbsPathRe.ReplaceAllString(out, "workspace://redacted")
	return out
}

func maskPreview(raw string) string {
	if len(raw) <= 8 {
		return "***"
	}
	return raw[:4] + "..." + raw[len(raw)-2:]
}
