package core

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	// DefaultSpillThresholdBytes 为 Inline & Spill 的默认溢出字节阈值（4 KiB）。
	DefaultSpillThresholdBytes = 4096
	// DefaultSpillHeadLines 为溢出摘要默认保留的头部行数。
	DefaultSpillHeadLines = 5
	// DefaultSpillTailLines 为溢出摘要默认保留的尾部行数。
	DefaultSpillTailLines = 5
	// DefaultSpillSummaryMaxBytes 为单条溢出摘要的默认最大字节上限。
	DefaultSpillSummaryMaxBytes = 1024
)

// ExtractMentions 从文本中精准提取 @name 列表（去重、小写、保首次出现顺序）。
// 自动跳过围栏代码块（``` / ~~~）、行内代码（`...`）、邮箱地址及 @scope/pkg 包名。
func ExtractMentions(text string) []string {
	if !strings.ContainsRune(text, '@') {
		return nil
	}

	var out []string
	seen := make(map[string]struct{})
	for _, segment := range stripFencedCodeBlocks(text) {
		extractMentionsFromSegment(segment, seen, &out)
	}
	return out
}

// stripFencedCodeBlocks 按行移除 Markdown 围栏代码块，返回剩余非围栏文本片段。
func stripFencedCodeBlocks(text string) []string {
	lines := strings.Split(text, "\n")
	var segments []string
	var cur strings.Builder

	inFence := false
	var fenceChar byte
	fenceLen := 0

	flush := func() {
		if cur.Len() > 0 {
			segments = append(segments, cur.String())
			cur.Reset()
		}
	}

	for _, line := range lines {
		trimmedCR := strings.TrimSuffix(line, "\r")
		if !inFence {
			if ch, n, ok := parseFenceOpen(trimmedCR); ok {
				flush()
				inFence = true
				fenceChar = ch
				fenceLen = n
				continue
			}
			if cur.Len() > 0 {
				cur.WriteByte('\n')
			}
			cur.WriteString(trimmedCR)
		} else if isFenceClose(trimmedCR, fenceChar, fenceLen) {
			inFence = false
			fenceChar = 0
			fenceLen = 0
		}
	}
	flush()
	return segments
}

func parseFenceOpen(line string) (byte, int, bool) {
	i := 0
	for i < len(line) && i < 3 && line[i] == ' ' {
		i++
	}
	if i >= len(line) {
		return 0, 0, false
	}
	ch := line[i]
	if ch != '`' && ch != '~' {
		return 0, 0, false
	}
	n := 0
	for i+n < len(line) && line[i+n] == ch {
		n++
	}
	if n < 3 {
		return 0, 0, false
	}
	// CommonMark 规则：反引号围栏的 info 字符串中不能再包含反引号（否则属于行内代码）。
	if ch == '`' && strings.IndexByte(line[i+n:], '`') >= 0 {
		return 0, 0, false
	}
	return ch, n, true
}

func isFenceClose(line string, ch byte, minLen int) bool {
	i := 0
	for i < len(line) && i < 3 && line[i] == ' ' {
		i++
	}
	n := 0
	for i+n < len(line) && line[i+n] == ch {
		n++
	}
	if n < minLen {
		return false
	}
	for j := i + n; j < len(line); j++ {
		if line[j] != ' ' && line[j] != '\t' {
			return false
		}
	}
	return true
}

func extractMentionsFromSegment(s string, seen map[string]struct{}, out *[]string) {
	for i := 0; i < len(s); {
		switch s[i] {
		case '`':
			// 行内代码跨度：仅当存在等长闭合反引号串时跳过整段，未闭合则按普通字符处理。
			n := countByteRun(s, i, '`')
			if closeEnd, ok := findClosingBackticks(s, i+n, n); ok {
				i = closeEnd
			} else {
				i += n
			}
		case '@':
			if i > 0 {
				prev, _ := utf8.DecodeLastRuneInString(s[:i])
				if isPreAtBlocked(prev) {
					i++
					continue
				}
			}
			if i+1 >= len(s) || !isASCIIAlphaNum(s[i+1]) {
				i++
				continue
			}
			end := i + 2
			for end < len(s) && isMentionBodyByte(s[end]) {
				end++
			}
			// 排除 @scope/pkg、裸域名 @example.com 与连续 @ 片段。
			if end < len(s) {
				next := s[end]
				if next == '/' && end+1 < len(s) && isScopedPkgByte(s[end+1]) {
					i = end
					continue
				}
				if next == '.' && end+1 < len(s) && isASCIIAlphaNum(s[end+1]) {
					i = end
					continue
				}
				if next == '@' {
					i = end
					continue
				}
			}
			name := strings.ToLower(s[i+1 : end])
			if _, exists := seen[name]; !exists {
				seen[name] = struct{}{}
				*out = append(*out, name)
			}
			i = end
		default:
			_, size := utf8.DecodeRuneInString(s[i:])
			i += size
		}
	}
}

func countByteRun(s string, start int, ch byte) int {
	n := 0
	for start+n < len(s) && s[start+n] == ch {
		n++
	}
	return n
}

func findClosingBackticks(s string, from, width int) (int, bool) {
	for i := from; i < len(s); {
		if s[i] == '`' {
			n := countByteRun(s, i, '`')
			if n == width {
				return i + n, true
			}
			i += n
			continue
		}
		i++
	}
	return 0, false
}

func isPreAtBlocked(r rune) bool {
	if r > 0x7f {
		return false
	}
	b := byte(r)
	return isASCIIAlphaNum(b) || b == '_' || b == '.' || b == '+' || b == '%' || b == '-' || b == '/' || b == '@'
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func isMentionBodyByte(b byte) bool {
	return isASCIIAlphaNum(b) || b == '-' || b == '_'
}

func isScopedPkgByte(b byte) bool {
	return isASCIIAlphaNum(b) || b == '.' || b == '_' || b == '-'
}

// SpillOptions 配置 Inline & Spill 溢出阈值与头尾摘要参数（0 值采用默认常量，负数直接报错）。
type SpillOptions struct {
	ThresholdBytes  int
	HeadLines       int
	TailLines       int
	MaxSummaryBytes int
}

// SpillPlan 描述对单条文本执行 Inline & Spill 规划后的纯函数计算结果。
type SpillPlan struct {
	Spilled       bool
	SHA256        string
	URI           string
	InlineText    string
	Summary       string
	OriginalBytes int
	TotalLines    int
}

// ShouldSpill 判定文本字节长度是否超过溢出阈值（thresholdBytes==0 时使用 4096 字节默认值）。
func ShouldSpill(text string, thresholdBytes int) (bool, error) {
	if thresholdBytes < 0 {
		return false, fmt.Errorf("%w: Spill 阈值不能为负数 (%d)", ErrInvalidArgument, thresholdBytes)
	}
	if thresholdBytes == 0 {
		thresholdBytes = DefaultSpillThresholdBytes
	}
	return len(text) > thresholdBytes, nil
}

// PlanInlineOrSpill 计算文本是否需要溢出至对象柜；需要溢出时生成 SHA-256 指针与头尾摘要。
func PlanInlineOrSpill(text string, opts SpillOptions) (SpillPlan, error) {
	spilled, err := ShouldSpill(text, opts.ThresholdBytes)
	if err != nil {
		return SpillPlan{}, err
	}
	if opts.HeadLines < 0 || opts.TailLines < 0 || opts.MaxSummaryBytes < 0 {
		return SpillPlan{}, fmt.Errorf("%w: Spill 摘要参数不能为负数", ErrInvalidArgument)
	}

	lines := splitNormalizedLines(text)
	plan := SpillPlan{
		Spilled:       spilled,
		OriginalBytes: len(text),
		TotalLines:    len(lines),
	}
	if !spilled {
		plan.InlineText = text
		return plan, nil
	}

	sum := sha256.Sum256([]byte(text))
	shaHex := hex.EncodeToString(sum[:])
	uri := ArtifactURI(shaHex)

	summary, err := BuildHeadTailSummary(text, opts.HeadLines, opts.TailLines, opts.MaxSummaryBytes)
	if err != nil {
		return SpillPlan{}, err
	}

	plan.SHA256 = shaHex
	plan.URI = uri
	plan.Summary = summary
	plan.InlineText = fmt.Sprintf("%s\n[spilled: %dB, %d lines -> %s]", summary, len(text), len(lines), uri)
	return plan, nil
}

// BuildHeadTailSummary 按头尾行数与最大字节数裁剪文本摘要，始终保证合法 UTF-8 边界。
func BuildHeadTailSummary(text string, headLines, tailLines, maxBytes int) (string, error) {
	if headLines < 0 || tailLines < 0 || maxBytes < 0 {
		return "", fmt.Errorf("%w: 头尾摘要参数不能为负数 (head=%d tail=%d maxBytes=%d)", ErrInvalidArgument, headLines, tailLines, maxBytes)
	}
	if headLines == 0 {
		headLines = DefaultSpillHeadLines
	}
	if tailLines == 0 {
		tailLines = DefaultSpillTailLines
	}
	if maxBytes == 0 {
		maxBytes = DefaultSpillSummaryMaxBytes
	}

	lines := splitNormalizedLines(text)
	var candidate string
	if len(lines) <= headLines+tailLines {
		candidate = strings.Join(lines, "\n")
	} else {
		omitted := len(lines) - headLines - tailLines
		headPart := strings.Join(lines[:headLines], "\n")
		tailPart := strings.Join(lines[len(lines)-tailLines:], "\n")
		candidate = fmt.Sprintf("%s\n... (omitted %d lines) ...\n%s", headPart, omitted, tailPart)
	}

	if len(candidate) <= maxBytes {
		return candidate, nil
	}
	return trimHeadTailUTF8(candidate, maxBytes), nil
}

func splitNormalizedLines(text string) []string {
	if text == "" {
		return nil
	}
	normalized := strings.ReplaceAll(text, "\r\n", "\n")
	normalized = strings.TrimSuffix(normalized, "\n")
	return strings.Split(normalized, "\n")
}

// trimHeadTailUTF8 将超长字符串在合法 UTF-8 字符边界上做头尾对称裁剪，保证结果长度 <= maxBytes。
func trimHeadTailUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	const marker = "\n... (truncated) ...\n"
	if maxBytes <= len(marker)+2 {
		return truncatePrefixUTF8(s, maxBytes)
	}
	budget := maxBytes - len(marker)
	headBudget := budget / 2
	tailBudget := budget - headBudget
	head := truncatePrefixUTF8(s, headBudget)
	tail := truncateSuffixUTF8(s, tailBudget)
	return head + marker + tail
}

func truncatePrefixUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func truncateSuffixUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}
