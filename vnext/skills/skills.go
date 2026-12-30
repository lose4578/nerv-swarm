// Package skills 承载 NERV vNext 唯一的 Skill 与角色卡单一真源（纯 Go 标准库 + go:embed，零外部依赖）。
// 统一管理 L2 主控心法（nerv-core）、L3 角色卡（worker / arbiter）与 L4 按需指南（debate / pool）。
package skills

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

const (
	// BaselineRev 为 nerv-swarm Skill 基线的规范修订号，任何规范正文变更须递增。
	BaselineRev = 4

	// L2 / L3 / L4 严格篇幅与 Token 估算硬预算（由 CI 单测死守，防止 Prompt 膨胀）。
	MinCoreLines      = 110
	MaxCoreLines      = 160
	MaxCoreTokens     = 2200
	MinWorkerLines    = 18
	MaxWorkerLines    = 25
	MinArbiterLines   = 20
	MaxArbiterLines   = 28
	MaxRoleCardTokens = 500
	MaxGuideLines     = 45
	MaxGuideTokens    = 950
)

//go:embed nerv-core.md
var nervCoreMD string

//go:embed worker.md
var workerMD string

//go:embed arbiter.md
var arbiterMD string

//go:embed debate.md
var debateMD string

//go:embed pool.md
var poolMD string

var orderedNames = []string{
	"arbiter",
	"debate",
	"nerv-core",
	"pool",
	"worker",
}

var guideNames = []string{
	"debate",
	"pool",
}

var registry = map[string]string{
	"nerv-core": nervCoreMD,
	"worker":    workerMD,
	"arbiter":   arbiterMD,
	"debate":    debateMD,
	"pool":      poolMD,
}

var guideRegistry = map[string]string{
	"guide://debate": debateMD,
	"guide://pool":   poolMD,
}

var cachedDigest = computeBaselineDigest()

// Get 按名称（"nerv-core"、"worker"、"arbiter"、"debate"、"pool"）或指南 URI（"guide://debate"、"guide://pool"）
// 读取内嵌 Markdown 正文。
func Get(name string) (string, bool) {
	key := strings.TrimSpace(name)
	if content, ok := registry[key]; ok {
		return content, true
	}
	if content, ok := guideRegistry[key]; ok {
		return content, true
	}
	return "", false
}

// Names 返回所有内置 Skill 资产的规范名称列表（字典序，防御性拷贝）。
func Names() []string {
	return slices.Clone(orderedNames)
}

// GuideNames 返回全部 L4 按需指南的规范名称列表（防御性拷贝）。
func GuideNames() []string {
	return slices.Clone(guideNames)
}

// BaselineDigest 返回覆盖 BaselineRev 与全部内嵌 Skill 正文的确定性 SHA-256 十六进制摘要。
func BaselineDigest() string {
	return cachedDigest
}

// EstimateTokens 对中英混排 Markdown 做保守 Token 估算：
// 每个非 ASCII 符文（含中文与全角符号）按 1.0 token 计，每个 ASCII 字符按 0.3 token 计并向上取整。
func EstimateTokens(s string) int {
	if s == "" {
		return 0
	}
	nonASCII := 0
	ascii := 0
	for _, r := range s {
		if r <= 0x7f {
			ascii++
		} else {
			nonASCII++
		}
	}
	return nonASCII + (ascii*3+9)/10
}

func computeBaselineDigest() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "baseline_rev=%d\n", BaselineRev)
	for _, name := range orderedNames {
		content := registry[name]
		_, _ = fmt.Fprintf(h, "name=%s\nlen=%d\n%s\x00", name, len(content), content)
	}
	return hex.EncodeToString(h.Sum(nil))
}
