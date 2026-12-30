package core

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
)

// EnvModelPricingJSON 允许通过环境变量传入 JSON 覆写或补充模型单价表（单位：USD / 1M tokens）。
// 格式示例：{"custom-model":{"input_per_mtok":2.0,"output_per_mtok":8.0,"cache_read_per_mtok":0.2,"cache_write_per_mtok":2.5}}
const EnvModelPricingJSON = "NERV_MODEL_PRICING_JSON"

// ModelPricing 描述单个模型的百万 Token 单价（单位：USD / 1M tokens）。
type ModelPricing struct {
	InputPerMTok      float64 `json:"input_per_mtok"`
	OutputPerMTok     float64 `json:"output_per_mtok"`
	CacheReadPerMTok  float64 `json:"cache_read_per_mtok,omitempty"`
	CacheWritePerMTok float64 `json:"cache_write_per_mtok,omitempty"`
}

func (p ModelPricing) valid() bool {
	for _, v := range []float64{p.InputPerMTok, p.OutputPerMTok, p.CacheReadPerMTok, p.CacheWritePerMTok} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return false
		}
	}
	return true
}

// builtinModelPricing 内置常见主流模型单价表（键统一为小写规范名）。
var builtinModelPricing = map[string]ModelPricing{
	// Anthropic Claude 4.x / 3.x
	"claude-opus-4-6":   {InputPerMTok: 5.00, OutputPerMTok: 25.00, CacheReadPerMTok: 0.50, CacheWritePerMTok: 6.25},
	"claude-opus-4-5":   {InputPerMTok: 5.00, OutputPerMTok: 25.00, CacheReadPerMTok: 0.50, CacheWritePerMTok: 6.25},
	"claude-opus-4-1":   {InputPerMTok: 15.00, OutputPerMTok: 75.00, CacheReadPerMTok: 1.50, CacheWritePerMTok: 18.75},
	"claude-opus-4":     {InputPerMTok: 15.00, OutputPerMTok: 75.00, CacheReadPerMTok: 1.50, CacheWritePerMTok: 18.75},
	"claude-sonnet-4-6": {InputPerMTok: 3.00, OutputPerMTok: 15.00, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
	"claude-sonnet-4-5": {InputPerMTok: 3.00, OutputPerMTok: 15.00, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
	"claude-sonnet-4":   {InputPerMTok: 3.00, OutputPerMTok: 15.00, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
	"claude-3-7-sonnet": {InputPerMTok: 3.00, OutputPerMTok: 15.00, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
	"claude-3-5-sonnet": {InputPerMTok: 3.00, OutputPerMTok: 15.00, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
	"claude-haiku-4-5":  {InputPerMTok: 1.00, OutputPerMTok: 5.00, CacheReadPerMTok: 0.10, CacheWritePerMTok: 1.25},
	"claude-haiku-4":    {InputPerMTok: 1.00, OutputPerMTok: 5.00, CacheReadPerMTok: 0.10, CacheWritePerMTok: 1.25},
	"claude-3-5-haiku":  {InputPerMTok: 0.80, OutputPerMTok: 4.00, CacheReadPerMTok: 0.08, CacheWritePerMTok: 1.00},

	// OpenAI GPT-5 / Codex / GPT-4 / o-series
	"gpt-5.4":       {InputPerMTok: 2.50, OutputPerMTok: 15.00, CacheReadPerMTok: 0.25},
	"gpt-5.3-codex": {InputPerMTok: 1.75, OutputPerMTok: 14.00, CacheReadPerMTok: 0.175},
	"gpt-5.2-codex": {InputPerMTok: 1.75, OutputPerMTok: 14.00, CacheReadPerMTok: 0.175},
	"gpt-5.2":       {InputPerMTok: 1.75, OutputPerMTok: 14.00, CacheReadPerMTok: 0.175},
	"gpt-5.1-codex": {InputPerMTok: 1.25, OutputPerMTok: 10.00, CacheReadPerMTok: 0.125},
	"gpt-5.1":       {InputPerMTok: 1.25, OutputPerMTok: 10.00, CacheReadPerMTok: 0.125},
	"gpt-5-codex":   {InputPerMTok: 1.25, OutputPerMTok: 10.00, CacheReadPerMTok: 0.125},
	"gpt-5":         {InputPerMTok: 1.25, OutputPerMTok: 10.00, CacheReadPerMTok: 0.125},
	"gpt-5-mini":    {InputPerMTok: 0.25, OutputPerMTok: 2.00, CacheReadPerMTok: 0.025},
	"gpt-5-nano":    {InputPerMTok: 0.05, OutputPerMTok: 0.40, CacheReadPerMTok: 0.005},
	"gpt-4.1":       {InputPerMTok: 2.00, OutputPerMTok: 8.00, CacheReadPerMTok: 0.50},
	"gpt-4.1-mini":  {InputPerMTok: 0.40, OutputPerMTok: 1.60, CacheReadPerMTok: 0.10},
	"gpt-4.1-nano":  {InputPerMTok: 0.10, OutputPerMTok: 0.40, CacheReadPerMTok: 0.025},
	"gpt-4o":        {InputPerMTok: 2.50, OutputPerMTok: 10.00, CacheReadPerMTok: 1.25},
	"gpt-4o-mini":   {InputPerMTok: 0.15, OutputPerMTok: 0.60, CacheReadPerMTok: 0.075},
	"o3":            {InputPerMTok: 2.00, OutputPerMTok: 8.00, CacheReadPerMTok: 0.50},
	"o3-mini":       {InputPerMTok: 1.10, OutputPerMTok: 4.40, CacheReadPerMTok: 0.275},
	"o4-mini":       {InputPerMTok: 1.10, OutputPerMTok: 4.40, CacheReadPerMTok: 0.275},

	// Google Gemini
	"gemini-3-pro-preview":   {InputPerMTok: 2.00, OutputPerMTok: 12.00, CacheReadPerMTok: 0.20},
	"gemini-3-pro":           {InputPerMTok: 2.00, OutputPerMTok: 12.00, CacheReadPerMTok: 0.20},
	"gemini-3-flash-preview": {InputPerMTok: 0.50, OutputPerMTok: 3.00, CacheReadPerMTok: 0.05},
	"gemini-3-flash":         {InputPerMTok: 0.50, OutputPerMTok: 3.00, CacheReadPerMTok: 0.05},
	"gemini-2.5-pro":         {InputPerMTok: 1.25, OutputPerMTok: 10.00, CacheReadPerMTok: 0.3125},
	"gemini-2.5-flash":       {InputPerMTok: 0.30, OutputPerMTok: 2.50, CacheReadPerMTok: 0.075},
	"gemini-2.5-flash-lite":  {InputPerMTok: 0.10, OutputPerMTok: 0.40, CacheReadPerMTok: 0.025},
	"gemini-2.0-flash":       {InputPerMTok: 0.10, OutputPerMTok: 0.40, CacheReadPerMTok: 0.025},
}

var pricingOverrideCache struct {
	mu     sync.RWMutex
	raw    string
	loaded bool
	table  map[string]ModelPricing
}

// ParseModelPricingJSON 解析并严格校验 JSON 格式的模型单价覆写表。
func ParseModelPricingJSON(raw string) (map[string]ModelPricing, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var decoded map[string]ModelPricing
	if err := json.Unmarshal([]byte(trimmed), &decoded); err != nil {
		return nil, fmt.Errorf("%w: 解析模型单价表 JSON 失败: %v", ErrInvalidArgument, err)
	}
	out := make(map[string]ModelPricing, len(decoded))
	for name, p := range decoded {
		key := strings.ToLower(strings.TrimSpace(name))
		if key == "" {
			return nil, fmt.Errorf("%w: 模型单价表包含空模型名", ErrInvalidArgument)
		}
		if !p.valid() {
			return nil, fmt.Errorf("%w: 模型 %q 的单价包含非法负值或非有限数", ErrInvalidArgument, name)
		}
		out[key] = p
	}
	return out, nil
}

func currentPricingOverrides() map[string]ModelPricing {
	raw := strings.TrimSpace(os.Getenv(EnvModelPricingJSON))
	pricingOverrideCache.mu.RLock()
	if pricingOverrideCache.loaded && pricingOverrideCache.raw == raw {
		tbl := pricingOverrideCache.table
		pricingOverrideCache.mu.RUnlock()
		return tbl
	}
	pricingOverrideCache.mu.RUnlock()

	parsed, err := ParseModelPricingJSON(raw)
	if err != nil {
		parsed = nil
	}

	pricingOverrideCache.mu.Lock()
	pricingOverrideCache.raw = raw
	pricingOverrideCache.loaded = true
	pricingOverrideCache.table = parsed
	pricingOverrideCache.mu.Unlock()
	return parsed
}

// LookupModelPricing 按规范模型名查找单价；优先命中环境变量 JSON 覆写表，其次内置表；
// 未知模型严格返回 (ModelPricing{}, false)，绝不猜测或回退默认单价。
func LookupModelPricing(model string) (ModelPricing, bool) {
	candidates := canonicalModelCandidates(model)
	if len(candidates) == 0 {
		return ModelPricing{}, false
	}
	if overrides := currentPricingOverrides(); len(overrides) > 0 {
		for _, k := range candidates {
			if p, ok := overrides[k]; ok {
				return p, true
			}
		}
	}
	for _, k := range candidates {
		if p, ok := builtinModelPricing[k]; ok {
			return p, true
		}
	}
	return ModelPricing{}, false
}

// EstimateCost 根据模型单价表与四分项 Token 数量计算估算费用（USD）。
// 仅对单价表明确命中的已知模型返回 (cost, true)；未知模型或非法负 Token 严格返回 (0, false)，绝不伪造费用。
func EstimateCost(model string, billableIn, billableOut, cacheRead, cacheWrite int64) (float64, bool) {
	if billableIn < 0 || billableOut < 0 || cacheRead < 0 || cacheWrite < 0 {
		return 0, false
	}
	p, ok := LookupModelPricing(model)
	if !ok {
		return 0, false
	}
	cost := (float64(billableIn)*p.InputPerMTok +
		float64(billableOut)*p.OutputPerMTok +
		float64(cacheRead)*p.CacheReadPerMTok +
		float64(cacheWrite)*p.CacheWritePerMTok) / 1_000_000.0
	if math.IsNaN(cost) || math.IsInf(cost, 0) || cost < 0 {
		return 0, false
	}
	return cost, true
}

func canonicalModelCandidates(raw string) []string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return nil
	}
	seen := make(map[string]struct{}, 6)
	out := make([]string, 0, 6)
	add := func(k string) {
		k = strings.TrimSpace(k)
		if k == "" {
			return
		}
		if _, ok := seen[k]; ok {
			return
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}

	add(s)
	// 剥离供应商前缀（如 anthropic/claude-sonnet-4-6、openai/gpt-5.4）
	if idx := strings.LastIndex(s, "/"); idx >= 0 && idx+1 < len(s) {
		s = s[idx+1:]
		add(s)
	}
	// 剥离常见推理强度后缀（如 -xhigh / -high / -medium / -low / -max）
	strippedEffort := stripEffortSuffix(s)
	add(strippedEffort)

	// 剥离版本日期快照后缀（如 -20250514 或 -2025-08-07）
	for _, base := range []string{s, strippedEffort} {
		if noDate := stripDateSuffix(base); noDate != base {
			add(noDate)
			add(stripEffortSuffix(noDate))
		}
	}

	// 兼容 Claude 点号版本号写法（claude-sonnet-4.6 -> claude-sonnet-4-6）
	for _, existing := range append([]string(nil), out...) {
		if strings.HasPrefix(existing, "claude-") && strings.Contains(existing, ".") {
			add(strings.ReplaceAll(existing, ".", "-"))
		}
	}
	return out
}

func stripEffortSuffix(model string) string {
	for _, suf := range []string{"-xhigh", "-high", "-medium", "-low", "-max"} {
		if strings.HasSuffix(model, suf) && len(model) > len(suf) {
			return strings.TrimSuffix(model, suf)
		}
	}
	return model
}

func stripDateSuffix(model string) string {
	// 匹配 -YYYYMMDD（9 字符）
	if len(model) > 9 && model[len(model)-9] == '-' && isAllDigits(model[len(model)-8:]) {
		return model[:len(model)-9]
	}
	// 匹配 -YYYY-MM-DD（11 字符）
	if len(model) > 11 && model[len(model)-11] == '-' &&
		model[len(model)-6] == '-' && model[len(model)-3] == '-' &&
		isAllDigits(model[len(model)-10:len(model)-6]) &&
		isAllDigits(model[len(model)-5:len(model)-3]) &&
		isAllDigits(model[len(model)-2:]) {
		return model[:len(model)-11]
	}
	return model
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
