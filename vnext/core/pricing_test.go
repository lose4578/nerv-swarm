package core

import (
	"errors"
	"math"
	"testing"
)

func almostEqualFloat(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

// TestEstimateCostBuiltinAndNormalization 验证主流模型内置单价、缓存四分项计费、
// 供应商前缀/日期快照/强度后缀归一化，以及未知模型与非法负值严格返回 (0, false)。
func TestEstimateCostBuiltinAndNormalization(t *testing.T) {
	// 1. Claude Sonnet 4.6：非缓存输入 100k ($0.30) + 输出 20k ($0.30) + 缓存读 500k ($0.15) + 缓存写 40k ($0.15) = $0.90
	cost, ok := EstimateCost("claude-sonnet-4-6", 100_000, 20_000, 500_000, 40_000)
	if !ok || !almostEqualFloat(cost, 0.90, 1e-9) {
		t.Fatalf("claude-sonnet-4-6 费用计算异常: cost=%v ok=%v want=0.90", cost, ok)
	}

	// 2. 兼容供应商前缀、日期后缀、点号版本号与强度后缀
	for _, variant := range []string{
		"anthropic/claude-sonnet-4-6",
		"claude-sonnet-4-6-20260215",
		"claude-sonnet-4.6",
		"claude-sonnet-4-6-high",
	} {
		vCost, vOK := EstimateCost(variant, 1_000_000, 0, 0, 0)
		if !vOK || !almostEqualFloat(vCost, 3.00, 1e-9) {
			t.Fatalf("变体模型 %q 归一化失败: cost=%v ok=%v", variant, vCost, vOK)
		}
	}

	// 3. OpenAI GPT-5.4（含日期快照与缓存读）
	gptCost, ok := EstimateCost("openai/gpt-5.4-2026-03-01", 1_000_000, 500_000, 2_000_000, 0)
	// 2.50 + 7.50 + 0.50 = 10.50
	if !ok || !almostEqualFloat(gptCost, 10.50, 1e-9) {
		t.Fatalf("gpt-5.4 费用计算异常: cost=%v ok=%v want=10.50", gptCost, ok)
	}

	// 4. Google Gemini 2.5 Pro
	gemCost, ok := EstimateCost("gemini-2.5-pro", 1_000_000, 1_000_000, 0, 0)
	if !ok || !almostEqualFloat(gemCost, 11.25, 1e-9) {
		t.Fatalf("gemini-2.5-pro 费用计算异常: cost=%v ok=%v want=11.25", gemCost, ok)
	}

	// 5. 未知模型与空模型严格返回 (0, false)，绝不估算伪造美元成本
	for _, unknown := range []string{"", "   ", "my-private-local-llm-70b", "claude-unknown-99", "gpt-999"} {
		if uCost, uOK := EstimateCost(unknown, 100_000, 10_000, 50_000, 0); uOK || uCost != 0 {
			t.Fatalf("未知模型 %q 必须返回 (0, false)，实际 (%v, %v)", unknown, uCost, uOK)
		}
	}

	// 6. 非法负 Token 直接返回 (0, false)
	if c, ok := EstimateCost("claude-sonnet-4-6", -1, 10, 0, 0); ok || c != 0 {
		t.Fatalf("负数 Token 必须返回 (0, false)，实际 (%v, %v)", c, ok)
	}
}

// TestEstimateCostEnvJSONOverride 验证通过 NERV_MODEL_PRICING_JSON 覆写内置单价与新增自定义模型单价。
func TestEstimateCostEnvJSONOverride(t *testing.T) {
	t.Setenv(EnvModelPricingJSON, `{
		"my-custom-model": {"input_per_mtok": 4.0, "output_per_mtok": 12.0, "cache_read_per_mtok": 0.4, "cache_write_per_mtok": 5.0},
		"claude-sonnet-4-6": {"input_per_mtok": 9.0, "output_per_mtok": 30.0, "cache_read_per_mtok": 0.9, "cache_write_per_mtok": 10.0}
	}`)

	// 自定义模型命中覆写表
	c1, ok := EstimateCost("my-custom-model", 500_000, 250_000, 1_000_000, 200_000)
	// 2.0 + 3.0 + 0.4 + 1.0 = 6.4
	if !ok || !almostEqualFloat(c1, 6.4, 1e-9) {
		t.Fatalf("自定义覆写模型计算异常: cost=%v ok=%v want=6.4", c1, ok)
	}

	// 覆写内置模型优先于内置默认表
	c2, ok := EstimateCost("claude-sonnet-4-6", 1_000_000, 0, 0, 0)
	if !ok || !almostEqualFloat(c2, 9.0, 1e-9) {
		t.Fatalf("覆写内置模型未生效: cost=%v ok=%v want=9.0", c2, ok)
	}

	// 非法 JSON 校验报错且不崩溃
	if _, err := ParseModelPricingJSON(`{bad json}`); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("非法 JSON 应返回 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := ParseModelPricingJSON(`{"bad":{"input_per_mtok":-1}}`); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("负数单价应返回 ErrInvalidArgument，实际: %v", err)
	}

	// 环境变量为非法 JSON 时忽略覆写，仍可回退内置表且未知模型保持 (0, false)
	t.Setenv(EnvModelPricingJSON, `{invalid`)
	if c3, ok := EstimateCost("claude-sonnet-4-6", 1_000_000, 0, 0, 0); !ok || !almostEqualFloat(c3, 3.0, 1e-9) {
		t.Fatalf("非法覆写 JSON 时应安全回退内置单价: cost=%v ok=%v", c3, ok)
	}
	if c4, ok := EstimateCost("my-custom-model", 1000, 1000, 0, 0); ok || c4 != 0 {
		t.Fatalf("非法覆写 JSON 时未知模型仍应返回 (0, false): cost=%v ok=%v", c4, ok)
	}
}

func TestComputeUsageCoverage(t *testing.T) {
	if got := ComputeUsageCoverage(0, 0); got != UsageCoverageNone {
		t.Fatalf("0 回合应为 none，实际 %q", got)
	}
	if got := ComputeUsageCoverage(3, 0); got != UsageCoverageNone {
		t.Fatalf("0 上报应为 none，实际 %q", got)
	}
	if got := ComputeUsageCoverage(3, 2); got != UsageCoveragePartial {
		t.Fatalf("部分上报应为 partial，实际 %q", got)
	}
	if got := ComputeUsageCoverage(3, 3); got != UsageCoverageFull {
		t.Fatalf("全部上报应为 full，实际 %q", got)
	}
}
