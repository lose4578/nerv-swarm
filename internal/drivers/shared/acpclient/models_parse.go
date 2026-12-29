package acpclient

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// agyEffortSuffixes 对应 agy models 与 ACP availableModels 中的标准推理强度后缀（长后缀优先防误截断）。
var agyEffortSuffixes = []string{"-xhigh", "-medium", "-high", "-low"}

// SplitModelEffortSuffix 将带推理强度后缀的模型 ID（如 "gemini-4-neon-xhigh"）拆分为基础模型 ID 与强度档位。
func SplitModelEffortSuffix(modelID string) (baseModel string, effort string, ok bool) {
	trimmed := strings.TrimSpace(modelID)
	lower := strings.ToLower(trimmed)
	for _, suffix := range agyEffortSuffixes {
		if strings.HasSuffix(lower, suffix) && len(trimmed) > len(suffix) {
			return trimmed[:len(trimmed)-len(suffix)], strings.TrimPrefix(suffix, "-"), true
		}
	}
	return trimmed, "", false
}

// ParseAgyModelsOutput 解析 `agy models` 非 TTY 制表符输出，将 -low/-medium/-high/-xhigh 后缀聚类为基础模型与精确 effort_levels。
func ParseAgyModelsOutput(raw []byte) []*nervv1alpha1.ModelOption {
	type cluster struct {
		opt     *nervv1alpha1.ModelOption
		efforts []string
	}
	var order []string
	clusters := make(map[string]*cluster)

	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		idPart, namePart, hasTab := strings.Cut(line, "\t")
		rawID := strings.TrimSpace(idPart)
		if rawID == "" {
			continue
		}
		displayName := strings.TrimSpace(namePart)
		if !hasTab || displayName == "" {
			displayName = rawID
		}

		baseID, effort, hasSuffix := SplitModelEffortSuffix(rawID)
		if hasSuffix {
			displayName = stripDisplayEffortSuffix(displayName)
		}

		c, exists := clusters[baseID]
		if !exists {
			c = &cluster{
				opt: &nervv1alpha1.ModelOption{
					Id:          baseID,
					DisplayName: displayName,
					Provider:    inferAgyModelProvider(baseID),
				},
			}
			clusters[baseID] = c
			order = append(order, baseID)
		}
		if hasSuffix && effort != "" {
			c.efforts = append(c.efforts, effort)
		}
	}

	out := make([]*nervv1alpha1.ModelOption, 0, len(order))
	for _, id := range order {
		c := clusters[id]
		c.opt.EffortLevels = shared.SortEffortLevels(c.efforts)
		out = append(out, c.opt)
	}
	return out
}

// ProbeAgyModels 执行 `agy models` 探测节点上 Antigravity/ACP(agy) 可用模型与推理强度目录。
func ProbeAgyModels(ctx context.Context, harnessName, binary string) (*nervv1alpha1.HarnessModelCatalog, error) {
	binPath, ver, installed := shared.DetectBinaryVersion(ctx, binary, "--version")
	if !installed {
		return &nervv1alpha1.HarnessModelCatalog{
			Harness:   harnessName,
			Installed: false,
			Version:   "not-installed",
			ProbedAt:  timestamppb.Now(),
		}, nil
	}

	probeCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		probeCtx, cancel = context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
	}

	cmd := exec.CommandContext(probeCtx, binPath, "models")
	cmd.Stderr = io.Discard
	cmd.WaitDelay = 2 * time.Second
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("执行 %s models 失败: %w", binary, err)
	}

	return &nervv1alpha1.HarnessModelCatalog{
		Harness:   harnessName,
		Installed: true,
		Version:   ver,
		Models:    ParseAgyModelsOutput(out),
		ProbedAt:  timestamppb.Now(),
	}, nil
}

func stripDisplayEffortSuffix(displayName string) string {
	trimmed := strings.TrimSpace(displayName)
	lower := strings.ToLower(trimmed)
	for _, s := range []string{" (xhigh)", " (medium)", " (high)", " (low)", " (extra)"} {
		if strings.HasSuffix(lower, s) && len(trimmed) > len(s) {
			return strings.TrimSpace(trimmed[:len(trimmed)-len(s)])
		}
	}
	return trimmed
}

func inferAgyModelProvider(modelID string) string {
	lower := strings.ToLower(modelID)
	switch {
	case strings.HasPrefix(lower, "gemini"):
		return "google"
	case strings.HasPrefix(lower, "claude"):
		return "anthropic"
	case strings.HasPrefix(lower, "gpt") || strings.HasPrefix(lower, "o1") || strings.HasPrefix(lower, "o3") || strings.HasPrefix(lower, "o4"):
		return "openai"
	default:
		return ""
	}
}
