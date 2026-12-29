package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.ModelCatalogProber = (*Driver)(nil)

// claudeSettingsDefaults 严格限定仅解码 model/effortLevel/modelSettings，绝不解码或接触 settings.json 中的 env 字段。
type claudeSettingsDefaults struct {
	Model         string `json:"model"`
	EffortLevel   string `json:"effortLevel"`
	ModelSettings map[string]struct {
		EffortLevel string `json:"effortLevel"`
	} `json:"modelSettings"`
}

type claudeInitModelsEnvelope struct {
	Models []claudeInitModelItem `json:"models"`
}

type claudeInitModelItem struct {
	Value                 string   `json:"value"`
	ResolvedModel         string   `json:"resolvedModel"`
	DisplayName           string   `json:"displayName"`
	SupportsEffort        bool     `json:"supportsEffort"`
	SupportedEffortLevels []string `json:"supportedEffortLevels"`
}

// ProbeModels 探测节点上 claude 可用模型与推理强度目录：
// 瞬启 `claude -p --input-format stream-json --output-format stream-json --verbose --permission-prompt-tool stdio --safe-mode`，
// 发送 1 帧 control_request(subtype="initialize") 读取 response.models[] 后即退出，
// 并辅读 ~/.claude/settings.json 的 model/effortLevel/modelSettings（绝不读取 env）。
func (d *Driver) ProbeModels(ctx context.Context) (*nervv1alpha1.HarnessModelCatalog, error) {
	bin := d.binary
	if bin == "" {
		bin = DriverName
	}
	binPath, ver, installed := shared.DetectBinaryVersion(ctx, bin, "--version")
	if !installed {
		return &nervv1alpha1.HarnessModelCatalog{
			Harness:   DriverName,
			Installed: false,
			Version:   "not-installed",
			ProbedAt:  timestamppb.Now(),
		}, nil
	}

	settings := readClaudeSettingsDefaults()

	rawResp, err := probeClaudeInitModels(ctx, binPath)
	if err != nil {
		return nil, err
	}

	models, err := parseClaudeInitModels(rawResp, settings)
	if err != nil {
		return nil, err
	}

	defaultModel := strings.TrimSpace(settings.Model)
	if defaultModel == "" {
		for _, m := range models {
			if m.GetId() == "default" {
				defaultModel = "default"
				break
			}
		}
	}

	return &nervv1alpha1.HarnessModelCatalog{
		Harness:       DriverName,
		Installed:     true,
		Version:       ver,
		DefaultModel:  defaultModel,
		DefaultEffort: strings.TrimSpace(settings.EffortLevel),
		Models:        models,
		ProbedAt:      timestamppb.Now(),
	}, nil
}

func readClaudeSettingsDefaults() claudeSettingsDefaults {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return claudeSettingsDefaults{}
	}
	data, err := os.ReadFile(filepath.Join(home, ".claude", "settings.json"))
	if err != nil {
		return claudeSettingsDefaults{}
	}
	return parseClaudeSettingsDefaults(data)
}

func parseClaudeSettingsDefaults(data []byte) claudeSettingsDefaults {
	var cfg claudeSettingsDefaults
	_ = json.Unmarshal(data, &cfg)
	return cfg
}

func parseClaudeInitModels(raw json.RawMessage, settings claudeSettingsDefaults) ([]*nervv1alpha1.ModelOption, error) {
	var env claudeInitModelsEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("解析 claude initialize response.models 失败: %w", err)
	}
	out := make([]*nervv1alpha1.ModelOption, 0, len(env.Models))
	for _, item := range env.Models {
		id := strings.TrimSpace(item.Value)
		if id == "" {
			id = strings.TrimSpace(item.ResolvedModel)
		}
		if id == "" {
			continue
		}
		display := strings.TrimSpace(item.DisplayName)
		resolved := strings.TrimSpace(item.ResolvedModel)
		switch {
		case display == "":
			display = id
		case resolved != "" && !strings.Contains(strings.ToLower(display), strings.ToLower(resolved)):
			display = fmt.Sprintf("%s (%s)", display, resolved)
		}

		var efforts []string
		if len(item.SupportedEffortLevels) > 0 {
			efforts = shared.SortEffortLevels(item.SupportedEffortLevels)
		}

		defEffort := strings.TrimSpace(settings.EffortLevel)
		if resolved != "" {
			if ms, ok := settings.ModelSettings[resolved]; ok && strings.TrimSpace(ms.EffortLevel) != "" {
				defEffort = strings.TrimSpace(ms.EffortLevel)
			}
		}
		if ms, ok := settings.ModelSettings[id]; ok && strings.TrimSpace(ms.EffortLevel) != "" {
			defEffort = strings.TrimSpace(ms.EffortLevel)
		}

		out = append(out, &nervv1alpha1.ModelOption{
			Id:            id,
			DisplayName:   display,
			Provider:      "anthropic",
			EffortLevels:  efforts,
			DefaultEffort: defEffort,
		})
	}
	return out, nil
}

func probeClaudeInitModels(ctx context.Context, binPath string) (json.RawMessage, error) {
	probeCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		probeCtx, cancel = context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
	}

	cmd := exec.CommandContext(probeCtx, binPath,
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--permission-prompt-tool", "stdio",
		"--safe-mode",
	)
	cmd.Stderr = io.Discard
	cmd.WaitDelay = 2 * time.Second

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("创建 claude stdin 管道失败: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("创建 claude stdout 管道失败: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("启动 claude 探测模型失败: %w", err)
	}
	defer func() {
		_ = stdin.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}()

	const reqID = "probe-init-1"
	reqFrame := `{"type":"control_request","request_id":"` + reqID + `","request":{"subtype":"initialize"}}` + "\n"
	if _, err := io.WriteString(stdin, reqFrame); err != nil {
		return nil, fmt.Errorf("写入 claude initialize 探测帧失败: %w", err)
	}

	fr := shared.NewFrameReader(stdout, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
	for {
		raw, err := fr.NextFrame()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("claude 在返回 initialize control_response 前关闭")
			}
			return nil, fmt.Errorf("读取 claude 输出帧失败: %w", err)
		}
		var sf streamFrame
		if json.Unmarshal(raw, &sf) != nil || sf.Type != "control_response" {
			continue
		}
		var body controlResponseBody
		if json.Unmarshal(sf.Response, &body) != nil || body.RequestID != reqID {
			continue
		}
		if body.Subtype != "success" {
			return nil, fmt.Errorf("claude initialize 探测被拒绝 (subtype=%s): %s", body.Subtype, body.Error)
		}
		return body.Response, nil
	}
}
