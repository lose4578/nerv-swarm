package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.ModelCatalogProber = (*Driver)(nil)

// ProbeModels 探测节点上 codex 可用模型与推理强度目录：
// 1. 优先直读 ~/.codex/models_cache.json（过滤 visibility=="list"）并辅读 ~/.codex/config.toml 顶层默认模型与推理强度；
// 2. 缓存缺失或不可读时回退瞬启 `codex app-server --stdio` 调 `model/list(includeHidden=false)`；
// 严禁读取或泄露任何 API Key 或环境变量明文。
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

	var defaultModel, defaultEffort string
	var models []*nervv1alpha1.ModelOption

	if home, err := os.UserHomeDir(); err == nil && home != "" {
		codexDir := filepath.Join(home, ".codex")
		if cfgBytes, err := os.ReadFile(filepath.Join(codexDir, "config.toml")); err == nil {
			defaultModel, defaultEffort = parseCodexConfigDefaults(cfgBytes)
		}
		if cacheBytes, err := os.ReadFile(filepath.Join(codexDir, "models_cache.json")); err == nil {
			if parsed, pErr := parseCodexModelsCache(cacheBytes); pErr == nil && len(parsed) > 0 {
				models = parsed
			}
		}
	}

	if len(models) == 0 {
		rpcModels, rpcDefault, err := probeCodexModelsViaAppServer(ctx, binPath)
		if err != nil {
			return nil, err
		}
		models = rpcModels
		if defaultModel == "" {
			defaultModel = rpcDefault
		}
	}

	return &nervv1alpha1.HarnessModelCatalog{
		Harness:       DriverName,
		Installed:     true,
		Version:       ver,
		DefaultModel:  defaultModel,
		DefaultEffort: defaultEffort,
		Models:        models,
		ProbedAt:      timestamppb.Now(),
	}, nil
}

// parseCodexConfigDefaults 仅提取 ~/.codex/config.toml 顶层 model 与 model_reasoning_effort，
// 遇到任意 [table] 节立即停止，绝不触碰凭据或子表配置。
func parseCodexConfigDefaults(data []byte) (defaultModel, defaultEffort string) {
	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") {
			break
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key := strings.TrimSpace(k)
		if key != "model" && key != "model_reasoning_effort" {
			continue
		}
		val := parseTOMLStringValue(v)
		if key == "model" {
			defaultModel = val
		} else {
			defaultEffort = val
		}
	}
	return defaultModel, defaultEffort
}

func parseTOMLStringValue(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if s[0] == '"' {
		// 提取双引号字面量，忽略尾随注释
		escaped := false
		for i := 1; i < len(s); i++ {
			if escaped {
				escaped = false
				continue
			}
			if s[i] == '\\' {
				escaped = true
				continue
			}
			if s[i] == '"' {
				if u, err := strconv.Unquote(s[:i+1]); err == nil {
					return strings.TrimSpace(u)
				}
				return strings.TrimSpace(s[1:i])
			}
		}
		return strings.Trim(s, `"`)
	}
	if s[0] == '\'' {
		if end := strings.IndexByte(s[1:], '\''); end >= 0 {
			return strings.TrimSpace(s[1 : end+1])
		}
		return strings.Trim(s, `'`)
	}
	if idx := strings.IndexByte(s, '#'); idx >= 0 {
		s = s[:idx]
	}
	return strings.TrimSpace(s)
}

type codexModelsCacheDoc struct {
	Models []codexCacheModelItem `json:"models"`
}

type codexCacheModelItem struct {
	Slug                     string `json:"slug"`
	ID                       string `json:"id"`
	DisplayName              string `json:"display_name"`
	Visibility               string `json:"visibility"`
	DefaultReasoningLevel    string `json:"default_reasoning_level"`
	SupportedReasoningLevels []struct {
		Effort string `json:"effort"`
	} `json:"supported_reasoning_levels"`
}

// parseCodexModelsCache 解析 ~/.codex/models_cache.json，过滤 visibility=="list" 并提取各模型推理强度档位。
func parseCodexModelsCache(data []byte) ([]*nervv1alpha1.ModelOption, error) {
	var doc codexModelsCacheDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("解析 codex models_cache.json 失败: %w", err)
	}
	out := make([]*nervv1alpha1.ModelOption, 0, len(doc.Models))
	for _, m := range doc.Models {
		if !strings.EqualFold(strings.TrimSpace(m.Visibility), "list") {
			continue
		}
		id := strings.TrimSpace(m.Slug)
		if id == "" {
			id = strings.TrimSpace(m.ID)
		}
		if id == "" {
			continue
		}
		display := strings.TrimSpace(m.DisplayName)
		if display == "" {
			display = id
		}
		efforts := make([]string, 0, len(m.SupportedReasoningLevels))
		for _, lvl := range m.SupportedReasoningLevels {
			if e := strings.TrimSpace(lvl.Effort); e != "" {
				efforts = append(efforts, e)
			}
		}
		out = append(out, &nervv1alpha1.ModelOption{
			Id:            id,
			DisplayName:   display,
			Provider:      "openai",
			EffortLevels:  shared.SortEffortLevels(efforts),
			DefaultEffort: strings.TrimSpace(m.DefaultReasoningLevel),
		})
	}
	return out, nil
}

type codexModelListResult struct {
	Data []codexModelListItem `json:"data"`
}

type codexModelListItem struct {
	ID                        string `json:"id"`
	Model                     string `json:"model"`
	DisplayName               string `json:"displayName"`
	Hidden                    bool   `json:"hidden"`
	IsDefault                 bool   `json:"isDefault"`
	DefaultReasoningEffort    string `json:"defaultReasoningEffort"`
	SupportedReasoningEfforts []struct {
		ReasoningEffort string `json:"reasoningEffort"`
	} `json:"supportedReasoningEfforts"`
}

// parseCodexModelListResponse 解析 `codex app-server` 的 `model/list` JSON-RPC 响应。
func parseCodexModelListResponse(raw json.RawMessage) ([]*nervv1alpha1.ModelOption, string, error) {
	var res codexModelListResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, "", fmt.Errorf("解析 codex model/list 响应失败: %w", err)
	}
	out := make([]*nervv1alpha1.ModelOption, 0, len(res.Data))
	defaultModel := ""
	for _, item := range res.Data {
		if item.Hidden {
			continue
		}
		id := strings.TrimSpace(item.Model)
		if id == "" {
			id = strings.TrimSpace(item.ID)
		}
		if id == "" {
			continue
		}
		if item.IsDefault && defaultModel == "" {
			defaultModel = id
		}
		display := strings.TrimSpace(item.DisplayName)
		if display == "" {
			display = id
		}
		efforts := make([]string, 0, len(item.SupportedReasoningEfforts))
		for _, e := range item.SupportedReasoningEfforts {
			if lv := strings.TrimSpace(e.ReasoningEffort); lv != "" {
				efforts = append(efforts, lv)
			}
		}
		out = append(out, &nervv1alpha1.ModelOption{
			Id:            id,
			DisplayName:   display,
			Provider:      "openai",
			EffortLevels:  shared.SortEffortLevels(efforts),
			DefaultEffort: strings.TrimSpace(item.DefaultReasoningEffort),
		})
	}
	return out, defaultModel, nil
}

func probeCodexModelsViaAppServer(ctx context.Context, binPath string) ([]*nervv1alpha1.ModelOption, string, error) {
	probeCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		probeCtx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}

	cmd := exec.CommandContext(probeCtx, binPath, "app-server", "--stdio")
	cmd.Stderr = io.Discard
	cmd.WaitDelay = 2 * time.Second

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, "", fmt.Errorf("创建 codex stdin 管道失败: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", fmt.Errorf("创建 codex stdout 管道失败: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, "", fmt.Errorf("启动 codex app-server 探测模型失败: %w", err)
	}
	defer func() {
		_ = stdin.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}()

	frames := []string{
		`{"id":1,"method":"initialize","params":{"clientInfo":{"name":"nerv-model-probe","version":"0.1.0"}}}` + "\n",
		`{"method":"initialized"}` + "\n",
		`{"id":2,"method":"model/list","params":{"includeHidden":false}}` + "\n",
	}
	for _, f := range frames {
		if _, err := io.WriteString(stdin, f); err != nil {
			return nil, "", fmt.Errorf("向 codex app-server 写入探测请求失败: %w", err)
		}
	}

	fr := shared.NewFrameReader(stdout, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
	for {
		raw, err := fr.NextFrame()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, "", fmt.Errorf("codex app-server 在返回 model/list 前关闭")
			}
			return nil, "", fmt.Errorf("读取 codex app-server 输出失败: %w", err)
		}
		var env rpcEnvelope
		if json.Unmarshal(raw, &env) != nil {
			continue
		}
		if canonicalJSONID(env.ID) != "2" {
			continue
		}
		if env.Error != nil {
			return nil, "", fmt.Errorf("codex model/list 返回错误: %s", env.Error.Error())
		}
		return parseCodexModelListResponse(env.Result)
	}
}
