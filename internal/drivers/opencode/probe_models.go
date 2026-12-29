package opencode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.ModelCatalogProber = (*Driver)(nil)

// ProbeModels 探测节点上 opencode 可用模型与 variants 推理强度档位：
// 清洗 socks* 代理并隔离临时 XDG_CONFIG_HOME/OPENCODE_CONFIG_DIR（保留 XDG_DATA_HOME 认证与 XDG_CACHE_HOME 缓存），
// 若存在用户 opencode.json 则剔除 plugin 键后复制到临时配置目录以避开全局插件崩溃，随后跑 `opencode models --verbose`。
func (d *Driver) ProbeModels(ctx context.Context) (*nervv1alpha1.HarnessModelCatalog, error) {
	bin := d.defaultBinary
	if bin == "" {
		bin = DriverName
	}

	verDir, _ := os.MkdirTemp("", "nerv-oc-ver-*")
	if verDir != "" {
		defer os.RemoveAll(verDir)
	}
	verEnv := buildSanitizedOpenCodeProbeEnv(os.Environ(), verDir)
	binPath, ver, installed := shared.DetectBinaryVersionWithEnv(ctx, bin, verEnv, "--version")
	if !installed {
		return &nervv1alpha1.HarnessModelCatalog{
			Harness:   DriverName,
			Installed: false,
			Version:   "not-installed",
			ProbedAt:  timestamppb.Now(),
		}, nil
	}

	tmpCfgRoot, err := os.MkdirTemp("", "nerv-oc-models-*")
	if err != nil {
		return nil, fmt.Errorf("创建 opencode 模型探测临时目录失败: %w", err)
	}
	defer os.RemoveAll(tmpCfgRoot)

	ocCfgDir := filepath.Join(tmpCfgRoot, "opencode")
	if err := os.MkdirAll(ocCfgDir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 opencode 隔离配置目录失败: %w", err)
	}

	defaultModel := ""
	if srcCfg := locateUserOpenCodeConfig(); srcCfg != "" {
		defaultModel, _ = copySanitizedOpenCodeConfig(srcCfg, filepath.Join(ocCfgDir, "opencode.json"))
	}

	probeCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		probeCtx, cancel = context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
	}

	cmd := exec.CommandContext(probeCtx, binPath, "models", "--verbose")
	cmd.Env = buildOpenCodeModelProbeEnv(os.Environ(), tmpCfgRoot, ocCfgDir)
	cmd.Stderr = io.Discard
	cmd.WaitDelay = 2 * time.Second

	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("执行 opencode models --verbose 失败: %w", err)
	}

	models, err := parseOpenCodeModelsVerbose(out)
	if err != nil {
		return nil, err
	}

	return &nervv1alpha1.HarnessModelCatalog{
		Harness:      DriverName,
		Installed:    true,
		Version:      ver,
		DefaultModel: defaultModel,
		Models:       models,
		ProbedAt:     timestamppb.Now(),
	}, nil
}

// buildOpenCodeModelProbeEnv 清洗 socks* 代理并隔离配置目录，同时保留 XDG_DATA_HOME/XDG_CACHE_HOME 以复用认证与模型缓存。
func buildOpenCodeModelProbeEnv(base []string, xdgConfigHome, opencodeConfigDir string) []string {
	out := make([]string, 0, len(base)+2)
	for _, entry := range base {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if isUnsupportedSocksProxy(k, v) {
			continue
		}
		if k == "XDG_CONFIG_HOME" || k == "OPENCODE_CONFIG_DIR" {
			continue
		}
		out = append(out, entry)
	}
	out = append(out,
		"XDG_CONFIG_HOME="+xdgConfigHome,
		"OPENCODE_CONFIG_DIR="+opencodeConfigDir,
	)
	return out
}

func locateUserOpenCodeConfig() string {
	var candidates []string
	if dir := strings.TrimSpace(os.Getenv("OPENCODE_CONFIG_DIR")); dir != "" {
		candidates = append(candidates, filepath.Join(dir, "opencode.json"))
	}
	if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" {
		candidates = append(candidates, filepath.Join(xdg, "opencode", "opencode.json"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates, filepath.Join(home, ".config", "opencode", "opencode.json"))
	}
	for _, p := range candidates {
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			return p
		}
	}
	return ""
}

// copySanitizedOpenCodeConfig 复制用户 opencode.json 至临时隔离目录并剔除 plugin 键（防全局插件崩溃）；
// 仅返回顶层默认 model 名，绝不向调用方返回任何 provider 凭据。
func copySanitizedOpenCodeConfig(srcPath, dstPath string) (string, error) {
	raw, err := os.ReadFile(srcPath)
	if err != nil {
		return "", err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", err
	}
	delete(doc, "plugin")

	defaultModel := ""
	if m, ok := doc["model"].(string); ok {
		defaultModel = strings.TrimSpace(m)
	}

	cleaned, err := json.Marshal(doc)
	if err != nil {
		return defaultModel, err
	}
	return defaultModel, os.WriteFile(dstPath, cleaned, 0o600)
}

type ocVerboseModelItem struct {
	ID         string                     `json:"id"`
	ProviderID string                     `json:"providerID"`
	Name       string                     `json:"name"`
	Variants   map[string]json.RawMessage `json:"variants"`
}

// parseOpenCodeModelsVerbose 解析 `opencode models --verbose` 输出的 "<provider>/<model>\n{...}" 序列。
// 仅解码 id/providerID/name/variants，绝不接触 headers/options/api 字段。
func parseOpenCodeModelsVerbose(data []byte) ([]*nervv1alpha1.ModelOption, error) {
	var out []*nervv1alpha1.ModelOption
	pos := 0
	n := len(data)

	skipSpace := func() {
		for pos < n && (data[pos] == ' ' || data[pos] == '\t' || data[pos] == '\r' || data[pos] == '\n') {
			pos++
		}
	}

	for {
		skipSpace()
		if pos >= n {
			break
		}

		header := ""
		if data[pos] != '{' {
			end := bytes.IndexByte(data[pos:], '\n')
			if end < 0 {
				header = strings.TrimSpace(string(data[pos:]))
				pos = n
			} else {
				header = strings.TrimSpace(string(data[pos : pos+end]))
				pos += end + 1
			}
			skipSpace()
		}

		if pos < n && data[pos] == '{' {
			dec := json.NewDecoder(bytes.NewReader(data[pos:]))
			var item ocVerboseModelItem
			if err := dec.Decode(&item); err != nil {
				return nil, fmt.Errorf("解析 opencode models --verbose JSON 对象失败（header=%q）: %w", header, err)
			}
			pos += int(dec.InputOffset())

			provider := strings.TrimSpace(item.ProviderID)
			modelID := strings.TrimSpace(item.ID)
			fullID := header
			if !strings.Contains(fullID, "/") {
				switch {
				case provider != "" && modelID != "":
					fullID = provider + "/" + modelID
				case modelID != "":
					fullID = modelID
				}
			}
			if fullID == "" {
				continue
			}
			if provider == "" {
				if p, _, ok := strings.Cut(fullID, "/"); ok {
					provider = p
				}
			}
			display := strings.TrimSpace(item.Name)
			if display == "" {
				display = fullID
			}

			var variants []string
			for k := range item.Variants {
				if v := strings.TrimSpace(k); v != "" {
					variants = append(variants, v)
				}
			}

			out = append(out, &nervv1alpha1.ModelOption{
				Id:           fullID,
				DisplayName:  display,
				Provider:     provider,
				EffortLevels: shared.SortEffortLevels(variants),
			})
			continue
		}

		// 兼容无 JSON 块的纯行格式 "<provider>/<model>"
		if p, m, ok := strings.Cut(header, "/"); ok && p != "" && m != "" && !strings.ContainsAny(header, " \t") {
			out = append(out, &nervv1alpha1.ModelOption{
				Id:          header,
				DisplayName: header,
				Provider:    p,
			})
		}
	}

	return out, nil
}
