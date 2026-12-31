package launcher

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

var (
	requiredLoopbackNoProxy = []string{"127.0.0.1", "localhost", "::1"}
	herdrHostEnvKeys        = []string{"HC_TERMINAL_ID", "HC_TERMINAL_SOCKET", "HC_SCOPE"}
)

// HarnessEnvSpec 描述单个 Harness 的进程级环境变量隔离与代理覆写规则。
type HarnessEnvSpec struct {
	Set   map[string]string `json:"set,omitempty"`
	Unset []string          `json:"unset,omitempty"`
}

// LoadHarnessEnvFile 解析按 Harness 隔离环境变量的 JSON 配置文件（harnesses.json）。
// 路径为空或文件不存在时返回空 map 与 nil；文件存在但无法读取或 JSON 非法时明确报错。
func LoadHarnessEnvFile(path string) (map[string]HarnessEnvSpec, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return map[string]HarnessEnvSpec{}, nil
	}
	raw, err := os.ReadFile(trimmed)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]HarnessEnvSpec{}, nil
		}
		return nil, fmt.Errorf("读取 Harness 环境配置文件 %s 失败: %w", trimmed, err)
	}
	var parsed map[string]HarnessEnvSpec
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("解析 Harness 环境配置文件 %s 失败: %w", trimmed, err)
	}
	return cloneHarnessEnvMap(parsed), nil
}

func cloneHarnessEnvMap(src map[string]HarnessEnvSpec) map[string]HarnessEnvSpec {
	out := make(map[string]HarnessEnvSpec, len(src))
	for rawName, spec := range src {
		name := normalizeHarnessName(rawName)
		if name == "" {
			continue
		}
		var setCopy map[string]string
		if len(spec.Set) > 0 {
			setCopy = make(map[string]string, len(spec.Set))
			for k, v := range spec.Set {
				if key := strings.TrimSpace(k); key != "" {
					setCopy[key] = v
				}
			}
		}
		var unsetCopy []string
		for _, k := range spec.Unset {
			if key := strings.TrimSpace(k); key != "" {
				unsetCopy = append(unsetCopy, key)
			}
		}
		out[name] = HarnessEnvSpec{Set: setCopy, Unset: unsetCopy}
	}
	return out
}

// buildProcessEnv 基于 os.Environ() 组装子进程环境：
// 先剥离父终端 Herdr 专属环境变量（HC_TERMINAL_ID / HC_TERMINAL_SOCKET / HC_SCOPE），
// 再按优先级 base < globalExtra < customEnv < metaEnv < HarnessEnv(真正 delete Unset -> Set) < reqEnv 叠加，
// 并强制保障 NO_PROXY / no_proxy 包含 127.0.0.1,localhost,::1。
func buildProcessEnv(base []string, globalExtra, customEnv, metaEnv map[string]string, harnessSpec HarnessEnvSpec, reqEnv map[string]string) []string {
	if base == nil {
		base = os.Environ()
	}
	base = stripHerdrEnv(base)
	envMap := make(map[string]string, len(base)+16)
	for _, entry := range base {
		if k, v, ok := strings.Cut(entry, "="); ok && k != "" {
			envMap[k] = v
		}
	}
	apply := func(m map[string]string, unsetEmpty bool) {
		for rk, v := range m {
			if k := strings.TrimSpace(rk); k != "" {
				if unsetEmpty && v == "" {
					delete(envMap, k)
				} else {
					envMap[k] = v
				}
			}
		}
	}
	apply(globalExtra, false)
	apply(customEnv, false)
	apply(metaEnv, false)
	for _, rk := range harnessSpec.Unset {
		delete(envMap, strings.TrimSpace(rk))
	}
	apply(harnessSpec.Set, true)
	apply(reqEnv, true)
	for _, k := range []string{"NO_PROXY", "no_proxy"} {
		envMap[k] = mergeLoopbackNoProxy(envMap[k])
	}
	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k + "=" + envMap[k]
	}
	return out
}

func mergeLoopbackNoProxy(existing string) string {
	seen := make(map[string]struct{}, 8)
	var out []string
	for _, item := range append(strings.Split(existing, ","), requiredLoopbackNoProxy...) {
		if s := strings.TrimSpace(item); s != "" {
			low := strings.ToLower(s)
			if _, dup := seen[low]; !dup {
				seen[low] = struct{}{}
				out = append(out, s)
			}
		}
	}
	return strings.Join(out, ",")
}

// stripHerdrEnv 清理父终端 Herdr 专属环境变量，防止独立 MCP 模式下子 Worker 误认宿主终端或触发递归挂载。
func stripHerdrEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, entry := range env {
		k, _, ok := strings.Cut(entry, "=")
		if !ok || slices.Contains(herdrHostEnvKeys, k) {
			continue
		}
		out = append(out, entry)
	}
	return out
}

// stripAntigravityEnv 清理父进程 ANTIGRAVITY_* 环境变量，并剔除 PATH 中的 plugin_cli_shims 目录。
func stripAntigravityEnv(env []string) []string {
	sep := string(os.PathListSeparator)
	out := make([]string, 0, len(env))
	for _, entry := range env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok || strings.HasPrefix(k, "ANTIGRAVITY_") {
			continue
		}
		if k == "PATH" {
			var kept []string
			for _, seg := range strings.Split(v, sep) {
				if !strings.Contains(seg, "plugin_cli_shims") {
					kept = append(kept, seg)
				}
			}
			entry = "PATH=" + strings.Join(kept, sep)
		}
		out = append(out, entry)
	}
	return out
}

func lookupEnvValue(env []string, key string) string {
	prefix := key + "="
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			return strings.TrimSpace(entry[len(prefix):])
		}
	}
	return ""
}

func setEnvValue(env []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			out, replaced = append(out, prefix+value), true
		} else {
			out = append(out, entry)
		}
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}
