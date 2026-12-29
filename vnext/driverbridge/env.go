package driverbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
)

// envUnsetKeysMarker 为传递给独立 nerv-swarm holder 的内部环境变量清理清单键；
// RunHolderCLI 会在拉起实际受管子进程前将其消费并从进程环境与 spec 中彻底移除。
const envUnsetKeysMarker = "NERV_BRIDGE_UNSET_ENV"

var requiredLoopbackNoProxy = []string{"127.0.0.1", "localhost", "::1"}

// HarnessEnvSpec 描述单个 Harness 的进程级环境变量隔离与代理覆写规则。
type HarnessEnvSpec struct {
	Set   map[string]string `json:"set,omitempty"`
	Unset []string          `json:"unset,omitempty"`
}

// LoadHarnessEnvFile 解析按 Harness 隔离环境变量的极简 JSON 配置文件。
// 文件路径为空或文件不存在时返回空 map 与 nil；文件存在但无法读取或 JSON 非法时明确报错。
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
		if len(spec.Unset) > 0 {
			unsetCopy = make([]string, 0, len(spec.Unset))
			for _, k := range spec.Unset {
				if key := strings.TrimSpace(k); key != "" {
					unsetCopy = append(unsetCopy, key)
				}
			}
		}
		out[name] = HarnessEnvSpec{
			Set:   setCopy,
			Unset: unsetCopy,
		}
	}
	return out
}

// composeSpawnEnv 按确定性优先级组装子进程环境变量：
// 全局 ExtraEnv < NERV 元数据 < HarnessEnv(Unset -> Set) < 单次 SpawnRequest.Env < 驱动内部 extra，
// 并强制合并回环 NO_PROXY / no_proxy，防止本地 MCP HTTP 握手被上游代理劫持。
func composeSpawnEnv(
	globalExtra map[string]string,
	metaEnv map[string]string,
	harnessSpec HarnessEnvSpec,
	reqEnv map[string]string,
	driverExtra map[string]string,
	emitUnsetMarker bool,
) map[string]string {
	env := make(map[string]string, len(globalExtra)+len(metaEnv)+len(harnessSpec.Set)+len(harnessSpec.Unset)+len(reqEnv)+len(driverExtra)+4)
	unsetSet := make(map[string]struct{}, len(harnessSpec.Unset))

	maps.Copy(env, globalExtra)
	maps.Copy(env, metaEnv)

	for _, rawKey := range harnessSpec.Unset {
		key := strings.TrimSpace(rawKey)
		if key == "" {
			continue
		}
		// 写入空值确保即使在进程内 holder 或 opencode 等仅追加覆盖路径下，也绝不继承父进程旧值；
		// 同时记入 unsetSet，由独立 nerv-swarm holder 在拉起子进程前真正 os.Unsetenv 移除该键。
		env[key] = ""
		unsetSet[key] = struct{}{}
	}

	for rawKey, val := range harnessSpec.Set {
		key := strings.TrimSpace(rawKey)
		if key == "" {
			continue
		}
		env[key] = val
		if val == "" {
			unsetSet[key] = struct{}{}
		} else {
			delete(unsetSet, key)
		}
	}

	for rawKey, val := range reqEnv {
		key := strings.TrimSpace(rawKey)
		if key == "" {
			continue
		}
		env[key] = val
		if val == "" {
			unsetSet[key] = struct{}{}
		} else {
			delete(unsetSet, key)
		}
	}

	for rawKey, val := range driverExtra {
		key := strings.TrimSpace(rawKey)
		if key == "" {
			continue
		}
		env[key] = val
		delete(unsetSet, key)
	}

	// 强制确保 NO_PROXY 与 no_proxy 包含 127.0.0.1,localhost,::1（即使配置尝试 unset 也必须保留回环直连）。
	for _, proxyKey := range []string{"NO_PROXY", "no_proxy"} {
		_, wasUnset := unsetSet[proxyKey]
		delete(unsetSet, proxyKey)
		var base string
		if val, exists := env[proxyKey]; exists {
			base = val
		} else if !wasUnset {
			base = os.Getenv(proxyKey)
		}
		env[proxyKey] = mergeLoopbackNoProxy(base)
	}

	if emitUnsetMarker && len(unsetSet) > 0 {
		keys := make([]string, 0, len(unsetSet))
		for k := range unsetSet {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		env[envUnsetKeysMarker] = strings.Join(keys, ",")
	}
	return env
}

func mergeLoopbackNoProxy(existing string) string {
	parts := strings.Split(existing, ",")
	seen := make(map[string]struct{}, len(parts)+len(requiredLoopbackNoProxy))
	out := make([]string, 0, len(parts)+len(requiredLoopbackNoProxy))
	for _, p := range parts {
		item := strings.TrimSpace(p)
		if item == "" {
			continue
		}
		lower := strings.ToLower(item)
		if _, dup := seen[lower]; dup {
			continue
		}
		seen[lower] = struct{}{}
		out = append(out, item)
	}
	for _, req := range requiredLoopbackNoProxy {
		lower := strings.ToLower(req)
		if _, exists := seen[lower]; exists {
			continue
		}
		seen[lower] = struct{}{}
		out = append(out, req)
	}
	return strings.Join(out, ",")
}
