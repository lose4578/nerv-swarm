package shared

import (
	"slices"
	"strings"

	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
)

// PermissionModeName 将 PermissionMode 枚举转为稳定的环境变量/协议小写标识；UNSPECIFIED 返回空串以保持驱动原行为。
func PermissionModeName(mode nervv1alpha1.PermissionMode) string {
	switch mode {
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY:
		return "read_only"
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK:
		return "ask"
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE:
		return "auto_workspace"
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO:
		return "full_auto"
	default:
		return ""
	}
}

var effortRank = map[string]int{
	"none":       0,
	"minimal":    1,
	"low":        2,
	"medium":     3,
	"high":       4,
	"xhigh":      5,
	"max":        6,
	"ultra":      7,
	"persistent": 8,
}

// SortEffortLevels 去重并按推理强度由低到高稳定排序（未知档位按字典序排在已知档位之后）。
func SortEffortLevels(levels []string) []string {
	if len(levels) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(levels))
	out := make([]string, 0, len(levels))
	for _, raw := range levels {
		lvl := strings.TrimSpace(raw)
		if lvl == "" {
			continue
		}
		if _, dup := seen[lvl]; dup {
			continue
		}
		seen[lvl] = struct{}{}
		out = append(out, lvl)
	}
	slices.SortFunc(out, func(a, b string) int {
		ra, oka := effortRank[strings.ToLower(a)]
		rb, okb := effortRank[strings.ToLower(b)]
		if oka && okb {
			if ra < rb {
				return -1
			}
			if ra > rb {
				return 1
			}
			return strings.Compare(a, b)
		}
		if oka {
			return -1
		}
		if okb {
			return 1
		}
		return strings.Compare(a, b)
	})
	return out
}
