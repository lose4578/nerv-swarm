package app

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/mesh"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	kvBucketHarnessModels    = "nerv_harness_models"
	payloadTypeRefreshModels = "nerv.v1alpha1.ListNodeHarnessModelsRequest"
	effectDetailTypeModels   = "nerv.v1alpha1.ListNodeHarnessModelsResponse"
	defaultModelCatalogTTL   = 5 * time.Minute
)

// nodeModelCache 维护节点本地 5min TTL 模型目录缓存，并监听 ~/.codex/models_cache.json mtime 变更即时刷新。
type nodeModelCache struct {
	mu         sync.Mutex
	ttl        time.Duration
	lastProbed time.Time
	codexMtime time.Time
	cached     []*nervv1alpha1.HarnessModelCatalog
}

func newNodeModelCache() *nodeModelCache {
	return &nodeModelCache{ttl: defaultModelCatalogTTL}
}

func codexModelsCacheMtime() time.Time {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return time.Time{}
	}
	info, err := os.Stat(filepath.Join(home, ".codex", "models_cache.json"))
	if err != nil {
		return time.Time{}
	}
	return info.ModTime()
}

func cloneHarnessCatalogs(in []*nervv1alpha1.HarnessModelCatalog) []*nervv1alpha1.HarnessModelCatalog {
	out := make([]*nervv1alpha1.HarnessModelCatalog, 0, len(in))
	for _, c := range in {
		if c != nil {
			out = append(out, proto.Clone(c).(*nervv1alpha1.HarnessModelCatalog))
		}
	}
	return out
}

// ProbeAndPersist 在缓存过期、codex 缓存文件更新或 force=true 时并发探测全部已注册驱动并持久化至 nerv_harness_models。
func (c *nodeModelCache) ProbeAndPersist(
	ctx context.Context,
	backend *appBackend,
	nodeID string,
	drivers spi.DriverRegistry,
	force bool,
) ([]*nervv1alpha1.HarnessModelCatalog, error) {
	if drivers == nil {
		return nil, nil
	}
	now := time.Now()
	curCodexMtime := codexModelsCacheMtime()

	c.mu.Lock()
	if !force && len(c.cached) > 0 && now.Sub(c.lastProbed) < c.ttl && curCodexMtime.Equal(c.codexMtime) {
		cloned := cloneHarnessCatalogs(c.cached)
		c.mu.Unlock()
		return cloned, nil
	}
	c.mu.Unlock()

	catalogs := probeLocalHarnessModels(ctx, drivers)

	c.mu.Lock()
	c.lastProbed = now
	c.codexMtime = curCodexMtime
	c.cached = cloneHarnessCatalogs(catalogs)
	c.mu.Unlock()

	if backend != nil && backend.kvStore() != nil && strings.TrimSpace(nodeID) != "" {
		if err := persistNodeHarnessModels(ctx, backend, nodeID, catalogs); err != nil {
			return catalogs, err
		}
	}
	return catalogs, nil
}

// probeLocalHarnessModels 并发探测已注册驱动：优先调用 spi.ModelCatalogProber.ProbeModels，否则由 Probe 生成基础项。
func probeLocalHarnessModels(ctx context.Context, drivers spi.DriverRegistry) []*nervv1alpha1.HarnessModelCatalog {
	if drivers == nil {
		return nil
	}
	names := drivers.List()
	if len(names) == 0 {
		return nil
	}
	results := make([]*nervv1alpha1.HarnessModelCatalog, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		drv, ok := drivers.Get(name)
		if !ok || drv == nil {
			continue
		}
		wg.Add(1)
		go func(idx int, drvName string, d spi.HarnessDriver) {
			defer wg.Done()
			pCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			var cat *nervv1alpha1.HarnessModelCatalog
			if prober, ok := d.(spi.ModelCatalogProber); ok {
				if probed, err := prober.ProbeModels(pCtx); err == nil && probed != nil {
					cat = proto.Clone(probed).(*nervv1alpha1.HarnessModelCatalog)
				}
			}
			if cat == nil {
				ev, err := d.Probe(pCtx, spi.ProbeSpec{})
				if err != nil || ev == nil {
					cat = &nervv1alpha1.HarnessModelCatalog{
						Harness:   drvName,
						Installed: false,
						ProbedAt:  timestamppb.Now(),
					}
				} else {
					cat = &nervv1alpha1.HarnessModelCatalog{
						Harness:   drvName,
						Installed: isHarnessAvailable(ev),
						Version:   ev.GetVersion(),
						ProbedAt:  ev.GetProbedAt(),
					}
				}
			}
			if strings.TrimSpace(cat.GetHarness()) == "" {
				cat.Harness = drvName
			}
			if cat.GetProbedAt() == nil {
				cat.ProbedAt = timestamppb.Now()
			}
			results[idx] = cat
		}(i, name, drv)
	}
	wg.Wait()

	out := make([]*nervv1alpha1.HarnessModelCatalog, 0, len(results))
	for _, cat := range results {
		if cat != nil {
			out = append(out, cat)
		}
	}
	slices.SortFunc(out, func(a, b *nervv1alpha1.HarnessModelCatalog) int {
		return strings.Compare(a.GetHarness(), b.GetHarness())
	})
	return out
}

func persistNodeHarnessModels(ctx context.Context, backend *appBackend, nodeID string, catalogs []*nervv1alpha1.HarnessModelCatalog) error {
	if backend == nil || backend.kvStore() == nil || strings.TrimSpace(nodeID) == "" {
		return nil
	}
	raw, err := proto.Marshal(&nervv1alpha1.ListNodeHarnessModelsResponse{
		NodeId:    nodeID,
		Harnesses: catalogs,
	})
	if err != nil {
		return err
	}
	if _, err := backend.kvStore().Put(ctx, kvBucketHarnessModels, nodeID, raw); err != nil {
		return err
	}
	backend.appendKVIndex(ctx, kvBucketHarnessModels, nodeID)
	return nil
}

// registerNodeRefreshModelsIngress 在 Node 侧注册 nerv.<auth>.ingress.refresh_models.<nodeID> 即时重探受理器。
func registerNodeRefreshModelsIngress(
	cb *mesh.NATSControlBus,
	authorityID, nodeID string,
	drivers spi.DriverRegistry,
	cache *nodeModelCache,
	backendRef *atomic.Pointer[appBackend],
) (func() error, error) {
	if cb == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册模型刷新入口缺少 ControlBus")
	}
	if cache == nil {
		cache = newNodeModelCache()
	}
	subj := fmt.Sprintf("nerv.%s.ingress.refresh_models.%s", authorityID, nodeID)
	return cb.RegisterIngressHandler(subj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 RefreshModels 信封失败: %v", err)
		}
		if env.GetPayloadType() != payloadTypeRefreshModels {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "RefreshModels 信封类型不匹配: %q", env.GetPayloadType())
		}
		var b *appBackend
		if backendRef != nil {
			b = backendRef.Load()
		}
		catalogs, _ := cache.ProbeAndPersist(hCtx, b, nodeID, drivers, true)
		resp := &nervv1alpha1.ListNodeHarnessModelsResponse{
			NodeId:    nodeID,
			Harnesses: catalogs,
		}
		return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeModels, resp)
	})
}

// ListNodeHarnessModels 返回目标节点的驱动模型目录；支持 refresh=true 经 ControlBus 触发远端节点即时重探。
func (b *appBackend) ListNodeHarnessModels(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.ListNodeHarnessModelsRequest,
) (*nervv1alpha1.ListNodeHarnessModelsResponse, error) {
	nodeID := strings.TrimSpace(req.GetNodeId())
	if nodeID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ListNodeHarnessModels 必须指定 node_id")
	}

	// 本机节点直查/刷新（Hub 侧 b.rt 恒为 nil，绝不触碰 Hub 本地驱动）。
	if b.rt != nil && nodeID == b.cfg.NodeID {
		if viewer != nil && viewer.GetOwnerId() != "" && b.cfg.OwnerID != "" && viewer.GetOwnerId() != b.cfg.OwnerID {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查询节点 %q 模型目录", nodeID)
		}
		if !req.GetRefresh() && b.kvStore() != nil {
			var stored nervv1alpha1.ListNodeHarnessModelsResponse
			if err := b.getProtoKV(ctx, kvBucketHarnessModels, nodeID, &stored); err == nil && len(stored.GetHarnesses()) > 0 {
				stored.NodeId = nodeID
				return &stored, nil
			}
		}
		cache := b.modelCache
		if cache == nil {
			cache = newNodeModelCache()
		}
		catalogs, _ := cache.ProbeAndPersist(ctx, b, nodeID, b.drivers, req.GetRefresh())
		return &nervv1alpha1.ListNodeHarnessModelsResponse{
			NodeId:    nodeID,
			Harnesses: catalogs,
		}, nil
	}

	if b.kvStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法读取节点模型目录")
	}
	var targetNode nervv1.Node
	if err := b.getProtoKV(ctx, kvBucketNodes, nodeID, &targetNode); err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "目标节点 %q 不存在", nodeID)
		}
		return nil, err
	}
	if viewer != nil && viewer.GetOwnerId() != "" && targetNode.GetOwnerId() != "" && viewer.GetOwnerId() != targetNode.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查询节点 %q 模型目录", nodeID)
	}

	// 强制刷新：要求节点 ACTIVE && Online，通过 ControlBus 触发远端节点即时重探并更新 KV。
	if req.GetRefresh() {
		if targetNode.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"目标节点 %q 当前状态为 %s（非 ACTIVE），拒绝触发模型重探", nodeID, targetNode.GetState().String())
		}
		if !targetNode.GetOnline() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "目标节点 %q 当前离线，无法触发模型重探", nodeID)
		}
		return b.dispatchRemoteRefreshModels(ctx, viewer, nodeID)
	}

	// 非刷新：优先读取共享 KV 桶 nerv_harness_models。
	var stored nervv1alpha1.ListNodeHarnessModelsResponse
	if err := b.getProtoKV(ctx, kvBucketHarnessModels, nodeID, &stored); err == nil && len(stored.GetHarnesses()) > 0 {
		stored.NodeId = nodeID
		return &stored, nil
	}

	// KV 尚未落盘时，若节点在线且 ACTIVE 则按需拉取一次，否则从 Beacon 列表生成基础摘要。
	if targetNode.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE && targetNode.GetOnline() &&
		b.transport != nil && b.transport.ControlBus() != nil {
		if resp, err := b.dispatchRemoteRefreshModels(ctx, viewer, nodeID); err == nil {
			return resp, nil
		}
	}

	var fallback []*nervv1alpha1.HarnessModelCatalog
	for _, h := range targetNode.GetBeacon().GetHarnesses() {
		fallback = append(fallback, &nervv1alpha1.HarnessModelCatalog{
			Harness:   h,
			Installed: true,
			ProbedAt:  targetNode.GetBeacon().GetReportedAt(),
		})
	}
	return &nervv1alpha1.ListNodeHarnessModelsResponse{
		NodeId:    nodeID,
		Harnesses: fallback,
	}, nil
}

func (b *appBackend) dispatchRemoteRefreshModels(
	ctx context.Context,
	viewer *nervv1.Principal,
	nodeID string,
) (*nervv1alpha1.ListNodeHarnessModelsResponse, error) {
	if b.transport == nil || b.transport.ControlBus() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制总线未就绪，无法触发远端模型重探")
	}
	caller := viewer
	if caller == nil {
		caller = b.principalFor(ctx, nil)
	}
	opKey := &nervv1.OpKey{
		Issuer:      b.cfg.AuthorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: b.cfg.AuthorityID + "/node/" + nodeID + "/refresh_models",
		OpId:        "models-" + uuid.NewString(),
	}
	subj := fmt.Sprintf("nerv.%s.ingress.refresh_models.%s", b.cfg.AuthorityID, nodeID)
	var resp nervv1alpha1.ListNodeHarnessModelsResponse
	if err := b.submitControlRPC(
		ctx,
		subj,
		opKey,
		caller,
		payloadTypeRefreshModels,
		&nervv1alpha1.ListNodeHarnessModelsRequest{NodeId: nodeID, Refresh: true},
		effectDetailTypeModels,
		&resp,
	); err != nil {
		return nil, err
	}
	resp.NodeId = nodeID
	return &resp, nil
}
