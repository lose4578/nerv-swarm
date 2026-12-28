package app

import (
	"context"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	gwserver "github.com/nerv-project/nerv/internal/gateway/server"
	"github.com/nerv-project/nerv/internal/mesh"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	kvBucketCapabilityEvidence = "nerv_capability_evidence"
	defaultBeaconInterval      = 15 * time.Second
)

// probeLocalHarnesses 并发遍历已注册驱动执行 d.Probe(ctx, spi.ProbeSpec{})，
// 返回本机实测可用 Harness 名称列表以及全部驱动的完整 *nervv1.CapabilityEvidence。
func probeLocalHarnesses(ctx context.Context, drivers spi.DriverRegistry) ([]string, []*nervv1.CapabilityEvidence) {
	harnesses, evidences, _ := probeLocalHarnessesByDriver(ctx, drivers)
	return harnesses, evidences
}

func probeLocalHarnessesByDriver(ctx context.Context, drivers spi.DriverRegistry) ([]string, []*nervv1.CapabilityEvidence, map[string]*nervv1.CapabilityEvidence) {
	if drivers == nil {
		return nil, nil, nil
	}
	names := drivers.List()
	if len(names) == 0 {
		return nil, nil, nil
	}

	type probeOutcome struct {
		name      string
		available bool
		evidence  *nervv1.CapabilityEvidence
	}
	results := make([]probeOutcome, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		drv, ok := drivers.Get(name)
		if !ok || drv == nil {
			continue
		}
		wg.Add(1)
		go func(idx int, drvName string, d spi.HarnessDriver) {
			defer wg.Done()
			pCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			ev, err := d.Probe(pCtx, spi.ProbeSpec{})
			if err != nil || ev == nil {
				return
			}
			cloned := proto.Clone(ev).(*nervv1.CapabilityEvidence)
			if strings.TrimSpace(cloned.GetBinary()) == "" {
				cloned.Binary = drvName
			}
			if cloned.GetProbedAt() == nil {
				cloned.ProbedAt = timestamppb.Now()
			}
			results[idx] = probeOutcome{
				name:      drvName,
				available: isHarnessAvailable(cloned),
				evidence:  cloned,
			}
		}(i, name, drv)
	}
	wg.Wait()

	var harnesses []string
	var evidences []*nervv1.CapabilityEvidence
	byDriver := make(map[string]*nervv1.CapabilityEvidence, len(results))
	for _, r := range results {
		if r.evidence == nil {
			continue
		}
		byDriver[r.name] = r.evidence
		evidences = append(evidences, r.evidence)
		if r.available {
			harnesses = append(harnesses, r.name)
		}
	}
	slices.Sort(harnesses)
	slices.SortFunc(evidences, func(a, b *nervv1.CapabilityEvidence) int {
		return strings.Compare(a.GetBinary(), b.GetBinary())
	})
	return harnesses, evidences, byDriver
}

func isHarnessAvailable(ev *nervv1.CapabilityEvidence) bool {
	if ev == nil || strings.EqualFold(strings.TrimSpace(ev.GetVersion()), "not-installed") {
		return false
	}
	for _, e := range ev.GetEntries() {
		if e.GetStatus() != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED {
			continue
		}
		switch e.GetCapability() {
		case "Spawn", "SubmitTurn", "Bridge":
			return true
		}
	}
	return false
}

// persistNodeCapabilityEvidence 将节点实测的完整能力证据集合写入共享 KV 桶 nerv_capability_evidence。
func persistNodeCapabilityEvidence(ctx context.Context, backend *appBackend, nodeID string, evidences []*nervv1.CapabilityEvidence) error {
	if backend == nil || backend.kvStore() == nil || strings.TrimSpace(nodeID) == "" || len(evidences) == 0 {
		return nil
	}
	items := make([]*nervv1.NodeCapabilityEvidence, 0, len(evidences))
	for _, ev := range evidences {
		if ev == nil {
			continue
		}
		items = append(items, &nervv1.NodeCapabilityEvidence{
			NodeId:   nodeID,
			Evidence: ev,
		})
	}
	raw, err := proto.Marshal(&nervv1.ListCapabilityEvidenceResponse{Items: items})
	if err != nil {
		return err
	}
	if _, err := backend.kvStore().Put(ctx, kvBucketCapabilityEvidence, nodeID, raw); err != nil {
		return err
	}
	backend.appendKVIndex(ctx, kvBucketCapabilityEvidence, nodeID)
	return nil
}

// runNodeBeaconLoop 在 Node 启动后立即执行一次并在 BeaconInterval 周期内持续探测本机驱动能力、
// 写入 nerv_capability_evidence 与 nerv_harness_models（5min TTL 缓存）共享 KV 桶，并经 ReportNodeBeacon 向 Hub 上报。
func runNodeBeaconLoop(ctx context.Context, cfg CommonFlags, tr *mesh.Transport, drivers spi.DriverRegistry, backend *appBackend, modelCache *nodeModelCache) {
	if tr == nil || backend == nil || strings.TrimSpace(cfg.NodeID) == "" {
		return
	}
	if modelCache == nil {
		modelCache = newNodeModelCache()
	}
	interval := cfg.BeaconInterval
	if interval <= 0 {
		interval = defaultBeaconInterval
	}
	hostname, _ := os.Hostname()
	keepsRunning := detectKeepsRunningAfterLogout()

	reportOnce := func() {
		tickCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()

		harnesses, evidences, byDriver := probeLocalHarnessesByDriver(tickCtx, drivers)
		if backend.rt != nil && backend.rt.Runner != nil {
			for drvName, ev := range byDriver {
				backend.rt.Runner.CacheProbeEvidence(drvName, ev)
			}
		}
		_ = persistNodeCapabilityEvidence(tickCtx, backend, cfg.NodeID, evidences)
		_, _ = modelCache.ProbeAndPersist(tickCtx, backend, cfg.NodeID, drivers, false)

		beacon := &nervv1.NodeBeacon{
			NodeId:                  cfg.NodeID,
			Hostname:                hostname,
			Os:                      runtime.GOOS,
			Arch:                    runtime.GOARCH,
			Harnesses:               harnesses,
			LocalSwarms:             collectLocalSwarmIDs(tickCtx, backend),
			KeepsRunningAfterLogout: keepsRunning,
			ProtocolVersion:         gateway.DefaultProtocolVersion,
			SupportedFeatures:       append([]string(nil), gwserver.DefaultSupportedFeatures...),
			ReportedAt:              timestamppb.Now(),
		}
		// 经既有 ReportNodeBeacon（调用 SendBeacon 并以乐观 CAS 合并 nerv_nodes，绝不覆写 ACTIVE/QUARANTINED/REVOKED）。
		_, _ = backend.ReportNodeBeacon(tickCtx, &nervv1.ReportNodeBeaconRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      cfg.AuthorityID,
				SubjectId:   "node:" + cfg.NodeID,
				TargetScope: cfg.AuthorityID + "/node/" + cfg.NodeID,
				OpId:        "beacon-" + uuid.NewString(),
			},
			Beacon: beacon,
		})
	}

	reportOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reportOnce()
		}
	}
}

func collectLocalSwarmIDs(ctx context.Context, backend *appBackend) []string {
	if backend == nil || backend.rt == nil || backend.rt.Runner == nil {
		return nil
	}
	agents, err := backend.rt.Runner.ListAgents(ctx)
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{})
	for _, rec := range agents {
		if rec == nil || rec.Agent == nil || rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			continue
		}
		if sid := strings.TrimSpace(rec.Agent.GetSwarmId()); sid != "" {
			seen[sid] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for sid := range seen {
		out = append(out, sid)
	}
	slices.Sort(out)
	return out
}

func detectKeepsRunningAfterLogout() bool {
	if runtime.GOOS != "linux" {
		return false
	}
	u, err := user.Current()
	if err != nil || strings.TrimSpace(u.Username) == "" {
		return false
	}
	_, err = os.Stat(filepath.Join("/var/lib/systemd/linger", u.Username))
	return err == nil
}

// listCapabilityEvidenceMerged 合并读取 nerv_capability_evidence 共享 KV 桶中的真实驱动实测证据；
// 对尚未写入实测桶的手工 Beacon 节点保留兼容回退。
func (b *appBackend) listCapabilityEvidenceMerged(ctx context.Context, req *nervv1.ListCapabilityEvidenceRequest) (*nervv1.ListCapabilityEvidenceResponse, error) {
	var items []*nervv1.NodeCapabilityEvidence
	hasRealNode := make(map[string]bool)

	if kv := b.kvStore(); kv != nil {
		for _, nodeID := range b.listBucketKeys(ctx, kvBucketCapabilityEvidence) {
			if req.GetNodeId() != "" && nodeID != req.GetNodeId() {
				continue
			}
			entry, err := kv.Get(ctx, kvBucketCapabilityEvidence, nodeID)
			if err != nil || len(entry.Value) == 0 {
				continue
			}
			var stored nervv1.ListCapabilityEvidenceResponse
			if err := proto.Unmarshal(entry.Value, &stored); err != nil {
				continue
			}
			hasRealNode[nodeID] = true
			for _, it := range stored.GetItems() {
				if it == nil || it.GetEvidence() == nil {
					continue
				}
				if req.GetBinary() != "" && it.GetEvidence().GetBinary() != req.GetBinary() {
					continue
				}
				items = append(items, it)
			}
		}
	}

	if nodesResp, err := b.ListNodes(ctx, &nervv1.ListNodesRequest{}); err == nil {
		for _, n := range nodesResp.GetNodes() {
			if hasRealNode[n.GetNodeId()] {
				continue
			}
			if req.GetNodeId() != "" && n.GetNodeId() != req.GetNodeId() {
				continue
			}
			for _, h := range n.GetBeacon().GetHarnesses() {
				if req.GetBinary() != "" && h != req.GetBinary() {
					continue
				}
				items = append(items, &nervv1.NodeCapabilityEvidence{
					NodeId: n.GetNodeId(),
					Evidence: &nervv1.CapabilityEvidence{
						Binary:   h,
						ProbedAt: n.GetBeacon().GetReportedAt(),
					},
				})
			}
		}
	}

	return &nervv1.ListCapabilityEvidenceResponse{Items: items}, nil
}

// buildTopology 组装完整拓扑节点列表与 Hub ↔ 各在线 Node 的真实 TopologyEdge 边集。
func (b *appBackend) buildTopology(ctx context.Context) (*nervv1.GetTopologyResponse, error) {
	resp, err := b.ListNodes(ctx, &nervv1.ListNodesRequest{})
	if err != nil {
		return nil, err
	}
	nodes := append([]*nervv1.Node(nil), resp.GetNodes()...)

	hubNodeID := strings.TrimSpace(b.cfg.NodeID)
	if local, lErr := b.transport.LocalNode(ctx); lErr == nil && local != nil {
		if hubNodeID == "" {
			hubNodeID = local.GetNodeId()
		}
		hasHub := false
		for _, n := range nodes {
			if n.GetNodeId() == local.GetNodeId() {
				hasHub = true
				break
			}
		}
		if !hasHub {
			nodes = append([]*nervv1.Node{local}, nodes...)
		}
	}

	var edges []*nervv1.TopologyEdge
	if hubNodeID != "" {
		for _, n := range nodes {
			if n == nil || n.GetNodeId() == "" || n.GetNodeId() == hubNodeID || !n.GetOnline() {
				continue
			}
			relay := strings.TrimSpace(n.GetRelayRegion())
			edges = append(edges, &nervv1.TopologyEdge{
				FromNodeId:  hubNodeID,
				ToNodeId:    n.GetNodeId(),
				Direct:      relay == "",
				LatencyMs:   n.GetDirectLatencyMs(),
				RelayRegion: relay,
			})
		}
	}
	slices.SortFunc(edges, func(a, b *nervv1.TopologyEdge) int {
		return strings.Compare(a.GetToNodeId(), b.GetToNodeId())
	})
	return &nervv1.GetTopologyResponse{Nodes: nodes, Edges: edges}, nil
}

// nodePairingEpochFromEntry 从 nerv_nodes KV 条目解析节点配对代次：
// 优先采用 Node.NodeStateEpoch（仅在状态审批/隔离/吊销等生命周期变更时递增），
// 防止周期性心跳刷新 KV Revision 误触发 AUTH_EPOCH_STALE。
func nodePairingEpochFromEntry(entry spi.KVEntry) uint64 {
	var n nervv1.Node
	if len(entry.Value) > 0 && proto.Unmarshal(entry.Value, &n) == nil && n.GetNodeStateEpoch() > 0 {
		return n.GetNodeStateEpoch()
	}
	if entry.Revision > 0 {
		return entry.Revision
	}
	return 1
}
