package app

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/runtime"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	payloadTypeExplainAgent      = "nerv.v1.ExplainAgentRequest"
	effectDetailTypeExplainAgent = "nerv.v1.AgentExplanation"

	payloadTypeSurfaceChunkBatch = "nerv.v1alpha1.SurfaceDetailChunkBatch"

	defaultAgentStateSyncInterval = 2 * time.Second
	defaultAgentLocalPollInterval = 200 * time.Millisecond

	surfaceBridgeQueueSize     = 256
	surfaceBridgeMaxBatchItems = 32
	surfaceBridgeMaxBatchBytes = 128 * 1024
	surfaceBridgeSendTimeout   = 3 * time.Second
	remoteExplainTimeout       = 5 * time.Second
)

// ---------------- 1. 跨机 Agent 运行态同步（Node -> Hub KV + 在线态广播） ----------------

// agentSyncedStateEqual 对比需跨机保持一致的全部 Agent 关键运行态与身份字段。
func agentSyncedStateEqual(a, b *nervv1.Agent) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.GetNodeId() == b.GetNodeId() &&
		a.GetSwarmId() == b.GetSwarmId() &&
		a.GetOwnerId() == b.GetOwnerId() &&
		a.GetRuntimeState() == b.GetRuntimeState() &&
		a.GetTurnOpen() == b.GetTurnOpen() &&
		a.GetQuiesceState() == b.GetQuiesceState() &&
		a.GetBlockedKind() == b.GetBlockedKind() &&
		a.GetBlockedReason() == b.GetBlockedReason() &&
		a.GetStopEpoch() == b.GetStopEpoch() &&
		a.GetInstanceId() == b.GetInstanceId() &&
		a.GetRunEpoch() == b.GetRunEpoch() &&
		a.GetHarness() == b.GetHarness() &&
		a.GetModel() == b.GetModel() &&
		a.GetName() == b.GetName() &&
		a.GetRole() == b.GetRole()
}

// agentResourceRevFromEntry 从 nerv_agents KV 条目解析 Agent 权威资源版本：
// 采用不可变生命周期代次（RunEpoch + BaselineRev - 1），
// 避免运行态遥测（RuntimeState/TurnOpen/BlockedKind/BlockedReason 等）写回 KV 刷新 Revision 误触发 P1-12 resource_rev 漂移。
func agentResourceRevFromEntry(entry spi.KVEntry) uint64 {
	var ag nervv1.Agent
	if len(entry.Value) > 0 && proto.Unmarshal(entry.Value, &ag) == nil &&
		(ag.GetAgentId() != "" || ag.GetRunEpoch() > 0 || ag.GetBaselineRev() > 0) {
		runEpoch := max(uint64(1), ag.GetRunEpoch())
		baselineRev := max(uint64(1), ag.GetBaselineRev())
		return runEpoch + baselineRev - 1
	}
	if entry.Revision > 0 {
		return entry.Revision
	}
	return 1
}

// nodeAgentStateSyncer 持续将本节点托管 Agent 的关键运行态写回权威 nerv_agents KV 并触发在线态广播。
// 通过本地快照去重：无变化时免除无谓网络 RTT，有变更或显式 Trigger 时立即写回，同时周期性执行 KV 全量对账。
type nodeAgentStateSyncer struct {
	cfg               CommonFlags
	tr                *mesh.Transport
	rt                *runtime.Runtime
	backendRef        *atomic.Pointer[appBackend]
	interval          time.Duration
	localPollInterval time.Duration
	triggerCh         chan struct{}

	mu         sync.Mutex
	lastSynced map[string]*nervv1.Agent
}

func newNodeAgentStateSyncer(cfg CommonFlags, tr *mesh.Transport, rt *runtime.Runtime, backendRef *atomic.Pointer[appBackend]) *nodeAgentStateSyncer {
	return &nodeAgentStateSyncer{
		cfg:               cfg,
		tr:                tr,
		rt:                rt,
		backendRef:        backendRef,
		interval:          defaultAgentStateSyncInterval,
		localPollInterval: defaultAgentLocalPollInterval,
		triggerCh:         make(chan struct{}, 1),
		lastSynced:        make(map[string]*nervv1.Agent),
	}
}

// Trigger 请求立即执行一轮 Agent 运行态回写与对账（非阻塞，可供 Runner 状态回调直接挂接）。
func (s *nodeAgentStateSyncer) Trigger() {
	if s == nil {
		return
	}
	select {
	case s.triggerCh <- struct{}{}:
	default:
	}
}

// SyncOnce 执行单次同步；forceKVCheck=false 时仅当本地运行态相对上次成功快照有变化才访问远端 KV。
func (s *nodeAgentStateSyncer) SyncOnce(ctx context.Context, forceKVCheck bool) {
	if s == nil || s.tr == nil || s.rt == nil || s.rt.Runner == nil {
		return
	}
	kv := s.tr.KVStore()
	if kv == nil {
		return
	}
	agents, err := s.rt.Runner.ListAgents(ctx)
	if err != nil {
		return
	}
	var backend *appBackend
	if s.backendRef != nil {
		backend = s.backendRef.Load()
	}

	for _, rec := range agents {
		if rec == nil || rec.Agent == nil || rec.Agent.GetAgentId() == "" {
			continue
		}
		ag := proto.Clone(rec.Agent).(*nervv1.Agent)
		ag.NodeId = s.cfg.NodeID
		applyAgentLaunchDisplayMeta(ag, rec.WorkDir, rec.PermissionMode, rec.Effort)
		agentID := ag.GetAgentId()

		if !forceKVCheck {
			s.mu.Lock()
			prev := s.lastSynced[agentID]
			s.mu.Unlock()
			if prev != nil && agentSyncedStateEqual(prev, ag) {
				continue
			}
		}

		// 读取远端权威 KV：仅在不存在或关键运行态/身份字段有变化时写回。
		if entry, err := kv.Get(ctx, kvBucketAgents, agentID); err == nil {
			var cur nervv1.Agent
			if proto.Unmarshal(entry.Value, &cur) == nil {
				if ag.DisplayMeta == nil && cur.DisplayMeta != nil {
					ag.DisplayMeta = proto.Clone(cur.DisplayMeta).(*nervv1.AgentDisplayMeta)
				}
				if agentSyncedStateEqual(&cur, ag) {
					s.mu.Lock()
					s.lastSynced[agentID] = ag
					s.mu.Unlock()
					continue
				}
			}
		}

		raw, err := proto.Marshal(ag)
		if err != nil {
			continue
		}
		if _, err := kv.Put(ctx, kvBucketAgents, agentID, raw); err != nil {
			continue
		}
		s.mu.Lock()
		s.lastSynced[agentID] = ag
		s.mu.Unlock()

		if backend != nil {
			backend.appendKVIndex(ctx, kvBucketAgents, agentID)
			backend.mu.Lock()
			backend.agentKeys[agentID] = struct{}{}
			backend.mu.Unlock()
			backend.publishAgentPresenceEvent(ag, "")
		}
	}
}

// Run 启动周期对账、本地高频增量检测与按需即时触发同步循环，直至 ctx 取消。
func (s *nodeAgentStateSyncer) Run(ctx context.Context) {
	if s == nil {
		return
	}
	reconcileInterval := s.interval
	if reconcileInterval <= 0 {
		reconcileInterval = defaultAgentStateSyncInterval
	}
	localInterval := s.localPollInterval
	if localInterval <= 0 || localInterval > reconcileInterval {
		localInterval = reconcileInterval
	}

	s.SyncOnce(ctx, true)
	reconcileTicker := time.NewTicker(reconcileInterval)
	defer reconcileTicker.Stop()
	localTicker := time.NewTicker(localInterval)
	defer localTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.triggerCh:
			s.SyncOnce(ctx, true)
		case <-reconcileTicker.C:
			s.SyncOnce(ctx, true)
		case <-localTicker.C:
			s.SyncOnce(ctx, false)
		}
	}
}

// startHubAgentPresenceWatch 在 Hub 侧持续监听 nerv_agents KV 变更，
// 将远端 Node 写回的 Agent 运行态变更实时登记到索引并广播到 Hub StreamHub（TailScope AgentPresence）。
func (b *appBackend) startHubAgentPresenceWatch(ctx context.Context) {
	kv := b.kvStore()
	if kv == nil {
		return
	}
	go func() {
		backoff := 100 * time.Millisecond
		lastSeen := make(map[string]*nervv1.Agent)
		for ctx.Err() == nil {
			ch, err := kv.Watch(ctx, kvBucketAgents, ">")
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < time.Second {
					backoff *= 2
				}
				continue
			}
			backoff = 100 * time.Millisecond
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-ch:
					if !ok {
						goto reconnect
					}
					if ev.Deleted || len(ev.Entry.Value) == 0 {
						continue
					}
					var ag nervv1.Agent
					if proto.Unmarshal(ev.Entry.Value, &ag) != nil || ag.GetAgentId() == "" {
						continue
					}
					agentID := ag.GetAgentId()
					b.mu.Lock()
					b.agentKeys[agentID] = struct{}{}
					b.mu.Unlock()

					prev := lastSeen[agentID]
					if prev != nil && agentSyncedStateEqual(prev, &ag) {
						continue
					}
					cloned := proto.Clone(&ag).(*nervv1.Agent)
					lastSeen[agentID] = cloned
					b.publishAgentPresenceEvent(cloned, "")
					if cloned.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
						(prev == nil || prev.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD) {
						b.cancelAutoTasksForAgent(ctx, agentID, "agent_dead")
						b.reapStaleAndExpiredCards(ctx)
					}
				}
			}
		reconnect:
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < time.Second {
				backoff *= 2
			}
		}
	}()
}

// ---------------- 2. Hub -> Node 跨节点 ExplainAgent 路由 ----------------

// registerNodeExplainAgentIngress 在 Node 侧监听 nerv.<auth>.ingress.explain_agent.<nodeID>，
// 严守 Owner 权限校验后调用本机 rt.Runner.Explain 并经 EffectEvidence 回传真实白盒诊断。
func registerNodeExplainAgentIngress(
	cb *mesh.NATSControlBus,
	authorityID, nodeID string,
	rt *runtime.Runtime,
) (func() error, error) {
	if cb == nil || rt == nil || rt.Runner == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册节点 ExplainAgent 入口缺少 ControlBus 或 Runtime")
	}
	subj := fmt.Sprintf("nerv.%s.ingress.explain_agent.%s", authorityID, nodeID)
	return cb.RegisterIngressHandler(subj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		feats := defaultSupportedFeatureSet()
		if err := spi.CheckRequiredFeatures(in.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ExplainAgent 信封失败: %v", err)
		}
		if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		if env.GetPayloadType() != payloadTypeExplainAgent {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ExplainAgent 信封类型不匹配: %q", env.GetPayloadType())
		}
		var req nervv1.ExplainAgentRequest
		if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ExplainAgentRequest 失败: %v", err)
		}
		agentID := strings.TrimSpace(req.GetAgentId())
		if agentID == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ExplainAgent 缺少 agent_id")
		}

		// 节点侧纵深防线：再次强验调用方 Owner 隔离。
		caller := env.GetPrincipal()
		if caller == nil {
			caller = in.GetSigner()
		}
		if rec, gErr := rt.Runner.GetAgent(hCtx, agentID); gErr == nil && rec != nil && rec.Agent != nil {
			if caller != nil && caller.GetOwnerId() != "" && rec.Agent.GetOwnerId() != "" && caller.GetOwnerId() != rec.Agent.GetOwnerId() {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查看他人 Agent %s 的白盒诊断详情", agentID)
			}
		}

		exp, err := rt.Runner.Explain(hCtx, agentID)
		if err != nil {
			return nil, err
		}
		if exp.GetNodeId() == "" {
			exp.NodeId = nodeID
		}
		return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeExplainAgent, exp)
	})
}

func (b *appBackend) explainRemoteAgent(
	ctx context.Context,
	viewer *nervv1.Principal,
	nodeID, agentID string,
) (*nervv1.AgentExplanation, error) {
	if b.transport == nil || b.transport.ControlBus() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制总线未就绪，无法转发远端 ExplainAgent")
	}
	caller := viewer
	if caller == nil {
		caller = b.principalFor(ctx, nil)
	}
	opKey := &nervv1.OpKey{
		Issuer:      b.cfg.AuthorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: b.cfg.AuthorityID + "/node/" + nodeID + "/explain_agent",
		OpId:        "explain-" + uuid.NewString(),
	}
	subj := fmt.Sprintf("nerv.%s.ingress.explain_agent.%s", b.cfg.AuthorityID, nodeID)

	rpcCtx := ctx
	var cancel context.CancelFunc
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > remoteExplainTimeout {
		rpcCtx, cancel = context.WithTimeout(ctx, remoteExplainTimeout)
		defer cancel()
	}

	var exp nervv1.AgentExplanation
	if err := b.submitControlRPC(
		rpcCtx,
		subj,
		opKey,
		caller,
		payloadTypeExplainAgent,
		&nervv1.ExplainAgentRequest{AgentId: agentID},
		effectDetailTypeExplainAgent,
		&exp,
	); err != nil {
		return nil, err
	}
	if exp.GetNodeId() == "" {
		exp.NodeId = nodeID
	}
	return &exp, nil
}

// explainAgentViaRemoteOrKV 在 Hub（b.rt==nil）或目标 Agent 位于远端节点时，
// 优先经 ControlBus 向执行节点拉取完整白盒 AgentExplanation；节点离线时回退 KV 最新同步快照。
func (b *appBackend) explainAgentViaRemoteOrKV(
	ctx context.Context,
	viewer *nervv1.Principal,
	agentID string,
) (*nervv1.AgentExplanation, error) {
	var ag nervv1.Agent
	kvFound := b.getProtoKV(ctx, kvBucketAgents, agentID, &ag) == nil

	if kvFound {
		if viewer != nil && viewer.GetOwnerId() != "" && ag.GetOwnerId() != "" && ag.GetOwnerId() != viewer.GetOwnerId() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查看他人 Agent %s 的白盒诊断详情", agentID)
		}
		targetNode := strings.TrimSpace(ag.GetNodeId())
		if targetNode != "" && targetNode != b.cfg.NodeID && b.transport != nil && b.transport.ControlBus() != nil {
			exp, err := b.explainRemoteAgent(ctx, viewer, targetNode, agentID)
			if err == nil {
				return exp, nil
			}
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
				return nil, err
			}
		}
		return agentExplanationFromKV(&ag), nil
	}

	// KV 尚未收录时，尝试向在线远端节点探测（覆盖直调 Runner.StartAgent 尚未写回 KV 的窗口）。
	if b.transport != nil && b.transport.ControlBus() != nil {
		for _, nodeID := range b.onlineRemoteNodeIDs(ctx) {
			exp, err := b.explainRemoteAgent(ctx, viewer, nodeID, agentID)
			if err == nil {
				return exp, nil
			}
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
				return nil, err
			}
		}
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %s 不存在", agentID)
}

func (b *appBackend) onlineRemoteNodeIDs(ctx context.Context) []string {
	var out []string
	for _, id := range b.allNodeKeys(ctx) {
		if id == "" || id == b.cfg.NodeID {
			continue
		}
		var n nervv1.Node
		if b.getProtoKV(ctx, kvBucketNodes, id, &n) == nil && n.GetOnline() {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

func agentExplanationFromKV(ag *nervv1.Agent) *nervv1.AgentExplanation {
	return &nervv1.AgentExplanation{
		AgentId:       ag.GetAgentId(),
		SwarmId:       ag.GetSwarmId(),
		NodeId:        ag.GetNodeId(),
		InstanceId:    ag.GetInstanceId(),
		RunEpoch:      ag.GetRunEpoch(),
		Ownership:     ag.GetOwnership(),
		RuntimeState:  ag.GetRuntimeState(),
		TurnOpen:      ag.GetTurnOpen(),
		QuiesceState:  ag.GetQuiesceState(),
		StopEpoch:     ag.GetStopEpoch(),
		BlockedKind:   ag.GetBlockedKind(),
		BlockedReason: ag.GetBlockedReason(),
		Role:          ag.GetRole(),
		TrustTier:     ag.GetTrustTier(),
		PromptMode:    ag.GetPromptMode(),
		BaselineRev:   ag.GetBaselineRev(),
	}
}

// ---------------- 3. Node -> Hub 跨节点 L2 SurfaceDetail 实时流桥接 ----------------

type surfaceBridgeItem struct {
	OwnerID string `json:"owner_id"`
	AgentID string `json:"agent_id,omitempty"`
	ChunkPB []byte `json:"chunk_pb"`
}

type surfaceBridgeBatch struct {
	Items []surfaceBridgeItem `json:"items"`
}

func sanitizeSurfaceSubjectToken(agentID string) string {
	var b strings.Builder
	for i := 0; i < len(agentID); i++ {
		c := agentID[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "unknown"
	}
	return b.String()
}

func surfaceIngressSubject(authorityID, agentID string) string {
	return fmt.Sprintf("nerv.%s.ingress.surface.%s", authorityID, sanitizeSurfaceSubjectToken(agentID))
}

// nodeSurfaceBridge 在 RoleNode 上联 Hub 时，将驱动发射的 L2 SurfaceDetailChunk 异步微批经 ControlBus 无流通知桥接至 Hub。
// 单块 0ms 直发；高 RTT 并发积压时自动按 Agent 合并微批，队列满丢弃最旧块，绝不阻塞驱动与 Runner。
type nodeSurfaceBridge struct {
	cfg      CommonFlags
	bus      spi.ControlBus
	mu       sync.Mutex
	pending  []surfaceBridgeItem
	notifyCh chan struct{}
}

func newNodeSurfaceBridge(cfg CommonFlags, bus spi.ControlBus) *nodeSurfaceBridge {
	return &nodeSurfaceBridge{
		cfg:      cfg,
		bus:      bus,
		notifyCh: make(chan struct{}, 1),
	}
}

// Publish 非阻塞将单条 L2 SurfaceDetailChunk 放入跨节点发送队列。
func (b *nodeSurfaceBridge) Publish(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk) {
	if b == nil || b.bus == nil || strings.TrimSpace(ownerID) == "" || chunk == nil {
		return
	}
	cloned := proto.Clone(chunk).(*nervv1alpha1.SurfaceDetailChunk)
	if cloned.GetEmittedAt() == nil {
		cloned.EmittedAt = timestamppb.Now()
	}
	raw, err := proto.Marshal(cloned)
	if err != nil {
		return
	}
	item := surfaceBridgeItem{
		OwnerID: strings.TrimSpace(ownerID),
		AgentID: strings.TrimSpace(cloned.GetAgentId()),
		ChunkPB: raw,
	}

	b.mu.Lock()
	if len(b.pending) >= surfaceBridgeQueueSize {
		b.pending = b.pending[1:]
	}
	b.pending = append(b.pending, item)
	b.mu.Unlock()

	select {
	case b.notifyCh <- struct{}{}:
	default:
	}
}

func (b *nodeSurfaceBridge) takeBatch() (string, []surfaceBridgeItem, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.pending) == 0 {
		return "", nil, false
	}
	agentID := b.pending[0].AgentID
	totalBytes := 0
	n := 0
	for n < len(b.pending) && n < surfaceBridgeMaxBatchItems {
		it := b.pending[n]
		if n > 0 && it.AgentID != agentID {
			break
		}
		if n > 0 && totalBytes+len(it.ChunkPB) > surfaceBridgeMaxBatchBytes {
			break
		}
		totalBytes += len(it.ChunkPB)
		n++
	}
	batch := make([]surfaceBridgeItem, n)
	copy(batch, b.pending[:n])
	if n == len(b.pending) {
		b.pending = nil
	} else {
		b.pending = b.pending[n:]
	}
	return agentID, batch, len(b.pending) > 0
}

func (b *nodeSurfaceBridge) sendBatch(ctx context.Context, agentID string, items []surfaceBridgeItem) {
	payloadRaw, err := json.Marshal(surfaceBridgeBatch{Items: items})
	if err != nil {
		return
	}
	token := sanitizeSurfaceSubjectToken(agentID)
	caller := &nervv1.Principal{
		Issuer:    b.cfg.AuthorityID,
		SubjectId: "node:" + b.cfg.NodeID,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_NODE,
		OwnerId:   b.cfg.OwnerID,
		NodeId:    b.cfg.NodeID,
	}
	opKey := &nervv1.OpKey{
		Issuer:      b.cfg.AuthorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: b.cfg.AuthorityID + "/surface/" + token,
		OpId:        "surf-" + uuid.NewString(),
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: gateway.DefaultProtocolVersion,
		OpId:            opKey.GetOpId(),
		OpKey:           opKey,
		AuthorityId:     b.cfg.AuthorityID,
		Principal:       caller,
		PayloadType:     payloadTypeSurfaceChunkBatch,
		Payload:         payloadRaw,
	}
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return
	}
	intent := &nervv1.SignedIntent{
		ProtocolVersion:   gateway.DefaultProtocolVersion,
		OpKey:             opKey,
		RawEnvelopeBytes:  rawEnv,
		Signer:            caller,
		TargetAuthorityId: b.cfg.AuthorityID,
		SignedAt:          timestamppb.Now(),
	}

	sendCtx, cancel := context.WithTimeout(ctx, surfaceBridgeSendTimeout)
	defer cancel()
	_, _ = b.bus.Submit(sendCtx, surfaceIngressSubject(b.cfg.AuthorityID, agentID), intent)
}

// Run 后台消费待发送队列并转发至 Hub，直至 ctx 取消。
func (b *nodeSurfaceBridge) Run(ctx context.Context) {
	if b == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.notifyCh:
			for ctx.Err() == nil {
				agentID, batch, more := b.takeBatch()
				if len(batch) == 0 {
					break
				}
				b.sendBatch(ctx, agentID, batch)
				if !more {
					break
				}
			}
		}
	}
}

// registerHubSurfaceBridgeIngress 在 Hub 侧监听 nerv.<auth>.ingress.surface.>，
// 校验 Agent 归属 Owner 后将远端 Node 推来的 L2 SurfaceDetailChunk 直接送入本机 EmitSurfaceDetailChunk。
func (b *appBackend) registerHubSurfaceBridgeIngress(
	cb *mesh.NATSControlBus,
	authorityID string,
) (func() error, error) {
	if cb == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册 Hub SurfaceDetail 桥接入口缺少 ControlBus")
	}
	subj := fmt.Sprintf("nerv.%s.ingress.surface.>", authorityID)
	return cb.RegisterIngressHandler(subj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 SurfaceDetail 桥接信封失败: %v", err)
		}
		if env.GetPayloadType() != payloadTypeSurfaceChunkBatch {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SurfaceDetail 桥接信封类型不匹配: %q", env.GetPayloadType())
		}
		var batch surfaceBridgeBatch
		if err := json.Unmarshal(env.GetPayload(), &batch); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 SurfaceDetail 批载荷失败: %v", err)
		}

		for _, item := range batch.Items {
			if len(item.ChunkPB) == 0 {
				continue
			}
			var chunk nervv1alpha1.SurfaceDetailChunk
			if err := proto.Unmarshal(item.ChunkPB, &chunk); err != nil {
				continue
			}
			effectiveOwner := strings.TrimSpace(item.OwnerID)
			if agID := strings.TrimSpace(chunk.GetAgentId()); agID != "" {
				if kvOwner, found := b.lookupAgentOwner(hCtx, agID); found && kvOwner != "" {
					// 若载荷宣称的 Owner 与权威 KV 记录不一致，直接丢弃防止跨 Owner 伪造注入。
					if effectiveOwner != "" && effectiveOwner != kvOwner {
						continue
					}
					effectiveOwner = kvOwner
				}
			}
			if effectiveOwner == "" {
				effectiveOwner = strings.TrimSpace(env.GetPrincipal().GetOwnerId())
			}
			if effectiveOwner != "" {
				b.EmitSurfaceDetailChunk(effectiveOwner, &chunk)
			}
		}

		return &nervv1.OpResult{
			Key:    proto.Clone(in.GetOpKey()).(*nervv1.OpKey),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		}, nil
	})
}
