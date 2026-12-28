// Package mockserver 提供基于 M0 契约的纯内存零存储 Mock 网关后端与 spi.KVStore，
// 供 M6 单元测试与 M7（clients/cli-tui、clients/web-console）并行开发联调使用。
package mockserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/server"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MemKV 是纯内存带版本 CAS 的 spi.KVStore 参考实现（仅用于测试与 mockserver）。
type MemKV struct {
	mu      sync.RWMutex
	buckets map[string]map[string]spi.KVEntry
	rev     uint64
}

var _ spi.KVStore = (*MemKV)(nil)

// NewMemKV 创建内存 KVStore。
func NewMemKV() *MemKV {
	return &MemKV{
		buckets: make(map[string]map[string]spi.KVEntry),
	}
}

func (m *MemKV) Get(_ context.Context, bucket, key string) (spi.KVEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.buckets[bucket]
	if !ok {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "bucket %s 不存在", bucket)
	}
	e, ok := b[key]
	if !ok {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "key %s/%s 不存在", bucket, key)
	}
	e.Value = slices.Clone(e.Value)
	return e, nil
}

func (m *MemKV) Create(_ context.Context, bucket, key string, value []byte) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buckets[bucket] == nil {
		m.buckets[bucket] = make(map[string]spi.KVEntry)
	}
	if _, exists := m.buckets[bucket][key]; exists {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "key %s/%s 已存在", bucket, key)
	}
	m.rev++
	m.buckets[bucket][key] = spi.KVEntry{
		Bucket:    bucket,
		Key:       key,
		Value:     slices.Clone(value),
		Revision:  m.rev,
		UpdatedAt: time.Now().UTC(),
	}
	return m.rev, nil
}

func (m *MemKV) Update(_ context.Context, bucket, key string, value []byte, expectedRev uint64) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.buckets[bucket]
	if b == nil {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "key %s/%s 不存在", bucket, key)
	}
	cur, ok := b[key]
	if !ok {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "key %s/%s 不存在", bucket, key)
	}
	if cur.Revision != expectedRev {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "KV 修订号冲突：期望 %d 实际 %d", expectedRev, cur.Revision)
	}
	m.rev++
	b[key] = spi.KVEntry{
		Bucket:    bucket,
		Key:       key,
		Value:     slices.Clone(value),
		Revision:  m.rev,
		UpdatedAt: time.Now().UTC(),
	}
	return m.rev, nil
}

func (m *MemKV) Put(_ context.Context, bucket, key string, value []byte) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buckets[bucket] == nil {
		m.buckets[bucket] = make(map[string]spi.KVEntry)
	}
	m.rev++
	m.buckets[bucket][key] = spi.KVEntry{
		Bucket:    bucket,
		Key:       key,
		Value:     slices.Clone(value),
		Revision:  m.rev,
		UpdatedAt: time.Now().UTC(),
	}
	return m.rev, nil
}

func (m *MemKV) Delete(_ context.Context, bucket, key string, expectedRev uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.buckets[bucket]
	if b == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "key %s/%s 不存在", bucket, key)
	}
	cur, ok := b[key]
	if !ok {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "key %s/%s 不存在", bucket, key)
	}
	if expectedRev > 0 && cur.Revision != expectedRev {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "KV 删除修订号冲突")
	}
	delete(b, key)
	return nil
}

func (m *MemKV) Watch(_ context.Context, _, _ string) (<-chan spi.KVWatchEvent, error) {
	ch := make(chan spi.KVWatchEvent)
	close(ch)
	return ch, nil
}

// Backend 实现 M6 全部 6 个业务后端接口的内存可测桩。
type Backend struct {
	mu           sync.RWMutex
	authorityID  string
	authorityNm  string
	nodes        map[string]*nervv1.Node
	projects     map[string]*nervv1.Project
	swarms       map[string]*nervv1.Swarm
	agents       map[string]*nervv1.Agent
	explanations map[string]*nervv1.AgentExplanation
	messages     map[string][]*nervv1.BoardMessage
	rooms        map[string]*nervv1.ScopeConfig
	roomStates   map[string]*nervv1.RoomStateHeader
	artifacts    map[string]struct {
		desc *nervv1.ArtifactDescriptor
		data []byte
	}
	leases       map[string]*nervv1.LeaseRecord
	triggers     map[string]*nervv1.TriggerRule
	cards        map[string]*nervv1.PendingConfirmationCard
	nativePaylds map[string][]byte
	proposals    map[string]*nervv1.ProposalChange
	delegations  map[string]*nervv1.Delegation
	revocations  map[string]*nervv1.RevocationStatus
	ops          map[string]*nervv1.OpResult
	seqByScope   map[string]uint64
	stopEpoch    uint64
	cacheMetrics []*nervv1.BucketedCacheMetrics
}

// NewBackend 创建完整内存后端桩。
func NewBackend(authorityID, authorityName string) *Backend {
	if authorityID == "" {
		authorityID = "hub-local"
	}
	if authorityName == "" {
		authorityName = "Nerv Local Authority"
	}
	return &Backend{
		authorityID:  authorityID,
		authorityNm:  authorityName,
		nodes:        make(map[string]*nervv1.Node),
		projects:     make(map[string]*nervv1.Project),
		swarms:       make(map[string]*nervv1.Swarm),
		agents:       make(map[string]*nervv1.Agent),
		explanations: make(map[string]*nervv1.AgentExplanation),
		messages:     make(map[string][]*nervv1.BoardMessage),
		rooms:        make(map[string]*nervv1.ScopeConfig),
		roomStates:   make(map[string]*nervv1.RoomStateHeader),
		artifacts: make(map[string]struct {
			desc *nervv1.ArtifactDescriptor
			data []byte
		}),
		leases:       make(map[string]*nervv1.LeaseRecord),
		triggers:     make(map[string]*nervv1.TriggerRule),
		cards:        make(map[string]*nervv1.PendingConfirmationCard),
		nativePaylds: make(map[string][]byte),
		proposals:    make(map[string]*nervv1.ProposalChange),
		delegations:  make(map[string]*nervv1.Delegation),
		revocations:  make(map[string]*nervv1.RevocationStatus),
		ops:          make(map[string]*nervv1.OpResult),
		seqByScope:   make(map[string]uint64),
	}
}

// NewServer 一步构造可直接投入测试或本地联调的完整网关 Server 与底层 Backend/KV。
func NewServer(cfg gateway.Config) (*server.Server, *Backend, *MemKV) {
	if cfg.AuthorityID == "" {
		cfg.AuthorityID = "hub-local"
	}
	if cfg.AuthorityName == "" {
		cfg.AuthorityName = "Nerv Local Authority"
	}
	b := NewBackend(cfg.AuthorityID, cfg.AuthorityName)
	kv := NewMemKV()
	srv := server.New(cfg, server.Deps{
		KV:              kv,
		Mesh:            b,
		Swarm:           b,
		Collab:          b,
		Inbox:           b,
		Diagnostic:      b,
		Federation:      b,
		FederationAdmin: b,
		Operator:        b,
		HomePlacement:   b,
		AgentLifecycle:  b,
		ConsoleApproval: b,
		Barriers:        b,
	})
	return srv, b, kv
}

func opKeyStr(k *nervv1.OpKey) string {
	if k == nil {
		return ""
	}
	return k.GetIssuer() + "|" + k.GetSubjectId() + "|" + k.GetTargetScope() + "|" + k.GetOpId()
}

func (b *Backend) acceptOpLocked(key *nervv1.OpKey, ref *nervv1.EventRef) *nervv1.OpResult {
	res := &nervv1.OpResult{
		Key:    proto.Clone(key).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(key).(*nervv1.OpKey),
			EventRef:      proto.Clone(ref).(*nervv1.EventRef),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   b.authorityID,
			IssuedAt:      timestamppb.Now(),
		},
	}
	b.ops[opKeyStr(key)] = proto.Clone(res).(*nervv1.OpResult)
	return res
}

// SeedCard 向测试后端注入一张待确认卡片（及可选原生载荷）。
func (b *Backend) SeedCard(card *nervv1.PendingConfirmationCard, nativePayload []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cards[card.GetCardId()] = proto.Clone(card).(*nervv1.PendingConfirmationCard)
	if len(nativePayload) > 0 {
		b.nativePaylds[card.GetCardId()] = slices.Clone(nativePayload)
	}
}

// SeedAgent 向测试后端注入 Agent 及其白盒诊断解释。
func (b *Backend) SeedAgent(agent *nervv1.Agent, exp *nervv1.AgentExplanation) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.agents[agent.GetAgentId()] = proto.Clone(agent).(*nervv1.Agent)
	if exp != nil {
		b.explanations[agent.GetAgentId()] = proto.Clone(exp).(*nervv1.AgentExplanation)
	}
}

// CurrentBarriers 实现 streaming.BarrierProvider。
func (b *Backend) CurrentBarriers(_ context.Context) ([]*nervv1.EventRef, map[string]uint64) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var refs []*nervv1.EventRef
	for scope, seq := range b.seqByScope {
		if u, err := spi.ParseScopeRef(scope); err == nil {
			refs = append(refs, &nervv1.EventRef{
				StreamKey: u.StreamKey,
				Seq:       seq,
			})
		}
	}
	revs := map[string]uint64{
		"stop_epoch": b.stopEpoch,
	}
	return refs, revs
}

// ---------------- MeshBackend ----------------

func (b *Backend) ListNodes(_ context.Context, req *nervv1.ListNodesRequest) (*nervv1.ListNodesResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*nervv1.Node
	for _, n := range b.nodes {
		if req.GetOwnerId() != "" && n.GetOwnerId() != req.GetOwnerId() {
			continue
		}
		if req.GetStateFilter() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_UNSPECIFIED && n.GetState() != req.GetStateFilter() {
			continue
		}
		out = append(out, proto.Clone(n).(*nervv1.Node))
	}
	return &nervv1.ListNodesResponse{Nodes: out}, nil
}

func (b *Backend) GetNode(_ context.Context, req *nervv1.GetNodeRequest) (*nervv1.GetNodeResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	n, ok := b.nodes[req.GetNodeId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "节点 %s 不存在", req.GetNodeId())
	}
	return &nervv1.GetNodeResponse{Node: proto.Clone(n).(*nervv1.Node)}, nil
}

func (b *Backend) ReportNodeBeacon(_ context.Context, req *nervv1.ReportNodeBeaconRequest) (*nervv1.ReportNodeBeaconResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	bc := req.GetBeacon()
	n, exists := b.nodes[bc.GetNodeId()]
	if !exists {
		n = &nervv1.Node{
			NodeId:         bc.GetNodeId(),
			OwnerId:        req.GetOpKey().GetSubjectId(),
			Track:          nervv1.NodeTrack_NODE_TRACK_USER_OWNED,
			State:          nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING,
			NodeStateEpoch: 1,
		}
		b.nodes[bc.GetNodeId()] = n
	}
	n.Beacon = proto.Clone(bc).(*nervv1.NodeBeacon)
	n.Online = true
	n.UpdatedAt = timestamppb.Now()
	res := b.acceptOpLocked(req.GetOpKey(), nil)
	return &nervv1.ReportNodeBeaconResponse{Result: res, Node: proto.Clone(n).(*nervv1.Node)}, nil
}

func (b *Backend) WatchNodeBeacons(_ context.Context, _ *nervv1.WatchNodeBeaconsRequest) (<-chan *nervv1.WatchNodeBeaconsResponse, error) {
	ch := make(chan *nervv1.WatchNodeBeaconsResponse, len(b.nodes))
	b.mu.RLock()
	for _, n := range b.nodes {
		ch <- &nervv1.WatchNodeBeaconsResponse{Node: proto.Clone(n).(*nervv1.Node)}
	}
	b.mu.RUnlock()
	close(ch)
	return ch, nil
}

func (b *Backend) UpdateNodeState(_ context.Context, req *nervv1.UpdateNodeStateRequest) (*nervv1.UpdateNodeStateResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, ok := b.nodes[req.GetNodeId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "节点 %s 不存在", req.GetNodeId())
	}
	if req.GetExpectedNodeStateEpoch() > 0 && n.GetNodeStateEpoch() != req.GetExpectedNodeStateEpoch() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "node_state_epoch 冲突")
	}
	n.State = req.GetTargetState()
	n.NodeStateEpoch++
	if len(req.GetAllowedSwarms()) > 0 {
		n.AllowedSwarms = slices.Clone(req.GetAllowedSwarms())
	}
	if req.GetResourceOwner() != "" {
		n.ResourceOwner = req.GetResourceOwner()
	}
	if req.GetBillingPayer() != "" {
		n.BillingPayer = req.GetBillingPayer()
	}
	n.UpdatedAt = timestamppb.Now()
	res := b.acceptOpLocked(req.GetOpKey(), nil)
	return &nervv1.UpdateNodeStateResponse{Result: res, Node: proto.Clone(n).(*nervv1.Node)}, nil
}

func (b *Backend) GetTopology(_ context.Context, _ *nervv1.GetTopologyRequest) (*nervv1.GetTopologyResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	nodes := make([]*nervv1.Node, 0, len(b.nodes))
	for _, n := range b.nodes {
		nodes = append(nodes, proto.Clone(n).(*nervv1.Node))
	}
	return &nervv1.GetTopologyResponse{Nodes: nodes}, nil
}

// ---------------- SwarmBackend ----------------

func (b *Backend) CreateProject(_ context.Context, req *nervv1.CreateProjectRequest) (*nervv1.CreateProjectResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := "proj_" + uuid.NewString()[:8]
	p := &nervv1.Project{
		ProjectId:     id,
		Name:          req.GetName(),
		OwnerId:       req.GetOpKey().GetSubjectId(),
		RepoIds:       slices.Clone(req.GetRepoIds()),
		ForumScopeRef: fmt.Sprintf("forum://%s/project.%s/1", b.authorityID, id),
		CreatedAt:     timestamppb.Now(),
	}
	b.projects[id] = p
	return &nervv1.CreateProjectResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil), Project: proto.Clone(p).(*nervv1.Project)}, nil
}

func (b *Backend) ListProjects(_ context.Context, _ *nervv1.ListProjectsRequest) (*nervv1.ListProjectsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]*nervv1.Project, 0, len(b.projects))
	for _, p := range b.projects {
		out = append(out, proto.Clone(p).(*nervv1.Project))
	}
	return &nervv1.ListProjectsResponse{Projects: out}, nil
}

func (b *Backend) StartSwarm(_ context.Context, req *nervv1.StartSwarmRequest) (*nervv1.StartSwarmResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := "swarm_" + uuid.NewString()[:8]
	sk := &nervv1.StreamKey{
		AuthorityId: b.authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     id,
		HomeEpoch:   1,
	}
	sw := &nervv1.Swarm{
		SwarmId:       id,
		ProjectId:     req.GetProjectId(),
		AuthorityId:   b.authorityID,
		HomeStream:    sk,
		MembershipRev: 1,
		SignerSetRev:  1,
		GovernanceRev: 1,
		TrustMode:     nervv1.TrustMode_TRUST_MODE_OPEN,
		Brief: &nervv1.SwarmBrief{
			SwarmId:       id,
			Rev:           1,
			Title:         req.GetInitialBriefTitle(),
			Body:          req.GetInitialBriefBody(),
			GovernanceRev: 1,
			SignerSetRev:  1,
			UpdatedAt:     timestamppb.Now(),
		},
		CreatedAt: timestamppb.Now(),
	}
	b.swarms[id] = sw
	return &nervv1.StartSwarmResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil), Swarm: proto.Clone(sw).(*nervv1.Swarm)}, nil
}

func (b *Backend) PromoteSession(_ context.Context, req *nervv1.PromoteSessionRequest) (*nervv1.PromoteSessionResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	swID := "swarm_" + uuid.NewString()[:8]
	agID := "agent_coord_" + uuid.NewString()[:8]
	sw := &nervv1.Swarm{
		SwarmId:     swID,
		ProjectId:   req.GetProjectId(),
		AuthorityId: b.authorityID,
		HomeStream: &nervv1.StreamKey{
			AuthorityId: b.authorityID,
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     swID,
			HomeEpoch:   1,
		},
		TrustMode: nervv1.TrustMode_TRUST_MODE_OPEN,
		CreatedAt: timestamppb.Now(),
	}
	ownership := nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED
	if req.GetAdopt() {
		ownership = nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED
	}
	ag := &nervv1.Agent{
		AgentId:      agID,
		SwarmId:      swID,
		Name:         "coordinator",
		Role:         "coordinator",
		RoleFlags:    []string{"envoy"},
		Ownership:    ownership,
		TrustTier:    nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		McpRole:      nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER,
		RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}
	b.swarms[swID] = sw
	b.agents[agID] = ag
	return &nervv1.PromoteSessionResponse{
		Result:                b.acceptOpLocked(req.GetOpKey(), nil),
		Swarm:                 proto.Clone(sw).(*nervv1.Swarm),
		Coordinator:           proto.Clone(ag).(*nervv1.Agent),
		OriginalSessionLinked: false,
		LinkNote:              "原会话无宿主上行桥，未建立 Link；请使用 nervctl chat 交互",
	}, nil
}

func (b *Backend) ControlAgent(_ context.Context, req *nervv1.ControlAgentRequest) (*nervv1.ControlAgentResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ag, ok := b.agents[req.GetAgentId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %s 不存在", req.GetAgentId())
	}
	switch req.GetAction() {
	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL:
		ag.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF:
		ag.RunEpoch++
		ag.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER:
		ag.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WORKING
	}
	return &nervv1.ControlAgentResponse{
		Result: b.acceptOpLocked(req.GetOpKey(), nil),
		Agent:  proto.Clone(ag).(*nervv1.Agent),
	}, nil
}

func (b *Backend) CancelTurn(_ context.Context, req *nervv1.CancelTurnRequest) (*nervv1.CancelTurnResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ag, ok := b.agents[req.GetAgentId()]; ok {
		ag.TurnOpen = false
		ag.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
	}
	return &nervv1.CancelTurnResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil)}, nil
}

func (b *Backend) EmergencyStop(_ context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stopEpoch++
	target := req.GetAgentId()
	if target == "" {
		target = req.GetSwarmId()
	}
	if target == "" {
		target = req.GetNodeId()
	}
	return &nervv1.EmergencyStopResponse{
		Result:       b.acceptOpLocked(req.GetOpKey(), nil),
		OverallPhase: nervv1.StopPhase_STOP_PHASE_STOPPED,
		StopEpoch:    b.stopEpoch,
		Targets: []*nervv1.StopTargetOutcome{
			{TargetId: target, Phase: nervv1.StopPhase_STOP_PHASE_STOPPED, Detail: req.GetReason()},
		},
	}, nil
}

func (b *Backend) GetMeshOverview(_ context.Context, _ *nervv1.GetMeshOverviewRequest) (*nervv1.GetMeshOverviewResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var summaries []*nervv1.SwarmSummary
	for _, sw := range b.swarms {
		summaries = append(summaries, &nervv1.SwarmSummary{
			SwarmId:     sw.GetSwarmId(),
			ProjectId:   sw.GetProjectId(),
			StatusBadge: "green",
		})
	}
	var pendingCards uint32
	for _, c := range b.cards {
		if c.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			pendingCards++
		}
	}
	return &nervv1.GetMeshOverviewResponse{
		Swarms:            summaries,
		PendingCardsTotal: pendingCards,
	}, nil
}

func (b *Backend) GetSwarmSnapshot(_ context.Context, req *nervv1.GetSwarmSnapshotRequest) (*nervv1.GetSwarmSnapshotResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	sw, ok := b.swarms[req.GetSwarmId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Swarm %s 不存在", req.GetSwarmId())
	}
	var ags []*nervv1.Agent
	for _, a := range b.agents {
		if a.GetSwarmId() == req.GetSwarmId() {
			ags = append(ags, proto.Clone(a).(*nervv1.Agent))
		}
	}
	return &nervv1.GetSwarmSnapshotResponse{Swarm: proto.Clone(sw).(*nervv1.Swarm), Agents: ags}, nil
}

func (b *Backend) NotifySelf(_ context.Context, req *nervv1.NotifySelfRequest) (*nervv1.NotifySelfResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return &nervv1.NotifySelfResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil)}, nil
}

// ---------------- CollabBackend ----------------

func (b *Backend) PostMessage(_ context.Context, req *nervv1.PostMessageRequest) (*nervv1.PostMessageResponse, error) {
	u, err := spi.ParseScopeRef(req.GetScopeRef())
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seqByScope[req.GetScopeRef()]++
	seq := b.seqByScope[req.GetScopeRef()]
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%s", req.GetScopeRef(), seq, req.GetBody())))
	ref := &nervv1.EventRef{
		StreamKey:   u.StreamKey,
		Seq:         seq,
		EventDigest: digest[:],
	}
	uri, _ := spi.FormatEventRefURI(ref)
	msg := &nervv1.BoardMessage{
		Ref:              ref,
		ScopeRef:         req.GetScopeRef(),
		EventUri:         uri,
		Channel:          req.GetChannel(),
		From:             req.GetOpKey().GetSubjectId(),
		Intent:           req.GetIntent(),
		Title:            req.GetTitle(),
		Body:             req.GetBody(),
		ExplicitMentions: slices.Clone(req.GetExplicitMentions()),
		ResolvedMentions: slices.Clone(req.GetExplicitMentions()),
		RefUris:          slices.Clone(req.GetRefUris()),
		Round:            req.GetRound(),
		CreatedAt:        timestamppb.Now(),
	}
	b.messages[req.GetScopeRef()] = append(b.messages[req.GetScopeRef()], msg)
	return &nervv1.PostMessageResponse{
		Result:  b.acceptOpLocked(req.GetOpKey(), ref),
		Message: proto.Clone(msg).(*nervv1.BoardMessage),
	}, nil
}

func (b *Backend) ReadMessages(_ context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	all := b.messages[req.GetScopeRef()]
	seqSet := make(map[uint64]struct{}, len(req.GetSeqs()))
	for _, s := range req.GetSeqs() {
		seqSet[s] = struct{}{}
	}
	var out []*nervv1.BoardMessage
	for _, m := range all {
		if req.GetChannel() != "" && m.GetChannel() != req.GetChannel() {
			continue
		}
		if len(seqSet) > 0 {
			if _, ok := seqSet[m.GetRef().GetSeq()]; !ok {
				continue
			}
		} else if req.GetAfterRef() != nil && m.GetRef().GetSeq() <= req.GetAfterRef().GetSeq() {
			continue
		}
		out = append(out, proto.Clone(m).(*nervv1.BoardMessage))
		if req.GetLimit() > 0 && uint32(len(out)) >= req.GetLimit() {
			break
		}
	}
	var rs *nervv1.RoomStateHeader
	if st, ok := b.roomStates[req.GetScopeRef()]; ok {
		rs = proto.Clone(st).(*nervv1.RoomStateHeader)
	}
	return &nervv1.ReadMessagesResponse{Messages: out, RoomState: rs}, nil
}

func (b *Backend) SendDirectMessage(_ context.Context, req *nervv1.SendDirectMessageRequest) (*nervv1.SendDirectMessageResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	msg := &nervv1.BoardMessage{
		From:      req.GetOpKey().GetSubjectId(),
		Body:      req.GetBody(),
		CreatedAt: timestamppb.Now(),
	}
	return &nervv1.SendDirectMessageResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil), Message: msg}, nil
}

func (b *Backend) ManageChannel(_ context.Context, req *nervv1.ManageChannelRequest) (*nervv1.ManageChannelResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return &nervv1.ManageChannelResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil)}, nil
}

func (b *Backend) CreateRoom(_ context.Context, req *nervv1.CreateRoomRequest) (*nervv1.CreateRoomResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cfg := proto.Clone(req.GetConfig()).(*nervv1.ScopeConfig)
	if cfg.GetScopeId() == "" {
		cfg.ScopeId = "room_" + uuid.NewString()[:8]
	}
	ref := fmt.Sprintf("room://%s/%s/1", b.authorityID, cfg.GetScopeId())
	b.rooms[ref] = cfg
	b.roomStates[ref] = &nervv1.RoomStateHeader{
		Rhythm: cfg.GetRhythm(),
		Phase:  nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_OPEN,
	}
	return &nervv1.CreateRoomResponse{
		Result:       b.acceptOpLocked(req.GetOpKey(), nil),
		RoomScopeRef: ref,
		Config:       proto.Clone(cfg).(*nervv1.ScopeConfig),
	}, nil
}

func (b *Backend) ControlRoom(_ context.Context, req *nervv1.ControlRoomRequest) (*nervv1.ControlRoomResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.roomStates[req.GetRoomScopeRef()]
	if !ok {
		st = &nervv1.RoomStateHeader{}
		b.roomStates[req.GetRoomScopeRef()] = st
	}
	switch req.GetAction() {
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND:
		if req.GetRoundSpec() != nil {
			st.Round = req.GetRoundSpec().GetRound()
		}
		st.Phase = nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND:
		st.Phase = nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE:
		st.Phase = nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_CLOSED
	}
	return &nervv1.ControlRoomResponse{
		Result:    b.acceptOpLocked(req.GetOpKey(), nil),
		RoomState: proto.Clone(st).(*nervv1.RoomStateHeader),
	}, nil
}

func (b *Backend) BrowseForum(ctx context.Context, req *nervv1.BrowseForumRequest) (*nervv1.BrowseForumResponse, error) {
	r, err := b.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: req.GetScopeRef(), Limit: req.GetLimit()})
	if err != nil {
		return nil, err
	}
	return &nervv1.BrowseForumResponse{Posts: r.GetMessages()}, nil
}

func (b *Backend) SearchForum(_ context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var matches []*nervv1.BoardMessage
	for _, m := range b.messages[req.GetScopeRef()] {
		if strings.Contains(m.GetBody(), req.GetQuery()) || strings.Contains(m.GetTitle(), req.GetQuery()) {
			matches = append(matches, proto.Clone(m).(*nervv1.BoardMessage))
		}
	}
	return &nervv1.SearchForumResponse{Matches: matches}, nil
}

func (b *Backend) ResolveRef(_ context.Context, _ *nervv1.Principal, req *nervv1.ResolveRefRequest) (*nervv1.ResolveRefResponse, error) {
	u, err := spi.ParseRefURI(req.GetUri())
	if err != nil {
		return nil, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if u.IsArtifact() {
		a, ok := b.artifacts[req.GetUri()]
		if !ok {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "artifact 不存在: %s", req.GetUri())
		}
		return &nervv1.ResolveRefResponse{
			Uri:            req.GetUri(),
			AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
			Artifact:       proto.Clone(a.desc).(*nervv1.ArtifactDescriptor),
			ArtifactBytes:  slices.Clone(a.data),
		}, nil
	}
	scopeRef, _ := spi.FormatScopeRef(u.StreamKey)
	for _, m := range b.messages[scopeRef] {
		if m.GetRef().GetSeq() == u.Seq {
			return &nervv1.ResolveRefResponse{
				Uri:            req.GetUri(),
				AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
				Message:        proto.Clone(m).(*nervv1.BoardMessage),
			}, nil
		}
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "引用不存在: %s", req.GetUri())
}

func (b *Backend) PutArtifact(_ context.Context, req *nervv1.PutArtifactRequest) (*nervv1.PutArtifactResponse, error) {
	sum := sha256.Sum256(req.GetData())
	hexStr := hex.EncodeToString(sum[:])
	uri, _ := spi.FormatArtifactURI(hexStr)
	desc := &nervv1.ArtifactDescriptor{
		Uri:              uri,
		Sha256:           hexStr,
		SizeBytes:        uint64(len(req.GetData())),
		MediaType:        req.GetMediaType(),
		WorkspaceBinding: proto.Clone(req.GetWorkspaceBinding()).(*nervv1.WorkspaceBinding),
		LocalOnly:        req.GetLocalOnly(),
		CreatedAt:        timestamppb.Now(),
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.artifacts[uri] = struct {
		desc *nervv1.ArtifactDescriptor
		data []byte
	}{desc: desc, data: slices.Clone(req.GetData())}
	return &nervv1.PutArtifactResponse{
		Result:     b.acceptOpLocked(req.GetOpKey(), nil),
		Descriptor_: proto.Clone(desc).(*nervv1.ArtifactDescriptor),
	}, nil
}

func (b *Backend) GetArtifact(_ context.Context, _ *nervv1.Principal, req *nervv1.GetArtifactRequest) (*nervv1.GetArtifactResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	a, ok := b.artifacts[req.GetUri()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "artifact 不存在: %s", req.GetUri())
	}
	return &nervv1.GetArtifactResponse{
		Descriptor_: proto.Clone(a.desc).(*nervv1.ArtifactDescriptor),
		Data:        slices.Clone(a.data),
	}, nil
}

func (b *Backend) OperateLease(_ context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.OperateLeaseResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := req.GetRepoId() + "|" + req.GetTargetRef()
	rec := &nervv1.LeaseRecord{
		RepoId:     req.GetRepoId(),
		TargetRef:  req.GetTargetRef(),
		GrantEpoch: req.GetGrantEpoch() + 1,
		ExpiresAt:  timestamppb.New(time.Now().Add(time.Duration(max(req.GetTtlSeconds(), 60)) * time.Second)),
	}
	b.leases[k] = rec
	return &nervv1.OperateLeaseResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil), Lease: proto.Clone(rec).(*nervv1.LeaseRecord)}, nil
}

func (b *Backend) PublishRef(_ context.Context, req *nervv1.PublishRefRequest) (*nervv1.PublishRefResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return &nervv1.PublishRefResponse{Result: b.acceptOpLocked(req.GetKey(), nil)}, nil
}

func (b *Backend) QueryTrace(_ context.Context, _ *nervv1.Principal, req *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	return &nervv1.QueryTraceResponse{TraceId: req.GetTraceId()}, nil
}

func (b *Backend) UpsertTrigger(_ context.Context, req *nervv1.UpsertTriggerRequest) (*nervv1.UpsertTriggerResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := proto.Clone(req.GetRule()).(*nervv1.TriggerRule)
	b.triggers[r.GetRuleId()] = r
	return &nervv1.UpsertTriggerResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil), Rule: proto.Clone(r).(*nervv1.TriggerRule)}, nil
}

// ---------------- InboxBackend ----------------

func (b *Backend) ListInbox(_ context.Context, req *nervv1.ListInboxRequest) (*nervv1.ListInboxResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var items []*nervv1.InboxItem
	var pending uint32
	for _, c := range b.cards {
		if !req.GetIncludeResolved() && c.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		if len(req.GetKindFilters()) > 0 && !slices.Contains(req.GetKindFilters(), c.GetKind()) {
			continue
		}
		if c.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			pending++
		}
		items = append(items, &nervv1.InboxItem{
			ItemId:    "item_" + c.GetCardId(),
			Kind:      c.GetKind(),
			Card:      proto.Clone(c).(*nervv1.PendingConfirmationCard),
			UpdatedAt: c.GetCreatedAt(),
		})
	}
	return &nervv1.ListInboxResponse{Items: items, PendingCardsTotal: pending}, nil
}

func (b *Backend) GetCard(_ context.Context, req *nervv1.GetCardRequest) (*nervv1.GetCardResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, c := range b.cards {
		if (req.GetCardId() != "" && c.GetCardId() == req.GetCardId()) ||
			(req.GetShortCode() != "" && strings.EqualFold(c.GetShortCode(), req.GetShortCode())) {
			return &nervv1.GetCardResponse{Card: proto.Clone(c).(*nervv1.PendingConfirmationCard)}, nil
		}
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡不存在")
}

func (b *Backend) PrepareSignRequest(_ context.Context, req *nervv1.PrepareSignRequestRequest) (*nervv1.PrepareSignRequestResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	nonce := make([]byte, 16)
	_, _ = rand.Read(nonce)
	expires := time.Now().UTC().Add(5 * time.Minute)
	digest, err := spi.ComputeActionDigest(req.GetActionType(), req.GetTypedParamsBytes(), req.GetExpectedResourceRev(), 1, nonce, expires.UnixNano())
	if err != nil {
		return nil, err
	}
	cardID := "card_" + uuid.NewString()[:8]
	shortCode := strings.ToUpper(hex.EncodeToString(nonce[:2]) + "-" + hex.EncodeToString(nonce[2:4]))
	card := &nervv1.PendingConfirmationCard{
		CardId:                  cardID,
		CardRev:                 1,
		Kind:                    nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:                   nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:                 req.GetOpKey().GetSubjectId(),
		AuthorityId:             b.authorityID,
		AuthorityName:           b.authorityNm,
		ShortCode:               shortCode,
		ActionType:              req.GetActionType(),
		ActionDigest:            digest,
		ResourceRev:             req.GetExpectedResourceRev(),
		PolicyRev:               1,
		Nonce:                   nonce,
		RequiredPresence:        nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		OperatorSummaryUnsigned: req.GetOperatorSummaryUnsigned(),
		ExpiresAt:               timestamppb.New(expires),
		CreatedAt:               timestamppb.Now(),
	}
	b.cards[cardID] = card
	return &nervv1.PrepareSignRequestResponse{
		Result:           b.acceptOpLocked(req.GetOpKey(), nil),
		CardId:           cardID,
		ShortCode:        shortCode,
		AuthorityId:      b.authorityID,
		AuthorityName:    b.authorityNm,
		ActionDigest:     digest,
		RequiredPresence: card.RequiredPresence,
		ExpiresAt:        card.ExpiresAt,
	}, nil
}

func (b *Backend) DecideCard(_ context.Context, req *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.cards[req.GetCardId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", req.GetCardId())
	}
	if req.GetExpectedCardRev() > 0 && c.GetCardRev() != req.GetExpectedCardRev() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "card_rev 冲突")
	}
	c.State = nervv1.CardState_CARD_STATE_DECIDED
	c.CardRev++
	return &nervv1.DecideCardResponse{
		Result:     b.acceptOpLocked(req.GetOpKey(), nil),
		CardState:  c.State,
		NewCardRev: c.CardRev,
	}, nil
}

func (b *Backend) GetNativePayload(_ context.Context, req *nervv1.GetNativePayloadRequest) (*nervv1.GetNativePayloadResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	c, ok := b.cards[req.GetCardId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", req.GetCardId())
	}
	return &nervv1.GetNativePayloadResponse{
		PayloadBytes:  slices.Clone(b.nativePaylds[req.GetCardId()]),
		RequestDigest: slices.Clone(c.GetRequestDigest()),
		OptionsDigest: slices.Clone(c.GetOptionsDigest()),
		DeliveryMode:  c.GetPayloadDeliveryMode(),
		ExpiresAt:     c.GetExpiresAt(),
	}, nil
}

// ---------------- DiagnosticBackend ----------------

func (b *Backend) LookupOperation(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	res, ok := b.ops[opKeyStr(key)]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到操作记录")
	}
	return proto.Clone(res).(*nervv1.OpResult), nil
}

func (b *Backend) ExplainAgent(_ context.Context, agentID string) (*nervv1.AgentExplanation, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if exp, ok := b.explanations[agentID]; ok {
		return proto.Clone(exp).(*nervv1.AgentExplanation), nil
	}
	ag, ok := b.agents[agentID]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %s 不存在", agentID)
	}
	return &nervv1.AgentExplanation{
		AgentId:      ag.GetAgentId(),
		SwarmId:      ag.GetSwarmId(),
		NodeId:       ag.GetNodeId(),
		InstanceId:   ag.GetInstanceId(),
		RunEpoch:     ag.GetRunEpoch(),
		Ownership:    ag.GetOwnership(),
		RuntimeState: ag.GetRuntimeState(),
		TurnOpen:     ag.GetTurnOpen(),
		QuiesceState: ag.GetQuiesceState(),
		Role:         ag.GetRole(),
		TrustTier:    ag.GetTrustTier(),
		PromptMode:   ag.GetPromptMode(),
		BaselineRev:  ag.GetBaselineRev(),
	}, nil
}

func (b *Backend) GetCacheMetrics(_ context.Context, _ *nervv1.GetCacheMetricsRequest) (*nervv1.GetCacheMetricsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]*nervv1.BucketedCacheMetrics, 0, len(b.cacheMetrics))
	for _, m := range b.cacheMetrics {
		out = append(out, proto.Clone(m).(*nervv1.BucketedCacheMetrics))
	}
	return &nervv1.GetCacheMetricsResponse{Metrics: out}, nil
}

// ---------------- FederationBackend ----------------

func (b *Backend) Propose(_ context.Context, req *nervv1.ProposeRequest) (*nervv1.ProposeResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := "chg_" + uuid.NewString()[:8]
	digest := sha256.Sum256(req.GetTypedDelta())
	prop := &nervv1.ProposalChange{
		ChangeId:        id,
		ResourceKind:    req.GetResourceKind(),
		ResourceKey:     req.GetResourceKey(),
		BaseRev:         req.GetBaseRev(),
		TypedDelta:      slices.Clone(req.GetTypedDelta()),
		ChangeDigest:    digest[:],
		GovernanceRev:   1,
		SignerSetRev:    1,
		RequiredSigners: []string{req.GetOpKey().GetSubjectId()},
		State:           nervv1.ProposalState_PROPOSAL_STATE_PROPOSED,
		ExpiresAt:       req.GetExpiresAt(),
		CreatedAt:       timestamppb.Now(),
	}
	cardID := "card_prop_" + id
	b.proposals[id] = prop
	b.cards[cardID] = &nervv1.PendingConfirmationCard{
		CardId:        cardID,
		CardRev:       1,
		Kind:          nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:         nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:       req.GetOpKey().GetSubjectId(),
		AuthorityId:   b.authorityID,
		AuthorityName: b.authorityNm,
		ActionType:    "sign_proposal",
		ActionDigest:  digest[:],
		CreatedAt:     timestamppb.Now(),
	}
	return &nervv1.ProposeResponse{
		Result:        b.acceptOpLocked(req.GetOpKey(), nil),
		Proposal:      proto.Clone(prop).(*nervv1.ProposalChange),
		OpenedCardIds: []string{cardID},
	}, nil
}

func (b *Backend) SignProposal(_ context.Context, req *nervv1.SignProposalRequest) (*nervv1.SignProposalResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	prop, ok := b.proposals[req.GetChangeId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 不存在", req.GetChangeId())
	}
	signer := req.GetOpKey().GetSubjectId()
	if !slices.Contains(prop.SignedBy, signer) {
		prop.SignedBy = append(prop.SignedBy, signer)
	}
	if len(prop.SignedBy) >= len(prop.RequiredSigners) {
		prop.State = nervv1.ProposalState_PROPOSAL_STATE_COMMITTED
	}
	return &nervv1.SignProposalResponse{
		Result:   b.acceptOpLocked(req.GetOpKey(), nil),
		Proposal: proto.Clone(prop).(*nervv1.ProposalChange),
	}, nil
}

func (b *Backend) GetProposal(_ context.Context, req *nervv1.GetProposalRequest) (*nervv1.GetProposalResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	prop, ok := b.proposals[req.GetChangeId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 不存在", req.GetChangeId())
	}
	return &nervv1.GetProposalResponse{Proposal: proto.Clone(prop).(*nervv1.ProposalChange)}, nil
}

func (b *Backend) GrantDelegation(_ context.Context, req *nervv1.GrantDelegationRequest) (*nervv1.GrantDelegationResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := proto.Clone(req.GetDelegation()).(*nervv1.Delegation)
	if d.GetDelegationId() == "" {
		d.DelegationId = "del_" + uuid.NewString()[:8]
	}
	d.DelegationRev++
	b.delegations[d.GetDelegationId()] = d
	return &nervv1.GrantDelegationResponse{
		Result:     b.acceptOpLocked(req.GetOpKey(), nil),
		Delegation: proto.Clone(d).(*nervv1.Delegation),
	}, nil
}

func (b *Backend) RevokeDelegation(_ context.Context, req *nervv1.RevokeDelegationRequest) (*nervv1.RevokeDelegationResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.delegations, req.GetDelegationId())
	return &nervv1.RevokeDelegationResponse{Result: b.acceptOpLocked(req.GetOpKey(), nil)}, nil
}

func (b *Backend) ListDelegations(_ context.Context, req *nervv1.ListDelegationsRequest) (*nervv1.ListDelegationsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*nervv1.Delegation
	for _, d := range b.delegations {
		if req.GetOwnerId() != "" && d.GetOwnerId() != req.GetOwnerId() {
			continue
		}
		out = append(out, proto.Clone(d).(*nervv1.Delegation))
	}
	return &nervv1.ListDelegationsResponse{Delegations: out}, nil
}

func (b *Backend) RevokePeer(_ context.Context, req *nervv1.RevokePeerRequest) (*nervv1.RevokePeerResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.revocations[req.GetPeerOwnerId()]
	var nextEpoch uint64 = 1
	if ok {
		nextEpoch = st.GetAuthEpoch() + 1
	} else if req.GetExpectedAuthEpoch() > 0 {
		nextEpoch = req.GetExpectedAuthEpoch() + 1
	}
	st = &nervv1.RevocationStatus{
		AuthorityId:  b.authorityID,
		PeerOwnerId:  req.GetPeerOwnerId(),
		AuthEpoch:    nextEpoch,
		Phase:        nervv1.RevocationPhase_REVOCATION_PHASE_DENIED,
		AccessClosed: true,
		CommittedAt:  timestamppb.Now(),
	}
	b.revocations[req.GetPeerOwnerId()] = st
	return &nervv1.RevokePeerResponse{
		Result: b.acceptOpLocked(req.GetOpKey(), nil),
		Status: proto.Clone(st).(*nervv1.RevocationStatus),
	}, nil
}

func (b *Backend) GetRevocationStatus(_ context.Context, req *nervv1.GetRevocationStatusRequest) (*nervv1.GetRevocationStatusResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	st, ok := b.revocations[req.GetPeerOwnerId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到撤权记录: %s", req.GetPeerOwnerId())
	}
	return &nervv1.GetRevocationStatusResponse{Status: proto.Clone(st).(*nervv1.RevocationStatus)}, nil
}

var _ = maps.Copy[map[string]uint64, map[string]uint64]
