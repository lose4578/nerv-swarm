package mockserver

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (b *Backend) ListAgents(_ context.Context, viewer *nervv1.Principal, req *nervv1.ListAgentsRequest) (*nervv1.ListAgentsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*nervv1.Agent
	for _, ag := range b.agents {
		if req.GetSwarmId() != "" && ag.GetSwarmId() != req.GetSwarmId() {
			continue
		}
		if req.GetNodeId() != "" && ag.GetNodeId() != req.GetNodeId() {
			continue
		}
		if req.GetRole() != "" && ag.GetRole() != req.GetRole() {
			continue
		}
		if req.GetOwnerId() != "" && ag.GetOwnerId() != req.GetOwnerId() {
			continue
		}
		if len(req.GetRuntimeStates()) > 0 && !slices.Contains(req.GetRuntimeStates(), ag.GetRuntimeState()) {
			continue
		}
		cp := proto.Clone(ag).(*nervv1.Agent)
		if viewer != nil && viewer.GetOwnerId() != "" && cp.GetOwnerId() != "" && cp.GetOwnerId() != viewer.GetOwnerId() {
			cp.BlockedReason = ""
			cp.WorkspaceBinding = nil
			cp.Redacted = true
		}
		out = append(out, cp)
	}
	return &nervv1.ListAgentsResponse{Agents: out}, nil
}

func (b *Backend) StartAgent(_ context.Context, req *nervv1alpha1.StartAgentRequest) (*nervv1alpha1.StartAgentResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := "agent_" + uuid.NewString()[:8]
	role := req.GetRole()
	if role == "" {
		role = "worker"
	}
	name := req.GetName()
	if name == "" {
		name = role + "-" + id[len(id)-4:]
	}
	ag := &nervv1.Agent{
		AgentId:          id,
		SwarmId:          req.GetSwarmId(),
		Name:             name,
		Role:             role,
		RoleFlags:        slices.Clone(req.GetRoleFlags()),
		Harness:          req.GetHarness(),
		Model:            req.GetModel(),
		OwnerId:          req.GetOpKey().GetSubjectId(),
		NodeId:           req.GetNodeId(),
		Ownership:        nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		PromptMode:       req.GetPromptMode(),
		WorkspaceBinding: req.GetWorkspaceBinding(),
		RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}
	b.agents[id] = ag
	return &nervv1alpha1.StartAgentResponse{
		Result: b.acceptOpLocked(req.GetOpKey(), nil),
		Agent:  proto.Clone(ag).(*nervv1.Agent),
	}, nil
}

func (b *Backend) ListSwarms(_ context.Context, req *nervv1.ListSwarmsRequest) (*nervv1.ListSwarmsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*nervv1.Swarm
	for _, sw := range b.swarms {
		if req.GetProjectId() != "" && sw.GetProjectId() != req.GetProjectId() {
			continue
		}
		out = append(out, proto.Clone(sw).(*nervv1.Swarm))
	}
	return &nervv1.ListSwarmsResponse{Swarms: out}, nil
}

func (b *Backend) ListProfiles(_ context.Context, _ *nervv1alpha1.ListProfilesRequest) (*nervv1alpha1.ListProfilesResponse, error) {
	return &nervv1alpha1.ListProfilesResponse{
		Profiles: []*nervv1alpha1.ProfileSummary{
			{
				ProfileName: "local",
				PromptMode:  nervv1.PromptMode_PROMPT_MODE_DEFAULT,
				Builtin:     true,
			},
		},
	}, nil
}

func (b *Backend) BrowseNodeDirectories(_ context.Context, _ *nervv1.Principal, req *nervv1alpha1.BrowseNodeDirectoriesRequest) (*nervv1alpha1.BrowseNodeDirectoriesResponse, error) {
	resolved := strings.TrimSpace(req.GetPath())
	if resolved == "" || resolved == "~" {
		resolved = "/home/mock"
	}
	return &nervv1alpha1.BrowseNodeDirectoriesResponse{
		NodeId:       req.GetNodeId(),
		HomeDir:      "/home/mock",
		ResolvedPath: resolved,
		ParentPath:   "/home",
		Recommended: []*nervv1alpha1.DirectoryEntry{
			{Name: "code", Path: "/home/mock/code", IsGitRepo: false},
		},
		Entries: []*nervv1alpha1.DirectoryEntry{
			{Name: "project-a", Path: resolved + "/project-a", IsGitRepo: true},
		},
	}, nil
}

func (b *Backend) CreateNodeDirectory(_ context.Context, _ *nervv1.Principal, req *nervv1alpha1.CreateNodeDirectoryRequest) (*nervv1alpha1.CreateNodeDirectoryResponse, error) {
	name := strings.TrimSpace(req.GetName())
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法的文件夹名称: %q", req.GetName())
	}
	parent := strings.TrimSpace(req.GetParentPath())
	if parent == "" || parent == "~" {
		parent = "/home/mock"
	}
	created := strings.TrimRight(parent, "/") + "/" + name
	return &nervv1alpha1.CreateNodeDirectoryResponse{
		CreatedPath: created,
		Entry: &nervv1alpha1.DirectoryEntry{
			Name:      name,
			Path:      created,
			IsGitRepo: false,
		},
	}, nil
}

func (b *Backend) ListNodeHarnessModels(_ context.Context, _ *nervv1.Principal, req *nervv1alpha1.ListNodeHarnessModelsRequest) (*nervv1alpha1.ListNodeHarnessModelsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var harnesses []*nervv1alpha1.HarnessModelCatalog
	if n, ok := b.nodes[req.GetNodeId()]; ok {
		for _, h := range n.GetBeacon().GetHarnesses() {
			harnesses = append(harnesses, &nervv1alpha1.HarnessModelCatalog{
				Harness:   h,
				Installed: true,
				ProbedAt:  timestamppb.Now(),
			})
		}
	}
	return &nervv1alpha1.ListNodeHarnessModelsResponse{
		NodeId:    req.GetNodeId(),
		Harnesses: harnesses,
	}, nil
}

func (b *Backend) ResumeAfterStop(_ context.Context, req *nervv1.ResumeAfterStopRequest) (*nervv1.ResumeAfterStopResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if req.GetExpectedStopEpoch() > 0 && b.stopEpoch != req.GetExpectedStopEpoch() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "stop_epoch 不匹配")
	}
	return &nervv1.ResumeAfterStopResponse{
		Result:       b.acceptOpLocked(req.GetOpKey(), nil),
		OverallPhase: nervv1.StopPhase_STOP_PHASE_RUNNING,
	}, nil
}

func (b *Backend) ListRooms(_ context.Context, _ *nervv1.Principal, req *nervv1.ListRoomsRequest) (*nervv1.ListRoomsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*nervv1.RoomSummary
	for scopeRef, cfg := range b.rooms {
		if req.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_UNSPECIFIED && cfg.GetRhythm() != req.GetRhythm() {
			continue
		}
		out = append(out, &nervv1.RoomSummary{
			RoomScopeRef: scopeRef,
			Config:       proto.Clone(cfg).(*nervv1.ScopeConfig),
			State:        proto.Clone(b.roomStates[scopeRef]).(*nervv1.RoomStateHeader),
		})
	}
	return &nervv1.ListRoomsResponse{Rooms: out}, nil
}

func (b *Backend) GetRoom(_ context.Context, _ *nervv1.Principal, req *nervv1.GetRoomRequest) (*nervv1.GetRoomResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	cfg, ok := b.rooms[req.GetRoomScopeRef()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "会议室 %s 不存在", req.GetRoomScopeRef())
	}
	return &nervv1.GetRoomResponse{
		Room: &nervv1.RoomSummary{
			RoomScopeRef: req.GetRoomScopeRef(),
			Config:       proto.Clone(cfg).(*nervv1.ScopeConfig),
			State:        proto.Clone(b.roomStates[req.GetRoomScopeRef()]).(*nervv1.RoomStateHeader),
		},
	}, nil
}

func (b *Backend) ListChannels(_ context.Context, viewer *nervv1.Principal, req *nervv1.ListChannelsRequest) (*nervv1.ListChannelsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := []*nervv1.ChannelInfo{
		{
			SwarmId:    req.GetSwarmId(),
			Channel:    "main",
			Kind:       nervv1.ChannelKind_CHANNEL_KIND_MAIN,
			Subscribed: true,
		},
	}
	if req.GetKind() != nervv1.ChannelKind_CHANNEL_KIND_UNSPECIFIED && req.GetKind() != nervv1.ChannelKind_CHANNEL_KIND_MAIN {
		out = nil
	}
	_ = viewer
	return &nervv1.ListChannelsResponse{Channels: out}, nil
}

func (b *Backend) GetThread(_ context.Context, _ *nervv1.Principal, req *nervv1.GetThreadRequest) (*nervv1.GetThreadResponse, error) {
	parsed, err := spi.ParseEventRefURI(req.GetRootUri())
	if err != nil {
		return nil, err
	}
	scopeRef, _ := spi.FormatScopeRef(parsed.StreamKey)
	b.mu.RLock()
	defer b.mu.RUnlock()
	var root *nervv1.BoardMessage
	var replies []*nervv1.BoardMessage
	for _, m := range b.messages[scopeRef] {
		if m.GetRef().GetSeq() == parsed.Seq {
			root = proto.Clone(m).(*nervv1.BoardMessage)
			continue
		}
		for _, p := range m.GetParents() {
			if p.GetSeq() == parsed.Seq {
				replies = append(replies, proto.Clone(m).(*nervv1.BoardMessage))
				break
			}
		}
	}
	if root == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "根消息不存在: %s", req.GetRootUri())
	}
	return &nervv1.GetThreadResponse{Root: root, Replies: replies}, nil
}

func (b *Backend) ReadDirectMessages(_ context.Context, _ *nervv1.Principal, _ *nervv1.ReadDirectMessagesRequest) (*nervv1.ReadDirectMessagesResponse, error) {
	return &nervv1.ReadDirectMessagesResponse{}, nil
}

func (b *Backend) AnswerQuestion(_ context.Context, req *nervv1.AnswerQuestionRequest) (*nervv1.AnswerQuestionResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.cards[req.GetCardId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在")
	}
	if c.GetKind() != nervv1.BlockedKind_BLOCKED_KIND_QUESTION {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅允许对 QUESTION 卡片调用 AnswerQuestion")
	}
	c.State = nervv1.CardState_CARD_STATE_DECIDED
	c.CardRev++
	return &nervv1.AnswerQuestionResponse{
		Result:     b.acceptOpLocked(req.GetOpKey(), nil),
		CardState:  c.GetState(),
		NewCardRev: c.GetCardRev(),
	}, nil
}

func (b *Backend) SubmitCardDecision(_ context.Context, req *nervv1alpha1.SubmitCardDecisionRequest) (*nervv1alpha1.SubmitCardDecisionResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.cards[req.GetCardId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在")
	}
	if c.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "卡片非 OPEN 状态: %s", c.GetState())
	}
	if req.GetExpectedCardRev() > 0 && c.GetCardRev() != req.GetExpectedCardRev() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "card_rev 冲突")
	}
	lowerOpt := strings.ToLower(strings.TrimSpace(req.GetDecisionOptionId()))
	isDeny := lowerOpt == "deny" || lowerOpt == "reject" || lowerOpt == "reject_once" || lowerOpt == "cancel"
	for _, opt := range c.GetOptions() {
		if opt.GetOptionId() == req.GetDecisionOptionId() && opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
			isDeny = true
		}
	}
	if c.GetPayloadDeliveryMode() == nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_LOCAL_ONLY && !isDeny {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "LOCAL_ONLY 卡片禁止远程批准")
	}
	if c.GetSovereignClass() == nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION && !isDeny {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨组织联邦配对卡须走独立 TCB 签字")
	}
	c.State = nervv1.CardState_CARD_STATE_DECIDED
	c.CardRev++
	return &nervv1alpha1.SubmitCardDecisionResponse{
		Result:     b.acceptOpLocked(req.GetOpKey(), nil),
		CardState:  c.GetState(),
		NewCardRev: c.GetCardRev(),
	}, nil
}

func (b *Backend) WithdrawProposal(_ context.Context, req *nervv1.WithdrawProposalRequest) (*nervv1.WithdrawProposalResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.proposals[req.GetChangeId()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在")
	}
	p.State = nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN
	return &nervv1.WithdrawProposalResponse{
		Result:   b.acceptOpLocked(req.GetOpKey(), nil),
		Proposal: proto.Clone(p).(*nervv1.ProposalChange),
	}, nil
}

func (b *Backend) ListProposals(_ context.Context, viewer *nervv1.Principal, req *nervv1.ListProposalsRequest) (*nervv1.ListProposalsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*nervv1.ProposalChange
	for _, p := range b.proposals {
		if len(req.GetStates()) > 0 && !slices.Contains(req.GetStates(), p.GetState()) {
			continue
		}
		if req.GetResourceKind() != nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_UNSPECIFIED && p.GetResourceKind() != req.GetResourceKind() {
			continue
		}
		if req.GetResourceKey() != "" && p.GetResourceKey() != req.GetResourceKey() {
			continue
		}
		if req.GetAwaitingMySignature() && viewer != nil {
			sub := viewer.GetSubjectId()
			if !slices.Contains(p.GetRequiredSigners(), sub) || slices.Contains(p.GetSignedBy(), sub) {
				continue
			}
		}
		out = append(out, proto.Clone(p).(*nervv1.ProposalChange))
	}
	return &nervv1.ListProposalsResponse{Proposals: out}, nil
}

func (b *Backend) ListCapabilityEvidence(_ context.Context, req *nervv1.ListCapabilityEvidenceRequest) (*nervv1.ListCapabilityEvidenceResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var items []*nervv1.NodeCapabilityEvidence
	for _, n := range b.nodes {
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
					ProbedAt: timestamppb.Now(),
				},
			})
		}
	}
	return &nervv1.ListCapabilityEvidenceResponse{Items: items}, nil
}

func (b *Backend) ListOperations(_ context.Context, viewer *nervv1.Principal, req *nervv1.ListOperationsRequest) (*nervv1.ListOperationsResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*nervv1.OpResult
	for _, res := range b.ops {
		k := res.GetKey()
		if viewer != nil && k != nil && (k.GetIssuer() != viewer.GetIssuer() || k.GetSubjectId() != viewer.GetSubjectId()) {
			continue
		}
		if req.GetTargetScope() != "" && k.GetTargetScope() != req.GetTargetScope() {
			continue
		}
		if len(req.GetStatuses()) > 0 && !slices.Contains(req.GetStatuses(), res.GetStatus()) {
			continue
		}
		out = append(out, proto.Clone(res).(*nervv1.OpResult))
	}
	return &nervv1.ListOperationsResponse{Results: out}, nil
}

func (b *Backend) ListPeers(_ context.Context, _ *nervv1alpha1.ListPeersRequest) (*nervv1alpha1.ListPeersResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var peers []*nervv1alpha1.PeerStatus
	for owner, st := range b.revocations {
		linkState := nervv1alpha1.MtlsLinkState_MTLS_LINK_STATE_UP
		if st.GetAccessClosed() {
			linkState = nervv1alpha1.MtlsLinkState_MTLS_LINK_STATE_REVOKED
		}
		peers = append(peers, &nervv1alpha1.PeerStatus{
			PeerOwnerId:     owner,
			PeerAuthorityId: st.GetAuthorityId(),
			AuthEpoch:       st.GetAuthEpoch(),
			RevocationPhase: st.GetPhase(),
			Mtls:            &nervv1alpha1.MtlsLinkStatus{State: linkState},
		})
	}
	return &nervv1alpha1.ListPeersResponse{Peers: peers}, nil
}

func (b *Backend) GetOperatorSession(_ context.Context, _ *nervv1.Principal, _ *nervv1alpha1.GetOperatorSessionRequest) (*nervv1alpha1.GetOperatorSessionResponse, error) {
	return &nervv1alpha1.GetOperatorSessionResponse{Enabled: false}, nil
}

func (b *Backend) ListSwarmHomes(_ context.Context, req *nervv1alpha1.ListSwarmHomesRequest) (*nervv1alpha1.ListSwarmHomesResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var homes []*nervv1alpha1.SwarmHome
	for _, sw := range b.swarms {
		if req.GetNodeId() != "" && !strings.EqualFold(req.GetNodeId(), b.authorityID) {
			continue
		}
		homes = append(homes, &nervv1alpha1.SwarmHome{
			SwarmId:         sw.GetSwarmId(),
			HomeAuthorityId: sw.GetAuthorityId(),
			HomeNodeId:      fmt.Sprintf("hub-%s", b.authorityID),
			HomeEpoch:       sw.GetHomeStream().GetHomeEpoch(),
			Phase:           nervv1alpha1.HomeMigrationPhase_HOME_MIGRATION_PHASE_FIXED,
		})
	}
	return &nervv1alpha1.ListSwarmHomesResponse{Homes: homes}, nil
}
