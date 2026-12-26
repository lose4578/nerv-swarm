package clitui_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// stubGateway 是轻量内存 ConnectRPC 测试桩，用于记录客户端请求并验证协议行为。
type stubGateway struct {
	nervv1connect.UnimplementedSwarmServiceHandler
	nervv1connect.UnimplementedCollabServiceHandler
	nervv1connect.UnimplementedInboxServiceHandler
	nervv1connect.UnimplementedFederationServiceHandler
	nervv1connect.UnimplementedDiagnosticServiceHandler
	mu sync.Mutex

	lastHeaders http.Header

	// 可配置注入结果
	nextSwarmOpResult *nervv1.OpResult
	nextPendingCardID string
	nextPromoteLinked bool
	nextSignReqResp   *nervv1.PrepareSignRequestResponse
	capabilitiesReady atomic.Bool

	// 捕获的请求记录
	lastStartSwarm  *nervv1.StartSwarmRequest
	lastPromote     *nervv1.PromoteSessionRequest
	lastControl     *nervv1.ControlAgentRequest
	lastCancel      *nervv1.CancelTurnRequest
	lastStop        *nervv1.EmergencyStopRequest
	lastNotify      *nervv1.NotifySelfRequest
	lastPost        *nervv1.PostMessageRequest
	lastRead        *nervv1.ReadMessagesRequest
	lastCreateRoom  *nervv1.CreateRoomRequest
	lastControlRoom *nervv1.ControlRoomRequest
	lastDecideCard  *nervv1.DecideCardRequest
	lastSignProp    *nervv1.SignProposalRequest
	lastDelegation  *nervv1.GrantDelegationRequest
	lastRevokePeer  *nervv1.RevokePeerRequest
	lastLookup      *nervv1.LookupOperationRequest
	draftUpdates    []*nervv1.UpdateDraftRequest

	cards map[string]*nervv1.PendingConfirmationCard
}

func newStubGateway() *stubGateway {
	s := &stubGateway{
		cards: make(map[string]*nervv1.PendingConfirmationCard),
	}
	s.capabilitiesReady.Store(true)
	digest := sha256.Sum256([]byte("action-approve-node-1"))
	nonce := []byte("0123456789abcdef")
	s.cards["card-1"] = &nervv1.PendingConfirmationCard{
		CardId:                  "card-1",
		CardRev:                 3,
		Kind:                    nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:                   nervv1.CardState_CARD_STATE_OPEN,
		AuthorityId:             "auth-main",
		AuthorityName:           "主权枢纽",
		ShortCode:               "ABCD-1234",
		ActionType:              "approve_node",
		ActionDigest:            digest[:],
		Nonce:                   nonce,
		RequiredPresence:        nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		LocalTrustOnly:          true,
		OperatorSummaryUnsigned: "请帮忙批准 GPU 节点上线",
		RenderedParams: []*nervv1.RenderedParamLine{
			{Label: "node_id", OldValue: "PENDING", NewValue: "ACTIVE", Critical: true},
		},
		ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
	}
	return s
}

func (s *stubGateway) recordHeaders(h http.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastHeaders = h.Clone()
}

func accepted(k *nervv1.OpKey) *nervv1.OpResult {
	return &nervv1.OpResult{
		Key:    k,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         k,
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   "auth-main",
		},
	}
}

func (s *stubGateway) mux() *http.ServeMux {
	mux := http.NewServeMux()
	p, h := nervv1connect.NewSwarmServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewCollabServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewInboxServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewFederationServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewDiagnosticServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewStreamServiceHandler(s)
	mux.Handle(p, h)
	return mux
}

// --- SwarmService ---

func (s *stubGateway) CreateProject(context.Context, *connect.Request[nervv1.CreateProjectRequest]) (*connect.Response[nervv1.CreateProjectResponse], error) {
	return connect.NewResponse(&nervv1.CreateProjectResponse{}), nil
}
func (s *stubGateway) ListProjects(context.Context, *connect.Request[nervv1.ListProjectsRequest]) (*connect.Response[nervv1.ListProjectsResponse], error) {
	return connect.NewResponse(&nervv1.ListProjectsResponse{}), nil
}
func (s *stubGateway) GetMeshOverview(context.Context, *connect.Request[nervv1.GetMeshOverviewRequest]) (*connect.Response[nervv1.GetMeshOverviewResponse], error) {
	return connect.NewResponse(&nervv1.GetMeshOverviewResponse{}), nil
}
func (s *stubGateway) GetSwarmSnapshot(context.Context, *connect.Request[nervv1.GetSwarmSnapshotRequest]) (*connect.Response[nervv1.GetSwarmSnapshotResponse], error) {
	return connect.NewResponse(&nervv1.GetSwarmSnapshotResponse{}), nil
}

func (s *stubGateway) StartSwarm(_ context.Context, req *connect.Request[nervv1.StartSwarmRequest]) (*connect.Response[nervv1.StartSwarmResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastStartSwarm = req.Msg
	res := accepted(req.Msg.GetOpKey())
	if s.nextSwarmOpResult != nil {
		res = s.nextSwarmOpResult
		s.nextSwarmOpResult = nil
	}
	pending := s.nextPendingCardID
	s.nextPendingCardID = ""
	return connect.NewResponse(&nervv1.StartSwarmResponse{
		Result:        res,
		PendingCardId: pending,
		Swarm: &nervv1.Swarm{
			SwarmId:     "sw-001",
			ProjectId:   req.Msg.GetProjectId(),
			AuthorityId: "auth-main",
			TrustMode:   nervv1.TrustMode_TRUST_MODE_OPEN,
		},
	}), nil
}

func (s *stubGateway) PromoteSession(_ context.Context, req *connect.Request[nervv1.PromoteSessionRequest]) (*connect.Response[nervv1.PromoteSessionResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastPromote = req.Msg
	note := "无宿主上行桥，未建立 Link"
	if s.nextPromoteLinked {
		note = "已挂载宿主上行桥"
	}
	return connect.NewResponse(&nervv1.PromoteSessionResponse{
		Result: accepted(req.Msg.GetOpKey()),
		Swarm: &nervv1.Swarm{
			SwarmId:   "sw-promoted",
			ProjectId: req.Msg.GetProjectId(),
		},
		Coordinator: &nervv1.Agent{
			AgentId: "ag-coord-1",
			Role:    "coordinator",
		},
		OriginalSessionLinked: s.nextPromoteLinked,
		LinkNote:              note,
	}), nil
}

func (s *stubGateway) ControlAgent(_ context.Context, req *connect.Request[nervv1.ControlAgentRequest]) (*connect.Response[nervv1.ControlAgentResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastControl = req.Msg
	return connect.NewResponse(&nervv1.ControlAgentResponse{
		Result: accepted(req.Msg.GetOpKey()),
		Agent: &nervv1.Agent{
			AgentId:      req.Msg.GetAgentId(),
			RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WORKING,
		},
	}), nil
}

func (s *stubGateway) CancelTurn(_ context.Context, req *connect.Request[nervv1.CancelTurnRequest]) (*connect.Response[nervv1.CancelTurnResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastCancel = req.Msg
	return connect.NewResponse(&nervv1.CancelTurnResponse{Result: accepted(req.Msg.GetOpKey())}), nil
}

func (s *stubGateway) EmergencyStop(_ context.Context, req *connect.Request[nervv1.EmergencyStopRequest]) (*connect.Response[nervv1.EmergencyStopResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastStop = req.Msg
	return connect.NewResponse(&nervv1.EmergencyStopResponse{
		Result:       accepted(req.Msg.GetOpKey()),
		OverallPhase: nervv1.StopPhase_STOP_PHASE_STOPPED,
		StopEpoch:    9,
		Targets: []*nervv1.StopTargetOutcome{
			{TargetId: "sw-001", Phase: nervv1.StopPhase_STOP_PHASE_STOPPED},
		},
	}), nil
}

func (s *stubGateway) NotifySelf(_ context.Context, req *connect.Request[nervv1.NotifySelfRequest]) (*connect.Response[nervv1.NotifySelfResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastNotify = req.Msg
	return connect.NewResponse(&nervv1.NotifySelfResponse{Result: accepted(req.Msg.GetOpKey())}), nil
}

// --- CollabService ---

func (s *stubGateway) PostMessage(_ context.Context, req *connect.Request[nervv1.PostMessageRequest]) (*connect.Response[nervv1.PostMessageResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastPost = req.Msg
	return connect.NewResponse(&nervv1.PostMessageResponse{
		Result: accepted(req.Msg.GetOpKey()),
		Message: &nervv1.BoardMessage{
			Ref:      &nervv1.EventRef{Seq: 42},
			ScopeRef: req.Msg.GetScopeRef(),
			EventUri: req.Msg.GetScopeRef() + "/42",
			Channel:  req.Msg.GetChannel(),
			Intent:   req.Msg.GetIntent(),
			Body:     req.Msg.GetBody(),
		},
	}), nil
}

func (s *stubGateway) ReadMessages(_ context.Context, req *connect.Request[nervv1.ReadMessagesRequest]) (*connect.Response[nervv1.ReadMessagesResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRead = req.Msg
	return connect.NewResponse(&nervv1.ReadMessagesResponse{
		Messages: []*nervv1.BoardMessage{
			{
				Ref:     &nervv1.EventRef{Seq: 1},
				From:    "worker-1",
				Channel: "general",
				Intent:  nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Body:    "编译通过",
			},
		},
	}), nil
}

func (s *stubGateway) CreateRoom(_ context.Context, req *connect.Request[nervv1.CreateRoomRequest]) (*connect.Response[nervv1.CreateRoomResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastCreateRoom = req.Msg
	return connect.NewResponse(&nervv1.CreateRoomResponse{
		Result:       accepted(req.Msg.GetOpKey()),
		RoomScopeRef: "room://auth-main/" + req.Msg.GetConfig().GetScopeId() + "/1",
		Config:       req.Msg.GetConfig(),
	}), nil
}

func (s *stubGateway) ControlRoom(_ context.Context, req *connect.Request[nervv1.ControlRoomRequest]) (*connect.Response[nervv1.ControlRoomResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastControlRoom = req.Msg
	return connect.NewResponse(&nervv1.ControlRoomResponse{
		Result: accepted(req.Msg.GetOpKey()),
		RoomState: &nervv1.RoomStateHeader{
			Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			Round:  req.Msg.GetRound(),
			Phase:  nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING,
		},
	}), nil
}

func (s *stubGateway) SendDirectMessage(context.Context, *connect.Request[nervv1.SendDirectMessageRequest]) (*connect.Response[nervv1.SendDirectMessageResponse], error) {
	return connect.NewResponse(&nervv1.SendDirectMessageResponse{}), nil
}
func (s *stubGateway) ManageChannel(context.Context, *connect.Request[nervv1.ManageChannelRequest]) (*connect.Response[nervv1.ManageChannelResponse], error) {
	return connect.NewResponse(&nervv1.ManageChannelResponse{}), nil
}
func (s *stubGateway) BrowseForum(context.Context, *connect.Request[nervv1.BrowseForumRequest]) (*connect.Response[nervv1.BrowseForumResponse], error) {
	return connect.NewResponse(&nervv1.BrowseForumResponse{}), nil
}
func (s *stubGateway) SearchForum(context.Context, *connect.Request[nervv1.SearchForumRequest]) (*connect.Response[nervv1.SearchForumResponse], error) {
	return connect.NewResponse(&nervv1.SearchForumResponse{}), nil
}
func (s *stubGateway) ResolveRef(context.Context, *connect.Request[nervv1.ResolveRefRequest]) (*connect.Response[nervv1.ResolveRefResponse], error) {
	return connect.NewResponse(&nervv1.ResolveRefResponse{}), nil
}
func (s *stubGateway) PutArtifact(context.Context, *connect.Request[nervv1.PutArtifactRequest]) (*connect.Response[nervv1.PutArtifactResponse], error) {
	return connect.NewResponse(&nervv1.PutArtifactResponse{}), nil
}
func (s *stubGateway) GetArtifact(context.Context, *connect.Request[nervv1.GetArtifactRequest]) (*connect.Response[nervv1.GetArtifactResponse], error) {
	return connect.NewResponse(&nervv1.GetArtifactResponse{}), nil
}
func (s *stubGateway) OperateLease(context.Context, *connect.Request[nervv1.OperateLeaseRequest]) (*connect.Response[nervv1.OperateLeaseResponse], error) {
	return connect.NewResponse(&nervv1.OperateLeaseResponse{}), nil
}
func (s *stubGateway) PublishRef(context.Context, *connect.Request[nervv1.PublishRefRequest]) (*connect.Response[nervv1.PublishRefResponse], error) {
	return connect.NewResponse(&nervv1.PublishRefResponse{}), nil
}
func (s *stubGateway) QueryTrace(context.Context, *connect.Request[nervv1.QueryTraceRequest]) (*connect.Response[nervv1.QueryTraceResponse], error) {
	return connect.NewResponse(&nervv1.QueryTraceResponse{}), nil
}
func (s *stubGateway) UpsertTrigger(context.Context, *connect.Request[nervv1.UpsertTriggerRequest]) (*connect.Response[nervv1.UpsertTriggerResponse], error) {
	return connect.NewResponse(&nervv1.UpsertTriggerResponse{}), nil
}

// --- InboxService ---

func (s *stubGateway) ListInbox(_ context.Context, req *connect.Request[nervv1.ListInboxRequest]) (*connect.Response[nervv1.ListInboxResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	return connect.NewResponse(&nervv1.ListInboxResponse{
		PendingCardsTotal: 1,
		Items: []*nervv1.InboxItem{
			{
				ItemId: "item-1",
				Kind:   nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
				Card:   s.cards["card-1"],
			},
		},
	}), nil
}

func (s *stubGateway) GetCard(_ context.Context, req *connect.Request[nervv1.GetCardRequest]) (*connect.Response[nervv1.GetCardResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.cards {
		if (req.Msg.GetCardId() != "" && c.GetCardId() == req.Msg.GetCardId()) ||
			(req.Msg.GetShortCode() != "" && c.GetShortCode() == req.Msg.GetShortCode()) {
			return connect.NewResponse(&nervv1.GetCardResponse{Card: c}), nil
		}
	}
	return nil, connect.NewError(connect.CodeNotFound, os.ErrNotExist)
}

func (s *stubGateway) PrepareSignRequest(_ context.Context, req *connect.Request[nervv1.PrepareSignRequestRequest]) (*connect.Response[nervv1.PrepareSignRequestResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nextSignReqResp != nil {
		resp := s.nextSignReqResp
		s.nextSignReqResp = nil
		return connect.NewResponse(resp), nil
	}
	d := sha256.Sum256(req.Msg.GetTypedParamsBytes())
	return connect.NewResponse(&nervv1.PrepareSignRequestResponse{
		Result:           accepted(req.Msg.GetOpKey()),
		CardId:           "card-sign-1",
		ShortCode:        "WXYZ-7890",
		AuthorityId:      "auth-main",
		AuthorityName:    "个人主权中心",
		ActionDigest:     d[:],
		RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		ExpiresAt:        timestamppb.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)),
	}), nil
}

func (s *stubGateway) DecideCard(_ context.Context, req *connect.Request[nervv1.DecideCardRequest]) (*connect.Response[nervv1.DecideCardResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastDecideCard = req.Msg
	return connect.NewResponse(&nervv1.DecideCardResponse{
		Result:     accepted(req.Msg.GetOpKey()),
		CardState:  nervv1.CardState_CARD_STATE_DECIDED,
		NewCardRev: req.Msg.GetExpectedCardRev() + 1,
	}), nil
}

func (s *stubGateway) GetNativePayload(context.Context, *connect.Request[nervv1.GetNativePayloadRequest]) (*connect.Response[nervv1.GetNativePayloadResponse], error) {
	return connect.NewResponse(&nervv1.GetNativePayloadResponse{}), nil
}
func (s *stubGateway) MarkSeen(context.Context, *connect.Request[nervv1.MarkSeenRequest]) (*connect.Response[nervv1.MarkSeenResponse], error) {
	return connect.NewResponse(&nervv1.MarkSeenResponse{}), nil
}

// --- FederationService ---

func (s *stubGateway) Propose(_ context.Context, req *connect.Request[nervv1.ProposeRequest]) (*connect.Response[nervv1.ProposeResponse], error) {
	s.recordHeaders(req.Header())
	d := sha256.Sum256(req.Msg.GetTypedDelta())
	return connect.NewResponse(&nervv1.ProposeResponse{
		Result:        accepted(req.Msg.GetOpKey()),
		OpenedCardIds: []string{"card-1"},
		Proposal: &nervv1.ProposalChange{
			ChangeId:     "chg-1",
			ResourceKind: req.Msg.GetResourceKind(),
			ResourceKey:  req.Msg.GetResourceKey(),
			ChangeDigest: d[:],
			State:        nervv1.ProposalState_PROPOSAL_STATE_PROPOSED,
		},
	}), nil
}

func (s *stubGateway) SignProposal(_ context.Context, req *connect.Request[nervv1.SignProposalRequest]) (*connect.Response[nervv1.SignProposalResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSignProp = req.Msg
	return connect.NewResponse(&nervv1.SignProposalResponse{
		Result: accepted(req.Msg.GetOpKey()),
		Proposal: &nervv1.ProposalChange{
			ChangeId: req.Msg.GetChangeId(),
			State:    nervv1.ProposalState_PROPOSAL_STATE_COMMITTED,
			SignedBy: []string{"human:alice"},
		},
	}), nil
}

func (s *stubGateway) GetProposal(_ context.Context, req *connect.Request[nervv1.GetProposalRequest]) (*connect.Response[nervv1.GetProposalResponse], error) {
	d := sha256.Sum256([]byte("proposal-delta"))
	return connect.NewResponse(&nervv1.GetProposalResponse{
		Proposal: &nervv1.ProposalChange{
			ChangeId:        req.Msg.GetChangeId(),
			ChangeDigest:    d[:],
			State:           nervv1.ProposalState_PROPOSAL_STATE_PROPOSED,
			RequiredSigners: []string{"human:alice", "human:bob"},
		},
	}), nil
}

func (s *stubGateway) GrantDelegation(_ context.Context, req *connect.Request[nervv1.GrantDelegationRequest]) (*connect.Response[nervv1.GrantDelegationResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastDelegation = req.Msg
	return connect.NewResponse(&nervv1.GrantDelegationResponse{
		Result:     accepted(req.Msg.GetOpKey()),
		Delegation: req.Msg.GetDelegation(),
	}), nil
}

func (s *stubGateway) RevokeDelegation(_ context.Context, req *connect.Request[nervv1.RevokeDelegationRequest]) (*connect.Response[nervv1.RevokeDelegationResponse], error) {
	return connect.NewResponse(&nervv1.RevokeDelegationResponse{Result: accepted(req.Msg.GetOpKey())}), nil
}

func (s *stubGateway) ListDelegations(_ context.Context, req *connect.Request[nervv1.ListDelegationsRequest]) (*connect.Response[nervv1.ListDelegationsResponse], error) {
	return connect.NewResponse(&nervv1.ListDelegationsResponse{
		Delegations: []*nervv1.Delegation{{DelegationId: "del-1", OwnerId: req.Msg.GetOwnerId(), TargetNodes: []string{"gpu-1"}}},
	}), nil
}

func (s *stubGateway) RevokePeer(_ context.Context, req *connect.Request[nervv1.RevokePeerRequest]) (*connect.Response[nervv1.RevokePeerResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRevokePeer = req.Msg
	return connect.NewResponse(&nervv1.RevokePeerResponse{
		Result: accepted(req.Msg.GetOpKey()),
		Status: &nervv1.RevocationStatus{
			AuthorityId:  "auth-main",
			PeerOwnerId:  req.Msg.GetPeerOwnerId(),
			AuthEpoch:    req.Msg.GetExpectedAuthEpoch() + 1,
			Phase:        nervv1.RevocationPhase_REVOCATION_PHASE_DENIED,
			AccessClosed: true,
		},
	}), nil
}

func (s *stubGateway) GetRevocationStatus(_ context.Context, req *connect.Request[nervv1.GetRevocationStatusRequest]) (*connect.Response[nervv1.GetRevocationStatusResponse], error) {
	return connect.NewResponse(&nervv1.GetRevocationStatusResponse{
		Status: &nervv1.RevocationStatus{
			AuthorityId:  "auth-main",
			PeerOwnerId:  req.Msg.GetPeerOwnerId(),
			AuthEpoch:    2,
			Phase:        nervv1.RevocationPhase_REVOCATION_PHASE_LOCAL_CLEANUP_VERIFIED,
			AccessClosed: true,
		},
	}), nil
}

// --- DiagnosticService ---

func (s *stubGateway) LookupOperation(_ context.Context, req *connect.Request[nervv1.LookupOperationRequest]) (*connect.Response[nervv1.LookupOperationResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastLookup = req.Msg
	return connect.NewResponse(&nervv1.LookupOperationResponse{
		Result: accepted(req.Msg.GetKey()),
	}), nil
}

func (s *stubGateway) ExplainAgent(_ context.Context, req *connect.Request[nervv1.ExplainAgentRequest]) (*connect.Response[nervv1.ExplainAgentResponse], error) {
	s.recordHeaders(req.Header())
	return connect.NewResponse(&nervv1.ExplainAgentResponse{
		Explanation: &nervv1.AgentExplanation{
			AgentId:              req.Msg.GetAgentId(),
			SwarmId:              "sw-001",
			NodeId:               "node-local",
			Ownership:            nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			RuntimeState:         nervv1.RuntimeState_RUNTIME_STATE_BLOCKED,
			TurnOpen:             false,
			QuiesceState:         nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT,
			BlockedKind:          nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			BlockedReason:        "awaiting_human",
			DraftWaitActive:      true,
			DraftWaitRemainingMs: 42000,
			McpEndpointPath:      "/mcp/v1/worker",
		},
	}), nil
}

func (s *stubGateway) GetCacheMetrics(context.Context, *connect.Request[nervv1.GetCacheMetricsRequest]) (*connect.Response[nervv1.GetCacheMetricsResponse], error) {
	return connect.NewResponse(&nervv1.GetCacheMetricsResponse{}), nil
}

func (s *stubGateway) GetCapabilities(_ context.Context, req *connect.Request[nervv1.GetCapabilitiesRequest]) (*connect.Response[nervv1.GetCapabilitiesResponse], error) {
	s.recordHeaders(req.Header())
	if !s.capabilitiesReady.Load() {
		return nil, connect.NewError(connect.CodeUnavailable, os.ErrClosed)
	}
	return connect.NewResponse(&nervv1.GetCapabilitiesResponse{
		ProtocolVersion:   "nerv.v1",
		SupportedFeatures: []string{"blind_round", "device_bound"},
		Services:          []string{"nerv.v1.SwarmService", "nerv.v1.CollabService", "nerv.v1.InboxService"},
		LocalTrustOnly:    true,
	}), nil
}

// --- StreamService ---

func (s *stubGateway) WatchMeshSummary(context.Context, *connect.Request[nervv1.WatchMeshSummaryRequest], *connect.ServerStream[nervv1.WatchMeshSummaryResponse]) error {
	return nil
}

func (s *stubGateway) TailScope(_ context.Context, req *connect.Request[nervv1.TailScopeRequest], stream *connect.ServerStream[nervv1.TailScopeResponse]) error {
	s.recordHeaders(req.Header())
	if err := stream.Send(&nervv1.TailScopeResponse{
		SubscriptionId: "sub-1",
		Frame: &nervv1.TailScopeResponse_Message{
			Message: &nervv1.BoardMessage{
				Ref:     &nervv1.EventRef{Seq: 7},
				Channel: req.Msg.GetChannel(),
				From:    "codex-1",
				Body:    "尾随消息测试",
			},
		},
	}); err != nil {
		return err
	}
	return nil
}

func (s *stubGateway) UpdateDraft(_ context.Context, req *connect.Request[nervv1.UpdateDraftRequest]) (*connect.Response[nervv1.UpdateDraftResponse], error) {
	s.recordHeaders(req.Header())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.draftUpdates = append(s.draftUpdates, req.Msg)
	return connect.NewResponse(&nervv1.UpdateDraftResponse{
		State: &nervv1.DraftState{
			OwnerId:            "human:alice",
			TargetScopeRef:     req.Msg.GetTargetScopeRef(),
			TargetAgentId:      req.Msg.GetTargetAgentId(),
			ClientId:           req.Msg.GetClientId(),
			Active:             req.Msg.GetActive(),
			HardCapRemainingMs: 60000,
		},
	}), nil
}

// runCLI 辅助执行函数，返回退出码、stdout 与 stderr。
func runCLI(app *clitui.App, args ...string) (int, string, string) {
	var out, errBuf bytes.Buffer
	app.IO.Out = &out
	app.IO.Err = &errBuf
	code := app.Run(context.Background(), args)
	return code, out.String(), errBuf.String()
}

func newTestApp(ts *httptest.Server, tty bool) *clitui.App {
	app := clitui.NewApp(clitui.IOStreams{
		ForceTTY: &tty,
	})
	if ts != nil {
		app.HTTPClient = ts.Client()
	}
	return app
}

func TestDay1GoldenFourCommandsAndUDS(t *testing.T) {
	gw := newStubGateway()
	ts := httptest.NewServer(gw.mux())
	defer ts.Close()

	// 1. nervctl up（幂等探测已在运行 + 冷启动拉起，持续标注 LOCAL_TRUST_ONLY）
	app := newTestApp(ts, false)
	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "--issuer", "iss-1", "--subject", "human:alice", "--owner", "human:alice", "up")
	if code != clitui.ExitOK {
		t.Fatalf("up 失败 code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "LOCAL_TRUST_ONLY") || !strings.Contains(out, `"status": "running"`) {
		t.Fatalf("up 输出不符合预期: %s", out)
	}
	if gw.lastHeaders.Get(clitui.HeaderIssuer) != "iss-1" || gw.lastHeaders.Get(clitui.HeaderOwner) != "human:alice" {
		t.Fatalf("身份请求头未透传: %v", gw.lastHeaders)
	}

	// 冷启动分支：先不可用，Launcher 被调用后就绪
	gw.capabilitiesReady.Store(false)
	launched := false
	app.Launcher = func(_ context.Context, _, _ string) error {
		launched = true
		gw.capabilitiesReady.Store(true)
		return nil
	}
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "up", "--wait-ms", "1000")
	if code != clitui.ExitOK || !launched || !strings.Contains(out, `"started": true`) || !strings.Contains(out, "LOCAL_TRUST_ONLY") {
		t.Fatalf("up 冷启动验证失败 code=%d launched=%v out=%s err=%s", code, launched, out, errOut)
	}

	// 2. nervctl swarm start
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "swarm", "start",
		"--profile", "local-gpu", "--project", "proj-1", "--title", "任务标题", "--body", "任务正文", "--no-default-prompt")
	if code != clitui.ExitOK {
		t.Fatalf("swarm start 失败 code=%d err=%s", code, errOut)
	}
	if !gw.lastStartSwarm.GetNoDefaultPrompt() || gw.lastStartSwarm.GetProfileName() != "local-gpu" || gw.lastStartSwarm.GetProjectId() != "proj-1" {
		t.Fatalf("swarm start 请求参数错误: %+v", gw.lastStartSwarm)
	}

	// 3. nervctl chat <swarm> post/read/tail 与 --draft-active
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "chat", "sw-001", "post", "--draft-active", "--agent", "ag-1", "--mention", "codex,opencode", "你好群友")
	if code != clitui.ExitOK {
		t.Fatalf("chat post 失败 code=%d err=%s", code, errOut)
	}
	if len(gw.draftUpdates) != 2 || !gw.draftUpdates[0].GetActive() || gw.draftUpdates[1].GetActive() {
		t.Fatalf("chat post --draft-active 未正确调用 UpdateDraft(true->false): %+v", gw.draftUpdates)
	}
	if gw.lastPost.GetBody() != "你好群友" || len(gw.lastPost.GetExplicitMentions()) != 2 {
		t.Fatalf("chat post 参数错误: %+v", gw.lastPost)
	}

	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "chat", "sw-001", "read", "--seqs", "1,2")
	if code != clitui.ExitOK || !strings.Contains(out, "编译通过") {
		t.Fatalf("chat read 失败 code=%d out=%s err=%s", code, out, errOut)
	}
	if len(gw.lastRead.GetSeqs()) != 2 {
		t.Fatalf("chat read seqs 未透传: %+v", gw.lastRead)
	}

	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "chat", "sw-001", "tail", "--channel", "general")
	if code != clitui.ExitOK || !strings.Contains(out, "尾随消息测试") {
		t.Fatalf("chat tail 失败 code=%d out=%s err=%s", code, out, errOut)
	}

	// 4. nervctl room start（blind_round 调 CreateRoom + ControlRoom 开轮）
	topicFile := filepath.Join(t.TempDir(), "topic.md")
	if err := os.WriteFile(topicFile, []byte("评审方案 A 与 B"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "room", "start",
		"--rhythm", "blind_round", "--rounds", "2", "--invite", "codex,opencode", "--topic-file", topicFile, "--project", "proj-1")
	if code != clitui.ExitOK {
		t.Fatalf("room start blind_round 失败 code=%d err=%s", code, errOut)
	}
	if gw.lastCreateRoom == nil || !gw.lastCreateRoom.GetConfig().GetEscrowEnabled() {
		t.Fatalf("CreateRoom 未开启盲评 escrow: %+v", gw.lastCreateRoom)
	}
	if gw.lastControlRoom == nil || gw.lastControlRoom.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND {
		t.Fatalf("blind_round 未调用 ControlRoom(OPEN_ROUND): %+v", gw.lastControlRoom)
	}
	if !strings.Contains(out, `"round_opened": 1`) {
		t.Fatalf("room start 输出缺少开轮信息: %s", out)
	}

	// moderated 在 Wave 1 必须返回退出码 2 (unsupported_feature)
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "room", "start", "--rhythm", "moderated")
	if code != clitui.ExitInvalidArgument || !strings.Contains(errOut, "unsupported_feature") {
		t.Fatalf("moderated 预期退出码 2(unsupported_feature)，实际 code=%d err=%s", code, errOut)
	}

	// 5. 验证 unix:///path.sock UDS 传输连通性
	sockPath := filepath.Join(t.TempDir(), "nervd.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("监听 UDS 失败: %v", err)
	}
	udsSrv := &http.Server{Handler: gw.mux()}
	go func() { _ = udsSrv.Serve(ln) }()
	defer udsSrv.Close()

	udsApp := newTestApp(nil, false)
	code, out, errOut = runCLI(udsApp, "--endpoint", "unix://"+sockPath, "api", "schema", "--json")
	if code != clitui.ExitOK || !strings.Contains(out, "nerv.v1.SwarmService") {
		t.Fatalf("UDS api schema 失败 code=%d out=%s err=%s", code, out, errOut)
	}
}

func TestAgentToolkitPromoteAndOps(t *testing.T) {
	gw := newStubGateway()
	ts := httptest.NewServer(gw.mux())
	defer ts.Close()
	app := newTestApp(ts, false)

	// agent explain <id> --json（测试位置参数与 --json 交错；按 JSON 结构断言，不受 protojson 随机空格影响）
	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "agent", "explain", "ag-1", "--json")
	var expObj map[string]any
	if code != clitui.ExitOK || json.Unmarshal([]byte(out), &expObj) != nil || expObj["agent_id"] != "ag-1" || expObj["draft_wait_active"] != true {
		t.Fatalf("agent explain 失败 code=%d out=%s err=%s", code, out, errOut)
	}

	// agent cancel / steer / kill / respawn
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "agent", "cancel", "ag-1", "--turn-id", "t-9")
	if code != clitui.ExitOK || gw.lastCancel.GetTurnId() != "t-9" {
		t.Fatalf("agent cancel 失败 code=%d err=%s", code, errOut)
	}
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "agent", "steer", "ag-1", "--body", "聚焦单测")
	if code != clitui.ExitOK || gw.lastControl.GetAction() != nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER {
		t.Fatalf("agent steer 失败 code=%d err=%s", code, errOut)
	}
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "agent", "kill", "ag-1")
	if code != clitui.ExitOK || gw.lastControl.GetAction() != nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL {
		t.Fatalf("agent kill 失败 code=%d err=%s", code, errOut)
	}

	handoffFile := filepath.Join(t.TempDir(), "handoff.json")
	if err := os.WriteFile(handoffFile, []byte(`{"schema_version":"1","handoff_id":"hf-1","role":"worker","harness":"codex"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "agent", "respawn", "ag-1", "--from-handoff", handoffFile)
	if code != clitui.ExitOK || gw.lastControl.GetAction() != nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF || gw.lastControl.GetHandoff().GetHandoffId() != "hf-1" {
		t.Fatalf("agent respawn 失败 code=%d err=%s", code, errOut)
	}

	// promote 默认 adopt=false 且诚实汇报 original_session_linked=false
	gw.nextPromoteLinked = false
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "promote", "--project", "proj-1")
	if code != clitui.ExitOK || gw.lastPromote.GetAdopt() || !strings.Contains(out, `"original_session_linked": false`) {
		t.Fatalf("promote 默认模式失败 code=%d out=%s err=%s", code, out, errOut)
	}
	// promote --adopt 未提供 --endpoint 必须报错退出码 2
	code, _, _ = runCLI(app, "--endpoint", ts.URL, "promote", "--adopt")
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("promote --adopt 缺少 --endpoint 预期退出码 2，实际 %d", code)
	}
	// promote 显式 --adopt --endpoint
	gw.nextPromoteLinked = true
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "promote", "--adopt", "--endpoint", "http://127.0.0.1:4096")
	if code != clitui.ExitOK || !gw.lastPromote.GetAdopt() || gw.lastPromote.GetAdoptEndpoint() != "http://127.0.0.1:4096" || !strings.Contains(out, `"original_session_linked": true`) {
		t.Fatalf("promote --adopt 失败 code=%d req=%+v out=%s err=%s", code, gw.lastPromote, out, errOut)
	}

	// operation get / stop / notify self
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "operation", "get", "iss/sub/scope-1/op-99")
	if code != clitui.ExitOK || gw.lastLookup.GetKey().GetOpId() != "op-99" || gw.lastLookup.GetKey().GetTargetScope() != "scope-1" {
		t.Fatalf("operation get 失败 code=%d out=%s err=%s", code, out, errOut)
	}
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "stop", "--swarm", "sw-001", "--reason", "紧急止血")
	if code != clitui.ExitOK || gw.lastStop.GetSwarmId() != "sw-001" {
		t.Fatalf("stop 失败 code=%d err=%s", code, errOut)
	}
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "notify", "self", "--instance", "inst-1", "--run-epoch", "4", "--note", "done")
	if code != clitui.ExitOK || gw.lastNotify.GetInstanceId() != "inst-1" || gw.lastNotify.GetRunEpoch() != 4 {
		t.Fatalf("notify self 失败 code=%d err=%s", code, errOut)
	}
}

func TestDeviceEd25519SignAndInboxAndSignRequestNoURL(t *testing.T) {
	gw := newStubGateway()
	ts := httptest.NewServer(gw.mux())
	defer ts.Close()
	app := newTestApp(ts, false)
	home := t.TempDir()

	// 1. device init 生成真实 Ed25519 密钥对，且绝不输出私钥
	code, out, errOut := runCLI(app, "device", "init", "--home", home, "--device-id", "dev-macbook")
	if code != clitui.ExitOK {
		t.Fatalf("device init 失败 code=%d err=%s", code, errOut)
	}
	if strings.Contains(out, "private_key") {
		t.Fatalf("device init 严禁在标准输出暴露私钥: %s", out)
	}
	var initRes struct {
		DeviceID     string `json:"device_id"`
		PublicKeyHex string `json:"public_key_hex"`
	}
	if err := json.Unmarshal([]byte(out), &initRes); err != nil {
		t.Fatalf("解析 device init JSON 失败: %v", err)
	}
	pubBytes, err := hex.DecodeString(initRes.PublicKeyHex)
	if err != nil || len(pubBytes) != ed25519.PublicKeySize {
		t.Fatalf("Ed25519 公钥非法: %q", initRes.PublicKeyHex)
	}

	// 2. device sign 对 action_digest || nonce 签字并提交 PRESENCE_TIER_DEVICE_BOUND
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "device", "sign", "card-1", "--home", home, "--option", "approve")
	if code != clitui.ExitOK {
		t.Fatalf("device sign 失败 code=%d err=%s", code, errOut)
	}
	dec := gw.lastDecideCard
	if dec == nil || dec.GetPresenceProof().GetTier() != nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND {
		t.Fatalf("DecideCard 未携带 PRESENCE_TIER_DEVICE_BOUND: %+v", dec)
	}
	card := gw.cards["card-1"]
	if !clitui.VerifyDeviceSignature(ed25519.PublicKey(pubBytes), card.GetActionDigest(), card.GetNonce(), dec.GetPresenceProof().GetDeviceSignature()) {
		t.Fatalf("服务端 Ed25519 验签失败（action_digest || nonce）")
	}

	// 3. inbox list / show / answer（show 必须显式标注未签名 Operator 附注与 LOCAL_TRUST_ONLY）
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "inbox", "list")
	if code != clitui.ExitOK || !strings.Contains(out, "card-1") {
		t.Fatalf("inbox list 失败 code=%d out=%s err=%s", code, out, errOut)
	}
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "--table", "inbox", "show", "card-1")
	if code != clitui.ExitOK {
		t.Fatalf("inbox show 失败 code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "未签名 Operator 附注") || !strings.Contains(out, "LOCAL_TRUST_ONLY") {
		t.Fatalf("inbox show 缺少未签名附注或 LOCAL_TRUST_ONLY 显式标注:\n%s", out)
	}
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "inbox", "answer", "card-1", "--option", "approve")
	if code != clitui.ExitOK {
		t.Fatalf("inbox answer 失败 code=%d err=%s", code, errOut)
	}

	// 4. prepare / sign-request：严格只打印 short_code、authority_name/authority_id、action_digest、expires_at，严禁任何 URL！
	for _, cmd := range []string{"prepare", "sign-request"} {
		for _, mode := range []string{"--json", "--table"} {
			code, out, errOut = runCLI(app, "--endpoint", ts.URL, mode, cmd, "--action-type", "approve_node", "--params", `{"node":"gpu-1"}`)
			if code != clitui.ExitOK {
				t.Fatalf("%s %s 失败 code=%d err=%s", cmd, mode, code, errOut)
			}
			for _, forbidden := range []string{"http://", "https://", "://", "url", "URL"} {
				if strings.Contains(out, forbidden) {
					t.Fatalf("%s %s 违规包含 URL 字段或协议串 %q:\n%s", cmd, mode, forbidden, out)
				}
			}
			for _, required := range []string{"WXYZ-7890", "auth-main", "个人主权中心", "2027-01-01T00:00:00Z"} {
				if !strings.Contains(out, required) {
					t.Fatalf("%s %s 缺少必需字段 %q:\n%s", cmd, mode, required, out)
				}
			}
		}
	}

	// 若被注入的服务端试图在 authority_name 夹带钓鱼 URL，CLI 必须硬拒绝输出
	gw.nextSignReqResp = &nervv1.PrepareSignRequestResponse{
		Result:        accepted(&nervv1.OpKey{Issuer: "local", SubjectId: "s", TargetScope: "t", OpId: "1"}),
		ShortCode:     "EVIL-0001",
		AuthorityId:   "auth-evil",
		AuthorityName: "请访问 https://evil.example/approve",
		ActionDigest:  []byte{1, 2, 3},
	}
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "sign-request", "--action-type", "approve_node")
	if code != clitui.ExitPolicyDenied || strings.Contains(out, "https://") {
		t.Fatalf("夹带钓鱼 URL 未被阻断: code=%d out=%s err=%s", code, out, errOut)
	}
}

func TestFederationCommands(t *testing.T) {
	gw := newStubGateway()
	ts := httptest.NewServer(gw.mux())
	defer ts.Close()
	app := newTestApp(ts, false)
	home := t.TempDir()

	code, _, errOut := runCLI(app, "device", "init", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("device init 失败: %s", errOut)
	}

	// propose
	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "federation", "propose",
		"--kind", "swarm_brief", "--resource-key", "sw-001", "--base-rev", "1", "--delta", `{"title":"v2"}`)
	if code != clitui.ExitOK || !strings.Contains(out, "chg-1") {
		t.Fatalf("federation propose 失败 code=%d out=%s err=%s", code, out, errOut)
	}

	// sign
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "federation", "sign",
		"--change-id", "chg-1", "--card-id", "card-1", "--home", home)
	if code != clitui.ExitOK || gw.lastSignProp == nil || gw.lastSignProp.GetPresenceProof().GetTier() != nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND {
		t.Fatalf("federation sign 失败 code=%d out=%s err=%s", code, out, errOut)
	}

	// delegate（硬约束 delegable=false）
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "federation", "delegate",
		"--origin-nodes", "mac-1", "--target-nodes", "gpu-1", "--max-concurrency", "2")
	if code != clitui.ExitOK || gw.lastDelegation.GetDelegation().GetDelegable() {
		t.Fatalf("federation delegate 失败或违反 delegable=false: code=%d err=%s", code, errOut)
	}

	// revoke & status
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "federation", "revoke", "--peer", "human:bob", "--expected-auth-epoch", "1", "--reason", "项目结束")
	if code != clitui.ExitOK || gw.lastRevokePeer.GetPeerOwnerId() != "human:bob" || !strings.Contains(out, "REVOCATION_PHASE_DENIED") {
		t.Fatalf("federation revoke 失败 code=%d out=%s err=%s", code, out, errOut)
	}
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "federation", "status", "--peer", "human:bob")
	if code != clitui.ExitOK || !strings.Contains(out, "REVOCATION_PHASE_LOCAL_CLEANUP_VERIFIED") {
		t.Fatalf("federation status 失败 code=%d out=%s err=%s", code, out, errOut)
	}
}

func TestDeterministicExitCodesAndPipeAdaptiveOutput(t *testing.T) {
	gw := newStubGateway()
	ts := httptest.NewServer(gw.mux())
	defer ts.Close()

	// 验证全部 Doc 04 §1.5 确定性退出码与 {"error":{"kind","message","hint","action_ref"}} 结构
	cases := []struct {
		name     string
		opResult *nervv1.OpResult
		wantCode int
		wantKind string
	}{
		{
			name:     "exit 2 unsupported_feature",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, Reason: "不支持"},
			wantCode: clitui.ExitInvalidArgument,
			wantKind: "unsupported_feature",
		},
		{
			name:     "exit 3 not_found",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, Reason: "未找到"},
			wantCode: clitui.ExitNotFound,
			wantKind: "not_found",
		},
		{
			name:     "exit 4 precondition_failed",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, Reason: "版本冲突"},
			wantCode: clitui.ExitPreconditionFailed,
			wantKind: "precondition_failed",
		},
		{
			name:     "exit 5 sovereign_signoff_required",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED, Reason: "需主权签字"},
			wantCode: clitui.ExitSovereignSignoffRequired,
			wantKind: "sovereign_signoff_required",
		},
		{
			name:     "exit 6 policy_denied",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, Reason: "权限拒绝"},
			wantCode: clitui.ExitPolicyDenied,
			wantKind: "policy_denied",
		},
		{
			name:     "exit 6 budget_exceeded",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Reason: "预算超限"},
			wantCode: clitui.ExitPolicyDenied,
			wantKind: "budget_exceeded",
		},
		{
			name:     "exit 7 idempotency_conflict",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, Reason: "幂等冲突"},
			wantCode: clitui.ExitIdempotencyConflict,
			wantKind: "idempotency_conflict",
		},
		{
			name:     "exit 8 recovery_required",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, Reason: "需人工恢复"},
			wantCode: clitui.ExitRecoveryRequired,
			wantKind: "recovery_required",
		},
		{
			name:     "exit 9 local_queued",
			opResult: &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_LOCAL_QUEUED, Reason: "已入本地 Outbox"},
			wantCode: clitui.ExitLocalQueued,
			wantKind: "local_queued",
		},
		{
			name: "exit 10 unknown",
			opResult: &nervv1.OpResult{
				Key:    &nervv1.OpKey{Issuer: "local", SubjectId: "s", TargetScope: "project:default", OpId: "op-u1"},
				Status: nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
				Reason: "断连结果未明",
			},
			wantCode: clitui.ExitUnknown,
			wantKind: "unknown",
		},
	}

	appPipe := newTestApp(ts, false)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gw.nextSwarmOpResult = tc.opResult
			code, _, errOut := runCLI(appPipe, "--endpoint", ts.URL, "swarm", "start")
			if code != tc.wantCode {
				t.Fatalf("退出码不符: got=%d want=%d err=%s", code, tc.wantCode, errOut)
			}
			var payload struct {
				Error struct {
					Kind      string `json:"kind"`
					Message   string `json:"message"`
					Hint      string `json:"hint"`
					ActionRef string `json:"action_ref"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(errOut), &payload); err != nil {
				t.Fatalf("错误 JSON 格式非法: %v\nraw=%s", err, errOut)
			}
			if payload.Error.Kind != tc.wantKind || payload.Error.Message == "" || payload.Error.Hint == "" {
				t.Fatalf("错误字段不完整: %+v", payload.Error)
			}
		})
	}

	// 验证管道自适应：TTY 默认表格，管道默认 JSON，--json / --table 可显式覆写
	appTTY := newTestApp(ts, true)
	code, outTTY, _ := runCLI(appTTY, "--endpoint", ts.URL, "api", "schema")
	if code != clitui.ExitOK || strings.HasPrefix(strings.TrimSpace(outTTY), "{") {
		t.Fatalf("TTY 默认应输出表格而非 JSON: %s", outTTY)
	}
	code, outForceJSON, _ := runCLI(appTTY, "--endpoint", ts.URL, "api", "schema", "--json")
	if code != clitui.ExitOK || !strings.HasPrefix(strings.TrimSpace(outForceJSON), "{") {
		t.Fatalf("--json 应强制输出 JSON: %s", outForceJSON)
	}
	code, outPipe, _ := runCLI(appPipe, "--endpoint", ts.URL, "api", "schema")
	if code != clitui.ExitOK || !strings.HasPrefix(strings.TrimSpace(outPipe), "{") {
		t.Fatalf("非 TTY 管道默认应输出 JSON: %s", outPipe)
	}
	code, outForceTable, _ := runCLI(appPipe, "--endpoint", ts.URL, "--table", "api", "schema")
	if code != clitui.ExitOK || strings.HasPrefix(strings.TrimSpace(outForceTable), "{") {
		t.Fatalf("--table 应强制输出表格: %s", outForceTable)
	}
}

func TestProxyFromEnvAndExplicitSocks5(t *testing.T) {
	t.Setenv("HTTP_PROXY", "")
	t.Setenv("http_proxy", "")
	t.Setenv("HTTPS_PROXY", "")
	t.Setenv("https_proxy", "")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1055")
	t.Setenv("all_proxy", "")
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	req, err := http.NewRequest(http.MethodGet, "http://100.126.211.29:7420/nerv.v1.DiagnosticService/GetCapabilities", nil)
	if err != nil {
		t.Fatalf("构造测试请求失败: %v", err)
	}

	// 1) 未显式传 --socks5 时，应自动继承 ALL_PROXY / HTTP_PROXY 环境变量
	cEnv, err := clitui.NewClients(clitui.GlobalConfig{Endpoint: "http://100.126.211.29:7420"}, nil)
	if err != nil {
		t.Fatalf("NewClients(env proxy) 失败: %v", err)
	}
	trEnv, ok := cEnv.HTTPClient.Transport.(*http.Transport)
	if !ok || trEnv.Proxy == nil {
		t.Fatalf("http.Transport 必须配置 Proxy 函数")
	}
	puEnv, err := trEnv.Proxy(req)
	if err != nil || puEnv == nil || puEnv.String() != "socks5://127.0.0.1:1055" {
		t.Fatalf("环境代理未生效: url=%v err=%v", puEnv, err)
	}

	// 2) 显式 --socks5 优先于环境变量，且支持裸 host:port
	cExplicit, err := clitui.NewClients(clitui.GlobalConfig{
		Endpoint: "http://100.126.211.29:7420",
		Socks5:   "127.0.0.1:1099",
	}, nil)
	if err != nil {
		t.Fatalf("NewClients(explicit socks5) 失败: %v", err)
	}
	trExp := cExplicit.HTTPClient.Transport.(*http.Transport)
	puExp, err := trExp.Proxy(req)
	if err != nil || puExp == nil || puExp.String() != "socks5://127.0.0.1:1099" {
		t.Fatalf("显式 --socks5 未覆盖环境代理: url=%v err=%v", puExp, err)
	}

	// 3) 非法 --socks5 必须立即报错（ExitInvalidArgument）
	if _, err := clitui.NewClients(clitui.GlobalConfig{
		Endpoint: "http://100.126.211.29:7420",
		Socks5:   "://bad",
	}, nil); err == nil {
		t.Fatalf("非法 --socks5 必须报错")
	}
}
