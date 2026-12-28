package app

import (
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ---------------- Wave 2 GlobalForumBackend ----------------

func (b *appBackend) globalForumStreamKey() *nervv1.StreamKey {
	return &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL,
		ScopeId:     "global",
		HomeEpoch:   1,
	}
}

func (b *appBackend) globalForumScopeRef() (string, error) {
	return spi.FormatScopeRef(b.globalForumStreamKey())
}

func (b *appBackend) BrowseGlobalForum(ctx context.Context, req *nervv1alpha1.BrowseGlobalForumRequest) (*nervv1alpha1.BrowseGlobalForumResponse, error) {
	scopeRef, err := b.globalForumScopeRef()
	if err != nil {
		return nil, err
	}
	resp, err := b.collabEngine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef:    scopeRef,
		MinEventRef: req.GetMinEventRef(),
		Limit:       req.GetLimit(),
	})
	if err != nil {
		return nil, err
	}
	return &nervv1alpha1.BrowseGlobalForumResponse{
		Posts:          resp.GetMessages(),
		AppliedThrough: resp.GetAppliedThrough(),
	}, nil
}

func (b *appBackend) SearchGlobalForum(ctx context.Context, req *nervv1alpha1.SearchGlobalForumRequest) (*nervv1alpha1.SearchGlobalForumResponse, error) {
	scopeRef, err := b.globalForumScopeRef()
	if err != nil {
		return nil, err
	}
	resp, err := b.collabEngine.SearchForum(ctx, &nervv1.SearchForumRequest{
		ScopeRef:    scopeRef,
		Query:       req.GetQuery(),
		MinEventRef: req.GetMinEventRef(),
		Limit:       req.GetLimit(),
	})
	if err != nil {
		return nil, err
	}
	return &nervv1alpha1.SearchGlobalForumResponse{
		Matches:        resp.GetMatches(),
		AppliedThrough: resp.GetAppliedThrough(),
	}, nil
}

func (b *appBackend) PostGlobalForum(ctx context.Context, req *nervv1alpha1.PostGlobalForumRequest) (*nervv1alpha1.PostGlobalForumResponse, error) {
	sk := b.globalForumStreamKey()
	// 公共广场论坛永久禁止 blind_commit，仅允许公开 INTENT_KIND_MESSAGE 发帖。
	ev := &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Title:  req.GetTitle(),
		Body:   req.GetBody(),
	}
	res, err := b.submitToCollab(
		ctx,
		req.GetOpKey(),
		sk,
		"board.post",
		"",
		"",
		"",
		nil,
		req.GetRefUris(),
		req.GetParents(),
		nil,
		nil,
		collab.PayloadMessagePosted,
		ev,
	)
	if err != nil {
		return nil, err
	}
	var post *nervv1.BoardMessage
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && res.GetReceipt().GetEventRef() != nil {
		post = b.broadcastCommittedAfterSeq(ctx, sk, res.GetReceipt().GetEventRef().GetSeq())
	}
	return &nervv1alpha1.PostGlobalForumResponse{
		Result: res,
		Post:   post,
	}, nil
}

// ---------------- Wave 2 SurfaceDetailBackend (L2 按需详细流) ----------------

const (
	surfaceDetailBufferSize    = 256
	surfaceDetailRingMaxChunks = 128
	surfaceDetailRingMaxBytes  = 256 * 1024
)

type surfaceDetailSub struct {
	subscriptionID string
	ownerID        string
	interestRev    uint64
	scopeRefs      map[string]struct{}
	agentIDs       map[string]struct{}
	ch             chan *nervv1alpha1.WatchSurfaceDetailResponse
	closed         bool
}

type surfaceAgentRing struct {
	ownerID    string
	nextSeq    uint64
	totalBytes int
	chunks     []*nervv1alpha1.SurfaceDetailChunk
}

type surfaceDetailHub struct {
	mu     sync.RWMutex
	closed bool
	subs   map[string]*surfaceDetailSub
	rings  map[string]*surfaceAgentRing
}

func newSurfaceDetailHub() *surfaceDetailHub {
	return &surfaceDetailHub{
		subs:  make(map[string]*surfaceDetailSub),
		rings: make(map[string]*surfaceAgentRing),
	}
}

// Close 关闭全部活跃 L2 详细流订阅通道并拒绝新订阅，避免优雅停机时流式 RPC 无限挂起。
func (h *surfaceDetailHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for id, sub := range h.subs {
		if !sub.closed {
			sub.closed = true
			close(sub.ch)
		}
		delete(h.subs, id)
	}
}

func normalizeSurfaceChunkKinds(chunk *nervv1alpha1.SurfaceDetailChunk) {
	if chunk == nil {
		return
	}
	if chunk.GetKind() == nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_UNSPECIFIED && chunk.GetChunkKind() != "" {
		chunk.Kind = delivery.SurfaceChunkKindFromString(chunk.GetChunkKind())
	} else if chunk.GetChunkKind() == "" && chunk.GetKind() != nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_UNSPECIFIED {
		chunk.ChunkKind = surfaceChunkKindToString(chunk.GetKind())
	}
	if chunk.GetChunkKind() == "transient_gap" || chunk.GetKind() == nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TRANSIENT_GAP {
		chunk.TransientGap = true
	}
}

func surfaceChunkKindToString(k nervv1alpha1.SurfaceChunkKind) string {
	switch k {
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOKEN_DELTA:
		return "token_delta"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_REASONING_DELTA:
		return "reasoning_delta"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOOL_DIFF:
		return "tool_diff"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_PTY_VIEWPORT:
		return "pty_viewport"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TRANSIENT_GAP:
		return "transient_gap"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOOL_CALL:
		return "tool_call"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOOL_RESULT:
		return "tool_result"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TURN_EVENT:
		return "turn_event"
	case nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_ERROR:
		return "error"
	default:
		return ""
	}
}

func toStringSet(items []string) map[string]struct{} {
	m := make(map[string]struct{}, len(items))
	for _, it := range items {
		if s := strings.TrimSpace(it); s != "" {
			m[s] = struct{}{}
		}
	}
	return m
}

// authorizeSurfaceInterest 在订阅建立与兴趣更新时强制校验跨 Owner 隔离，
// 严禁 Owner Bob 订阅或窥探 Owner Alice 的 Agent PTY/Token 详细流。
func (b *appBackend) authorizeSurfaceInterest(ctx context.Context, viewer *nervv1.Principal, scopeRefs, agentIDs []string) error {
	if viewer == nil || strings.TrimSpace(viewer.GetOwnerId()) == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "L2 详细流必须携带有效 Owner 身份")
	}
	viewerOwner := viewer.GetOwnerId()

	// 1. 逐一核验目标 Agent 归属 Owner。
	for _, rawID := range agentIDs {
		agentID := strings.TrimSpace(rawID)
		if agentID == "" {
			continue
		}
		if ownerID, found := b.lookupAgentOwner(ctx, agentID); found && ownerID != "" && ownerID != viewerOwner {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"禁止跨 Owner 访问他人 Agent %q 的 L2 详细流 (viewer=%s, owner=%s)", agentID, viewerOwner, ownerID)
		}
	}

	// 2. 逐一核验目标 Scope 归属（Swarm 若仅归属其他 Owner 同样严禁跨 Owner 订阅）。
	for _, rawRef := range scopeRefs {
		sr := strings.TrimSpace(rawRef)
		if sr == "" {
			continue
		}
		parsed, err := spi.ParseScopeRef(sr)
		if err != nil {
			return err
		}
		if parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
			if err := b.checkSwarmSurfaceOwnership(ctx, parsed.StreamKey.GetScopeId(), viewerOwner); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *appBackend) lookupAgentOwner(ctx context.Context, agentID string) (string, bool) {
	if b.rt != nil && b.rt.Runner != nil {
		if rec, err := b.rt.Runner.GetAgent(ctx, agentID); err == nil && rec != nil && rec.Agent != nil {
			return rec.Agent.GetOwnerId(), true
		}
	}
	if b.transport != nil && b.transport.KVStore() != nil {
		var ag nervv1.Agent
		if err := b.getProtoKV(ctx, kvBucketAgents, agentID, &ag); err == nil {
			return ag.GetOwnerId(), true
		}
	}
	return "", false
}

func (b *appBackend) checkSwarmSurfaceOwnership(ctx context.Context, swarmID, viewerOwner string) error {
	var sawOtherOwner bool
	var sawViewerOwner bool

	inspect := func(ag *nervv1.Agent) {
		if ag == nil || ag.GetSwarmId() != swarmID || ag.GetOwnerId() == "" {
			return
		}
		if ag.GetOwnerId() == viewerOwner {
			sawViewerOwner = true
		} else {
			sawOtherOwner = true
		}
	}

	if b.rt != nil && b.rt.Runner != nil {
		if recs, err := b.rt.Runner.ListAgents(ctx); err == nil {
			for _, rec := range recs {
				if rec != nil {
					inspect(rec.Agent)
				}
			}
		}
	}
	if b.transport != nil && b.transport.KVStore() != nil {
		seen := make(map[string]struct{})
		b.mu.RLock()
		for k := range b.agentKeys {
			seen[k] = struct{}{}
		}
		b.mu.RUnlock()
		for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
			seen[k] = struct{}{}
		}
		for k := range seen {
			var ag nervv1.Agent
			if err := b.getProtoKV(ctx, kvBucketAgents, k, &ag); err == nil {
				inspect(&ag)
			}
		}
	}
	if sawOtherOwner && !sawViewerOwner {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"禁止跨 Owner 订阅他人 Swarm %q 的 L2 详细流 (viewer=%s)", swarmID, viewerOwner)
	}
	return nil
}

func (b *appBackend) WatchSurfaceDetail(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.WatchSurfaceDetailRequest,
) (<-chan *nervv1alpha1.WatchSurfaceDetailResponse, func(), error) {
	if err := b.authorizeSurfaceInterest(ctx, viewer, req.GetScopeRefs(), req.GetAgentIds()); err != nil {
		return nil, nil, err
	}
	subID := strings.TrimSpace(req.GetSubscriptionId())
	rev := req.GetInterestRev()
	ownerID := viewer.GetOwnerId()

	b.surfaceHub.mu.Lock()
	if b.surfaceHub.closed {
		b.surfaceHub.mu.Unlock()
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "服务正在停机，拒绝新建 L2 详细流订阅")
	}
	if existing, ok := b.surfaceHub.subs[subID]; ok {
		if existing.ownerID != ownerID {
			b.surfaceHub.mu.Unlock()
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"禁止跨 Owner 接管他人 L2 订阅 %q", subID)
		}
		if rev <= existing.interestRev {
			b.surfaceHub.mu.Unlock()
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
				"interest_rev 必须严格单调递增 (got=%d <= current=%d)", rev, existing.interestRev)
		}
		if !existing.closed {
			existing.closed = true
			close(existing.ch)
		}
	}

	sub := &surfaceDetailSub{
		subscriptionID: subID,
		ownerID:        ownerID,
		interestRev:    rev,
		scopeRefs:      toStringSet(req.GetScopeRefs()),
		agentIDs:       toStringSet(req.GetAgentIds()),
	}

	var replayChunks []*nervv1alpha1.SurfaceDetailChunk
	if req.GetReplayRecent() || req.GetAfterSeq() > 0 {
		afterSeq := req.GetAfterSeq()
		for _, ring := range b.surfaceHub.rings {
			if ring.ownerID != ownerID {
				continue
			}
			for _, c := range ring.chunks {
				if c.GetChunkSeq() <= afterSeq {
					continue
				}
				if sub.matches(c) {
					replayChunks = append(replayChunks, proto.Clone(c).(*nervv1alpha1.SurfaceDetailChunk))
				}
			}
		}
		if len(replayChunks) > 1 {
			slices.SortFunc(replayChunks, func(a, b *nervv1alpha1.SurfaceDetailChunk) int {
				ta, tb := a.GetEmittedAt().AsTime().UnixNano(), b.GetEmittedAt().AsTime().UnixNano()
				if ta != tb {
					if ta < tb {
						return -1
					}
					return 1
				}
				if a.GetChunkSeq() < b.GetChunkSeq() {
					return -1
				}
				if a.GetChunkSeq() > b.GetChunkSeq() {
					return 1
				}
				return 0
			})
		}
	}

	bufCap := surfaceDetailBufferSize
	if need := len(replayChunks) + 64; need > bufCap {
		bufCap = need
	}
	sub.ch = make(chan *nervv1alpha1.WatchSurfaceDetailResponse, bufCap)
	b.surfaceHub.subs[subID] = sub
	sub.ch <- &nervv1alpha1.WatchSurfaceDetailResponse{
		SubscriptionId: subID,
		InterestRev:    rev,
		Frame: &nervv1alpha1.WatchSurfaceDetailResponse_InitialBarriers{
			InitialBarriers: &nervv1.MissedEvents{
				Reason: "initial_surface_barriers",
			},
		},
	}
	for _, rc := range replayChunks {
		sub.ch <- &nervv1alpha1.WatchSurfaceDetailResponse{
			SubscriptionId: subID,
			InterestRev:    rev,
			Frame: &nervv1alpha1.WatchSurfaceDetailResponse_Chunk{
				Chunk: rc,
			},
		}
	}
	b.surfaceHub.mu.Unlock()

	cleanup := func() {
		b.surfaceHub.mu.Lock()
		defer b.surfaceHub.mu.Unlock()
		if cur, ok := b.surfaceHub.subs[subID]; ok && cur == sub {
			delete(b.surfaceHub.subs, subID)
		}
		if !sub.closed {
			sub.closed = true
			close(sub.ch)
		}
	}
	return sub.ch, cleanup, nil
}

func (b *appBackend) UpdateSurfaceInterest(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.UpdateSurfaceInterestRequest,
) (*nervv1alpha1.UpdateSurfaceInterestResponse, error) {
	if err := b.authorizeSurfaceInterest(ctx, viewer, req.GetScopeRefs(), req.GetAgentIds()); err != nil {
		return nil, err
	}
	subID := strings.TrimSpace(req.GetSubscriptionId())
	rev := req.GetInterestRev()
	ownerID := viewer.GetOwnerId()

	b.surfaceHub.mu.Lock()
	defer b.surfaceHub.mu.Unlock()
	if b.surfaceHub.closed {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "服务正在停机，L2 订阅已关闭")
	}
	sub, ok := b.surfaceHub.subs[subID]
	if !ok || sub.closed {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到活跃 L2 订阅 %q", subID)
	}
	if sub.ownerID != ownerID {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 修改他人 L2 订阅 %q", subID)
	}
	if rev <= sub.interestRev {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"interest_rev 必须严格单调递增 (got=%d <= current=%d)", rev, sub.interestRev)
	}
	sub.interestRev = rev
	sub.scopeRefs = toStringSet(req.GetScopeRefs())
	sub.agentIDs = toStringSet(req.GetAgentIds())
	return &nervv1alpha1.UpdateSurfaceInterestResponse{
		SubscriptionId:      subID,
		AcceptedInterestRev: sub.interestRev,
	}, nil
}

// EmitSurfaceDetailChunk 向同 Owner 且命中兴趣过滤的活跃 L2 订阅推送详细块，并写入每 Agent 有界内存环（128 块 / 256 KiB）。
func (b *appBackend) EmitSurfaceDetailChunk(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk) {
	if b == nil || b.surfaceHub == nil || strings.TrimSpace(ownerID) == "" || chunk == nil {
		return
	}
	cloned := proto.Clone(chunk).(*nervv1alpha1.SurfaceDetailChunk)
	if cloned.GetEmittedAt() == nil {
		cloned.EmittedAt = timestamppb.Now()
	}
	normalizeSurfaceChunkKinds(cloned)

	b.surfaceHub.mu.Lock()
	defer b.surfaceHub.mu.Unlock()
	if b.surfaceHub.closed {
		return
	}

	// 写入该 Agent 的轻量内存环形缓冲并分配单调 chunk_seq（同 Owner 隔离）。
	if agID := strings.TrimSpace(cloned.GetAgentId()); agID != "" {
		ring := b.surfaceHub.rings[agID]
		if ring == nil || ring.ownerID != ownerID {
			ring = &surfaceAgentRing{ownerID: ownerID}
			b.surfaceHub.rings[agID] = ring
		}
		ring.nextSeq++
		cloned.ChunkSeq = ring.nextSeq
		stored := proto.Clone(cloned).(*nervv1alpha1.SurfaceDetailChunk)
		ring.chunks = append(ring.chunks, stored)
		ring.totalBytes += len(stored.GetPayload())
		for len(ring.chunks) > 1 && (len(ring.chunks) > surfaceDetailRingMaxChunks || ring.totalBytes > surfaceDetailRingMaxBytes) {
			ring.totalBytes -= len(ring.chunks[0].GetPayload())
			ring.chunks = ring.chunks[1:]
		}
	}

	for _, sub := range b.surfaceHub.subs {
		if sub.closed || sub.ownerID != ownerID {
			continue
		}
		if !sub.matches(cloned) {
			continue
		}
		frame := &nervv1alpha1.WatchSurfaceDetailResponse{
			SubscriptionId: sub.subscriptionID,
			InterestRev:    sub.interestRev,
			Frame: &nervv1alpha1.WatchSurfaceDetailResponse_Chunk{
				Chunk: proto.Clone(cloned).(*nervv1alpha1.SurfaceDetailChunk),
			},
		}
		select {
		case sub.ch <- frame:
		default:
			// 队列满时发送 missed 帧提示客户端重拉，绝不阻塞生产者。
			select {
			case <-sub.ch:
			default:
			}
			select {
			case sub.ch <- &nervv1alpha1.WatchSurfaceDetailResponse{
				SubscriptionId: sub.subscriptionID,
				InterestRev:    sub.interestRev,
				Frame: &nervv1alpha1.WatchSurfaceDetailResponse_Missed{
					Missed: &nervv1.MissedEvents{
						Reason: "surface_detail_buffer_overflow",
					},
				},
			}:
			default:
			}
		}
	}
}

func (s *surfaceDetailSub) matches(chunk *nervv1alpha1.SurfaceDetailChunk) bool {
	// B-05：空兴趣集严格不匹配任何 chunk，绝不隐式订阅该 Owner 的全部 Agent！
	if len(s.agentIDs) == 0 && len(s.scopeRefs) == 0 {
		return false
	}
	if id := chunk.GetAgentId(); id != "" {
		if _, ok := s.agentIDs[id]; ok {
			return true
		}
	}
	if sr := chunk.GetScopeRef(); sr != "" {
		if _, ok := s.scopeRefs[sr]; ok {
			return true
		}
	}
	return false
}
