package app

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/runtime"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const (
	payloadTypeListAgentActivity      = "nerv.v1alpha1.ListAgentActivityRequest"
	effectDetailTypeListAgentActivity = "nerv.v1alpha1.ListAgentActivityResponse"
	remoteAgentActivityTimeout        = 5 * time.Second
)

// registerNodeAgentActivityIngress 在 Node 侧监听 nerv.<auth>.ingress.agent_activity.<nodeID>，
// 严格执行同 Owner 鉴权后拉取本机 local-state.db 持久化活动历史（为空时自动冷启动回捞 holder ring/*.seg）。
func registerNodeAgentActivityIngress(
	cb *mesh.NATSControlBus,
	authorityID, nodeID string,
	rt *runtime.Runtime,
) (func() error, error) {
	if cb == nil || rt == nil || rt.Runner == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册节点 AgentActivity 入口缺少 ControlBus 或 Runtime")
	}
	subj := fmt.Sprintf("nerv.%s.ingress.agent_activity.%s", authorityID, nodeID)
	return cb.RegisterIngressHandler(subj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		feats := defaultSupportedFeatureSet()
		if err := spi.CheckRequiredFeatures(in.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 AgentActivity 信封失败: %v", err)
		}
		if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		if env.GetPayloadType() != payloadTypeListAgentActivity {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "AgentActivity 信封类型不匹配: %q", env.GetPayloadType())
		}
		var req nervv1alpha1.ListAgentActivityRequest
		if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ListAgentActivityRequest 失败: %v", err)
		}
		agentID := strings.TrimSpace(req.GetAgentId())
		if agentID == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ListAgentActivity 缺少 agent_id")
		}

		// 节点侧纵深防线：严格校验同 Owner 隔离。
		caller := env.GetPrincipal()
		if caller == nil {
			caller = in.GetSigner()
		}
		if rec, gErr := rt.Runner.GetAgent(hCtx, agentID); gErr == nil && rec != nil && rec.Agent != nil {
			if caller != nil && caller.GetOwnerId() != "" && rec.Agent.GetOwnerId() != "" && caller.GetOwnerId() != rec.Agent.GetOwnerId() {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查看他人 Agent %s 的活动历史", agentID)
			}
		}

		items, latestSeq, hasMore, source, err := rt.Runner.ListAgentActivities(hCtx, agentID, req.GetAfterSeq(), req.GetLimit(), req.GetTurnId())
		if err != nil {
			return nil, err
		}
		resp := &nervv1alpha1.ListAgentActivityResponse{
			Items:     items,
			LatestSeq: latestSeq,
			HasMore:   hasMore,
			Source:    source,
		}
		return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeListAgentActivity, resp)
	})
}

func (b *appBackend) listRemoteAgentActivity(
	ctx context.Context,
	viewer *nervv1.Principal,
	nodeID string,
	req *nervv1alpha1.ListAgentActivityRequest,
) (*nervv1alpha1.ListAgentActivityResponse, error) {
	if b.transport == nil || b.transport.ControlBus() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制总线未就绪，无法转发远端 ListAgentActivity")
	}
	caller := viewer
	if caller == nil {
		caller = b.principalFor(ctx, nil)
	}
	opKey := &nervv1.OpKey{
		Issuer:      b.cfg.AuthorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: b.cfg.AuthorityID + "/node/" + nodeID + "/agent_activity",
		OpId:        "act-" + uuid.NewString(),
	}
	subj := fmt.Sprintf("nerv.%s.ingress.agent_activity.%s", b.cfg.AuthorityID, nodeID)

	rpcCtx := ctx
	var cancel context.CancelFunc
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > remoteAgentActivityTimeout {
		rpcCtx, cancel = context.WithTimeout(ctx, remoteAgentActivityTimeout)
		defer cancel()
	}

	var resp nervv1alpha1.ListAgentActivityResponse
	if err := b.submitControlRPC(
		rpcCtx,
		subj,
		opKey,
		caller,
		payloadTypeListAgentActivity,
		req,
		effectDetailTypeListAgentActivity,
		&resp,
	); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListAgentActivity 实现 gateway.AgentActivityBackend：严格同 Owner 鉴权，
// 本地或跨节点拉取持久化活动并按需并入 Hub projection.db 公开看板消息（目标节点离线时回落返回 hub_fallback）。
func (b *appBackend) ListAgentActivity(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.ListAgentActivityRequest,
) (*nervv1alpha1.ListAgentActivityResponse, error) {
	if viewer == nil || strings.TrimSpace(viewer.GetOwnerId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "ListAgentActivity 必须携带有效 Owner 身份")
	}
	agentID := strings.TrimSpace(req.GetAgentId())
	if agentID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ListAgentActivity 必须指定 agent_id")
	}

	// 1. 先行查库 / KV 强验 Owner 隔离，禁止跨 Owner 窥探他人 Agent 活动历史。
	var ag nervv1.Agent
	kvFound := b.getProtoKV(ctx, kvBucketAgents, agentID, &ag) == nil
	var swarmID string
	var targetNode string
	if kvFound {
		if ag.GetOwnerId() != "" && ag.GetOwnerId() != viewer.GetOwnerId() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查看他人 Agent %s 的活动历史", agentID)
		}
		swarmID = ag.GetSwarmId()
		targetNode = strings.TrimSpace(ag.GetNodeId())
	}

	// 2. 优先尝试本地 Runner（Standalone 或目标 Agent 正在本机托管）。
	var nodeResp *nervv1alpha1.ListAgentActivityResponse
	var nodeErr error
	if b.rt != nil && b.rt.Runner != nil {
		if rec, gErr := b.rt.Runner.GetAgent(ctx, agentID); gErr == nil && rec != nil && rec.Agent != nil {
			if rec.Agent.GetOwnerId() != "" && rec.Agent.GetOwnerId() != viewer.GetOwnerId() {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查看他人 Agent %s 的活动历史", agentID)
			}
			if swarmID == "" {
				swarmID = rec.Agent.GetSwarmId()
			}
			items, latestSeq, hasMore, source, lErr := b.rt.Runner.ListAgentActivities(ctx, agentID, req.GetAfterSeq(), req.GetLimit(), req.GetTurnId())
			if lErr != nil {
				return nil, lErr
			}
			nodeResp = &nervv1alpha1.ListAgentActivityResponse{
				Items:     items,
				LatestSeq: latestSeq,
				HasMore:   hasMore,
				Source:    source,
			}
		}
	}

	// 3. 远端节点经 ControlBus 转发拉取。
	if nodeResp == nil && targetNode != "" && targetNode != b.cfg.NodeID && b.transport != nil && b.transport.ControlBus() != nil {
		resp, err := b.listRemoteAgentActivity(ctx, viewer, targetNode, req)
		if err == nil {
			nodeResp = resp
		} else {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
				return nil, err
			}
			nodeErr = err
		}
	}

	// 4. 若 KV 尚未收录该 Agent，探测在线远端节点（覆盖直调 StartAgent 尚未写回 KV 的短暂窗口）。
	if nodeResp == nil && !kvFound && b.transport != nil && b.transport.ControlBus() != nil {
		for _, nodeID := range b.onlineRemoteNodeIDs(ctx) {
			resp, err := b.listRemoteAgentActivity(ctx, viewer, nodeID, req)
			if err == nil {
				nodeResp = resp
				break
			}
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
				return nil, err
			}
		}
	}

	// 5. 读取 Hub projection.db 中该 Agent 最近发表的公开看板/频道消息（BOARD_POST）。
	var boardPosts []*nervv1alpha1.AgentActivityItem
	if b.collabEngine != nil && strings.TrimSpace(req.GetTurnId()) == "" {
		limit := int(req.GetLimit())
		if limit <= 0 {
			limit = delivery.DefaultActivityListLimit
		}
		if msgs, mErr := b.collabEngine.ListAgentBoardPosts(ctx, swarmID, agentID, limit); mErr == nil {
			boardPosts = boardMessagesToActivityItems(agentID, msgs)
		}
	}

	// 目标节点不可达时（离线或超时）优雅回落 Hub projection.db 公开发言记录，不白屏报错。
	if nodeResp == nil {
		if !kvFound && len(boardPosts) == 0 {
			if nodeErr != nil {
				return nil, nodeErr
			}
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %s 不存在", agentID)
		}
		return buildHubFallbackActivityResponse(boardPosts, req.GetAfterSeq(), req.GetLimit()), nil
	}

	// 6. 合并未在节点库记录的 Hub 公开 BOARD_POST（如冷启动老 Agent 历史发言），保留节点游标最新序号。
	if req.GetAfterSeq() == 0 && strings.TrimSpace(req.GetTurnId()) == "" && len(boardPosts) > 0 {
		nodeResp.Items = mergeMissingBoardPosts(nodeResp.Items, boardPosts)
	}
	return nodeResp, nil
}

func boardMessagesToActivityItems(agentID string, msgs []*nervv1.BoardMessage) []*nervv1alpha1.AgentActivityItem {
	if len(msgs) == 0 {
		return nil
	}
	out := make([]*nervv1alpha1.AgentActivityItem, 0, len(msgs))
	for _, m := range msgs {
		if m == nil {
			continue
		}
		sourceRef := strings.TrimSpace(m.GetEventUri())
		if sourceRef == "" && m.GetRef() != nil && m.GetRef().GetSeq() > 0 {
			sourceRef = fmt.Sprintf("#%d", m.GetRef().GetSeq())
		}
		title := strings.TrimSpace(m.GetTitle())
		if title == "" {
			if m.GetRef() != nil && m.GetRef().GetSeq() > 0 {
				title = fmt.Sprintf("公开发言 #%d", m.GetRef().GetSeq())
			} else {
				title = "公开发言"
			}
			if ch := strings.TrimSpace(m.GetChannel()); ch != "" && ch != "main" {
				title += " (#" + ch + ")"
			}
		}
		body := strings.TrimSpace(m.GetBody())
		var ts int64
		if m.GetCreatedAt() != nil {
			ts = m.GetCreatedAt().AsTime().UnixNano()
		}
		out = append(out, &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_BOARD_POST,
			Title:           title,
			Summary:         truncateActivityPreview(strings.Join(strings.Fields(body), " "), 240),
			Detail:          truncateActivityPreview(body, 8192),
			Status:          "ok",
			SourceRef:       sourceRef,
			CreatedAtUnixNs: ts,
		})
	}
	return out
}

func buildHubFallbackActivityResponse(boardPosts []*nervv1alpha1.AgentActivityItem, afterSeq uint64, limit uint32) *nervv1alpha1.ListAgentActivityResponse {
	lim := int(limit)
	if lim <= 0 {
		lim = delivery.DefaultActivityListLimit
	}
	var latest uint64
	var filtered []*nervv1alpha1.AgentActivityItem
	for i, bp := range boardPosts {
		seq := uint64(i + 1)
		latest = seq
		if seq <= afterSeq {
			continue
		}
		cp := proto.Clone(bp).(*nervv1alpha1.AgentActivityItem)
		cp.ActivitySeq = seq
		filtered = append(filtered, cp)
	}
	hasMore := false
	if afterSeq == 0 && len(filtered) > lim {
		hasMore = true
		filtered = filtered[len(filtered)-lim:]
	} else if afterSeq > 0 && len(filtered) > lim {
		hasMore = true
		filtered = filtered[:lim]
	}
	return &nervv1alpha1.ListAgentActivityResponse{
		Items:     filtered,
		LatestSeq: latest,
		HasMore:   hasMore,
		Source:    "hub_fallback",
	}
}

func mergeMissingBoardPosts(nodeItems, boardPosts []*nervv1alpha1.AgentActivityItem) []*nervv1alpha1.AgentActivityItem {
	seenRef := make(map[string]struct{}, len(nodeItems))
	for _, it := range nodeItems {
		if it.GetKind() == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_BOARD_POST {
			if ref := strings.TrimSpace(it.GetSourceRef()); ref != "" {
				seenRef[ref] = struct{}{}
			}
		}
	}
	var added []*nervv1alpha1.AgentActivityItem
	for _, bp := range boardPosts {
		if ref := strings.TrimSpace(bp.GetSourceRef()); ref != "" {
			if _, ok := seenRef[ref]; ok {
				continue
			}
		}
		added = append(added, bp)
	}
	if len(added) == 0 {
		return nodeItems
	}
	merged := make([]*nervv1alpha1.AgentActivityItem, 0, len(nodeItems)+len(added))
	merged = append(merged, nodeItems...)
	merged = append(merged, added...)
	slices.SortStableFunc(merged, func(a, b *nervv1alpha1.AgentActivityItem) int {
		ta, tb := a.GetCreatedAtUnixNs(), b.GetCreatedAtUnixNs()
		if ta != tb {
			if ta < tb {
				return -1
			}
			return 1
		}
		if a.GetActivitySeq() < b.GetActivitySeq() {
			return -1
		}
		if a.GetActivitySeq() > b.GetActivitySeq() {
			return 1
		}
		return 0
	})
	return merged
}

func truncateActivityPreview(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}
