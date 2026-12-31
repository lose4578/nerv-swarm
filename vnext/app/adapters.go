package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/transport"
)

// runtimeSwarmController 将 vnext/api 的蜂群生命周期与人类主对话入口接线到 Runtime，
// 统一经由带旁路足迹与 Arbiter 联动的 Store、Runner 与 EventBus 执行，零重复写入。
type runtimeSwarmController struct {
	rt *Runtime
}

var _ api.SwarmController = (*runtimeSwarmController)(nil)

func (c *runtimeSwarmController) StartSwarm(ctx context.Context, actor core.Actor, req api.StartSwarmRequest) (core.SwarmInfo, error) {
	workDir := strings.TrimSpace(req.WorkDir)
	if workDir == "" {
		workDir = c.rt.workDir
	} else {
		var err error
		workDir, err = resolveWorkDir(workDir)
		if err != nil {
			return core.SwarmInfo{}, fmt.Errorf("%w: %v", core.ErrInvalidArgument, err)
		}
	}

	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = c.rt.ownerID
	}
	now := time.Now().UTC()

	sw := core.SwarmInfo{
		ID:        "swarm-" + shortHex() + shortHex(),
		Title:     strings.TrimSpace(req.Title),
		WorkDir:   workDir,
		OwnerID:   ownerID,
		Status:    core.SwarmStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := c.rt.store.SaveSwarm(ctx, sw); err != nil {
		return core.SwarmInfo{}, fmt.Errorf("保存新建蜂群失败: %w", err)
	}

	coord := core.AgentInfo{
		ID:        "agent-" + shortHex() + shortHex(),
		SwarmID:   sw.ID,
		Name:      "coordinator",
		Role:      core.AgentRoleCoordinator,
		State:     core.AgentStateWaiting,
		Depth:     0,
		OwnerID:   ownerID,
		NodeID:    c.rt.nodeID,
		Harness:   c.rt.firstAvailableHarness(ctx),
		Model:     c.rt.defaultModel,
		Effort:    c.rt.defaultEffort,
		Workspace: core.WorkspaceModeInherit,
		WorkDir:   workDir,
		Footprint: &core.ContextFootprint{Badge: core.HealthBadgeFresh},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := c.rt.store.SaveAgent(ctx, coord); err != nil {
		return core.SwarmInfo{}, fmt.Errorf("注册主控成员失败: %w", err)
	}
	swCopy := sw
	c.rt.bus.Publish(core.BusEvent{
		Kind:        core.BusEventSwarm,
		SwarmID:     sw.ID,
		Sender:      "coordinator",
		Swarm:       &swCopy,
		PublishedAt: now,
	})
	c.rt.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     sw.ID,
		Sender:      "coordinator",
		Agent:       &coord,
		PublishedAt: now,
	})
	return sw, nil
}

func (c *runtimeSwarmController) StopSwarm(ctx context.Context, _ core.Actor, swarmID string) (core.SwarmInfo, error) {
	sw, err := c.rt.store.GetSwarm(ctx, swarmID)
	if err != nil {
		return core.SwarmInfo{}, err
	}
	agents, err := c.rt.store.ListAgents(ctx, sw.ID)
	if err != nil {
		return core.SwarmInfo{}, fmt.Errorf("读取蜂群成员列表失败: %w", err)
	}

	now := time.Now().UTC()
	for _, a := range agents {
		if a.Name == "coordinator" || a.State == core.AgentStateKilled || a.State == core.AgentStateStopped {
			continue
		}
		if c.rt.arbiter != nil {
			c.rt.arbiter.UntrackAgent(sw.ID, a.Name)
		}
		if handle, ok := c.rt.runner.sessionForAgent(a.ID); ok {
			if err := c.rt.runner.Kill(ctx, handle); err != nil && !errors.Is(err, core.ErrNotFound) {
				return core.SwarmInfo{}, fmt.Errorf("终止成员 %s 失败: %w", a.Name, err)
			}
		}
		a.State = core.AgentStateStopped
		a.UpdatedAt = now
		if err := c.rt.store.SaveAgent(ctx, a); err != nil {
			return core.SwarmInfo{}, fmt.Errorf("更新成员 %s 停止状态失败: %w", a.Name, err)
		}
		cp := a
		c.rt.bus.Publish(core.BusEvent{
			Kind:        core.BusEventAgentState,
			SwarmID:     sw.ID,
			Sender:      "coordinator",
			Agent:       &cp,
			PublishedAt: now,
		})
	}

	sw.Status = core.SwarmStatusStopped
	sw.UpdatedAt = now
	if err := c.rt.store.SaveSwarm(ctx, sw); err != nil {
		return core.SwarmInfo{}, fmt.Errorf("更新蜂群停止状态失败: %w", err)
	}
	swCopy := sw
	c.rt.bus.Publish(core.BusEvent{
		Kind:        core.BusEventSwarm,
		SwarmID:     sw.ID,
		Sender:      "coordinator",
		Swarm:       &swCopy,
		PublishedAt: now,
	})
	return sw, nil
}

func (c *runtimeSwarmController) SendHumanMessage(ctx context.Context, actor core.Actor, swarmID string, req api.ChatRequest) (core.Message, error) {
	sw, err := c.rt.store.GetSwarm(ctx, swarmID)
	if err != nil {
		return core.Message{}, err
	}
	if sw.Status == core.SwarmStatusStopped {
		return core.Message{}, fmt.Errorf("%w: 目标蜂群 %s 已停止，无法投递人类指令", core.ErrAlreadyExists, swarmID)
	}

	now := time.Now().UTC()
	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = c.rt.ownerID
	}
	actorID := strings.TrimSpace(actor.ID)
	if actorID == "" {
		actorID = ownerID
	}
	senderName := resolveHumanSender(actor)
	mentions := dedupeStrings(append([]string{"coordinator"}, core.ExtractMentions(req.Text)...))
	refs := dedupeStrings(req.Refs)

	plan, err := core.PlanInlineOrSpill(req.Text, core.SpillOptions{
		ThresholdBytes: c.rt.spillThreshold,
	})
	if err != nil {
		return core.Message{}, err
	}

	msg := core.Message{
		SwarmID:    swarmID,
		SenderName: senderName,
		ActorID:    actorID,
		OwnerID:    ownerID,
		Mentions:   mentions,
		Text:       plan.InlineText,
		Refs:       refs,
		CreatedAt:  now,
	}
	if plan.Spilled {
		art, putErr := c.rt.store.PutArtifact(ctx, core.Artifact{
			SHA256:      plan.SHA256,
			URI:         plan.URI,
			SwarmID:     swarmID,
			OwnerID:     ownerID,
			ContentType: "text/plain; charset=utf-8",
			Filename:    "human-chat-spill.txt",
			Size:        int64(len(req.Text)),
			Data:        []byte(req.Text),
			CreatedAt:   now,
		})
		if putErr != nil {
			return core.Message{}, fmt.Errorf("写入人类指令溢出对象失败: %w", putErr)
		}
		msg.Summary = plan.Summary
		msg.SpilledURI = art.URI
		msg.Links = dedupeStrings(append([]string{art.URI}, refs...))
	} else if len(refs) > 0 {
		msg.Links = refs
	}

	saved, err := c.rt.store.AppendMessage(ctx, msg)
	if err != nil {
		return core.Message{}, fmt.Errorf("定序写入人类指令失败: %w", err)
	}
	if ids := dedupeStrings(req.ResolveEscalationIDs); len(ids) > 0 {
		if _, err := c.rt.resolveEscalationsByIDs(ctx, swarmID, ids); err != nil {
			return core.Message{}, fmt.Errorf("按指定 ID 消解升级事项失败: %w", err)
		}
	}
	c.rt.bus.Publish(core.NewMessageEvent(saved))
	return saved, nil
}

// notifyAsyncMentions 将会议室发言或论坛回帖中的非否定 @name 转为一条轻量异步主板指针消息，
// 经由 deliveryBus 复用到现有 deliveryPump：正在执行中的 Agent 绝不被打断，将在自然下一轮消费。
func (r *Runtime) notifyAsyncMentions(ctx context.Context, notice api.MentionNotice) error {
	swarmID := strings.TrimSpace(notice.SwarmID)
	mentions := dedupeStrings(notice.Mentions)
	if swarmID == "" || len(mentions) == 0 {
		return nil
	}
	sw, err := r.store.GetSwarm(ctx, swarmID)
	if err != nil || sw.Status != core.SwarmStatusActive {
		return nil
	}

	sender := strings.TrimSpace(notice.Sender)
	if sender == "" {
		sender = "human"
	}
	actorID := strings.TrimSpace(notice.ActorID)
	if actorID == "" {
		actorID = sender
	}
	ownerID := strings.TrimSpace(notice.OwnerID)
	if ownerID == "" {
		ownerID = r.ownerID
	}
	createdAt := notice.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	prefixParts := make([]string, len(mentions))
	for i, m := range mentions {
		prefixParts[i] = "@" + m
	}
	text := fmt.Sprintf("%s %s\n查看: %s", strings.Join(prefixParts, " "), strings.TrimSpace(notice.Snippet), strings.TrimSpace(notice.PointerURI))

	saved, err := r.store.AppendMessage(ctx, core.Message{
		SwarmID:    swarmID,
		SenderName: sender,
		ActorID:    actorID,
		OwnerID:    ownerID,
		Mentions:   mentions,
		Text:       text,
		Refs:       []string{strings.TrimSpace(notice.PointerURI)},
		Links:      []string{strings.TrimSpace(notice.PointerURI)},
		CreatedAt:  createdAt,
	})
	if err != nil {
		return err
	}
	r.bus.Publish(core.NewMessageEvent(saved))
	return nil
}

// resolveAuthComponents 按 Config 装配外部 API/MCP 与跨机内部对象传输的可插拔认证组件。
func resolveAuthComponents(cfg Config, ownerID string) (
	auth core.Authenticator,
	authz core.Authorizer,
	artifactAuth core.Authenticator,
	artifactAuthz core.Authorizer,
	artifactClientToken string,
	err error,
) {
	auth = cfg.Auth
	authz = cfg.Authorizer
	authToken := strings.TrimSpace(cfg.AuthToken)
	if auth == nil {
		if authToken != "" {
			tokAuth, tErr := api.NewTokenAuth(map[string]core.Actor{
				authToken: {
					ID:      ownerID,
					Kind:    core.ActorKindHuman,
					OwnerID: ownerID,
					Name:    ownerID,
				},
			})
			if tErr != nil {
				return nil, nil, nil, nil, "", fmt.Errorf("初始化 TokenAuth 失败: %w", tErr)
			}
			auth = tokAuth
			if authz == nil {
				authz = tokAuth
			}
		} else {
			auth = core.NoopAuth{DefaultOwnerID: ownerID}
		}
	}
	if authz == nil {
		authz = core.NoopAuth{DefaultOwnerID: ownerID}
	}

	artifactAuth = auth
	artifactAuthz = authz
	artifactClientToken = authToken

	if poolToken := strings.TrimSpace(cfg.PoolToken); poolToken != "" {
		poolTokAuth, pErr := api.NewTokenAuth(map[string]core.Actor{
			poolToken: {
				ID:      "pool-peer",
				Kind:    core.ActorKindAgent,
				OwnerID: ownerID,
				Name:    "pool-peer",
			},
		})
		if pErr != nil {
			return nil, nil, nil, nil, "", fmt.Errorf("初始化节点池令牌认证失败: %w", pErr)
		}
		artifactAuth = poolTokAuth
		artifactAuthz = poolTokAuth
		artifactClientToken = poolToken
	}

	return auth, authz, artifactAuth, artifactAuthz, artifactClientToken, nil
}

// buildTransportPool 按 PoolMode 装配零开销 LocalPool 或嵌入式 NATS/LeafNode MeshPool。
func buildTransportPool(
	cfg Config,
	nodeID, baseURL, artifactClientToken string,
	rawRunner core.Runner,
	rawStore core.Store,
	activeCount func() int,
) (pool transport.Pool, localPool *transport.LocalPool, meshPool *transport.MeshPool, err error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.PoolMode))
	switch mode {
	case "", "local":
		lp, lErr := transport.NewLocalPool(transport.LocalConfig{
			NodeID:       nodeID,
			Name:         nodeID,
			Runner:       rawRunner,
			Store:        rawStore,
			MaxAgents:    cfg.PoolMaxAgents,
			ActiveAgents: activeCount,
		})
		if lErr != nil {
			return nil, nil, nil, fmt.Errorf("初始化单机资源池失败: %w", lErr)
		}
		return lp, lp, nil, nil

	case string(transport.ModeHub), string(transport.ModeLeaf):
		advertiseHTTP := resolveMCPBaseURL(cfg.AdvertiseHTTPAddr, baseURL)
		artClient, cErr := transport.NewPeerArtifactClient(transport.PeerArtifactClientConfig{
			Token:     artifactClientToken,
			ActorHint: nodeID,
		})
		if cErr != nil {
			return nil, nil, nil, fmt.Errorf("初始化跨机对象客户端失败: %w", cErr)
		}
		mp, mErr := transport.NewMeshPool(transport.MeshConfig{
			Mode:             transport.Mode(mode),
			NodeID:           nodeID,
			Name:             nodeID,
			ClientListenAddr: cfg.PoolClientListenAddr,
			LeafListenAddr:   cfg.LeafListenAddr,
			HubURL:           cfg.HubURL,
			Token:            strings.TrimSpace(cfg.PoolToken),
			LocalRunner:      rawRunner,
			LocalStore:       rawStore,
			ArtifactHTTPAddr: advertiseHTTP,
			ArtifactClient:   artClient,
			MaxAgents:        cfg.PoolMaxAgents,
			AnnounceInterval: cfg.PoolAnnounceInterval,
			NodeTTL:          cfg.PoolNodeTTL,
		})
		if mErr != nil {
			return nil, nil, nil, fmt.Errorf("初始化多机 MeshPool(%s) 失败: %w", mode, mErr)
		}
		return mp, nil, mp, nil

	default:
		return nil, nil, nil, fmt.Errorf("%w: 不支持的 PoolMode %q（仅支持 local|hub|leaf）", core.ErrInvalidArgument, cfg.PoolMode)
	}
}

func extractBriefFromInitialPrompt(prompt string) string {
	trimmed := strings.TrimSpace(prompt)
	if strings.HasPrefix(trimmed, "[self ") {
		if _, rest, ok := strings.Cut(trimmed, "\n"); ok {
			return strings.TrimSpace(rest)
		}
	}
	return trimmed
}

func isArbiterReplacementPrompt(prompt string) bool {
	return strings.Contains(prompt, "[ground_truth_replacement ")
}

func firstArtifactURI(spilledURI string, refs []string) string {
	if sha, err := core.ParseArtifactURI(spilledURI); err == nil {
		return core.ArtifactURI(sha)
	}
	for _, ref := range refs {
		if sha, err := core.ParseArtifactURI(ref); err == nil {
			return core.ArtifactURI(sha)
		}
	}
	return ""
}

func diffSignature(d core.WorktreeDiff) string {
	return fmt.Sprintf("%s|+%d|-%d|%v", strings.Join(d.ChangedFiles, ","), d.Insertions, d.Deletions, d.Dirty)
}

func resolveHumanSender(actor core.Actor) string {
	if name := strings.TrimSpace(actor.Name); name != "" && !strings.EqualFold(name, "coordinator") {
		return name
	}
	if id := strings.TrimSpace(actor.ID); id != "" && !strings.EqualFold(id, "coordinator") {
		return id
	}
	return "human"
}

func dedupeStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, item := range in {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}
