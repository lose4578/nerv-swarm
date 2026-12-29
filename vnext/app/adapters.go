package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nerv-project/nerv/vnext/api"
	"github.com/nerv-project/nerv/vnext/arbiter"
	"github.com/nerv-project/nerv/vnext/core"
	"github.com/nerv-project/nerv/vnext/transport"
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
	c.rt.bus.Publish(core.NewMessageEvent(saved))
	return saved, nil
}

// mapArbiterRecords 将 arbiter.Engine 的裁决历史映射为 vnext/api 解耦观测结构。
func mapArbiterRecords(records []arbiter.Record) []api.ArbiterRecord {
	if len(records) == 0 {
		return []api.ArbiterRecord{}
	}
	out := make([]api.ArbiterRecord, 0, len(records))
	for _, rec := range records {
		item := api.ArbiterRecord{
			ID:               rec.ID,
			SwarmID:          rec.SwarmID,
			AgentName:        rec.TargetAgent,
			Trigger:          primarySignalTrigger(rec),
			Signals:          formatArbiterSignals(rec.Signals),
			ArbiterHarness:   rec.ArbiterHarness,
			SnapshotArtifact: rec.SnapshotArtifactURI,
			ReplacementAgent: rec.ReplacementAgent,
			Error:            rec.Error,
			CreatedAt:        rec.CreatedAt,
		}
		if rec.Verdict != nil {
			item.Verdict = *rec.Verdict
		}
		out = append(out, item)
	}
	return out
}

func primarySignalTrigger(rec arbiter.Record) string {
	for _, s := range rec.Signals {
		if s.Layer == arbiter.SignalLayerL2 || s.Layer == arbiter.SignalLayerL3 {
			return string(s.Kind)
		}
	}
	if len(rec.Signals) > 0 {
		return string(rec.Signals[0].Kind)
	}
	return string(rec.Status)
}

func formatArbiterSignals(signals []arbiter.Signal) []string {
	if len(signals) == 0 {
		return nil
	}
	out := make([]string, 0, len(signals))
	for _, s := range signals {
		if strings.TrimSpace(s.Detail) != "" {
			out = append(out, fmt.Sprintf("%s/%s: %s", s.Layer, s.Kind, s.Detail))
		} else {
			out = append(out, fmt.Sprintf("%s/%s", s.Layer, s.Kind))
		}
	}
	return out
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
		advertiseHTTP := strings.TrimSpace(cfg.AdvertiseHTTPAddr)
		if advertiseHTTP == "" {
			advertiseHTTP = baseURL
		}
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
