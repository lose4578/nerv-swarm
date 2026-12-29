package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	maxRemoteEventHistory = 2048
	remoteSubBufSize      = 64
)

type targetNodeContextKey struct{}

// WithTargetNode 将期望的目标节点 ID 绑定至上下文，使标准 core.Runner.Spawn/Fork 也可显式定向调度。
func WithTargetNode(ctx context.Context, nodeID string) context.Context {
	return context.WithValue(ctx, targetNodeContextKey{}, strings.TrimSpace(nodeID))
}

// TargetNodeFromContext 从上下文读取显式指定的目标节点 ID。
func TargetNodeFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	nodeID, ok := ctx.Value(targetNodeContextKey{}).(string)
	if !ok || strings.TrimSpace(nodeID) == "" {
		return "", false
	}
	return nodeID, true
}

// PooledRunner 完整实现 core.Runner，对上层 100% 透明地将执行请求分发至本机或远端在线节点，
// 并经 NATS 主题实时流式转发远端 core.RunnerEvent。
type PooledRunner struct {
	pool *MeshPool

	mu            sync.RWMutex
	closing       bool
	routes        map[string]string             // agentID -> ownerNodeID
	localActive   map[string]struct{}           // 本节点正在运行的 agentID 集合（含本机直接启动与远端委派）
	remoteStreams map[string]*remoteEventStream // agentID -> 远端事件流缓存与扇出
	hosted        map[string]*hostedSession     // 本节点替远端托管的会话事件泵

	rpcWG    sync.WaitGroup
	hostedWG sync.WaitGroup
	eventsWG sync.WaitGroup
}

var _ core.Runner = (*PooledRunner)(nil)

func newPooledRunner(pool *MeshPool) *PooledRunner {
	return &PooledRunner{
		pool:          pool,
		routes:        make(map[string]string),
		localActive:   make(map[string]struct{}),
		remoteStreams: make(map[string]*remoteEventStream),
		hosted:        make(map[string]*hostedSession),
	}
}

// NewPooledRunner 返回绑定至指定 MeshPool 的透明多机 Runner。
func NewPooledRunner(pool *MeshPool) (*PooledRunner, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: MeshPool 不能为空", core.ErrInvalidArgument)
	}
	return pool.PooledRunner(), nil
}

// ListNodes 返回当前集群全部节点快照（本机 + 远端），供 agent(pool) 与 vnext/api 消费。
func (r *PooledRunner) ListNodes() []core.PoolNode {
	return r.pool.ListNodes()
}

// NodeOf 查询指定 agentID 当前归属的执行节点 ID。
func (r *PooledRunner) NodeOf(agentID string) (string, bool) {
	r.mu.RLock()
	nodeID, ok := r.routes[agentID]
	r.mu.RUnlock()
	return nodeID, ok
}

// Spawn 按上下文/请求显式指定节点或 Harness 能力自动择优本机或负载最低的在线远端节点启动会话。
func (r *PooledRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	if nodeID, ok := TargetNodeFromContext(ctx); ok {
		return r.SpawnOnNode(ctx, nodeID, req)
	}
	if nodeID := strings.TrimSpace(req.NodeID); nodeID != "" {
		return r.SpawnOnNode(ctx, nodeID, req)
	}
	targetNode, err := r.selectTargetNode(ctx, req.Harness)
	if err != nil {
		return core.SessionHandle{}, err
	}
	return r.spawnOnResolvedNode(ctx, targetNode, req)
}

// SpawnOnNode 显式指定目标节点启动会话；nodeID 为空时退回自动择优调度。
func (r *PooledRunner) SpawnOnNode(ctx context.Context, nodeID string, req core.SpawnRequest) (core.SessionHandle, error) {
	target := strings.TrimSpace(nodeID)
	if target == "" {
		req.NodeID = ""
		return r.Spawn(ctx, req)
	}
	if target != r.pool.NodeID() {
		if _, online := r.pool.isPeerOnline(target); !online {
			return core.SessionHandle{}, fmt.Errorf("%w: 目标节点 %q 不存在或已离线", core.ErrNotFound, target)
		}
	}
	return r.spawnOnResolvedNode(ctx, target, req)
}

func (r *PooledRunner) spawnOnResolvedNode(ctx context.Context, targetNode string, req core.SpawnRequest) (core.SessionHandle, error) {
	if targetNode == r.pool.NodeID() {
		handle, err := r.pool.localRunner.Spawn(ctx, req)
		if err != nil {
			return core.SessionHandle{}, err
		}
		handle.NodeID = r.pool.NodeID()
		r.recordLocalSpawn(handle.AgentID)
		return handle, nil
	}

	expectedID := expectedAgentID(req)
	var preStream *remoteEventStream
	if expectedID != "" {
		var err error
		preStream, err = r.openRemoteEventStream(targetNode, expectedID)
		if err != nil {
			return core.SessionHandle{}, err
		}
	}

	var resp rpcHandleResp
	if err := r.callRPC(ctx, targetNode, "spawn", req, &resp); err != nil {
		if preStream != nil {
			preStream.forceClose()
		}
		return core.SessionHandle{}, err
	}
	if resp.Error != nil {
		if preStream != nil {
			preStream.forceClose()
		}
		return core.SessionHandle{}, decodeRPCError(resp.Error)
	}

	if err := r.bindRemoteSession(targetNode, resp.Handle.AgentID, expectedID, preStream); err != nil {
		return core.SessionHandle{}, err
	}
	resp.Handle.NodeID = targetNode
	return resp.Handle, nil
}

// Fork 优先按显式指定节点或持有源会话且支持目标驱动的在线节点执行原生分叉，否则按目标驱动自动择优调度。
func (r *PooledRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	targetHarness := strings.TrimSpace(req.Spawn.Harness)
	if targetHarness == "" {
		targetHarness = strings.TrimSpace(req.Source.Harness)
	}

	var targetNode string
	pinned, hasPinned := TargetNodeFromContext(ctx)
	if !hasPinned {
		if explicit := strings.TrimSpace(req.Spawn.NodeID); explicit != "" {
			pinned = explicit
			hasPinned = true
		}
	}
	if hasPinned {
		if pinned != r.pool.NodeID() {
			if _, online := r.pool.isPeerOnline(pinned); !online {
				return core.SessionHandle{}, fmt.Errorf("%w: 目标节点 %q 不存在或已离线", core.ErrNotFound, pinned)
			}
		}
		targetNode = pinned
	} else {
		if srcNode, ok := r.NodeOf(req.Source.AgentID); ok {
			if r.nodeSupportsHarness(ctx, srcNode, targetHarness) {
				targetNode = srcNode
			}
		}
		if targetNode == "" {
			var err error
			targetNode, err = r.selectTargetNode(ctx, targetHarness)
			if err != nil {
				return core.SessionHandle{}, err
			}
		}
	}

	if targetNode == r.pool.NodeID() {
		handle, err := r.pool.localRunner.Fork(ctx, req)
		if err != nil {
			return core.SessionHandle{}, err
		}
		handle.NodeID = r.pool.NodeID()
		r.recordLocalSpawn(handle.AgentID)
		return handle, nil
	}

	expectedID := expectedAgentID(req.Spawn)
	var preStream *remoteEventStream
	if expectedID != "" {
		var err error
		preStream, err = r.openRemoteEventStream(targetNode, expectedID)
		if err != nil {
			return core.SessionHandle{}, err
		}
	}

	var resp rpcHandleResp
	if err := r.callRPC(ctx, targetNode, "fork", req, &resp); err != nil {
		if preStream != nil {
			preStream.forceClose()
		}
		return core.SessionHandle{}, err
	}
	if resp.Error != nil {
		if preStream != nil {
			preStream.forceClose()
		}
		return core.SessionHandle{}, decodeRPCError(resp.Error)
	}

	if err := r.bindRemoteSession(targetNode, resp.Handle.AgentID, expectedID, preStream); err != nil {
		return core.SessionHandle{}, err
	}
	resp.Handle.NodeID = targetNode
	return resp.Handle, nil
}

// SendTurn 按会话归属路由表透明向本机或远端节点下发单回合指令。
func (r *PooledRunner) SendTurn(ctx context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	nodeID := r.resolveHandleNode(handle.AgentID)
	if nodeID == r.pool.NodeID() {
		return r.pool.localRunner.SendTurn(ctx, handle, req)
	}

	var resp rpcTurnResp
	if err := r.callRPC(ctx, nodeID, "turn", rpcTurnReq{Handle: handle, Req: req}, &resp); err != nil {
		return "", err
	}
	if resp.Error != nil {
		return "", decodeRPCError(resp.Error)
	}
	return resp.TurnID, nil
}

// CancelTurn 按会话归属透明中断本机或远端节点的当前回合。
func (r *PooledRunner) CancelTurn(ctx context.Context, handle core.SessionHandle, turnID string) error {
	nodeID := r.resolveHandleNode(handle.AgentID)
	if nodeID == r.pool.NodeID() {
		return r.pool.localRunner.CancelTurn(ctx, handle, turnID)
	}

	var resp rpcErrorResp
	if err := r.callRPC(ctx, nodeID, "cancel", rpcCancelReq{Handle: handle, TurnID: turnID}, &resp); err != nil {
		return err
	}
	if resp.Error != nil {
		return decodeRPCError(resp.Error)
	}
	return nil
}

// Kill 按会话归属透明终止本机或远端会话，并优雅收尾本地路由表与远端事件流。
func (r *PooledRunner) Kill(ctx context.Context, handle core.SessionHandle) error {
	nodeID := r.resolveHandleNode(handle.AgentID)
	if nodeID == r.pool.NodeID() {
		err := r.pool.localRunner.Kill(ctx, handle)
		r.removeLocalActive(handle.AgentID)
		r.mu.Lock()
		delete(r.routes, handle.AgentID)
		r.mu.Unlock()
		return err
	}

	var resp rpcErrorResp
	rpcErr := r.callRPC(ctx, nodeID, "kill", rpcKillReq{Handle: handle}, &resp)
	if rpcErr == nil && resp.Error != nil {
		rpcErr = decodeRPCError(resp.Error)
	}

	r.mu.Lock()
	stream := r.remoteStreams[handle.AgentID]
	delete(r.remoteStreams, handle.AgentID)
	delete(r.routes, handle.AgentID)
	r.mu.Unlock()

	if stream != nil {
		stream.finishAfterKill(300 * time.Millisecond)
	}
	return rpcErr
}

// Events 订阅指定会话的实时核心事件流：本机直连底层 Runner，远端经 NATS 主题实时流式转发。
func (r *PooledRunner) Events(ctx context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	nodeID := r.resolveHandleNode(handle.AgentID)
	if nodeID == r.pool.NodeID() {
		return r.pool.localRunner.Events(ctx, handle)
	}

	r.mu.RLock()
	if r.closing {
		r.mu.RUnlock()
		return nil, fmt.Errorf("PooledRunner 已关闭")
	}
	stream := r.remoteStreams[handle.AgentID]
	r.mu.RUnlock()

	if stream == nil {
		var err error
		stream, err = r.openRemoteEventStream(nodeID, handle.AgentID)
		if err != nil {
			return nil, err
		}
		r.mu.Lock()
		if r.closing {
			r.mu.Unlock()
			stream.forceClose()
			return nil, fmt.Errorf("PooledRunner 已关闭")
		}
		if existing := r.remoteStreams[handle.AgentID]; existing != nil {
			r.mu.Unlock()
			stream.forceClose()
			stream = existing
		} else {
			r.remoteStreams[handle.AgentID] = stream
			r.mu.Unlock()
		}
	}

	r.mu.RLock()
	if r.closing {
		r.mu.RUnlock()
		return nil, fmt.Errorf("PooledRunner 已关闭")
	}
	ch := stream.subscribe(ctx, &r.eventsWG)
	r.mu.RUnlock()
	return ch, nil
}

// SupportsNativeFork 报告本机或集群任一在线节点上的目标驱动是否原生支持会话分叉。
func (r *PooledRunner) SupportsNativeFork(harness string) bool {
	if r.pool.localRunner.SupportsNativeFork(harness) {
		return true
	}
	target := strings.ToLower(strings.TrimSpace(harness))
	if target == "" {
		return false
	}
	for _, peer := range r.pool.onlinePeersSnapshot() {
		for _, cap := range peer.Harnesses {
			if cap.Available && strings.EqualFold(cap.Name, target) && cap.NativeFork {
				return true
			}
		}
	}
	return false
}

// Harnesses 聚合本机与集群全部在线节点的 Harness 能力并去重按名称排序返回。
func (r *PooledRunner) Harnesses(ctx context.Context) ([]core.HarnessCapability, error) {
	localCaps, err := r.pool.localHarnessesSnapshot(ctx)
	if err != nil {
		return nil, err
	}

	merged := make(map[string]core.HarnessCapability)
	mergeCap := func(c core.HarnessCapability) {
		key := strings.ToLower(strings.TrimSpace(c.Name))
		if key == "" {
			return
		}
		cur, exists := merged[key]
		if !exists {
			cp := c
			cp.Name = key
			cp.Models = dedupeNonEmptyStrings(c.Models)
			merged[key] = cp
			return
		}
		cur.Available = cur.Available || c.Available
		cur.NativeFork = cur.NativeFork || c.NativeFork
		cur.NativeSteer = cur.NativeSteer || c.NativeSteer
		if cur.Binary == "" && c.Binary != "" {
			cur.Binary = c.Binary
		}
		if cur.Version == "" && c.Version != "" {
			cur.Version = c.Version
		}
		if len(c.Models) > 0 {
			cur.Models = dedupeNonEmptyStrings(append(cur.Models, c.Models...))
		}
		merged[key] = cur
	}

	for _, c := range localCaps {
		mergeCap(c)
	}
	for _, peer := range r.pool.onlinePeersSnapshot() {
		for _, c := range peer.Harnesses {
			mergeCap(c)
		}
	}

	out := make([]core.HarnessCapability, 0, len(merged))
	for _, c := range merged {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b core.HarnessCapability) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

// selectTargetNode 按 Harness 优先本机（且未达容量上限），否则在所有支持该驱动的在线远端节点中择优负载最低者。
func (r *PooledRunner) selectTargetNode(ctx context.Context, harness string) (string, error) {
	want := strings.ToLower(strings.TrimSpace(harness))
	localCaps, err := r.pool.localHarnessesSnapshot(ctx)
	if err != nil {
		return "", fmt.Errorf("探测本机 Harness 能力失败: %w", err)
	}

	localSupports := capsSupportHarness(localCaps, want)
	localActive := r.localActiveCount()
	localMax := r.pool.cfg.MaxAgents
	localHasRoom := localMax == 0 || localActive < localMax

	if localSupports && localHasRoom {
		return r.pool.NodeID(), nil
	}

	peers := r.pool.onlinePeersSnapshot()
	var bestPeer *core.PoolNode
	matchedAny := localSupports

	for i := range peers {
		peer := &peers[i]
		if !capsSupportHarness(peer.Harnesses, want) {
			continue
		}
		matchedAny = true
		if peer.MaxAgents > 0 && peer.ActiveAgents >= peer.MaxAgents {
			continue
		}
		if bestPeer == nil ||
			peer.ActiveAgents < bestPeer.ActiveAgents ||
			(peer.ActiveAgents == bestPeer.ActiveAgents && peer.NodeID < bestPeer.NodeID) {
			bestPeer = peer
		}
	}

	if bestPeer != nil {
		return bestPeer.NodeID, nil
	}
	if !matchedAny {
		if want == "" {
			return r.pool.NodeID(), nil
		}
		return "", fmt.Errorf("%w: 集群无在线节点支持 harness %q", core.ErrUnsupported, harness)
	}
	return "", fmt.Errorf("所有支持 harness %q 的在线节点均已达到并发上限", harness)
}

func (r *PooledRunner) nodeSupportsHarness(ctx context.Context, nodeID, harness string) bool {
	want := strings.ToLower(strings.TrimSpace(harness))
	if nodeID == r.pool.NodeID() {
		caps, err := r.pool.localHarnessesSnapshot(ctx)
		if err != nil {
			return false
		}
		return capsSupportHarness(caps, want)
	}
	peer, online := r.pool.isPeerOnline(nodeID)
	if !online {
		return false
	}
	return capsSupportHarness(peer.Harnesses, want)
}

func capsSupportHarness(caps []core.HarnessCapability, wantLower string) bool {
	if wantLower == "" {
		for _, c := range caps {
			if c.Available {
				return true
			}
		}
		return false
	}
	for _, c := range caps {
		if c.Available && strings.EqualFold(strings.TrimSpace(c.Name), wantLower) {
			return true
		}
	}
	return false
}

func (r *PooledRunner) resolveHandleNode(agentID string) string {
	r.mu.RLock()
	nodeID, ok := r.routes[agentID]
	r.mu.RUnlock()
	if !ok || nodeID == "" {
		return r.pool.NodeID()
	}
	return nodeID
}

func expectedAgentID(req core.SpawnRequest) string {
	if id := strings.TrimSpace(req.AgentID); id != "" {
		return id
	}
	return strings.TrimSpace(req.AgentName)
}

func (r *PooledRunner) bindRemoteSession(nodeID, actualAgentID, expectedID string, preStream *remoteEventStream) error {
	stream := preStream
	if actualAgentID != "" && actualAgentID != expectedID {
		if preStream != nil {
			preStream.forceClose()
		}
		var err error
		stream, err = r.openRemoteEventStream(nodeID, actualAgentID)
		if err != nil {
			return err
		}
	}

	r.mu.Lock()
	r.routes[actualAgentID] = nodeID
	if stream != nil {
		if old := r.remoteStreams[actualAgentID]; old != nil && old != stream {
			old.forceClose()
		}
		r.remoteStreams[actualAgentID] = stream
	}
	r.mu.Unlock()
	return nil
}

func (r *PooledRunner) recordLocalSpawn(agentID string) {
	if agentID == "" {
		return
	}
	r.mu.Lock()
	r.routes[agentID] = r.pool.NodeID()
	r.localActive[agentID] = struct{}{}
	r.mu.Unlock()
	r.pool.triggerAnnounce()
}

func (r *PooledRunner) addLocalActive(agentID string) {
	if agentID == "" {
		return
	}
	r.mu.Lock()
	r.localActive[agentID] = struct{}{}
	r.mu.Unlock()
	r.pool.triggerAnnounce()
}

func (r *PooledRunner) removeLocalActive(agentID string) {
	if agentID == "" {
		return
	}
	r.mu.Lock()
	_, existed := r.localActive[agentID]
	delete(r.localActive, agentID)
	r.mu.Unlock()
	if existed {
		r.pool.triggerAnnounce()
	}
}

func (r *PooledRunner) localActiveCount() int {
	r.mu.RLock()
	n := len(r.localActive)
	r.mu.RUnlock()
	return n
}

// --- NATS Request-Reply RPC 协议与服务端处理 ---

type rpcError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

type rpcHandleResp struct {
	Handle core.SessionHandle `json:"handle"`
	Error  *rpcError          `json:"error,omitempty"`
}

type rpcTurnReq struct {
	Handle core.SessionHandle `json:"handle"`
	Req    core.TurnRequest   `json:"req"`
}

type rpcTurnResp struct {
	TurnID string    `json:"turn_id,omitempty"`
	Error  *rpcError `json:"error,omitempty"`
}

type rpcCancelReq struct {
	Handle core.SessionHandle `json:"handle"`
	TurnID string             `json:"turn_id,omitempty"`
}

type rpcKillReq struct {
	Handle core.SessionHandle `json:"handle"`
}

type rpcErrorResp struct {
	Error *rpcError `json:"error,omitempty"`
}

func encodeRPCError(err error) *rpcError {
	if err == nil {
		return nil
	}
	code := ""
	switch {
	case errors.Is(err, core.ErrNotFound):
		code = "not_found"
	case errors.Is(err, core.ErrAlreadyExists):
		code = "already_exists"
	case errors.Is(err, core.ErrInvalidArgument):
		code = "invalid_argument"
	case errors.Is(err, core.ErrUnsupported):
		code = "unsupported"
	case errors.Is(err, core.ErrUnauthenticated):
		code = "unauthenticated"
	case errors.Is(err, core.ErrUnauthorized):
		code = "unauthorized"
	}
	return &rpcError{Code: code, Message: err.Error()}
}

func decodeRPCError(e *rpcError) error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case "not_found":
		return fmt.Errorf("%w: %s", core.ErrNotFound, e.Message)
	case "already_exists":
		return fmt.Errorf("%w: %s", core.ErrAlreadyExists, e.Message)
	case "invalid_argument":
		return fmt.Errorf("%w: %s", core.ErrInvalidArgument, e.Message)
	case "unsupported":
		return fmt.Errorf("%w: %s", core.ErrUnsupported, e.Message)
	case "unauthenticated":
		return fmt.Errorf("%w: %s", core.ErrUnauthenticated, e.Message)
	case "unauthorized":
		return fmt.Errorf("%w: %s", core.ErrUnauthorized, e.Message)
	default:
		return errors.New(e.Message)
	}
}

func (r *PooledRunner) callRPC(ctx context.Context, nodeID, op string, reqPayload any, respOut any) error {
	conn, err := r.pool.natsConn()
	if err != nil {
		return err
	}
	rawReq, err := json.Marshal(reqPayload)
	if err != nil {
		return fmt.Errorf("编码远端 RPC %s 请求失败: %w", op, err)
	}

	callCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(ctx, r.pool.rpcTimeout())
		defer cancel()
	}

	subj := rpcSubject(nodeID, op)
	msg, err := conn.RequestWithContext(callCtx, subj, rawReq)
	if err != nil {
		return fmt.Errorf("调用远端节点 %s RPC %s 失败: %w", nodeID, op, err)
	}
	if err := json.Unmarshal(msg.Data, respOut); err != nil {
		return fmt.Errorf("解码远端节点 %s RPC %s 响应失败: %w", nodeID, op, err)
	}
	return nil
}

func (r *PooledRunner) registerRPCHandlers(conn *nats.Conn) ([]*nats.Subscription, error) {
	nodeID := r.pool.NodeID()
	handlers := []struct {
		op string
		fn func(ctx context.Context, msg *nats.Msg)
	}{
		{"spawn", r.handleRPCSpawn},
		{"fork", r.handleRPCFork},
		{"turn", r.handleRPCTurn},
		{"cancel", r.handleRPCCancel},
		{"kill", r.handleRPCKill},
	}

	subs := make([]*nats.Subscription, 0, len(handlers))
	for _, h := range handlers {
		handlerFn := h.fn
		subj := rpcSubject(nodeID, h.op)
		sub, err := conn.Subscribe(subj, func(msg *nats.Msg) {
			r.mu.RLock()
			if r.closing {
				r.mu.RUnlock()
				return
			}
			r.rpcWG.Add(1)
			r.mu.RUnlock()
			go func() {
				defer r.rpcWG.Done()
				rpcCtx, cancel := context.WithTimeout(r.pool.stopContext(), r.pool.rpcTimeout())
				defer cancel()
				handlerFn(rpcCtx, msg)
			}()
		})
		if err != nil {
			for _, s := range subs {
				_ = s.Unsubscribe()
			}
			return nil, fmt.Errorf("订阅 RPC 主题 %s 失败: %w", subj, err)
		}
		subs = append(subs, sub)
	}
	return subs, nil
}

func respondJSON(msg *nats.Msg, payload any) {
	if msg.Reply == "" {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	_ = msg.Respond(raw)
}

func (r *PooledRunner) handleRPCSpawn(ctx context.Context, msg *nats.Msg) {
	var req core.SpawnRequest
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		respondJSON(msg, rpcHandleResp{Error: encodeRPCError(fmt.Errorf("%w: 解码 spawn 请求失败: %v", core.ErrInvalidArgument, err))})
		return
	}
	handle, err := r.pool.localRunner.Spawn(ctx, req)
	if err != nil {
		respondJSON(msg, rpcHandleResp{Error: encodeRPCError(err)})
		return
	}
	handle.NodeID = r.pool.NodeID()
	r.addLocalActive(handle.AgentID)
	if err := r.startHostedEventPump(handle); err != nil {
		_ = r.pool.localRunner.Kill(context.Background(), handle)
		r.removeLocalActive(handle.AgentID)
		respondJSON(msg, rpcHandleResp{Error: encodeRPCError(err)})
		return
	}
	respondJSON(msg, rpcHandleResp{Handle: handle})
}

func (r *PooledRunner) handleRPCFork(ctx context.Context, msg *nats.Msg) {
	var req core.ForkRequest
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		respondJSON(msg, rpcHandleResp{Error: encodeRPCError(fmt.Errorf("%w: 解码 fork 请求失败: %v", core.ErrInvalidArgument, err))})
		return
	}
	handle, err := r.pool.localRunner.Fork(ctx, req)
	if err != nil {
		respondJSON(msg, rpcHandleResp{Error: encodeRPCError(err)})
		return
	}
	handle.NodeID = r.pool.NodeID()
	r.addLocalActive(handle.AgentID)
	if err := r.startHostedEventPump(handle); err != nil {
		_ = r.pool.localRunner.Kill(context.Background(), handle)
		r.removeLocalActive(handle.AgentID)
		respondJSON(msg, rpcHandleResp{Error: encodeRPCError(err)})
		return
	}
	respondJSON(msg, rpcHandleResp{Handle: handle})
}

func (r *PooledRunner) handleRPCTurn(ctx context.Context, msg *nats.Msg) {
	var req rpcTurnReq
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		respondJSON(msg, rpcTurnResp{Error: encodeRPCError(fmt.Errorf("%w: 解码 turn 请求失败: %v", core.ErrInvalidArgument, err))})
		return
	}
	turnID, err := r.pool.localRunner.SendTurn(ctx, req.Handle, req.Req)
	if err != nil {
		respondJSON(msg, rpcTurnResp{Error: encodeRPCError(err)})
		return
	}
	respondJSON(msg, rpcTurnResp{TurnID: turnID})
}

func (r *PooledRunner) handleRPCCancel(ctx context.Context, msg *nats.Msg) {
	var req rpcCancelReq
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		respondJSON(msg, rpcErrorResp{Error: encodeRPCError(fmt.Errorf("%w: 解码 cancel 请求失败: %v", core.ErrInvalidArgument, err))})
		return
	}
	if err := r.pool.localRunner.CancelTurn(ctx, req.Handle, req.TurnID); err != nil {
		respondJSON(msg, rpcErrorResp{Error: encodeRPCError(err)})
		return
	}
	respondJSON(msg, rpcErrorResp{})
}

func (r *PooledRunner) handleRPCKill(ctx context.Context, msg *nats.Msg) {
	var req rpcKillReq
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		respondJSON(msg, rpcErrorResp{Error: encodeRPCError(fmt.Errorf("%w: 解码 kill 请求失败: %v", core.ErrInvalidArgument, err))})
		return
	}

	killErr := r.pool.localRunner.Kill(ctx, req.Handle)
	r.removeLocalActive(req.Handle.AgentID)

	r.mu.Lock()
	hs := r.hosted[req.Handle.AgentID]
	delete(r.hosted, req.Handle.AgentID)
	r.mu.Unlock()

	if hs != nil {
		// 等待事件泵将末尾的 RunnerEventExited 发布并冲刷到 NATS 后再响应 kill RPC。
		select {
		case <-hs.done:
		case <-time.After(1 * time.Second):
			hs.cancel()
			<-hs.done
		case <-ctx.Done():
			hs.cancel()
			<-hs.done
		}
	}

	if conn, err := r.pool.natsConn(); err == nil {
		_ = conn.FlushTimeout(2 * time.Second)
	}
	respondJSON(msg, rpcErrorResp{Error: encodeRPCError(killErr)})
}

// --- 远端托管会话事件泵（执行节点侧 -> NATS 主题） ---

type hostedSession struct {
	handle core.SessionHandle
	cancel context.CancelFunc
	done   chan struct{}
}

func (r *PooledRunner) startHostedEventPump(handle core.SessionHandle) error {
	conn, err := r.pool.natsConn()
	if err != nil {
		return err
	}
	pumpCtx, pumpCancel := context.WithCancel(r.pool.stopContext())
	evCh, err := r.pool.localRunner.Events(pumpCtx, handle)
	if err != nil {
		pumpCancel()
		return fmt.Errorf("订阅托管会话 %s 本机事件流失败: %w", handle.AgentID, err)
	}

	hs := &hostedSession{
		handle: handle,
		cancel: pumpCancel,
		done:   make(chan struct{}),
	}

	r.mu.Lock()
	if r.closing {
		r.mu.Unlock()
		pumpCancel()
		return fmt.Errorf("PooledRunner 已关闭")
	}
	if old := r.hosted[handle.AgentID]; old != nil {
		old.cancel()
	}
	r.hosted[handle.AgentID] = hs
	r.hostedWG.Add(1)
	r.mu.Unlock()

	subj := eventSubject(r.pool.NodeID(), handle.AgentID)
	go func() {
		defer r.hostedWG.Done()
		defer close(hs.done)
		defer pumpCancel()
		defer func() {
			r.removeLocalActive(handle.AgentID)
			r.mu.Lock()
			if cur := r.hosted[handle.AgentID]; cur == hs {
				delete(r.hosted, handle.AgentID)
			}
			r.mu.Unlock()
		}()

		for {
			select {
			case <-pumpCtx.Done():
				return
			case ev, ok := <-evCh:
				if !ok {
					_ = conn.FlushTimeout(1 * time.Second)
					return
				}
				if raw, merr := json.Marshal(ev); merr == nil {
					_ = conn.Publish(subj, raw)
				}
				if ev.Kind == core.RunnerEventExited {
					_ = conn.FlushTimeout(1 * time.Second)
					return
				}
			}
		}
	}()

	return nil
}

// --- 调用方远端事件流订阅与扇出（NATS 主题 -> Events() 通道） ---

type remoteEventSub struct {
	ch     chan core.RunnerEvent
	notify chan struct{}
}

type remoteEventStream struct {
	mu        sync.Mutex
	sub       *nats.Subscription
	base      int
	history   []core.RunnerEvent
	subs      map[*remoteEventSub]struct{}
	exited    bool
	closed    bool
	exitedCh  chan struct{}
	closedCh  chan struct{}
	exitedOne sync.Once
	closedOne sync.Once
}

func (r *PooledRunner) openRemoteEventStream(nodeID, agentID string) (*remoteEventStream, error) {
	conn, err := r.pool.natsConn()
	if err != nil {
		return nil, err
	}
	stream := &remoteEventStream{
		subs:     make(map[*remoteEventSub]struct{}),
		exitedCh: make(chan struct{}),
		closedCh: make(chan struct{}),
	}

	subj := eventSubject(nodeID, agentID)
	sub, err := conn.Subscribe(subj, stream.onNATSMessage)
	if err != nil {
		return nil, fmt.Errorf("订阅远端事件主题 %s 失败: %w", subj, err)
	}
	stream.mu.Lock()
	stream.sub = sub
	alreadyClosed := stream.closed || stream.exited
	stream.mu.Unlock()
	if alreadyClosed {
		_ = sub.Unsubscribe()
	}

	// Flush 保证本地 SUB 与向 LeafNode 推送的 LS+ 兴趣帧严格排在后续 rpc.spawn/rpc.turn 之前。
	if err := conn.FlushTimeout(5 * time.Second); err != nil {
		stream.forceClose()
		return nil, fmt.Errorf("刷新远端事件主题 %s 订阅失败: %w", subj, err)
	}
	return stream, nil
}

func (s *remoteEventStream) onNATSMessage(msg *nats.Msg) {
	var ev core.RunnerEvent
	if err := json.Unmarshal(msg.Data, &ev); err != nil {
		return
	}
	isExited := ev.Kind == core.RunnerEventExited

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.history = append(s.history, ev)
	if len(s.history) > maxRemoteEventHistory {
		drop := len(s.history) - maxRemoteEventHistory
		s.history = append([]core.RunnerEvent(nil), s.history[drop:]...)
		s.base += drop
	}
	if isExited {
		s.exited = true
		s.exitedOne.Do(func() { close(s.exitedCh) })
	}
	for sub := range s.subs {
		select {
		case sub.notify <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()

	if isExited && msg.Sub != nil {
		_ = msg.Sub.Unsubscribe()
	}
}

func (s *remoteEventStream) subscribe(ctx context.Context, wg *sync.WaitGroup) <-chan core.RunnerEvent {
	if ctx == nil {
		ctx = context.Background()
	}
	sub := &remoteEventSub{
		ch:     make(chan core.RunnerEvent, remoteSubBufSize),
		notify: make(chan struct{}, 1),
	}
	s.mu.Lock()
	s.subs[sub] = struct{}{}
	s.mu.Unlock()

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(sub.ch)
		defer func() {
			s.mu.Lock()
			delete(s.subs, sub)
			s.mu.Unlock()
		}()

		cursor := 0
		for {
			if ctx.Err() != nil {
				return
			}
			s.mu.Lock()
			if cursor < s.base {
				cursor = s.base
			}
			var batch []core.RunnerEvent
			end := s.base + len(s.history)
			if cursor < end {
				batch = append(batch, s.history[cursor-s.base:]...)
				cursor = end
			}
			done := (s.exited || s.closed) && cursor == end
			s.mu.Unlock()

			for _, ev := range batch {
				select {
				case sub.ch <- ev:
				case <-ctx.Done():
					return
				case <-s.closedCh:
					return
				}
				if ev.Kind == core.RunnerEventExited {
					return
				}
			}
			if done {
				return
			}
			select {
			case <-sub.notify:
			case <-ctx.Done():
				return
			case <-s.closedCh:
				return
			}
		}
	}()

	return sub.ch
}

func (s *remoteEventStream) finishAfterKill(grace time.Duration) {
	if grace > 0 {
		select {
		case <-s.exitedCh:
		case <-time.After(grace):
		}
	}
	s.mu.Lock()
	sub := s.sub
	s.sub = nil
	s.closed = true
	for es := range s.subs {
		select {
		case es.notify <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	if sub != nil {
		_ = sub.Unsubscribe()
	}
}

func (s *remoteEventStream) forceClose() {
	s.mu.Lock()
	sub := s.sub
	s.sub = nil
	s.closed = true
	s.closedOne.Do(func() { close(s.closedCh) })
	for es := range s.subs {
		select {
		case es.notify <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	if sub != nil {
		_ = sub.Unsubscribe()
	}
}

// close 停止所有在途 RPC、托管会话事件泵与远端事件流订阅，确保零协程泄漏。
func (r *PooledRunner) close() {
	r.mu.Lock()
	r.closing = true
	r.mu.Unlock()

	r.rpcWG.Wait()

	r.mu.Lock()
	streams := make([]*remoteEventStream, 0, len(r.remoteStreams))
	for k, st := range r.remoteStreams {
		streams = append(streams, st)
		delete(r.remoteStreams, k)
	}
	hosted := make([]*hostedSession, 0, len(r.hosted))
	for k, hs := range r.hosted {
		hosted = append(hosted, hs)
		delete(r.hosted, k)
	}
	clear(r.localActive)
	r.mu.Unlock()

	for _, hs := range hosted {
		hs.cancel()
	}
	for _, st := range streams {
		st.forceClose()
	}

	r.hostedWG.Wait()
	r.eventsWG.Wait()
}
