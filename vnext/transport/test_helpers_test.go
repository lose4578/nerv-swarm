package transport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// testMemStore 是在 vnext/transport 单测中使用的纯内存 core.Store 实现（不导入 vnext/storage，遵守架构守卫）。
type testMemStore struct {
	mu             sync.RWMutex
	artifacts      map[string]core.Artifact
	arbiterRecords []core.ArbiterRecord
	escalations    []core.ArbiterEscalation
	rooms          map[string]core.Room
	roomMessages   map[string][]core.RoomMessage
	forumThreads   map[string]core.ForumThread
	forumReplies   map[string][]core.ForumReply
	getCount       atomic.Int64
	putCount       atomic.Int64
}

var _ core.Store = (*testMemStore)(nil)

func newTestMemStore() *testMemStore {
	return &testMemStore{
		artifacts:    make(map[string]core.Artifact),
		rooms:        make(map[string]core.Room),
		roomMessages: make(map[string][]core.RoomMessage),
		forumThreads: make(map[string]core.ForumThread),
		forumReplies: make(map[string][]core.ForumReply),
	}
}

func (s *testMemStore) PutArtifact(_ context.Context, art core.Artifact) (core.Artifact, error) {
	s.putCount.Add(1)
	data := append([]byte(nil), art.Data...)
	sum := sha256.Sum256(data)
	shaHex := hex.EncodeToString(sum[:])
	if strings.TrimSpace(art.SHA256) != "" {
		want, err := core.ParseArtifactURI(art.SHA256)
		if err != nil {
			return core.Artifact{}, err
		}
		if want != shaHex {
			return core.Artifact{}, fmt.Errorf("%w: artifact.sha256 与载荷不一致", core.ErrInvalidArgument)
		}
	}
	stored := art
	stored.SHA256 = shaHex
	stored.URI = core.ArtifactURI(shaHex)
	stored.Size = int64(len(data))
	stored.Data = data
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = time.Now().UTC()
	}
	s.mu.Lock()
	s.artifacts[shaHex] = stored
	s.mu.Unlock()
	cp := stored
	cp.Data = append([]byte(nil), data...)
	return cp, nil
}

func (s *testMemStore) GetArtifact(_ context.Context, sha256OrURI string) (core.Artifact, error) {
	s.getCount.Add(1)
	shaHex, err := core.ParseArtifactURI(sha256OrURI)
	if err != nil {
		return core.Artifact{}, err
	}
	s.mu.RLock()
	art, ok := s.artifacts[shaHex]
	s.mu.RUnlock()
	if !ok {
		return core.Artifact{}, fmt.Errorf("%w: artifact %s", core.ErrNotFound, shaHex)
	}
	cp := art
	cp.Data = append([]byte(nil), art.Data...)
	return cp, nil
}

func (s *testMemStore) AppendMessage(_ context.Context, msg core.Message) (core.Message, error) {
	return msg, nil
}
func (s *testMemStore) ReadMessages(_ context.Context, _ core.ReadMessagesQuery) (core.ReadMessagesResult, error) {
	return core.ReadMessagesResult{}, nil
}
func (s *testMemStore) HeadSeq(_ context.Context, _ string) (int64, error) { return 0, nil }
func (s *testMemStore) AddMemory(_ context.Context, entry core.MemoryEntry) (core.MemoryEntry, error) {
	return entry, nil
}
func (s *testMemStore) SearchMemory(_ context.Context, _, _ string, _ int) ([]core.MemoryEntry, error) {
	return nil, nil
}
func (s *testMemStore) GetMemory(_ context.Context, _ string) (core.MemoryEntry, error) {
	return core.MemoryEntry{}, core.ErrNotFound
}
func (s *testMemStore) SaveSwarm(_ context.Context, _ core.SwarmInfo) error { return nil }
func (s *testMemStore) GetSwarm(_ context.Context, _ string) (core.SwarmInfo, error) {
	return core.SwarmInfo{}, core.ErrNotFound
}
func (s *testMemStore) ListSwarms(_ context.Context) ([]core.SwarmInfo, error) { return nil, nil }
func (s *testMemStore) SaveAgent(_ context.Context, _ core.AgentInfo) error    { return nil }
func (s *testMemStore) GetAgent(_ context.Context, _, _ string) (core.AgentInfo, error) {
	return core.AgentInfo{}, core.ErrNotFound
}
func (s *testMemStore) ListAgents(_ context.Context, _ string) ([]core.AgentInfo, error) {
	return nil, nil
}
func (s *testMemStore) SaveDebate(_ context.Context, _ core.Debate) error { return nil }
func (s *testMemStore) GetDebate(_ context.Context, _ string) (core.Debate, error) {
	return core.Debate{}, core.ErrNotFound
}
func (s *testMemStore) ListDebates(_ context.Context, _ string) ([]core.Debate, error) {
	return nil, nil
}
func (s *testMemStore) SaveArbiterRecord(_ context.Context, rec core.ArbiterRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.arbiterRecords = append(s.arbiterRecords, rec)
	return nil
}
func (s *testMemStore) ListArbiterRecords(_ context.Context, swarmID string) ([]core.ArbiterRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.ArbiterRecord
	for _, r := range s.arbiterRecords {
		if swarmID == "" || r.SwarmID == swarmID {
			out = append(out, r)
		}
	}
	return out, nil
}
func (s *testMemStore) SaveEscalation(_ context.Context, esc core.ArbiterEscalation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.escalations = append(s.escalations, esc)
	return nil
}
func (s *testMemStore) ListEscalations(_ context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.ArbiterEscalation
	for _, e := range s.escalations {
		if swarmID != "" && e.SwarmID != swarmID {
			continue
		}
		if !includeResolved && e.Resolved {
			continue
		}
		out = append(out, e)
	}
	return out, nil
}
func (s *testMemStore) ResolveEscalationsBefore(_ context.Context, swarmID string, before time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	t := before.UTC()
	for i := range s.escalations {
		if s.escalations[i].SwarmID == swarmID && !s.escalations[i].Resolved && !s.escalations[i].CreatedAt.After(t) {
			s.escalations[i].Resolved = true
			rt := t
			s.escalations[i].ResolvedAt = &rt
			n++
		}
	}
	return n, nil
}
func (s *testMemStore) SaveRoom(_ context.Context, room core.Room) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rooms == nil {
		s.rooms = make(map[string]core.Room)
	}
	s.rooms[room.ID] = room
	return nil
}
func (s *testMemStore) GetRoom(_ context.Context, roomID string) (core.Room, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	room, ok := s.rooms[roomID]
	if !ok {
		return core.Room{}, fmt.Errorf("%w: room %s", core.ErrNotFound, roomID)
	}
	return room, nil
}
func (s *testMemStore) ListRooms(_ context.Context, swarmID string) ([]core.Room, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.Room
	for _, r := range s.rooms {
		if swarmID == "" || r.SwarmID == swarmID {
			out = append(out, r)
		}
	}
	return out, nil
}
func (s *testMemStore) AppendRoomMessage(_ context.Context, msg core.RoomMessage) (core.RoomMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	room, ok := s.rooms[msg.RoomID]
	if !ok {
		return core.RoomMessage{}, fmt.Errorf("%w: room %s", core.ErrNotFound, msg.RoomID)
	}
	list := s.roomMessages[msg.RoomID]
	msg.Seq = uint64(len(list) + 1)
	if msg.SwarmID == "" {
		msg.SwarmID = room.SwarmID
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}
	s.roomMessages[msg.RoomID] = append(list, msg)
	room.MessageCount = len(s.roomMessages[msg.RoomID])
	room.UpdatedAt = msg.CreatedAt
	s.rooms[msg.RoomID] = room
	return msg, nil
}
func (s *testMemStore) ListRoomMessages(_ context.Context, roomID string, sinceSeq uint64, limit int) ([]core.RoomMessage, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.roomMessages[roomID]
	head := uint64(len(list))
	var out []core.RoomMessage
	for _, m := range list {
		if m.Seq > sinceSeq {
			out = append(out, m)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, head, nil
}
func (s *testMemStore) SaveForumThread(_ context.Context, thread core.ForumThread) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.forumThreads == nil {
		s.forumThreads = make(map[string]core.ForumThread)
	}
	if thread.ProjectID == "" {
		thread.ProjectID = core.GlobalForumProjectID
	}
	s.forumThreads[thread.ID] = thread
	return nil
}
func (s *testMemStore) GetForumThread(_ context.Context, threadID string) (core.ForumThread, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	th, ok := s.forumThreads[threadID]
	if !ok {
		return core.ForumThread{}, fmt.Errorf("%w: forum_thread %s", core.ErrNotFound, threadID)
	}
	return th, nil
}
func (s *testMemStore) ListForumThreads(_ context.Context, projectID, category, status string, limit int) ([]core.ForumThread, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.ForumThread
	for _, th := range s.forumThreads {
		if projectID != "" {
			if projectID == core.GlobalForumProjectID && th.ProjectID != core.GlobalForumProjectID {
				continue
			}
			if projectID != core.GlobalForumProjectID && th.ProjectID != projectID && th.ProjectID != core.GlobalForumProjectID {
				continue
			}
		}
		if category != "" && th.Category != category {
			continue
		}
		if status != "" && string(th.Status) != status {
			continue
		}
		out = append(out, th)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}
func (s *testMemStore) SearchForumThreads(ctx context.Context, projectID, query string, limit int) ([]core.ForumThread, error) {
	all, err := s.ListForumThreads(ctx, projectID, "", "", 0)
	if err != nil {
		return nil, err
	}
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		if limit > 0 && len(all) > limit {
			return all[:limit], nil
		}
		return all, nil
	}
	var out []core.ForumThread
	for _, th := range all {
		if strings.Contains(strings.ToLower(th.Title+" "+th.Body), q) {
			out = append(out, th)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}
func (s *testMemStore) AppendForumReply(_ context.Context, reply core.ForumReply) (core.ForumReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	th, ok := s.forumThreads[reply.ThreadID]
	if !ok {
		return core.ForumReply{}, fmt.Errorf("%w: forum_thread %s", core.ErrNotFound, reply.ThreadID)
	}
	list := s.forumReplies[reply.ThreadID]
	reply.Seq = uint64(len(list) + 1)
	if reply.CreatedAt.IsZero() {
		reply.CreatedAt = time.Now().UTC()
	}
	s.forumReplies[reply.ThreadID] = append(list, reply)
	th.ReplyCount = len(s.forumReplies[reply.ThreadID])
	th.UpdatedAt = reply.CreatedAt
	s.forumThreads[reply.ThreadID] = th
	return reply, nil
}
func (s *testMemStore) ListForumReplies(_ context.Context, threadID string, sinceSeq uint64, limit int) ([]core.ForumReply, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.forumReplies[threadID]
	head := uint64(len(list))
	var out []core.ForumReply
	for _, r := range list {
		if r.Seq > sinceSeq {
			out = append(out, r)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, head, nil
}
func (s *testMemStore) Close() error { return nil }

// testTurnFunc 定制 testMockRunner 单回合流式执行逻辑。
type testTurnFunc func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error

type testEventSub struct {
	ch     chan core.RunnerEvent
	notify chan struct{}
}

type testMockSession struct {
	handle        core.SessionHandle
	mu            sync.Mutex
	history       []core.RunnerEvent
	subs          map[*testEventSub]struct{}
	activeCancels map[string]context.CancelFunc
	lastTurnID    string
	killed        bool
	wg            sync.WaitGroup
}

func (s *testMockSession) emit(ev core.RunnerEvent) {
	if ev.ObservedAt.IsZero() {
		ev.ObservedAt = time.Now().UTC()
	}
	if ev.AgentID == "" {
		ev.AgentID = s.handle.AgentID
	}
	if ev.Harness == "" {
		ev.Harness = s.handle.Harness
	}
	s.mu.Lock()
	s.history = append(s.history, ev)
	for sub := range s.subs {
		select {
		case sub.notify <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
}

func (s *testMockSession) subscribe(ctx context.Context) <-chan core.RunnerEvent {
	sub := &testEventSub{
		ch:     make(chan core.RunnerEvent, 64),
		notify: make(chan struct{}, 1),
	}
	s.mu.Lock()
	s.subs[sub] = struct{}{}
	s.mu.Unlock()

	go func() {
		defer close(sub.ch)
		defer func() {
			s.mu.Lock()
			delete(s.subs, sub)
			s.mu.Unlock()
		}()

		cursor := 0
		for {
			s.mu.Lock()
			var batch []core.RunnerEvent
			if cursor < len(s.history) {
				batch = append(batch, s.history[cursor:]...)
				cursor = len(s.history)
			}
			done := s.killed && cursor == len(s.history)
			s.mu.Unlock()

			for _, ev := range batch {
				select {
				case sub.ch <- ev:
				case <-ctx.Done():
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
			}
		}
	}()
	return sub.ch
}

// testMockRunner 是纯内存 core.Runner 桩，支持流式事件、可取消慢回合、原生 Fork 与调用追踪。
type testMockRunner struct {
	mu           sync.RWMutex
	harnesses    []core.HarnessCapability
	harnessesErr error
	turnFn       testTurnFunc
	sessions     map[string]*testMockSession
	spawnCount   atomic.Int64
	forkCount    atomic.Int64
	cancelCount  atomic.Int64
	killCount    atomic.Int64
	seq          atomic.Uint64
}

var _ core.Runner = (*testMockRunner)(nil)

func newTestMockRunner(caps []core.HarnessCapability, turnFn testTurnFunc) *testMockRunner {
	if turnFn == nil {
		turnFn = defaultTestTurnFunc
	}
	return &testMockRunner{
		harnesses: cloneCapabilities(caps),
		turnFn:    turnFn,
		sessions:  make(map[string]*testMockSession),
	}
}

func defaultTestTurnFunc(ctx context.Context, _ core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
	if strings.HasPrefix(req.Prompt, "slow:") {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
		}
	}
	emit(core.RunnerEvent{
		Kind:   core.RunnerEventOutputDelta,
		TurnID: turnID,
		Text:   "chunk1:",
	})
	emit(core.RunnerEvent{
		Kind:   core.RunnerEventOutputDelta,
		TurnID: turnID,
		Text:   req.Prompt,
	})
	return nil
}

func (m *testMockRunner) Harnesses(_ context.Context) ([]core.HarnessCapability, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.harnessesErr != nil {
		return nil, m.harnessesErr
	}
	return cloneCapabilities(m.harnesses), nil
}

func (m *testMockRunner) SupportsNativeFork(harness string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, c := range m.harnesses {
		if c.Available && strings.EqualFold(c.Name, harness) && c.NativeFork {
			return true
		}
	}
	return false
}

func (m *testMockRunner) hasHarness(name string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, c := range m.harnesses {
		if c.Available && strings.EqualFold(c.Name, name) {
			return true
		}
	}
	return false
}

func (m *testMockRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	harness := strings.ToLower(strings.TrimSpace(req.Harness))
	if !m.hasHarness(harness) {
		return core.SessionHandle{}, fmt.Errorf("%w: 本机不支持驱动 %q", core.ErrUnsupported, req.Harness)
	}
	agentID := strings.TrimSpace(req.AgentID)
	if agentID == "" {
		agentID = fmt.Sprintf("agent-%d", m.seq.Add(1))
	}
	handle := core.SessionHandle{
		AgentID:   agentID,
		Harness:   harness,
		SessionID: fmt.Sprintf("sess-%s-%d", harness, m.seq.Add(1)),
	}
	sess := &testMockSession{
		handle:        handle,
		subs:          make(map[*testEventSub]struct{}),
		activeCancels: make(map[string]context.CancelFunc),
	}

	m.mu.Lock()
	if _, exists := m.sessions[agentID]; exists {
		m.mu.Unlock()
		return core.SessionHandle{}, fmt.Errorf("%w: 会话 %q 已存在", core.ErrAlreadyExists, agentID)
	}
	m.sessions[agentID] = sess
	m.mu.Unlock()
	m.spawnCount.Add(1)

	if strings.TrimSpace(req.InitialPrompt) != "" {
		if _, err := m.SendTurn(ctx, handle, core.TurnRequest{Prompt: req.InitialPrompt}); err != nil {
			_ = m.Kill(context.Background(), handle)
			return core.SessionHandle{}, err
		}
	}
	return handle, nil
}

func (m *testMockRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	spawnReq := req.Spawn
	if strings.TrimSpace(spawnReq.Harness) == "" {
		spawnReq.Harness = req.Source.Harness
	}
	m.forkCount.Add(1)
	handle, err := m.Spawn(ctx, spawnReq)
	if err != nil {
		return core.SessionHandle{}, err
	}
	if strings.EqualFold(req.Source.Harness, handle.Harness) && m.SupportsNativeFork(handle.Harness) && req.Source.SessionID != "" {
		handle.ForkMode = core.ForkModeNativeSession
	} else {
		handle.ForkMode = core.ForkModeGroundTruthHandoff
	}
	return handle, nil
}

func (m *testMockRunner) SendTurn(_ context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	m.mu.RLock()
	sess, ok := m.sessions[handle.AgentID]
	turnFn := m.turnFn
	m.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("%w: 会话 %q 不存在", core.ErrNotFound, handle.AgentID)
	}

	turnID := fmt.Sprintf("turn-%d", m.seq.Add(1))
	turnCtx, turnCancel := context.WithCancel(context.Background())

	sess.mu.Lock()
	if sess.killed {
		sess.mu.Unlock()
		turnCancel()
		return "", fmt.Errorf("%w: 会话 %q 已终止", core.ErrNotFound, handle.AgentID)
	}
	sess.activeCancels[turnID] = turnCancel
	sess.lastTurnID = turnID
	sess.wg.Add(1)
	sess.mu.Unlock()

	go func() {
		defer sess.wg.Done()
		defer turnCancel()
		defer func() {
			sess.mu.Lock()
			delete(sess.activeCancels, turnID)
			sess.mu.Unlock()
		}()

		sess.emit(core.RunnerEvent{
			Kind:   core.RunnerEventTurnStarted,
			TurnID: turnID,
		})

		err := turnFn(turnCtx, handle, turnID, req, sess.emit)
		if err != nil {
			sess.emit(core.RunnerEvent{
				Kind:   core.RunnerEventTurnFailed,
				TurnID: turnID,
				Error:  err.Error(),
			})
			return
		}
		sess.emit(core.RunnerEvent{
			Kind:   core.RunnerEventTurnDone,
			TurnID: turnID,
			Text:   "done:" + req.Prompt,
		})
	}()

	return turnID, nil
}

func (m *testMockRunner) CancelTurn(_ context.Context, handle core.SessionHandle, turnID string) error {
	m.mu.RLock()
	sess, ok := m.sessions[handle.AgentID]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: 会话 %q 不存在", core.ErrNotFound, handle.AgentID)
	}

	sess.mu.Lock()
	if turnID == "" {
		turnID = sess.lastTurnID
	}
	cancel := sess.activeCancels[turnID]
	sess.mu.Unlock()

	m.cancelCount.Add(1)
	if cancel != nil {
		cancel()
	}
	return nil
}

func (m *testMockRunner) Kill(_ context.Context, handle core.SessionHandle) error {
	m.mu.Lock()
	sess, ok := m.sessions[handle.AgentID]
	if ok {
		delete(m.sessions, handle.AgentID)
	}
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: 会话 %q 不存在", core.ErrNotFound, handle.AgentID)
	}

	m.killCount.Add(1)
	sess.mu.Lock()
	sess.killed = true
	cancels := make([]context.CancelFunc, 0, len(sess.activeCancels))
	for _, fn := range sess.activeCancels {
		cancels = append(cancels, fn)
	}
	sess.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}
	sess.wg.Wait()
	sess.emit(core.RunnerEvent{
		Kind:     core.RunnerEventExited,
		ExitCode: 0,
	})
	return nil
}

func (m *testMockRunner) Events(ctx context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	m.mu.RLock()
	sess, ok := m.sessions[handle.AgentID]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: 会话 %q 不存在", core.ErrNotFound, handle.AgentID)
	}
	return sess.subscribe(ctx), nil
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("等待条件超时 (%s): %s", timeout, desc)
}

func startTestArtifactServer(t *testing.T, store core.Store, auth core.Authenticator, authz core.Authorizer) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(ArtifactHandler(store, auth, authz))
	t.Cleanup(srv.Close)
	return srv
}
