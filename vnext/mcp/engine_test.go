package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// ---------- 测试内存桩（零外部依赖，并发安全支持 -race） ----------

type memStore struct {
	mu           sync.RWMutex
	swarms       map[string]core.SwarmInfo
	agents       map[string]map[string]core.AgentInfo
	messages     map[string][]core.Message
	artifacts    map[string]core.Artifact
	memories     map[string]core.MemoryEntry
	memOrder     []string
	debates      map[string]core.Debate
	rooms        map[string]core.Room
	roomMessages map[string][]core.RoomMessage
	forumThreads map[string]core.ForumThread
	forumReplies map[string][]core.ForumReply
}

func newMemStore() *memStore {
	return &memStore{
		swarms:       make(map[string]core.SwarmInfo),
		agents:       make(map[string]map[string]core.AgentInfo),
		messages:     make(map[string][]core.Message),
		artifacts:    make(map[string]core.Artifact),
		memories:     make(map[string]core.MemoryEntry),
		debates:      make(map[string]core.Debate),
		rooms:        make(map[string]core.Room),
		roomMessages: make(map[string][]core.RoomMessage),
		forumThreads: make(map[string]core.ForumThread),
		forumReplies: make(map[string][]core.ForumReply),
	}
}

func (s *memStore) AppendMessage(_ context.Context, msg core.Message) (core.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.messages[msg.SwarmID]
	msg.Seq = int64(len(list) + 1)
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}
	s.messages[msg.SwarmID] = append(list, msg)
	return msg, nil
}

func (s *memStore) ReadMessages(_ context.Context, q core.ReadMessagesQuery) (core.ReadMessagesResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	all := s.messages[q.SwarmID]
	head := int64(len(all))

	ch := strings.TrimSpace(q.Channel)
	viewer := strings.ToLower(strings.TrimSpace(q.ViewerName))
	matchesChannel := func(m core.Message) bool {
		if ch != "" {
			if a, b, canonical := core.ParseDMChannel(ch); canonical {
				if !q.IncludeAllChannels && viewer != "" && viewer != a && viewer != b {
					return false
				}
				ma, mb, mc := core.ParseDMChannel(m.Channel)
				if ma == "" {
					return false
				}
				if mc {
					return ma == a && mb == b
				}
				sender := strings.ToLower(strings.TrimSpace(m.SenderName))
				return (ma == a && sender == b) || (ma == b && sender == a)
			}
			if core.IsDMChannel(ch) && !q.IncludeAllChannels && viewer != "" {
				return strings.EqualFold(m.Channel, ch) && core.DMChannelInvolves(m.Channel, m.SenderName, viewer)
			}
			return m.Channel == ch
		}
		if !q.IncludeAllChannels && viewer != "" && core.IsDMChannel(m.Channel) {
			return core.DMChannelInvolves(m.Channel, m.SenderName, viewer)
		}
		return true
	}

	var filtered []core.Message
	switch {
	case len(q.Seqs) > 0:
		want := make(map[int64]bool, len(q.Seqs))
		for _, seq := range q.Seqs {
			want[seq] = true
		}
		for _, m := range all {
			if want[m.Seq] && matchesChannel(m) {
				filtered = append(filtered, m)
			}
		}
	case q.Tail > 0:
		for _, m := range all {
			if matchesChannel(m) {
				filtered = append(filtered, m)
			}
		}
		if len(filtered) > q.Tail {
			filtered = filtered[len(filtered)-q.Tail:]
		}
	default:
		for _, m := range all {
			if m.Seq > q.Since && matchesChannel(m) {
				filtered = append(filtered, m)
			}
		}
	}

	truncated := false
	if q.Limit > 0 && len(filtered) > q.Limit {
		filtered = filtered[:q.Limit]
		truncated = true
	}
	return core.ReadMessagesResult{
		Messages:  slices.Clone(filtered),
		Head:      head,
		Truncated: truncated,
	}, nil
}

func (s *memStore) HeadSeq(_ context.Context, swarmID string) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return int64(len(s.messages[swarmID])), nil
}

func (s *memStore) PutArtifact(_ context.Context, art core.Artifact) (core.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if art.URI == "" {
		art.URI = core.ArtifactURI(art.SHA256)
	}
	art.Data = slices.Clone(art.Data)
	s.artifacts[strings.ToLower(art.SHA256)] = art
	return art, nil
}

func (s *memStore) GetArtifact(_ context.Context, sha256OrURI string) (core.Artifact, error) {
	sha, err := core.ParseArtifactURI(sha256OrURI)
	if err != nil {
		return core.Artifact{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	art, ok := s.artifacts[sha]
	if !ok {
		return core.Artifact{}, core.ErrNotFound
	}
	art.Data = slices.Clone(art.Data)
	return art, nil
}

func (s *memStore) AddMemory(_ context.Context, entry core.MemoryEntry) (core.MemoryEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry.URI == "" {
		entry.URI = core.MemoryURI(entry.ID)
	}
	entry.SourceRefs = slices.Clone(entry.SourceRefs)
	s.memories[entry.ID] = entry
	s.memOrder = append(s.memOrder, entry.ID)
	return entry, nil
}

func (s *memStore) SearchMemory(_ context.Context, projectID, query string, limit int) ([]core.MemoryEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	q := strings.ToLower(strings.TrimSpace(query))
	var out []core.MemoryEntry
	for i := len(s.memOrder) - 1; i >= 0; i-- {
		e := s.memories[s.memOrder[i]]
		if e.ProjectID != projectID {
			continue
		}
		if q == "" || strings.Contains(strings.ToLower(e.Note), q) {
			out = append(out, e)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *memStore) GetMemory(_ context.Context, id string) (core.MemoryEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.memories[id]
	if !ok {
		return core.MemoryEntry{}, core.ErrNotFound
	}
	return e, nil
}

func (s *memStore) SaveSwarm(_ context.Context, swarm core.SwarmInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.swarms[swarm.ID] = swarm
	return nil
}

func (s *memStore) GetSwarm(_ context.Context, swarmID string) (core.SwarmInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sw, ok := s.swarms[swarmID]
	if !ok {
		return core.SwarmInfo{}, core.ErrNotFound
	}
	return sw, nil
}

func (s *memStore) ListSwarms(_ context.Context) ([]core.SwarmInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]core.SwarmInfo, 0, len(s.swarms))
	for _, sw := range s.swarms {
		out = append(out, sw)
	}
	return out, nil
}

func (s *memStore) SaveAgent(_ context.Context, agent core.AgentInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.agents[agent.SwarmID] == nil {
		s.agents[agent.SwarmID] = make(map[string]core.AgentInfo)
	}
	s.agents[agent.SwarmID][strings.ToLower(agent.Name)] = agent
	return nil
}

func (s *memStore) GetAgent(_ context.Context, swarmID, name string) (core.AgentInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.agents[swarmID]
	if m == nil {
		return core.AgentInfo{}, core.ErrNotFound
	}
	a, ok := m[strings.ToLower(name)]
	if !ok {
		return core.AgentInfo{}, core.ErrNotFound
	}
	return a, nil
}

func (s *memStore) ListAgents(_ context.Context, swarmID string) ([]core.AgentInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.agents[swarmID]
	out := make([]core.AgentInfo, 0, len(m))
	for _, a := range m {
		out = append(out, a)
	}
	return out, nil
}

func (s *memStore) SaveDebate(_ context.Context, debate core.Debate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.debates[debate.ID] = debate
	return nil
}

func (s *memStore) GetDebate(_ context.Context, debateID string) (core.Debate, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.debates[debateID]
	if !ok {
		return core.Debate{}, core.ErrNotFound
	}
	return d, nil
}

func (s *memStore) ListDebates(_ context.Context, swarmID string) ([]core.Debate, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.Debate
	for _, d := range s.debates {
		if d.SwarmID == swarmID {
			out = append(out, d)
		}
	}
	return out, nil
}

func (s *memStore) SaveArbiterRecord(_ context.Context, _ core.ArbiterRecord) error { return nil }
func (s *memStore) ListArbiterRecords(_ context.Context, _ string) ([]core.ArbiterRecord, error) {
	return nil, nil
}
func (s *memStore) SaveEscalation(_ context.Context, _ core.ArbiterEscalation) error { return nil }
func (s *memStore) ListEscalations(_ context.Context, _ string, _ bool) ([]core.ArbiterEscalation, error) {
	return nil, nil
}
func (s *memStore) ResolveEscalationsBefore(_ context.Context, _ string, _ time.Time) (int, error) {
	return 0, nil
}

func (s *memStore) SaveRoom(_ context.Context, room core.Room) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, ok := s.rooms[room.ID]; ok {
		if room.CreatedAt.IsZero() {
			room.CreatedAt = prev.CreatedAt
		}
		if room.MessageCount == 0 && prev.MessageCount > 0 {
			room.MessageCount = prev.MessageCount
		}
	}
	if room.CreatedAt.IsZero() {
		room.CreatedAt = time.Now().UTC()
	}
	if room.UpdatedAt.IsZero() {
		room.UpdatedAt = room.CreatedAt
	}
	if room.ClosedAt != nil {
		t := *room.ClosedAt
		room.ClosedAt = &t
	}
	s.rooms[room.ID] = room
	return nil
}

func (s *memStore) GetRoom(_ context.Context, roomID string) (core.Room, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.rooms[roomID]
	if !ok {
		return core.Room{}, core.ErrNotFound
	}
	if r.ClosedAt != nil {
		t := *r.ClosedAt
		r.ClosedAt = &t
	}
	return r, nil
}

func (s *memStore) ListRooms(_ context.Context, swarmID string) ([]core.Room, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.Room
	for _, r := range s.rooms {
		if swarmID != "" && r.SwarmID != swarmID {
			continue
		}
		if r.ClosedAt != nil {
			t := *r.ClosedAt
			r.ClosedAt = &t
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b core.Room) int {
		if a.UpdatedAt.After(b.UpdatedAt) {
			return -1
		}
		if b.UpdatedAt.After(a.UpdatedAt) {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out, nil
}

func (s *memStore) AppendRoomMessage(_ context.Context, msg core.RoomMessage) (core.RoomMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	room, ok := s.rooms[msg.RoomID]
	if !ok {
		return core.RoomMessage{}, core.ErrNotFound
	}
	if msg.SwarmID == "" {
		msg.SwarmID = room.SwarmID
	}
	list := s.roomMessages[msg.RoomID]
	msg.Seq = uint64(len(list) + 1)
	if msg.ID == "" {
		msg.ID = fmt.Sprintf("rmsg-%d", msg.Seq)
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}
	msg.Refs = slices.Clone(msg.Refs)
	msg.Mentions = slices.Clone(msg.Mentions)
	s.roomMessages[msg.RoomID] = append(list, msg)
	room.MessageCount = len(s.roomMessages[msg.RoomID])
	if msg.CreatedAt.After(room.UpdatedAt) {
		room.UpdatedAt = msg.CreatedAt
	}
	s.rooms[msg.RoomID] = room
	return msg, nil
}

func (s *memStore) ListRoomMessages(_ context.Context, roomID string, sinceSeq uint64, limit int) ([]core.RoomMessage, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	all := s.roomMessages[roomID]
	head := uint64(len(all))
	var out []core.RoomMessage
	for _, m := range all {
		if m.Seq <= sinceSeq {
			continue
		}
		cp := m
		cp.Refs = slices.Clone(m.Refs)
		cp.Mentions = slices.Clone(m.Mentions)
		out = append(out, cp)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, head, nil
}

func (s *memStore) SaveForumThread(_ context.Context, thread core.ForumThread) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if thread.ProjectID == "" {
		thread.ProjectID = core.GlobalForumProjectID
	}
	if prev, ok := s.forumThreads[thread.ID]; ok {
		if thread.CreatedAt.IsZero() {
			thread.CreatedAt = prev.CreatedAt
		}
		if thread.ReplyCount == 0 && prev.ReplyCount > 0 {
			thread.ReplyCount = prev.ReplyCount
		}
	}
	if thread.CreatedAt.IsZero() {
		thread.CreatedAt = time.Now().UTC()
	}
	if thread.UpdatedAt.IsZero() {
		thread.UpdatedAt = thread.CreatedAt
	}
	thread.Tags = slices.Clone(thread.Tags)
	thread.Refs = slices.Clone(thread.Refs)
	s.forumThreads[thread.ID] = thread
	return nil
}

func (s *memStore) GetForumThread(_ context.Context, threadID string) (core.ForumThread, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	th, ok := s.forumThreads[threadID]
	if !ok {
		return core.ForumThread{}, core.ErrNotFound
	}
	th.Tags = slices.Clone(th.Tags)
	th.Refs = slices.Clone(th.Refs)
	return th, nil
}

func matchForumProject(threadProjectID, filterProjectID string) bool {
	if filterProjectID == "" {
		return true
	}
	if filterProjectID == core.GlobalForumProjectID {
		return threadProjectID == core.GlobalForumProjectID
	}
	return threadProjectID == filterProjectID || threadProjectID == core.GlobalForumProjectID
}

func sortForumThreads(threads []core.ForumThread) {
	slices.SortFunc(threads, func(a, b core.ForumThread) int {
		ap := 1
		if a.Status == core.ForumStatusPinned {
			ap = 0
		}
		bp := 1
		if b.Status == core.ForumStatusPinned {
			bp = 0
		}
		if ap != bp {
			return ap - bp
		}
		if a.UpdatedAt.After(b.UpdatedAt) {
			return -1
		}
		if b.UpdatedAt.After(a.UpdatedAt) {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
}

func (s *memStore) ListForumThreads(_ context.Context, projectID, category, status string, limit int) ([]core.ForumThread, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.ForumThread
	for _, th := range s.forumThreads {
		if !matchForumProject(th.ProjectID, projectID) {
			continue
		}
		if category != "" && th.Category != category {
			continue
		}
		if status != "" && string(th.Status) != status {
			continue
		}
		cp := th
		cp.Tags = slices.Clone(th.Tags)
		cp.Refs = slices.Clone(th.Refs)
		out = append(out, cp)
	}
	sortForumThreads(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *memStore) SearchForumThreads(_ context.Context, projectID, query string, limit int) ([]core.ForumThread, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tokens := strings.Fields(strings.ToLower(strings.TrimSpace(query)))
	var out []core.ForumThread
	for _, th := range s.forumThreads {
		if !matchForumProject(th.ProjectID, projectID) {
			continue
		}
		var sb strings.Builder
		sb.WriteString(strings.ToLower(th.Title))
		sb.WriteByte('\n')
		sb.WriteString(strings.ToLower(th.Body))
		sb.WriteByte('\n')
		sb.WriteString(strings.ToLower(strings.Join(th.Tags, " ")))
		sb.WriteByte('\n')
		sb.WriteString(strings.ToLower(th.Author))
		for _, r := range s.forumReplies[th.ID] {
			sb.WriteByte('\n')
			sb.WriteString(strings.ToLower(r.Author))
			sb.WriteByte(' ')
			sb.WriteString(strings.ToLower(r.Body))
		}
		hay := sb.String()
		matched := true
		for _, tok := range tokens {
			if !strings.Contains(hay, tok) {
				matched = false
				break
			}
		}
		if matched {
			cp := th
			cp.Tags = slices.Clone(th.Tags)
			cp.Refs = slices.Clone(th.Refs)
			out = append(out, cp)
		}
	}
	sortForumThreads(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *memStore) AppendForumReply(_ context.Context, reply core.ForumReply) (core.ForumReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	th, ok := s.forumThreads[reply.ThreadID]
	if !ok {
		return core.ForumReply{}, core.ErrNotFound
	}
	list := s.forumReplies[reply.ThreadID]
	reply.Seq = uint64(len(list) + 1)
	if reply.ID == "" {
		reply.ID = fmt.Sprintf("freply-%d", reply.Seq)
	}
	if reply.CreatedAt.IsZero() {
		reply.CreatedAt = time.Now().UTC()
	}
	reply.Refs = slices.Clone(reply.Refs)
	reply.Mentions = slices.Clone(reply.Mentions)
	s.forumReplies[reply.ThreadID] = append(list, reply)
	th.ReplyCount = len(s.forumReplies[reply.ThreadID])
	if reply.CreatedAt.After(th.UpdatedAt) {
		th.UpdatedAt = reply.CreatedAt
	}
	s.forumThreads[reply.ThreadID] = th
	return reply, nil
}

func (s *memStore) ListForumReplies(_ context.Context, threadID string, sinceSeq uint64, limit int) ([]core.ForumReply, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	all := s.forumReplies[threadID]
	head := uint64(len(all))
	var out []core.ForumReply
	for _, r := range all {
		if r.Seq <= sinceSeq {
			continue
		}
		cp := r
		cp.Refs = slices.Clone(r.Refs)
		cp.Mentions = slices.Clone(r.Mentions)
		out = append(out, cp)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, head, nil
}

func (s *memStore) Close() error { return nil }

type fakeRunner struct {
	mu           sync.Mutex
	spawned      []core.SpawnRequest
	forked       []core.ForkRequest
	cancelled    []string
	killed       []string
	nativeForks  map[string]bool
	capabilities []core.HarnessCapability
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{
		nativeForks: map[string]bool{
			"claude":   true,
			"opencode": true,
		},
		capabilities: []core.HarnessCapability{
			{Name: "claude", Available: true, Models: []string{"claude-sonnet-4"}, NativeFork: true, NativeSteer: true},
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}, NativeFork: false, NativeSteer: true},
			{Name: "opencode", Available: true, Models: []string{"gemini-2.5-pro"}, NativeFork: true, NativeSteer: false},
		},
	}
}

func (r *fakeRunner) Spawn(_ context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spawned = append(r.spawned, req)
	return core.SessionHandle{
		AgentID:   req.AgentID,
		Harness:   req.Harness,
		SessionID: "sess-" + req.AgentName,
	}, nil
}

func (r *fakeRunner) Fork(_ context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.forked = append(r.forked, req)
	mode := core.ForkModeGroundTruthHandoff
	if strings.EqualFold(req.Source.Harness, req.Spawn.Harness) && r.nativeForks[strings.ToLower(req.Spawn.Harness)] {
		mode = core.ForkModeNativeSession
	}
	return core.SessionHandle{
		AgentID:   req.Spawn.AgentID,
		Harness:   req.Spawn.Harness,
		SessionID: "fork-sess-" + req.Spawn.AgentName,
		ForkMode:  mode,
	}, nil
}

func (r *fakeRunner) SendTurn(_ context.Context, _ core.SessionHandle, _ core.TurnRequest) (string, error) {
	return "turn-1", nil
}

func (r *fakeRunner) CancelTurn(_ context.Context, handle core.SessionHandle, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cancelled = append(r.cancelled, handle.AgentID)
	return nil
}

func (r *fakeRunner) Kill(_ context.Context, handle core.SessionHandle) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.killed = append(r.killed, handle.AgentID)
	return nil
}

func (r *fakeRunner) Events(_ context.Context, _ core.SessionHandle) (<-chan core.RunnerEvent, error) {
	ch := make(chan core.RunnerEvent)
	close(ch)
	return ch, nil
}

func (r *fakeRunner) SupportsNativeFork(harness string) bool {
	return r.nativeForks[strings.ToLower(harness)]
}

func (r *fakeRunner) Harnesses(_ context.Context) ([]core.HarnessCapability, error) {
	return slices.Clone(r.capabilities), nil
}

type fakeWorktree struct {
	mu          sync.Mutex
	notGitRepo  bool
	dirtyBranch map[string]bool
	created     []string
	cleaned     []string
	baseDir     string
}

func (w *fakeWorktree) IsGitRepo(string) bool { return !w.notGitRepo }

func (w *fakeWorktree) Create(_ context.Context, repoDir, swarmID, agentName string) (core.WorktreeInfo, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.notGitRepo {
		return core.WorktreeInfo{}, core.ErrNotGitRepo
	}
	dir := filepath.Join(w.baseDir, "wt-"+agentName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return core.WorktreeInfo{}, err
	}
	branch := fmt.Sprintf("nerv-swarm/%s/%s", swarmID, agentName)
	w.created = append(w.created, branch)
	return core.WorktreeInfo{
		RepoDir:    repoDir,
		Dir:        dir,
		Branch:     branch,
		BaseCommit: "deadbeef",
	}, nil
}

func (w *fakeWorktree) BranchFrom(ctx context.Context, repoDir, _, swarmID, agentName string) (core.WorktreeInfo, error) {
	return w.Create(ctx, repoDir, swarmID, agentName)
}

func (w *fakeWorktree) DiffStat(context.Context, string) (core.WorktreeDiff, error) {
	return core.WorktreeDiff{}, nil
}

func (w *fakeWorktree) DiffStatAgainstBase(context.Context, string, string) (core.WorktreeDiff, error) {
	return core.WorktreeDiff{}, nil
}

func (w *fakeWorktree) DiffPatch(_ context.Context, _, _, file string, _ int) (core.WorktreePatch, error) {
	return core.WorktreePatch{BaseCommit: "deadbeef", File: file}, nil
}

func (w *fakeWorktree) SnapshotDirty(context.Context, string, string) (core.WorktreeSnapshot, error) {
	return core.WorktreeSnapshot{}, nil
}

func (w *fakeWorktree) Cleanup(_ context.Context, _, _, branch string, force bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !force && w.dirtyBranch[branch] {
		return core.ErrDirtyWorktree
	}
	w.cleaned = append(w.cleaned, branch)
	return nil
}

type testEnvOpts struct {
	notGitRepo         bool
	waitTimeout        time.Duration
	debateRoundTimeout time.Duration
	debateRunner       mcp.DebateRunner
	verdictHandler     mcp.VerdictHandler
	auth               core.Authenticator
	authz              core.Authorizer
}

type testEnv struct {
	t       *testing.T
	store   *memStore
	runner  *fakeRunner
	wt      *fakeWorktree
	eng     *mcp.Engine
	workDir string
	tempDir string
	outside string
	swarmID string
}

func newTestEnv(t *testing.T, opts testEnvOpts) *testEnv {
	t.Helper()
	sandbox := t.TempDir()
	workDir := filepath.Join(sandbox, "repo")
	tempDir := filepath.Join(sandbox, "allowed-tmp")
	outside := filepath.Join(sandbox, "forbidden-outside")
	wtBase := filepath.Join(sandbox, "worktrees")
	for _, d := range []string{workDir, tempDir, outside, wtBase} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("创建测试目录 %s 失败: %v", d, err)
		}
	}

	store := newMemStore()
	runner := newFakeRunner()
	wt := &fakeWorktree{
		notGitRepo:  opts.notGitRepo,
		dirtyBranch: make(map[string]bool),
		baseDir:     wtBase,
	}

	eng, err := mcp.NewEngine(mcp.Config{
		Store:              store,
		Runner:             runner,
		Worktree:           wt,
		Authenticator:      opts.auth,
		Authorizer:         opts.authz,
		DebateRunner:       opts.debateRunner,
		VerdictHandler:     opts.verdictHandler,
		MCPBaseURL:         "http://127.0.0.1:18080",
		LocalNodeID:        "node-local",
		DefaultHarness:     "claude",
		DefaultModel:       "claude-sonnet-4",
		DefaultEffort:      "medium",
		DefaultWorkDir:     workDir,
		TempDir:            tempDir,
		WaitTimeout:        opts.waitTimeout,
		DebateRoundTimeout: opts.debateRoundTimeout,
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	res, err := eng.InvokeTool(context.Background(), mcp.CallContext{
		Role:      mcp.RolePreSwarm,
		AgentName: "coordinator",
	}, "nerv", json.RawMessage(fmt.Sprintf(`{"action":"start","title":"测试蜂群","work_dir":%q}`, workDir)))
	if err != nil {
		t.Fatalf("启动测试蜂群失败: %v", err)
	}
	m := res.(map[string]any)
	return &testEnv{
		t:       t,
		store:   store,
		runner:  runner,
		wt:      wt,
		eng:     eng,
		workDir: workDir,
		tempDir: tempDir,
		outside: outside,
		swarmID: m["swarm_id"].(string),
	}
}

func (e *testEnv) coordCall() mcp.CallContext {
	return mcp.CallContext{
		SwarmID:   e.swarmID,
		AgentName: "coordinator",
		Role:      mcp.RoleCoordinator,
		AgentRole: core.AgentRoleCoordinator,
	}
}

func (e *testEnv) workerCall(name string) mcp.CallContext {
	return mcp.CallContext{
		SwarmID:   e.swarmID,
		AgentName: name,
		Role:      mcp.RoleWorker,
		AgentRole: core.AgentRoleWorker,
	}
}

func (e *testEnv) arbiterCall() mcp.CallContext {
	return mcp.CallContext{
		SwarmID:   e.swarmID,
		AgentName: "arbiter",
		Role:      mcp.RoleArbiter,
		AgentRole: core.AgentRoleArbiter,
	}
}

// ---------- 核心工具语义测试 ----------

// TestPostSpillAttachPathsMemoryAndRecall 验证自动 Inline & Spill、受限 attach_paths 防穿越、memory_note 与全协议 recall。
func TestPostSpillAttachPathsMemoryAndRecall(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{})
	ctx := context.Background()
	_ = env.store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-alice", SwarmID: env.swarmID, Name: "alice", Role: core.AgentRoleWorker, State: core.AgentStateWaiting,
	})

	// 1. 构造 >4096B 长文，且中段埋藏 @reviewer 点名，验证 Spill 前提取 mention + 自动溢出入柜 + recall 还原原文。
	var longBuf strings.Builder
	for i := 1; i <= 120; i++ {
		if i == 60 {
			longBuf.WriteString("第 60 行中段点名 @reviewer 复核关键边界\n")
		} else {
			fmt.Fprintf(&longBuf, "line-%03d: %s\n", i, strings.Repeat("payload-", 6))
		}
	}
	originalText := longBuf.String()
	if len(originalText) <= core.DefaultSpillThresholdBytes {
		t.Fatalf("测试正文长度 %d 必须大于 %d", len(originalText), core.DefaultSpillThresholdBytes)
	}

	// 准备合法工作目录文件与合法临时目录文件，以及 3 类越界目标。
	repoLog := filepath.Join(env.workDir, "logs", "build.log")
	if err := os.MkdirAll(filepath.Dir(repoLog), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(repoLog, []byte("ok: repo build log"), 0o644); err != nil {
		t.Fatal(err)
	}
	tmpLog := filepath.Join(env.tempDir, "diag.txt")
	if err := os.WriteFile(tmpLog, []byte("ok: temp diag log"), 0o644); err != nil {
		t.Fatal(err)
	}
	outsideSecret := filepath.Join(env.outside, "secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("TOP-SECRET"), 0o644); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(env.workDir, "escape-link")
	if err := os.Symlink(outsideSecret, escapeLink); err != nil {
		t.Fatal(err)
	}

	postPayload, _ := json.Marshal(map[string]any{
		"text":         originalText,
		"to":           "@alice",
		"done":         true,
		"attach_paths": []string{"logs/build.log", tmpLog},
		"memory_note":  "Spill 阈值固定 4096B，长日志必须走 attach_paths 或自动溢出",
	})
	rawPost, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", postPayload)
	if err != nil {
		t.Fatalf("合法 post(spill+attach+memory_note) 失败: %v", err)
	}
	postRes := rawPost.(map[string]any)
	if spilled, _ := postRes["spilled"].(bool); !spilled {
		t.Fatalf("超 4096B 正文必须触发自动 Spill，实际: %v", postRes)
	}
	spilledURI, _ := postRes["spilled_uri"].(string)
	if !strings.HasPrefix(spilledURI, "artifact://") {
		t.Fatalf("spilled_uri 应为 artifact://，实际 %q", spilledURI)
	}
	mentions := postRes["mentions"].([]string)
	if !slices.Contains(mentions, "alice") || !slices.Contains(mentions, "reviewer") {
		t.Fatalf("应合并 to=@alice 与中段 @reviewer，实际 mentions=%v", mentions)
	}
	refs := postRes["refs"].([]string)
	if len(refs) != 2 {
		t.Fatalf("两个合法 attach_paths 应产出 2 个 artifact:// 引用，实际 refs=%v", refs)
	}
	links := postRes["links"].([]string)
	if !slices.Contains(links, spilledURI) {
		t.Fatalf("Spill 消息 links 应包含 spilled_uri，实际 links=%v", links)
	}
	memURI, _ := postRes["memory_uri"].(string)
	if !strings.HasPrefix(memURI, "mem://") {
		t.Fatalf("携带 memory_note 必须返回 mem:// URI，实际 %q", memURI)
	}

	// 2. 通过 recall(uri=spilledURI) 还原完整原始正文。
	recArtRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "recall",
		json.RawMessage(fmt.Sprintf(`{"uri":%q}`, spilledURI)))
	if err != nil {
		t.Fatalf("recall(artifact://) 失败: %v", err)
	}
	if got := recArtRaw.(map[string]any)["content"].(string); got != originalText {
		t.Fatalf("recall(artifact://) 内容与原文不一致: gotLen=%d wantLen=%d", len(got), len(originalText))
	}

	// 3. 通过 recall(uri="msg://1") 核验消息热内联头尾摘要 + SpilledURI。
	recMsgRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "recall",
		json.RawMessage(`{"uri":"msg://1"}`))
	if err != nil {
		t.Fatalf("recall(msg://1) 失败: %v", err)
	}
	storedMsg := recMsgRaw.(map[string]any)["message"].(core.Message)
	if storedMsg.SpilledURI != spilledURI || len(storedMsg.Text) >= len(originalText) {
		t.Fatalf("存储消息应为裁剪后热内联摘要，实际 len=%d spilledURI=%q", len(storedMsg.Text), storedMsg.SpilledURI)
	}

	// 4. 通过 recall(query=...) 与 recall(uri="mem://...") 验证活记忆写入及自动 source_refs=[msg://1, ...]。
	recQueryRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "recall",
		json.RawMessage(`{"query":"4096B"}`))
	if err != nil {
		t.Fatalf("recall(query) 失败: %v", err)
	}
	entries := recQueryRaw.(map[string]any)["entries"].([]core.MemoryEntry)
	if len(entries) != 1 {
		t.Fatalf("recall(query) 应命中 1 条活记忆，实际 %d", len(entries))
	}
	if !slices.Contains(entries[0].SourceRefs, "msg://1") || !slices.Contains(entries[0].SourceRefs, spilledURI) {
		t.Fatalf("memory_note 应自动补齐 msg://1 与 spilledURI 溯源，实际 source_refs=%v", entries[0].SourceRefs)
	}

	recMemRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "recall",
		json.RawMessage(fmt.Sprintf(`{"uri":%q}`, memURI)))
	if err != nil {
		t.Fatalf("recall(mem://) 失败: %v", err)
	}
	if recMemRaw.(map[string]any)["memory"].(core.MemoryEntry).ID != entries[0].ID {
		t.Fatalf("recall(mem://) 返回条目不匹配")
	}

	// 5. 通过 recall(uri="guide://debate") 与 guide://pool 读取内嵌 L4 指南。
	for _, guide := range []string{"guide://debate", "guide://pool"} {
		recGuide, err := env.eng.InvokeTool(ctx, env.coordCall(), "recall",
			json.RawMessage(fmt.Sprintf(`{"uri":%q}`, guide)))
		if err != nil {
			t.Fatalf("recall(%s) 失败: %v", guide, err)
		}
		content := recGuide.(map[string]any)["content"].(string)
		if !strings.Contains(content, guide) {
			t.Fatalf("recall(%s) 返回正文异常: %q", guide, content)
		}
	}

	// 6. 路径穿越硬拒绝测试：相对 ../ 穿越、绝对越界路径、软链逃逸、目录全部必须报错。
	badPaths := []struct {
		name string
		path string
	}{
		{"相对路径穿越", "../forbidden-outside/secret.txt"},
		{"绝对路径越界", outsideSecret},
		{"符号链接逃逸", "escape-link"},
		{"传入目录", "logs"},
	}
	for _, tc := range badPaths {
		payload, _ := json.Marshal(map[string]any{
			"text":         "尝试读取非法附件",
			"attach_paths": []string{tc.path},
		})
		_, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", payload)
		if err == nil {
			t.Fatalf("attach_paths[%s=%q] 必须报错拒绝，却意外放行", tc.name, tc.path)
		}
	}
}

// TestAgentSpawnTasksForkDepthAndKill 验证 spawn/tasks[]/fork_from/worktree退化/verifier默认/Worker depth<2 与 kill 隔离边界。
func TestAgentSpawnTasksForkDepthAndKill(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{})
	ctx := context.Background()

	// 1. Coordinator 使用 tasks[] 批量派生分片组：自动命名 slice-1 / slice-2、继承配置、多作者默认 worktree、公开 Brief 上板。
	resRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "slice",
		"tasks": ["实现模块 A", "实现模块 B"],
		"brief": "跑通单测后回报"
	}`))
	if err != nil {
		t.Fatalf("tasks[] 批量 spawn 失败: %v", err)
	}
	agents := resRaw.(map[string]any)["agents"].([]map[string]any)
	if len(agents) != 2 {
		t.Fatalf("tasks[] 应派生 2 名成员，实际 %d", len(agents))
	}
	if agents[0]["name"] != "slice-1" || agents[1]["name"] != "slice-2" {
		t.Fatalf("分片命名应为 slice-1/slice-2，实际 %v / %v", agents[0]["name"], agents[1]["name"])
	}
	for _, a := range agents {
		if a["workspace"] != core.WorkspaceModeWorktree {
			t.Fatalf("多作者默认应使用 worktree，实际 %v", a["workspace"])
		}
		if a["harness"] != "claude" || a["model"] != "claude-sonnet-4" || a["effort"] != "medium" {
			t.Fatalf("省略参数应默认继承主控配置，实际 harness=%v model=%v effort=%v", a["harness"], a["model"], a["effort"])
		}
		if a["parent_name"] != "coordinator" || a["depth"] != 1 {
			t.Fatalf("Coordinator 派生 Worker 应为 parent=coordinator depth=1，实际 %v", a)
		}
	}

	// 2. Verifier 默认 inherit + read_only=true。
	verRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "verifier",
		"role": "verifier",
		"brief": "只审不改"
	}`))
	if err != nil {
		t.Fatalf("spawn verifier 失败: %v", err)
	}
	ver := verRaw.(map[string]any)["agents"].([]map[string]any)[0]
	if ver["workspace"] != core.WorkspaceModeInherit || ver["read_only"] != true {
		t.Fatalf("verifier 默认必须为 inherit + read_only=true，实际 %v", ver)
	}

	// 3. fork_from：同驱动 claude 诚实返 native_session；跨驱动 codex 诚实返 ground_truth_handoff。
	forkNativeRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "slice-fork-a",
		"fork_from": "slice-1",
		"brief": "同驱动原生分叉"
	}`))
	if err != nil {
		t.Fatalf("同驱动 fork_from 失败: %v", err)
	}
	forkNative := forkNativeRaw.(map[string]any)["agents"].([]map[string]any)[0]
	if forkNative["fork_mode"] != core.ForkModeNativeSession {
		t.Fatalf("claude 同驱动分叉应返回 native_session，实际 %v", forkNative["fork_mode"])
	}

	forkHandoffRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "slice-fork-b",
		"fork_from": "slice-1",
		"harness": "codex",
		"brief": "跨驱动交接分叉"
	}`))
	if err != nil {
		t.Fatalf("跨驱动 fork_from 失败: %v", err)
	}
	forkHandoff := forkHandoffRaw.(map[string]any)["agents"].([]map[string]any)[0]
	if forkHandoff["fork_mode"] != core.ForkModeGroundTruthHandoff {
		t.Fatalf("跨驱动 codex 分叉必须诚实退化返回 ground_truth_handoff，实际 %v", forkHandoff["fork_mode"])
	}

	// 4. Worker (depth=1) 可派生 Helper (depth=2)，但 Helper (depth=2) 严禁再派生 (depth=3 硬拦)。
	helperRaw, err := env.eng.InvokeTool(ctx, env.workerCall("slice-1"), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "helper-a",
		"brief": "协助排查单测"
	}`))
	if err != nil {
		t.Fatalf("Worker(depth=1) 派生 Helper 应成功，实际失败: %v", err)
	}
	helper := helperRaw.(map[string]any)["agents"].([]map[string]any)[0]
	if helper["parent_name"] != "slice-1" || helper["depth"] != 2 {
		t.Fatalf("Helper 应记录 parent_name=slice-1 depth=2，实际 %v", helper)
	}

	_, err = env.eng.InvokeTool(ctx, env.workerCall("helper-a"), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "sub-helper",
		"brief": "越界递归派生"
	}`))
	if !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("Helper(depth=2) 再次 spawn 必须返回 ErrUnauthorized 硬拦，实际 err=%v", err)
	}

	// 5. Worker 仅能 kill 自己派生的 Helper，严禁 kill 兄弟成员；kill 干净 worktree 自动清理，脏 worktree 保留现场。
	_, err = env.eng.InvokeTool(ctx, env.workerCall("slice-1"), "agent", json.RawMessage(`{
		"action": "kill",
		"name": "slice-2"
	}`))
	if !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("Worker 无权 kill 非自建成员 slice-2，实际 err=%v", err)
	}

	killHelperRaw, err := env.eng.InvokeTool(ctx, env.workerCall("slice-1"), "agent", json.RawMessage(`{
		"action": "kill",
		"name": "helper-a"
	}`))
	if err != nil {
		t.Fatalf("Worker kill 自建 Helper 失败: %v", err)
	}
	killHelper := killHelperRaw.(map[string]any)
	if killHelper["state"] != core.AgentStateKilled || killHelper["worktree_cleaned"] != true {
		t.Fatalf("kill 干净 worktree 应置 killed 且 worktree_cleaned=true，实际 %v", killHelper)
	}

	// 标记 slice-2 分支为脏 worktree，验证 Coordinator kill 后不丢失未提交现场。
	slice2Branch := agents[1]["worktree_branch"].(string)
	env.wt.mu.Lock()
	env.wt.dirtyBranch[slice2Branch] = true
	env.wt.mu.Unlock()
	killDirtyRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{
		"action": "kill",
		"name": "slice-2"
	}`))
	if err != nil {
		t.Fatalf("kill 脏 worktree 成员应安全保留现场而非失败，实际: %v", err)
	}
	killDirty := killDirtyRaw.(map[string]any)
	if killDirty["worktree_cleaned"] != false || killDirty["worktree_retained_reason"] == nil {
		t.Fatalf("脏 worktree 必须保留现场并给出原因，实际 %v", killDirty)
	}

	// 6. cancel / title / pool / status 校验。
	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{"action":"cancel","name":"slice-1"}`)); err != nil {
		t.Fatalf("cancel slice-1 失败: %v", err)
	}
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("slice-1"), "agent", json.RawMessage(`{"action":"title","name":"非法改名"}`)); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("Worker 不应被允许修改群标题，实际 err=%v", err)
	}
	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{"action":"title","name":"重构冲刺"}`)); err != nil {
		t.Fatalf("Coordinator 修改群标题失败: %v", err)
	}
	poolRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{"action":"pool"}`))
	if err != nil {
		t.Fatalf("agent(pool) 失败: %v", err)
	}
	nodes := poolRaw.(map[string]any)["nodes"].([]core.PoolNode)
	if len(nodes) != 1 || len(nodes[0].Harnesses) != 3 {
		t.Fatalf("agent(pool) 应返回本机 3 套异构驱动能力，实际 %+v", nodes)
	}

	statusRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{"action":"status"}`))
	if err != nil {
		t.Fatalf("agent(status) 失败: %v", err)
	}
	st := statusRaw.(map[string]any)
	if st["title"] != "重构冲刺" || st["head"].(int64) < 5 {
		t.Fatalf("agent(status) 标题或 head 异常: %v", st)
	}

	// 7. 非 Git 仓库下 worktree 自动优雅退回 inherit。
	nonGitEnv := newTestEnv(t, testEnvOpts{notGitRepo: true})
	fbRaw, err := nonGitEnv.eng.InvokeTool(ctx, nonGitEnv.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "plain-worker",
		"brief": "非 git 仓库工作"
	}`))
	if err != nil {
		t.Fatalf("非 Git 仓 spawn 应自动退回 inherit，实际报错: %v", err)
	}
	fb := fbRaw.(map[string]any)["agents"].([]map[string]any)[0]
	if fb["workspace"] != core.WorkspaceModeInherit || fb["workspace_fallback"] != "not_git_repo" {
		t.Fatalf("非 Git 仓应优雅退回 inherit 并标记 not_git_repo，实际 %v", fb)
	}

	// 8. n 份同构副本派生（自动命名 replica-1..replica-3）。
	repRaw, err := nonGitEnv.eng.InvokeTool(ctx, nonGitEnv.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "replica",
		"n": 3,
		"brief": "并发压测"
	}`))
	if err != nil {
		t.Fatalf("n=3 副本派生失败: %v", err)
	}
	reps := repRaw.(map[string]any)["agents"].([]map[string]any)
	if len(reps) != 3 || reps[0]["name"] != "replica-1" || reps[2]["name"] != "replica-3" {
		t.Fatalf("n=3 副本命名异常: %v", reps)
	}
}

// TestReadCursorAndWaitZeroPollHeartbeat 验证 read 截断权威 head、wait 零轮询唤醒与 quiet 心跳。
func TestReadCursorAndWaitZeroPollHeartbeat(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{waitTimeout: 60 * time.Millisecond})
	ctx := context.Background()

	// 写入 5 条消息，验证 limit=2 截断仍返回权威 head=5。
	for i := 1; i <= 5; i++ {
		_, err := env.eng.InvokeTool(ctx, env.coordCall(), "post",
			json.RawMessage(fmt.Sprintf(`{"text":"消息 #%d"}`, i)))
		if err != nil {
			t.Fatalf("发帖 #%d 失败: %v", i, err)
		}
	}

	readRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "read", json.RawMessage(`{"since":0,"limit":2}`))
	if err != nil {
		t.Fatalf("read 失败: %v", err)
	}
	rd := readRaw.(map[string]any)
	if rd["head"].(int64) != 5 || rd["truncated"] != true || len(rd["messages"].([]core.Message)) != 2 {
		t.Fatalf("截断读板必须返回 2 条消息 + truncated=true + 权威 head=5，实际 %v", rd)
	}

	// 短超时无新消息返回 status:"quiet" + 权威 head，绝不报错。
	quietRaw, err := env.eng.InvokeTool(ctx, env.workerCall("w1"), "wait", json.RawMessage(`{"since":5}`))
	if err != nil {
		t.Fatalf("wait 心跳超时绝不能报错，实际 err=%v", err)
	}
	quiet := quietRaw.(map[string]any)
	if quiet["status"] != "quiet" || quiet["head"].(int64) != 5 {
		t.Fatalf("wait 超时应返回 quiet + head=5，实际 %v", quiet)
	}

	// 零轮询即时唤醒：w1 阻塞等待，Coordinator 发帖 @w1 后毫秒级唤醒。
	waitDone := make(chan map[string]any, 1)
	waitErr := make(chan error, 1)
	go func() {
		raw, err := env.eng.InvokeTool(ctx, env.workerCall("w1"), "wait", json.RawMessage(`{"since":5}`))
		if err != nil {
			waitErr <- err
			return
		}
		waitDone <- raw.(map[string]any)
	}()

	time.Sleep(15 * time.Millisecond)
	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", json.RawMessage(`{"text":"@w1 请立即接手"}`)); err != nil {
		t.Fatalf("发送唤醒消息失败: %v", err)
	}

	select {
	case err := <-waitErr:
		t.Fatalf("wait 意外失败: %v", err)
	case woken := <-waitDone:
		if woken["status"] != "events" || woken["head"].(int64) != 6 {
			t.Fatalf("wait 应返回 events + head=6，实际 %v", woken)
		}
		msgs := woken["messages"].([]core.Message)
		if len(msgs) != 1 || msgs[0].Seq != 6 {
			t.Fatalf("唤醒消息应为 seq=6，实际 %+v", msgs)
		}
	case <-time.After(time.Second):
		t.Fatal("wait 未能在 @w1 发布后即时唤醒")
	}
}

// TestAsyncDebateBlindIsolationRevealAndTimeout 验证异步 debate <1s 返回、盲评私有隔离、原子齐揭落 artifact:// 与自动 @coordinator 唤醒。
func TestAsyncDebateBlindIsolationRevealAndTimeout(t *testing.T) {
	t.Run("两轮盲评严格隔离与原子齐揭唤醒", func(t *testing.T) {
		releaseB := make(chan struct{})
		aRound1Done := make(chan struct{})

		var mu sync.Mutex
		round1PrevSaw := make(map[string]string)
		round2PrevSaw := make(map[string]string)

		runner := func(ctx context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
			if req.Round == 1 {
				mu.Lock()
				round1PrevSaw[req.Participant.Name] = req.PreviousSummary
				mu.Unlock()
				if req.Participant.Name == "claude" {
					close(aRound1Done)
					return mcp.DebateParticipantResult{Position: "SECRET-ALPHA: 推荐本地 SQLite WAL 单写"}, nil
				}
				select {
				case <-releaseB:
				case <-ctx.Done():
					return mcp.DebateParticipantResult{}, ctx.Err()
				}
				return mcp.DebateParticipantResult{Position: "SECRET-BETA: 推荐保留可插拔接口支持远端"}, nil
			}

			// 第 2 轮应已原子齐揭第 1 轮全部立场。
			mu.Lock()
			round2PrevSaw[req.Participant.Name] = req.PreviousSummary
			mu.Unlock()
			return mcp.DebateParticipantResult{
				Position: fmt.Sprintf("Round2(%s): 综合双方意见形成折中方案", req.Participant.Name),
			}, nil
		}

		env := newTestEnv(t, testEnvOpts{
			waitTimeout:        2 * time.Second,
			debateRoundTimeout: 2 * time.Second,
			debateRunner:       runner,
		})
		ctx := context.Background()

		// 1. 异步调用 debate 必须在 <1s 内立即返回 running。
		start := time.Now()
		debRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "debate", json.RawMessage(`{
			"topic": "存储引擎选型",
			"participants": ["claude:sonnet", "codex:gpt-5.4"],
			"blind": true,
			"rounds": 2
		}`))
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("调用 debate 失败: %v", err)
		}
		if elapsed >= time.Second {
			t.Fatalf("异步 debate 必须在 <1s 内返回，实际耗时 %v", elapsed)
		}
		debRes := debRaw.(map[string]any)
		debateID := debRes["debate_id"].(string)
		if debRes["status"] != core.DebateStatusRunning || !strings.HasPrefix(debRes["channel"].(string), "#debate-") {
			t.Fatalf("debate 初始返回应为 running + channel，实际 %v", debRes)
		}

		// 等待 claude 先完成 Round 1，验证此时 B 尚未放行，主群板绝无任何提前泄露。
		<-aRound1Done
		rdBefore, _ := env.eng.InvokeTool(ctx, env.coordCall(), "read", json.RawMessage(`{"since":0}`))
		for _, m := range rdBefore.(map[string]any)["messages"].([]core.Message) {
			if strings.Contains(m.Text, "SECRET-ALPHA") {
				t.Fatalf("盲评未齐交前主群板提前泄露了立场: %s", m.Text)
			}
		}

		// Coordinator 挂起 wait 等待辩论自动唤醒。
		wakeCh := make(chan map[string]any, 1)
		errCh := make(chan error, 1)
		go func() {
			raw, err := env.eng.InvokeTool(ctx, env.coordCall(), "wait", json.RawMessage(`{"since":0}`))
			if err != nil {
				errCh <- err
				return
			}
			wakeCh <- raw.(map[string]any)
		}()

		// 放行 B，触发第 1 轮原子齐揭 -> 第 2 轮互辩 -> 完结落柜 + 唤醒 @coordinator。
		close(releaseB)

		var woken map[string]any
		select {
		case err := <-errCh:
			t.Fatalf("Coordinator wait 失败: %v", err)
		case woken = <-wakeCh:
		case <-time.After(3 * time.Second):
			t.Fatal("debate 完结后未自动唤醒 @coordinator")
		}

		msgs := woken["messages"].([]core.Message)
		if len(msgs) == 0 {
			t.Fatal("唤醒结果不应为空")
		}
		last := msgs[len(msgs)-1]
		wantTag := fmt.Sprintf("[debate:%s done]", debateID)
		if !strings.Contains(last.Text, "@coordinator") || !strings.Contains(last.Text, wantTag) {
			t.Fatalf("系统汇总帖格式不符合预期，got=%q", last.Text)
		}
		if len(last.Refs) == 0 || !strings.HasPrefix(last.Refs[0], "artifact://") {
			t.Fatalf("系统汇总帖必须附带 artifact:// 完整立场指针，got refs=%v", last.Refs)
		}

		// 核验 Round 1 严格盲评隔离，Round 2 双方均看见 Round 1 原子齐揭结果。
		mu.Lock()
		if round1PrevSaw["claude"] != "" || round1PrevSaw["codex"] != "" {
			t.Fatalf("Round 1 盲评参评者不应看到他人立场: %+v", round1PrevSaw)
		}
		for _, name := range []string{"claude", "codex"} {
			if !strings.Contains(round2PrevSaw[name], "SECRET-ALPHA") || !strings.Contains(round2PrevSaw[name], "SECRET-BETA") {
				t.Fatalf("Round 2 参评者 %s 应看到 Round 1 原子齐揭的双方立场，实际: %q", name, round2PrevSaw[name])
			}
		}
		mu.Unlock()

		// 核验 recall(artifact://) 包含完整立场记录。
		artRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "recall",
			json.RawMessage(fmt.Sprintf(`{"uri":%q}`, last.Refs[0])))
		if err != nil {
			t.Fatalf("recall 辩论完整立场失败: %v", err)
		}
		transcript := artRaw.(map[string]any)["content"].(string)
		if !strings.Contains(transcript, "SECRET-ALPHA") || !strings.Contains(transcript, "SECRET-BETA") || !strings.Contains(transcript, "Round2(codex)") {
			t.Fatalf("辩论 artifact 内容不完整:\n%s", transcript)
		}
	})

	t.Run("单轮超时仍按齐揭语义收口并通知主控", func(t *testing.T) {
		runner := func(ctx context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
			if req.Participant.Name == "fast" {
				return mcp.DebateParticipantResult{Position: "快速参评立场"}, nil
			}
			<-ctx.Done()
			return mcp.DebateParticipantResult{}, ctx.Err()
		}
		env := newTestEnv(t, testEnvOpts{
			waitTimeout:        2 * time.Second,
			debateRoundTimeout: 60 * time.Millisecond,
			debateRunner:       runner,
		})
		ctx := context.Background()

		_, err := env.eng.InvokeTool(ctx, env.coordCall(), "debate", json.RawMessage(`{
			"topic": "超时兜底验证",
			"participants": ["fast", "slow"],
			"blind": true,
			"rounds": 1
		}`))
		if err != nil {
			t.Fatalf("发起超时测试 debate 失败: %v", err)
		}
		wokenRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "wait", json.RawMessage(`{"since":0}`))
		if err != nil {
			t.Fatalf("等待超时收口通知失败: %v", err)
		}
		woken := wokenRaw.(map[string]any)
		if woken["status"] != "events" {
			t.Fatalf("单轮超时后必须收口并唤醒主控，实际 %v", woken)
		}
		msg := woken["messages"].([]core.Message)[0]
		if !strings.Contains(msg.Text, "齐揭 1/2（超时 1）") {
			t.Fatalf("汇总帖应如实报告 1/2 超时 1，实际: %s", msg.Text)
		}
	})
}

// TestVerdictArbiterOnlyAndValidation 验证 verdict 仅 Arbiter 可调、校验规则与回调触发。
func TestVerdictArbiterOnlyAndValidation(t *testing.T) {
	var received core.ArbiterVerdict
	called := false
	env := newTestEnv(t, testEnvOpts{
		verdictHandler: func(_ context.Context, _ mcp.CallContext, v core.ArbiterVerdict) error {
			called = true
			received = v
			return nil
		},
	})
	ctx := context.Background()

	// 非 Arbiter 严禁调用 verdict。
	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "verdict", json.RawMessage(`{"decision":"continue","reason":"ok"}`)); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("Coordinator 不得调用 verdict，实际 err=%v", err)
	}
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("w1"), "verdict", json.RawMessage(`{"decision":"continue","reason":"ok"}`)); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("Worker 不得调用 verdict，实际 err=%v", err)
	}

	// 缺少必填字段必须被 ArbiterVerdict.Validate() 拦截。
	if _, err := env.eng.InvokeTool(ctx, env.arbiterCall(), "verdict", json.RawMessage(`{"decision":"replace_with_ground_truth","reason":"陷入死循环"}`)); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("缺少 ground_truth_brief 必须报 ErrInvalidArgument，实际 err=%v", err)
	}

	// 合法裁决触发 VerdictHandler，且 replace_with_ground_truth 默认 replace_base="snapshot"。
	resRaw, err := env.eng.InvokeTool(ctx, env.arbiterCall(), "verdict", json.RawMessage(`{
		"decision": "replace_with_ground_truth",
		"reason": "同一编译错误连撞 4 次且出现编辑回滚震荡",
		"ground_truth_brief": "目标：修复 parser；当前快照见 artifact://abc"
	}`))
	if err != nil {
		t.Fatalf("合法 Arbiter verdict 失败: %v", err)
	}
	if !called || received.Decision != core.ArbiterDecisionReplaceWithGroundTruth || received.ReplaceBase != core.ReplaceBaseSnapshot {
		t.Fatalf("VerdictHandler 未收到预期裁决: called=%v verdict=%+v", called, received)
	}
	if resRaw.(map[string]any)["accepted"] != true {
		t.Fatalf("verdict 返回应包含 accepted=true，实际 %v", resRaw)
	}
}

// TestChannelsDMsAndNervAttachLifecycle 验证频道/私聊投递、seqs/tail 读板以及 nerv(attach/status)。
func TestChannelsDMsAndNervAttachLifecycle(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{waitTimeout: 500 * time.Millisecond})
	ctx := context.Background()
	_ = env.store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-alice", SwarmID: env.swarmID, Name: "alice", Role: core.AgentRoleWorker, State: core.AgentStateWaiting,
	})

	// 发送频道帖与私聊帖。
	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", json.RawMessage(`{"text":"后端架构同步","to":"#backend"}`)); err != nil {
		t.Fatalf("频道发帖失败: %v", err)
	}
	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", json.RawMessage(`{"text":"私下确认接口","to":"dm:alice"}`)); err != nil {
		t.Fatalf("私聊发帖失败: %v", err)
	}

	// 按频道与 seqs/tail 读取。
	chRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "read", json.RawMessage(`{"channel":"#backend"}`))
	if err != nil {
		t.Fatalf("按频道读板失败: %v", err)
	}
	chMsgs := chRaw.(map[string]any)["messages"].([]core.Message)
	if len(chMsgs) != 1 || chMsgs[0].Channel != "#backend" {
		t.Fatalf("#backend 频道应返回 1 条消息，实际 %+v", chMsgs)
	}

	tailRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "read", json.RawMessage(`{"tail":1}`))
	if err != nil {
		t.Fatalf("tail 读板失败: %v", err)
	}
	tailMsgs := tailRaw.(map[string]any)["messages"].([]core.Message)
	if len(tailMsgs) != 1 || tailMsgs[0].Channel != "dm:alice:coordinator" {
		t.Fatalf("tail=1 应返回最新规范私聊消息 dm:alice:coordinator，实际 %+v", tailMsgs)
	}

	// alice 调用 wait(since=0) 应被 dm:alice 即时唤醒。
	dmWakeRaw, err := env.eng.InvokeTool(ctx, env.workerCall("alice"), "wait", json.RawMessage(`{"since":0}`))
	if err != nil {
		t.Fatalf("alice wait 私聊唤醒失败: %v", err)
	}
	dmWake := dmWakeRaw.(map[string]any)
	if dmWake["status"] != "events" || len(dmWake["messages"].([]core.Message)) != 1 {
		t.Fatalf("dm:alice 必须唤醒 alice，实际 %v", dmWake)
	}

	// nerv(attach) 与 nerv(status)。
	attRaw, err := env.eng.InvokeTool(ctx, mcp.CallContext{Role: mcp.RolePreSwarm}, "nerv",
		json.RawMessage(fmt.Sprintf(`{"action":"attach","work_dir":%q}`, env.workDir)))
	if err != nil {
		t.Fatalf("nerv(attach) 失败: %v", err)
	}
	if attRaw.(map[string]any)["swarm_id"] != env.swarmID {
		t.Fatalf("nerv(attach) 应命中当前活跃蜂群 %s，实际 %v", env.swarmID, attRaw)
	}

	stRaw, err := env.eng.InvokeTool(ctx, mcp.CallContext{Role: mcp.RolePreSwarm}, "nerv", json.RawMessage(`{"action":"status"}`))
	if err != nil {
		t.Fatalf("nerv(status) 失败: %v", err)
	}
	if len(stRaw.(map[string]any)["swarms"].([]core.SwarmInfo)) != 1 {
		t.Fatalf("nerv(status) 应列出 1 个蜂群，实际 %v", stRaw)
	}
}

type failingArtifactStore struct {
	*memStore
	putErr error
}

func (s *failingArtifactStore) PutArtifact(_ context.Context, _ core.Artifact) (core.Artifact, error) {
	return core.Artifact{}, s.putErr
}

type singleTurnCheckRunner struct {
	*fakeRunner
	mu       sync.Mutex
	sentTurn map[string]int
	eventChs map[string]chan core.RunnerEvent
}

func newSingleTurnCheckRunner() *singleTurnCheckRunner {
	return &singleTurnCheckRunner{
		fakeRunner: newFakeRunner(),
		sentTurn:   make(map[string]int),
		eventChs:   make(map[string]chan core.RunnerEvent),
	}
}

func (r *singleTurnCheckRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	h, err := r.fakeRunner.Spawn(ctx, req)
	if err != nil {
		return h, err
	}
	r.mu.Lock()
	r.eventChs[h.AgentID] = make(chan core.RunnerEvent, 4)
	r.mu.Unlock()
	return h, nil
}

func (r *singleTurnCheckRunner) Events(_ context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	r.mu.Lock()
	ch := r.eventChs[handle.AgentID]
	r.mu.Unlock()
	return ch, nil
}

func (r *singleTurnCheckRunner) SendTurn(_ context.Context, handle core.SessionHandle, _ core.TurnRequest) (string, error) {
	r.mu.Lock()
	r.sentTurn[handle.AgentID]++
	ch := r.eventChs[handle.AgentID]
	r.mu.Unlock()
	ch <- core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: "turn-once", Text: "stance-" + handle.Harness}
	ch <- core.RunnerEvent{Kind: core.RunnerEventTurnDone, TurnID: "turn-once"}
	return "turn-once", nil
}

// TestAttachSizeLimitDebateSingleTurnAndPutArtifactError 验证附件大小硬上限、
// runDebateViaCoreRunner 单回合不重复提交以及 PutArtifact 失败显式上抛绝不吞错。
func TestAttachSizeLimitDebateSingleTurnAndPutArtifactError(t *testing.T) {
	t.Run("attach_paths 超出单文件上限直接拒绝", func(t *testing.T) {
		workDir := t.TempDir()
		bigFile := filepath.Join(workDir, "oversize.bin")
		if err := os.WriteFile(bigFile, []byte(strings.Repeat("a", 256)), 0o600); err != nil {
			t.Fatalf("写入超限测试文件失败: %v", err)
		}
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          newMemStore(),
			Runner:         newFakeRunner(),
			DefaultWorkDir: workDir,
			MaxAttachBytes: 128,
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		startRes, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RolePreSwarm, WorkDir: workDir}, "nerv", json.RawMessage(`{"action":"start"}`))
		if err != nil {
			t.Fatalf("启动蜂群失败: %v", err)
		}
		swarmID := startRes.(map[string]any)["swarm_id"].(string)

		_, err = eng.InvokeTool(context.Background(), mcp.CallContext{
			SwarmID: swarmID, AgentName: "w1", Role: mcp.RoleWorker, WorkDir: workDir,
		}, "post", json.RawMessage(`{"text":"尝试挂载超大文件","attach_paths":["oversize.bin"]}`))
		if !errors.Is(err, core.ErrInvalidArgument) || !strings.Contains(err.Error(), "超过上限") {
			t.Fatalf("超限附件必须返回 ErrInvalidArgument，实际: %v", err)
		}
	})

	t.Run("runDebateViaCoreRunner 不在 Spawn 填 InitialPrompt 仅提交单回合", func(t *testing.T) {
		workDir := t.TempDir()
		runner := newSingleTurnCheckRunner()
		store := newMemStore()
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Runner:         runner,
			DefaultWorkDir: workDir,
			WaitTimeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		startRes, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RolePreSwarm, WorkDir: workDir}, "nerv", json.RawMessage(`{"action":"start"}`))
		if err != nil {
			t.Fatalf("启动蜂群失败: %v", err)
		}
		swarmID := startRes.(map[string]any)["swarm_id"].(string)

		debRaw, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator,
		}, "debate", json.RawMessage(`{"topic":"单回合核验","participants":["claude","codex"]}`))
		if err != nil {
			t.Fatalf("发起 debate 失败: %v", err)
		}
		debateID := debRaw.(map[string]any)["debate_id"].(string)

		waitRaw, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator,
		}, "wait", json.RawMessage(`{"since":0}`))
		if err != nil || waitRaw.(map[string]any)["status"] != "events" {
			t.Fatalf("等待辩论齐揭唤醒失败: res=%v err=%v", waitRaw, err)
		}

		deb, err := store.GetDebate(context.Background(), debateID)
		if err != nil || deb.Status != core.DebateStatusDone {
			t.Fatalf("期望辩论状态 done，实际: deb=%+v err=%v", deb, err)
		}
		runner.fakeRunner.mu.Lock()
		for _, sp := range runner.fakeRunner.spawned {
			if sp.InitialPrompt != "" {
				t.Fatalf("runDebateViaCoreRunner 不应在 Spawn 重复填 InitialPrompt，收到: %q", sp.InitialPrompt)
			}
		}
		runner.fakeRunner.mu.Unlock()
		runner.mu.Lock()
		for id, cnt := range runner.sentTurn {
			if cnt != 1 {
				t.Fatalf("参评者 %s 应仅提交 1 个回合，实际 %d", id, cnt)
			}
		}
		runner.mu.Unlock()
	})

	t.Run("debate 写入对象柜失败时标记 failed 且绝不吞错或伪造 artifact URI", func(t *testing.T) {
		workDir := t.TempDir()
		store := &failingArtifactStore{memStore: newMemStore(), putErr: errors.New("模拟磁盘已满")}
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Runner:         newFakeRunner(),
			DefaultWorkDir: workDir,
			WaitTimeout:    2 * time.Second,
			DebateRunner: func(_ context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
				return mcp.DebateParticipantResult{Position: "立场-" + req.Participant.Name}, nil
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		startRes, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RolePreSwarm, WorkDir: workDir}, "nerv", json.RawMessage(`{"action":"start"}`))
		if err != nil {
			t.Fatalf("启动蜂群失败: %v", err)
		}
		swarmID := startRes.(map[string]any)["swarm_id"].(string)

		debRaw, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator,
		}, "debate", json.RawMessage(`{"topic":"写盘失败校验","participants":["claude","codex"]}`))
		if err != nil {
			t.Fatalf("发起 debate 失败: %v", err)
		}
		debateID := debRaw.(map[string]any)["debate_id"].(string)

		waitRaw, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator,
		}, "wait", json.RawMessage(`{"since":0}`))
		if err != nil || waitRaw.(map[string]any)["status"] != "events" {
			t.Fatalf("写盘失败后仍应唤醒 coordinator 汇报失败: res=%v err=%v", waitRaw, err)
		}

		deb, err := store.GetDebate(context.Background(), debateID)
		if err != nil {
			t.Fatalf("查询辩论失败: %v", err)
		}
		if deb.Status != core.DebateStatusFailed || deb.ResultURI != "" || !strings.Contains(deb.Summary, "模拟磁盘已满") {
			t.Fatalf("PutArtifact 失败必须标记 failed、清空 ResultURI 并暴露根因，实际: %+v", deb)
		}
		msgs := waitRaw.(map[string]any)["messages"].([]core.Message)
		if len(msgs) != 1 || len(msgs[0].Refs) != 0 || !strings.Contains(msgs[0].Text, fmt.Sprintf("[debate:%s failed]", debateID)) {
			t.Fatalf("失败通知消息不应伪造 artifact 引用，实际: %+v", msgs)
		}
	})
}

// TestEngineIsWaitingLifecycleAndConcurrency 验证 P0-3 原语 Engine.IsWaiting 在阻塞/唤醒/超时/取消与并发重入下的精确状态。
func TestEngineIsWaitingLifecycleAndConcurrency(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{waitTimeout: 120 * time.Millisecond})
	ctx := context.Background()

	if env.eng.IsWaiting(env.swarmID, "w1") {
		t.Fatal("未调用 wait 前 IsWaiting 必须为 false")
	}

	// 1. 正常阻塞 -> 唤醒退出。
	w1Done := make(chan error, 1)
	go func() {
		_, err := env.eng.InvokeTool(ctx, env.workerCall("w1"), "wait", json.RawMessage(`{"since":0}`))
		w1Done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for !env.eng.IsWaiting(env.swarmID, "w1") && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !env.eng.IsWaiting(env.swarmID, "W1") {
		t.Fatal("wait 阻塞期间 IsWaiting（不区分大小写）必须为 true")
	}
	if env.eng.IsWaiting(env.swarmID, "w2") || env.eng.IsWaiting("other-swarm", "w1") {
		t.Fatal("其他成员或其他蜂群的 IsWaiting 必须保持 false")
	}

	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", json.RawMessage(`{"text":"@w1 立即唤醒"}`)); err != nil {
		t.Fatalf("发帖唤醒 w1 失败: %v", err)
	}
	if err := <-w1Done; err != nil {
		t.Fatalf("w1 wait 失败: %v", err)
	}
	if env.eng.IsWaiting(env.swarmID, "w1") {
		t.Fatal("wait 被唤醒退出后 IsWaiting 必须归零为 false")
	}

	// 2. quiet 心跳超时退出后自动递减归零。
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("w-timeout"), "wait", json.RawMessage(`{"since":1}`)); err != nil {
		t.Fatalf("quiet 超时不应报错: %v", err)
	}
	if env.eng.IsWaiting(env.swarmID, "w-timeout") {
		t.Fatal("wait 超时退出后 IsWaiting 必须为 false")
	}

	// 3. 并发重叠 wait 与 context 取消：仅当全部等待者退出后 IsWaiting 才回到 false。
	ctxA, cancelA := context.WithCancel(ctx)
	ctxB, cancelB := context.WithCancel(ctx)
	doneA := make(chan struct{})
	doneB := make(chan struct{})
	go func() {
		defer close(doneA)
		_, _ = env.eng.InvokeTool(ctxA, env.workerCall("w-multi"), "wait", json.RawMessage(`{"since":1}`))
	}()
	go func() {
		defer close(doneB)
		_, _ = env.eng.InvokeTool(ctxB, env.workerCall("w-multi"), "wait", json.RawMessage(`{"since":1}`))
	}()
	time.Sleep(25 * time.Millisecond)
	if !env.eng.IsWaiting(env.swarmID, "w-multi") {
		t.Fatal("双并发 wait 阻塞期间 IsWaiting 必须为 true")
	}
	cancelA()
	<-doneA
	if !env.eng.IsWaiting(env.swarmID, "w-multi") {
		t.Fatal("仅退出 1 个并发 wait 时另一个仍在阻塞，IsWaiting 仍应为 true")
	}
	cancelB()
	<-doneB
	if env.eng.IsWaiting(env.swarmID, "w-multi") {
		t.Fatal("全部并发 wait 退出后 IsWaiting 必须归零为 false")
	}
}

// TestDebateHeterogeneousFamilyDeduplication 验证 P1-1b 异构模型家族去重选型，
// 过滤通用别名 acp 与未配置二进制的 sdk，杜绝把 acp + antigravity 误判为异构双模型。
func TestDebateHeterogeneousFamilyDeduplication(t *testing.T) {
	newPoolEnv := func(caps []core.HarnessCapability) *testEnv {
		t.Helper()
		env := newTestEnv(t, testEnvOpts{
			debateRunner: func(_ context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
				return mcp.DebateParticipantResult{Position: "ok-" + req.Participant.Harness}, nil
			},
		})
		env.runner.capabilities = caps
		return env
	}

	t.Run("全量池优先选 claude/codex/antigravity 并过滤 acp 与未配置 sdk", func(t *testing.T) {
		env := newPoolEnv([]core.HarnessCapability{
			{Name: "acp", Available: true, Binary: "/usr/local/bin/agy"},
			{Name: "antigravity", Available: true, Binary: "/usr/local/bin/agy"},
			{Name: "claude", Available: true, Binary: "/usr/local/bin/claude"},
			{Name: "codex", Available: true, Binary: "/usr/local/bin/codex"},
			{Name: "opencode", Available: true, Binary: "/usr/local/bin/opencode"},
			{Name: "sdk", Available: true, Binary: "nerv-sdk-worker"},
		})
		raw, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "debate", json.RawMessage(`{"topic":"异构去重验证"}`))
		if err != nil {
			t.Fatalf("发起 debate 失败: %v", err)
		}
		parts := raw.(map[string]any)["participants"].([]core.DebateParticipant)
		got := make([]string, len(parts))
		for i, p := range parts {
			got[i] = p.Harness
		}
		want := []string{"claude", "codex", "antigravity"}
		if !slices.Equal(got, want) {
			t.Fatalf("自动异构选型不匹配: got=%v want=%v", got, want)
		}
	})

	t.Run("仅含 acp+antigravity+claude+sdk 时绝不混入 acp 或未配置 sdk", func(t *testing.T) {
		env := newPoolEnv([]core.HarnessCapability{
			{Name: "acp", Available: true, Binary: "agy"},
			{Name: "antigravity", Available: true, Binary: "agy"},
			{Name: "claude", Available: true},
			{Name: "sdk", Available: true, Binary: ""},
		})
		raw, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "debate", json.RawMessage(`{"topic":"双家族验证"}`))
		if err != nil {
			t.Fatalf("发起 debate 失败: %v", err)
		}
		parts := raw.(map[string]any)["participants"].([]core.DebateParticipant)
		got := make([]string, len(parts))
		for i, p := range parts {
			got[i] = p.Harness
		}
		want := []string{"claude", "antigravity"}
		if !slices.Equal(got, want) {
			t.Fatalf("应仅选 claude + antigravity，绝不包含 acp/sdk: got=%v want=%v", got, want)
		}
	})

	t.Run("仅单一真实家族 antigravity+acp+sdk 时绝不把 acp+antigravity 当异构双模型", func(t *testing.T) {
		env := newPoolEnv([]core.HarnessCapability{
			{Name: "acp", Available: true, Binary: "agy"},
			{Name: "antigravity", Available: true, Binary: "agy"},
			{Name: "sdk", Available: true, Binary: "nerv-sdk-worker"},
		})
		raw, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "debate", json.RawMessage(`{"topic":"单家族防伪异构"}`))
		if err != nil {
			t.Fatalf("发起 debate 失败: %v", err)
		}
		parts := raw.(map[string]any)["participants"].([]core.DebateParticipant)
		if len(parts) != 2 || parts[0].Harness != "antigravity" || parts[1].Harness != "antigravity" {
			t.Fatalf("单真实家族应退化为双 critic(antigravity)，严禁拉 acp/sdk 凑数，实际: %+v", parts)
		}
	})

	t.Run("显式配置真实二进制的 sdk 可参与异构选型且仍过滤 acp", func(t *testing.T) {
		env := newPoolEnv([]core.HarnessCapability{
			{Name: "acp", Available: true, Binary: "agy"},
			{Name: "antigravity", Available: true, Binary: "agy"},
			{Name: "sdk", Available: true, Binary: "/opt/nerv/custom-sdk-worker"},
		})
		raw, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "debate", json.RawMessage(`{"topic":"已配置 sdk 参评"}`))
		if err != nil {
			t.Fatalf("发起 debate 失败: %v", err)
		}
		parts := raw.(map[string]any)["participants"].([]core.DebateParticipant)
		got := make([]string, len(parts))
		for i, p := range parts {
			got[i] = p.Harness
		}
		want := []string{"antigravity", "sdk"}
		if !slices.Equal(got, want) {
			t.Fatalf("已配置二进制的 sdk 应与 antigravity 组成双参评，实际: got=%v want=%v", got, want)
		}
	})

	t.Run("无任何其他真实驱动时才允许兜底使用 acp", func(t *testing.T) {
		env := newPoolEnv([]core.HarnessCapability{
			{Name: "acp", Available: true, Binary: "agy"},
		})
		raw, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "debate", json.RawMessage(`{"topic":"仅 acp 兜底"}`))
		if err != nil {
			t.Fatalf("发起 debate 失败: %v", err)
		}
		parts := raw.(map[string]any)["participants"].([]core.DebateParticipant)
		if len(parts) != 2 || parts[0].Harness != "acp" || parts[1].Harness != "acp" {
			t.Fatalf("无真实驱动时应兜底回退至 acp，实际: %+v", parts)
		}
	})
}
