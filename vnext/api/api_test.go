package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// memStore 是仅依赖 Go 标准库与 vnext/core 的并发安全内存 core.Store 测试替身。
type memStore struct {
	mu             sync.RWMutex
	swarms         map[string]core.SwarmInfo
	swarmOrder     []string
	agents         map[string]map[string]core.AgentInfo
	debates        map[string]map[string]core.Debate
	messages       map[string][]core.Message
	artifacts      map[string]core.Artifact
	memories       []core.MemoryEntry
	arbiterRecords []core.ArbiterRecord
	escalations    []core.ArbiterEscalation
	rooms          map[string]core.Room
	roomMessages   map[string][]core.RoomMessage
	forumThreads   map[string]core.ForumThread
	forumReplies   map[string][]core.ForumReply
	readPageLimit  int // 非零时在 ReadMessages 中人为按页截断，用于测试分页游标补发
	lastActor      core.Actor
	hasLastActor   bool
}

var _ core.Store = (*memStore)(nil)

func newMemStore() *memStore {
	return &memStore{
		swarms:       make(map[string]core.SwarmInfo),
		agents:       make(map[string]map[string]core.AgentInfo),
		debates:      make(map[string]map[string]core.Debate),
		messages:     make(map[string][]core.Message),
		artifacts:    make(map[string]core.Artifact),
		rooms:        make(map[string]core.Room),
		roomMessages: make(map[string][]core.RoomMessage),
		forumThreads: make(map[string]core.ForumThread),
		forumReplies: make(map[string][]core.ForumReply),
	}
}

func (s *memStore) recordActor(ctx context.Context) {
	if actor, ok := core.ActorFromContext(ctx); ok {
		s.lastActor = actor
		s.hasLastActor = true
	}
}

func (s *memStore) AppendMessage(ctx context.Context, msg core.Message) (core.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	list := s.messages[msg.SwarmID]
	msg.Seq = int64(len(list) + 1)
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}
	s.messages[msg.SwarmID] = append(list, msg)
	return msg, nil
}

func (s *memStore) ReadMessages(ctx context.Context, q core.ReadMessagesQuery) (core.ReadMessagesResult, error) {
	s.mu.Lock()
	s.recordActor(ctx)
	all := append([]core.Message(nil), s.messages[q.SwarmID]...)
	pageLimit := s.readPageLimit
	s.mu.Unlock()

	head := int64(len(all))
	if head == 0 {
		return core.ReadMessagesResult{Head: 0}, nil
	}

	var filtered []core.Message
	for _, m := range all {
		if q.Channel != "" && m.Channel != q.Channel {
			continue
		}
		if q.Since > 0 && m.Seq <= q.Since {
			continue
		}
		if len(q.Seqs) > 0 && !slices.Contains(q.Seqs, m.Seq) {
			continue
		}
		filtered = append(filtered, m)
	}

	truncated := false
	if q.Tail > 0 {
		capLimit := q.Tail
		if q.Limit > 0 && q.Limit < capLimit {
			capLimit = q.Limit
		}
		if len(filtered) > capLimit {
			truncated = true
			filtered = filtered[len(filtered)-capLimit:]
		}
	} else {
		capLimit := q.Limit
		if capLimit == 0 && pageLimit > 0 {
			capLimit = pageLimit
		}
		if capLimit > 0 && len(filtered) > capLimit {
			truncated = true
			filtered = filtered[:capLimit]
		}
	}

	return core.ReadMessagesResult{
		Messages:  filtered,
		Head:      head,
		Truncated: truncated,
	}, nil
}

func (s *memStore) HeadSeq(_ context.Context, swarmID string) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return int64(len(s.messages[swarmID])), nil
}

func (s *memStore) PutArtifact(ctx context.Context, art core.Artifact) (core.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	sum := sha256.Sum256(art.Data)
	shaHex := hex.EncodeToString(sum[:])
	art.SHA256 = shaHex
	art.URI = core.ArtifactURI(shaHex)
	art.Size = int64(len(art.Data))
	art.Data = append([]byte(nil), art.Data...)
	if art.CreatedAt.IsZero() {
		art.CreatedAt = time.Now().UTC()
	}
	s.artifacts[shaHex] = art
	return art, nil
}

func (s *memStore) GetArtifact(ctx context.Context, sha256OrURI string) (core.Artifact, error) {
	shaHex, err := core.ParseArtifactURI(sha256OrURI)
	if err != nil {
		return core.Artifact{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	art, ok := s.artifacts[shaHex]
	if !ok {
		return core.Artifact{}, fmt.Errorf("%w: artifact %s", core.ErrNotFound, shaHex)
	}
	art.Data = append([]byte(nil), art.Data...)
	return art, nil
}

func (s *memStore) AddMemory(ctx context.Context, entry core.MemoryEntry) (core.MemoryEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	if entry.ID == "" {
		entry.ID = fmt.Sprintf("mem-%d", len(s.memories)+1)
	}
	if entry.URI == "" {
		entry.URI = core.MemoryURI(entry.ID)
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	}
	s.memories = append(s.memories, entry)
	return entry, nil
}

func (s *memStore) SearchMemory(ctx context.Context, projectID, query string, limit int) ([]core.MemoryEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	qLower := strings.ToLower(strings.TrimSpace(query))
	var out []core.MemoryEntry
	for _, e := range s.memories {
		if e.ProjectID != projectID {
			continue
		}
		if qLower != "" && !strings.Contains(strings.ToLower(e.Note), qLower) {
			continue
		}
		out = append(out, e)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *memStore) GetMemory(_ context.Context, id string) (core.MemoryEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, e := range s.memories {
		if e.ID == id {
			return e, nil
		}
	}
	return core.MemoryEntry{}, fmt.Errorf("%w: memory %s", core.ErrNotFound, id)
}

func (s *memStore) SaveSwarm(ctx context.Context, swarm core.SwarmInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	if _, exists := s.swarms[swarm.ID]; !exists {
		s.swarmOrder = append(s.swarmOrder, swarm.ID)
	}
	s.swarms[swarm.ID] = swarm
	return nil
}

func (s *memStore) GetSwarm(ctx context.Context, swarmID string) (core.SwarmInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	sw, ok := s.swarms[swarmID]
	if !ok {
		return core.SwarmInfo{}, fmt.Errorf("%w: swarm %s", core.ErrNotFound, swarmID)
	}
	return sw, nil
}

func (s *memStore) ListSwarms(ctx context.Context) ([]core.SwarmInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	out := make([]core.SwarmInfo, 0, len(s.swarmOrder))
	for _, id := range s.swarmOrder {
		out = append(out, s.swarms[id])
	}
	return out, nil
}

func (s *memStore) SaveAgent(ctx context.Context, agent core.AgentInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)

	if s.agents[agent.SwarmID] == nil {
		s.agents[agent.SwarmID] = make(map[string]core.AgentInfo)
	}
	s.agents[agent.SwarmID][agent.Name] = agent
	return nil
}

func (s *memStore) GetAgent(_ context.Context, swarmID, name string) (core.AgentInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if m := s.agents[swarmID]; m != nil {
		if a, ok := m[name]; ok {
			return a, nil
		}
	}
	return core.AgentInfo{}, fmt.Errorf("%w: agent %s/%s", core.ErrNotFound, swarmID, name)
}

func (s *memStore) ListAgents(_ context.Context, swarmID string) ([]core.AgentInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.agents[swarmID]
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]core.AgentInfo, 0, len(names))
	for _, name := range names {
		out = append(out, m[name])
	}
	return out, nil
}

func (s *memStore) SaveDebate(_ context.Context, debate core.Debate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.debates[debate.SwarmID] == nil {
		s.debates[debate.SwarmID] = make(map[string]core.Debate)
	}
	s.debates[debate.SwarmID][debate.ID] = debate
	return nil
}

func (s *memStore) GetDebate(_ context.Context, debateID string) (core.Debate, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, m := range s.debates {
		if d, ok := m[debateID]; ok {
			return d, nil
		}
	}
	return core.Debate{}, fmt.Errorf("%w: debate %s", core.ErrNotFound, debateID)
}

func (s *memStore) ListDebates(_ context.Context, swarmID string) ([]core.Debate, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.debates[swarmID]
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]core.Debate, 0, len(ids))
	for _, id := range ids {
		out = append(out, m[id])
	}
	return out, nil
}

func (s *memStore) SaveArbiterRecord(_ context.Context, rec core.ArbiterRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.arbiterRecords {
		if s.arbiterRecords[i].ID == rec.ID {
			s.arbiterRecords[i] = rec
			return nil
		}
	}
	s.arbiterRecords = append(s.arbiterRecords, rec)
	return nil
}

func (s *memStore) ListArbiterRecords(_ context.Context, swarmID string) ([]core.ArbiterRecord, error) {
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

func (s *memStore) SaveEscalation(_ context.Context, esc core.ArbiterEscalation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := esc
	cp.ArtifactRefs = slices.Clone(esc.ArtifactRefs)
	if esc.ResolvedAt != nil {
		t := *esc.ResolvedAt
		cp.ResolvedAt = &t
	}
	for i := range s.escalations {
		if s.escalations[i].ID == cp.ID {
			s.escalations[i] = cp
			return nil
		}
	}
	s.escalations = append(s.escalations, cp)
	return nil
}

func (s *memStore) ListEscalations(_ context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error) {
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
		cp := e
		cp.ArtifactRefs = slices.Clone(e.ArtifactRefs)
		if e.ResolvedAt != nil {
			t := *e.ResolvedAt
			cp.ResolvedAt = &t
		}
		out = append(out, cp)
	}
	return out, nil
}

func (s *memStore) ResolveEscalationsBefore(_ context.Context, swarmID string, before time.Time) (int, error) {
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

func (s *memStore) SaveRoom(ctx context.Context, room core.Room) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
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

func (s *memStore) GetRoom(ctx context.Context, roomID string) (core.Room, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
	r, ok := s.rooms[roomID]
	if !ok {
		return core.Room{}, fmt.Errorf("%w: room %s", core.ErrNotFound, roomID)
	}
	if r.ClosedAt != nil {
		t := *r.ClosedAt
		r.ClosedAt = &t
	}
	return r, nil
}

func (s *memStore) ListRooms(ctx context.Context, swarmID string) ([]core.Room, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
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

func (s *memStore) AppendRoomMessage(ctx context.Context, msg core.RoomMessage) (core.RoomMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
	room, ok := s.rooms[msg.RoomID]
	if !ok {
		return core.RoomMessage{}, fmt.Errorf("%w: room %s", core.ErrNotFound, msg.RoomID)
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

func (s *memStore) ListRoomMessages(ctx context.Context, roomID string, sinceSeq uint64, limit int) ([]core.RoomMessage, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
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

func (s *memStore) SaveForumThread(ctx context.Context, thread core.ForumThread) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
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

func (s *memStore) GetForumThread(ctx context.Context, threadID string) (core.ForumThread, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
	th, ok := s.forumThreads[threadID]
	if !ok {
		return core.ForumThread{}, fmt.Errorf("%w: forum_thread %s", core.ErrNotFound, threadID)
	}
	th.Tags = slices.Clone(th.Tags)
	th.Refs = slices.Clone(th.Refs)
	return th, nil
}

func matchAPIForumProject(threadProjectID, filterProjectID string) bool {
	if filterProjectID == "" {
		return true
	}
	if filterProjectID == core.GlobalForumProjectID {
		return threadProjectID == core.GlobalForumProjectID
	}
	return threadProjectID == filterProjectID || threadProjectID == core.GlobalForumProjectID
}

func sortAPIForumThreads(threads []core.ForumThread) {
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

func (s *memStore) ListForumThreads(ctx context.Context, projectID, category, status string, limit int) ([]core.ForumThread, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
	var out []core.ForumThread
	for _, th := range s.forumThreads {
		if !matchAPIForumProject(th.ProjectID, projectID) {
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
	sortAPIForumThreads(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *memStore) SearchForumThreads(ctx context.Context, projectID, query string, limit int) ([]core.ForumThread, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
	tokens := strings.Fields(strings.ToLower(strings.TrimSpace(query)))
	var out []core.ForumThread
	for _, th := range s.forumThreads {
		if !matchAPIForumProject(th.ProjectID, projectID) {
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
	sortAPIForumThreads(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *memStore) AppendForumReply(ctx context.Context, reply core.ForumReply) (core.ForumReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
	th, ok := s.forumThreads[reply.ThreadID]
	if !ok {
		return core.ForumReply{}, fmt.Errorf("%w: forum_thread %s", core.ErrNotFound, reply.ThreadID)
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

func (s *memStore) ListForumReplies(ctx context.Context, threadID string, sinceSeq uint64, limit int) ([]core.ForumReply, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordActor(ctx)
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

type fakeWorktreeDiff struct {
	diffs map[string]core.WorktreeDiff
	errs  map[string]error
}

func (f *fakeWorktreeDiff) DiffStat(_ context.Context, worktreeDir string) (core.WorktreeDiff, error) {
	if err, ok := f.errs[worktreeDir]; ok {
		return core.WorktreeDiff{}, err
	}
	if d, ok := f.diffs[worktreeDir]; ok {
		return d, nil
	}
	return core.WorktreeDiff{}, core.ErrNotGitRepo
}

type fakeController struct {
	startFn func(ctx context.Context, actor core.Actor, req StartSwarmRequest) (core.SwarmInfo, error)
	stopFn  func(ctx context.Context, actor core.Actor, swarmID string) (core.SwarmInfo, error)
	chatFn  func(ctx context.Context, actor core.Actor, swarmID string, req ChatRequest) (core.Message, error)
}

func (c *fakeController) StartSwarm(ctx context.Context, actor core.Actor, req StartSwarmRequest) (core.SwarmInfo, error) {
	return c.startFn(ctx, actor, req)
}

func (c *fakeController) StopSwarm(ctx context.Context, actor core.Actor, swarmID string) (core.SwarmInfo, error) {
	return c.stopFn(ctx, actor, swarmID)
}

func (c *fakeController) SendHumanMessage(ctx context.Context, actor core.Actor, swarmID string, req ChatRequest) (core.Message, error) {
	return c.chatFn(ctx, actor, swarmID, req)
}

type funcAuth struct {
	fn func(ctx context.Context, meta core.AuthMetadata) (core.Actor, error)
}

func (f funcAuth) Authenticate(ctx context.Context, meta core.AuthMetadata) (core.Actor, error) {
	return f.fn(ctx, meta)
}

type funcAuthorizer struct {
	fn func(ctx context.Context, actor core.Actor, action, resource string) error
}

func (f funcAuthorizer) Authorize(ctx context.Context, actor core.Actor, action, resource string) error {
	return f.fn(ctx, actor, action, resource)
}

func TestConstructorsValidation(t *testing.T) {
	if _, err := NewServer(Deps{}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("缺少 Store 时期望返回 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := NewServer(Deps{Store: newMemStore(), SSEHeartbeat: -time.Second}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("负数 SSEHeartbeat 时期望返回 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := NewServer(Deps{Store: newMemStore(), MaxBodyBytes: -1}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("负数 MaxBodyBytes 时期望返回 ErrInvalidArgument，实际: %v", err)
	}

	if _, err := NewTokenAuth(nil); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空令牌映射期望报错，实际: %v", err)
	}
	if _, err := NewTokenAuth(map[string]core.Actor{"  ": {ID: "alice"}}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空白令牌键期望报错，实际: %v", err)
	}
	if _, err := NewTokenAuth(map[string]core.Actor{"tok1": {ID: ""}}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空 Actor.ID 期望报错，实际: %v", err)
	}
	if _, err := NewTokenAuth(map[string]core.Actor{"tok1": {ID: "a", Kind: "invalid"}}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("非法 Actor.Kind 期望报错，实际: %v", err)
	}
}

func TestAuthMiddlewareNoopTokenAndCustomDeny(t *testing.T) {
	t.Run("NoopAuth默认直通并提取完整AuthMetadata", func(t *testing.T) {
		store := newMemStore()
		srv, err := NewServer(Deps{Store: store, Version: "vnext-test", NodeID: "node-local"})
		if err != nil {
			t.Fatalf("创建 Server 失败: %v", err)
		}

		req := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
		req.Header.Set(HeaderActor, "alice")
		req.Header.Set(HeaderOwner, "team-alpha")
		req.Header.Set(HeaderToken, "ignored-in-noop")
		req.RemoteAddr = "127.0.0.1:54321"
		meta := ExtractAuthMetadata(req, "swarm-9")
		if meta.Token != "ignored-in-noop" || meta.ActorHint != "alice" || meta.Headers[HeaderOwner] != "team-alpha" || meta.RemoteAddr != "127.0.0.1:54321" || meta.SwarmID != "swarm-9" {
			t.Fatalf("ExtractAuthMetadata 结果不符合预期: %+v", meta)
		}

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("NoopAuth 直通期望 200，实际 %d: %s", rec.Code, rec.Body.String())
		}
		if !store.hasLastActor || store.lastActor.ID != "alice" || store.lastActor.OwnerID != core.DefaultOwnerID {
			t.Fatalf("Actor 未正确经 WithActor 注入下游 Store: has=%v actor=%+v", store.hasLastActor, store.lastActor)
		}
	})

	t.Run("TokenAuth静态映射与401拦截及healthz免鉴权", func(t *testing.T) {
		store := newMemStore()
		tokAuth, err := NewTokenAuth(map[string]core.Actor{
			"secret-alice": {ID: "alice", OwnerID: "org-1", Name: "Alice"},
			"secret-bot":   {ID: "worker-1", Kind: core.ActorKindAgent, OwnerID: "org-1"},
		})
		if err != nil {
			t.Fatalf("构造 TokenAuth 失败: %v", err)
		}
		srv, err := NewServer(Deps{
			Store:      store,
			Auth:       tokAuth,
			Authorizer: tokAuth,
			Version:    "vnext-1",
		})
		if err != nil {
			t.Fatalf("创建 Server 失败: %v", err)
		}

		// /healthz 免鉴权
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("/healthz 应免鉴权返回 200，实际 %d: %s", rec.Code, rec.Body.String())
		}

		// 无令牌 -> 401 JSON
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/status", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("缺少令牌期望 401，实际 %d: %s", rec.Code, rec.Body.String())
		}
		var errBody ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil || errBody.Code != "unauthenticated" {
			t.Fatalf("401 应返回标准 JSON 错误体，实际: %s", rec.Body.String())
		}

		// 错误令牌 -> 401 JSON
		reqBad := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
		reqBad.Header.Set(HeaderAuthorization, "Bearer wrong-token")
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, reqBad)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("错误令牌期望 401，实际 %d", rec.Code)
		}

		// Bearer 正确令牌 -> 200，且注入对应 Actor
		reqOK := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
		reqOK.Header.Set(HeaderAuthorization, "Bearer secret-alice")
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, reqOK)
		if rec.Code != http.StatusOK {
			t.Fatalf("合法 Bearer 令牌期望 200，实际 %d: %s", rec.Code, rec.Body.String())
		}
		if store.lastActor.ID != "alice" || store.lastActor.OwnerID != "org-1" || store.lastActor.Kind != core.ActorKindHuman {
			t.Fatalf("TokenAuth 注入主体不符合预期: %+v", store.lastActor)
		}

		// X-Nerv-Token 同样支持
		reqXTok := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
		reqXTok.Header.Set(HeaderToken, "secret-bot")
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, reqXTok)
		if rec.Code != http.StatusOK {
			t.Fatalf("合法 X-Nerv-Token 期望 200，实际 %d", rec.Code)
		}
		if store.lastActor.ID != "worker-1" || store.lastActor.Kind != core.ActorKindAgent {
			t.Fatalf("X-Nerv-Token 主体不符合预期: %+v", store.lastActor)
		}
	})

	t.Run("自定义Authenticator与Authorizer精确返回401和403", func(t *testing.T) {
		store := newMemStore()
		var gotAction, gotResource string
		var gotMeta core.AuthMetadata

		srvDenyAuth, err := NewServer(Deps{
			Store: store,
			Auth: funcAuth{fn: func(_ context.Context, meta core.AuthMetadata) (core.Actor, error) {
				gotMeta = meta
				return core.Actor{}, errors.New("自定义认证拒绝")
			}},
		})
		if err != nil {
			t.Fatalf("创建 Server 失败: %v", err)
		}
		req := httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-42", nil)
		req.Header.Set(HeaderAuthorization, "Bearer tok-xyz")
		req.Header.Set(HeaderOwner, "owner-9")
		rec := httptest.NewRecorder()
		srvDenyAuth.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("自定义认证失败期望 401，实际 %d", rec.Code)
		}
		if gotMeta.Token != "tok-xyz" || gotMeta.SwarmID != "sw-42" || gotMeta.Headers[HeaderOwner] != "owner-9" {
			t.Fatalf("自定义认证器未收到完整元数据: %+v", gotMeta)
		}

		srvDenyAuthz, err := NewServer(Deps{
			Store: store,
			Authorizer: funcAuthorizer{fn: func(_ context.Context, actor core.Actor, action, resource string) error {
				gotAction = action
				gotResource = resource
				return fmt.Errorf("%w: 主体 %s 禁止访问 %s", core.ErrUnauthorized, actor.ID, resource)
			}},
		})
		if err != nil {
			t.Fatalf("创建 Server 失败: %v", err)
		}
		rec = httptest.NewRecorder()
		srvDenyAuthz.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-42/messages", nil))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("自定义授权拒绝期望 403，实际 %d: %s", rec.Code, rec.Body.String())
		}
		var errBody ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil || errBody.Code != "forbidden" {
			t.Fatalf("403 响应体不符合预期: %s", rec.Body.String())
		}
		if gotAction != ActionMessagesRead || gotResource != "swarm:sw-42" {
			t.Fatalf("Authorizer 参数不匹配: action=%q resource=%q", gotAction, gotResource)
		}
	})
}

func TestCORSAndZeroCookie(t *testing.T) {
	tokAuth, err := NewTokenAuth(map[string]core.Actor{
		"secret": {ID: "alice", OwnerID: "local"},
	})
	if err != nil {
		t.Fatalf("构造 TokenAuth 失败: %v", err)
	}
	srv, err := NewServer(Deps{
		Store:           newMemStore(),
		Auth:            tokAuth,
		CORSAllowOrigin: "http://localhost:5173",
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// OPTIONS 预检应免鉴权返回 204 并带 CORS 头，且绝不输出 Cookie
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodOptions, "/v1/status", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS 预检期望 204，实际 %d", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
		t.Fatalf("CORS Origin 头不符合预期: %q", got)
	}
	if rec.Header().Get("Set-Cookie") != "" || rec.Header().Get("Access-Control-Allow-Credentials") != "" {
		t.Fatalf("纯 Headless API 严禁输出 Cookie 或 Credentials 头: %+v", rec.Header())
	}
}

func TestAllJSONEndpointsAndErrorCases(t *testing.T) {
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	fixedNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	// 预置活跃与已停止两个蜂群，验证 /v1/status 仅返活跃摘要，/v1/swarms 返回全部与过滤
	activeSwarm := core.SwarmInfo{
		ID:        "swarm-active",
		Title:     "核心重构",
		WorkDir:   "/repo/nerv",
		OwnerID:   "local",
		Status:    core.SwarmStatusActive,
		CreatedAt: fixedNow,
		UpdatedAt: fixedNow,
	}
	stoppedSwarm := core.SwarmInfo{
		ID:        "swarm-stopped",
		Title:     "已结案任务",
		WorkDir:   "/repo/old",
		OwnerID:   "local",
		Status:    core.SwarmStatusStopped,
		CreatedAt: fixedNow,
		UpdatedAt: fixedNow,
	}
	_ = store.SaveSwarm(context.Background(), activeSwarm)
	_ = store.SaveSwarm(context.Background(), stoppedSwarm)

	compactCnt := 1
	fillRatio := 0.42
	_ = store.SaveAgent(context.Background(), core.AgentInfo{
		ID:        "ag-coord",
		SwarmID:   activeSwarm.ID,
		Name:      "coordinator",
		Role:      core.AgentRoleCoordinator,
		State:     core.AgentStateWaiting,
		Workspace: core.WorkspaceModeInherit,
		WorkDir:   "/repo/nerv",
		Footprint: &core.ContextFootprint{Badge: core.HealthBadgeFresh},
	})
	_ = store.SaveAgent(context.Background(), core.AgentInfo{
		ID:             "ag-worker",
		SwarmID:        activeSwarm.ID,
		Name:           "api-dev",
		Role:           core.AgentRoleWorker,
		State:          core.AgentStateWorking,
		Harness:        "codex",
		Workspace:      core.WorkspaceModeWorktree,
		WorkDir:        "/repo/wt-api-dev",
		WorktreeBranch: "nerv/api-dev",
		Footprint: &core.ContextFootprint{
			OwnedScope:   "vnext/api",
			TouchedPaths: []string{"vnext/api/server.go"},
			AgeTurns:     6,
			CompactCount: &compactCnt,
			FillRatio:    &fillRatio,
			Badge:        core.HealthBadgeAging,
		},
	})
	_ = store.SaveDebate(context.Background(), core.Debate{
		ID:      "deb-1",
		SwarmID: activeSwarm.ID,
		Topic:   "SSE 心跳周期",
		Channel: "#debate-1",
		Blind:   true,
		Rounds:  1,
		Status:  core.DebateStatusDone,
		Summary: "一致采用 15s 默认心跳",
	})
	_, _ = store.AppendMessage(context.Background(), core.Message{
		SwarmID:    activeSwarm.ID,
		SenderName: "coordinator",
		ActorID:    "coordinator",
		OwnerID:    "local",
		Text:       "启动任务",
	})
	_, _ = store.AppendMessage(context.Background(), core.Message{
		SwarmID:    activeSwarm.ID,
		Channel:    "#build",
		SenderName: "api-dev",
		ActorID:    "api-dev",
		OwnerID:    "local",
		Text:       "编译通过",
	})
	_, _ = store.AppendMessage(context.Background(), core.Message{
		SwarmID:    activeSwarm.ID,
		SenderName: "api-dev",
		ActorID:    "api-dev",
		OwnerID:    "local",
		Text:       "等待复核",
	})

	artPayload := []byte("完整 Spill 溢出日志内容：line1\nline2\n")
	storedArt, err := store.PutArtifact(context.Background(), core.Artifact{
		SwarmID:     activeSwarm.ID,
		OwnerID:     "local",
		ContentType: "text/plain; charset=utf-8",
		Filename:    "build.log",
		Data:        artPayload,
	})
	if err != nil {
		t.Fatalf("写入测试 Artifact 失败: %v", err)
	}

	_, _ = store.AddMemory(context.Background(), core.MemoryEntry{
		ID:         "m1",
		ProjectID:  "project.nerv",
		SwarmID:    activeSwarm.ID,
		Author:     "api-dev",
		Note:       "SSE 必须先 Subscribe 再回放历史消息以防空窗",
		SourceRefs: []string{"msg://3"},
	})
	_, _ = store.AddMemory(context.Background(), core.MemoryEntry{
		ID:        "m2",
		ProjectID: "project.nerv",
		SwarmID:   activeSwarm.ID,
		Author:    "api-dev",
		Note:      "CORS 仅返回显式白名单 Origin，绝不设置 Cookie",
	})
	_, _ = store.AddMemory(context.Background(), core.MemoryEntry{
		ID:        "m3",
		ProjectID: "project.other",
		Note:      "其他项目记忆不应泄露",
	})

	srv, err := NewServer(Deps{
		Store:          store,
		Bus:            bus,
		Version:        "v0.1.0",
		NodeID:         "node-main",
		DefaultWorkDir: "/repo/default",
		Now:            func() time.Time { return fixedNow },
		WorktreeDiff: &fakeWorktreeDiff{
			diffs: map[string]core.WorktreeDiff{
				"/repo/wt-api-dev": {
					ChangedFiles: []string{"vnext/api/server.go", "vnext/api/sse.go"},
					Insertions:   120,
					Deletions:    5,
					Dirty:        true,
				},
			},
		},
		Pool: PoolReaderFunc(func(context.Context) ([]core.PoolNode, error) {
			return []core.PoolNode{
				{
					NodeID:       "node-main",
					Local:        true,
					Online:       true,
					ActiveAgents: 2,
					Harnesses:    []core.HarnessCapability{{Name: "codex", Available: true}},
				},
			}, nil
		}),
		Arbiter: ArbiterReaderFunc(func(_ context.Context, swarmID string) ([]ArbiterRecord, error) {
			if swarmID != activeSwarm.ID {
				return nil, nil
			}
			return []ArbiterRecord{
				{
					ID:           "arb-1",
					SwarmID:      swarmID,
					TargetAgent:  "api-dev",
					TriggerLayer: "L2",
					TriggerKind:  "error_streak",
					Decision:     core.ArbiterDecisionNudge,
					Reason:       "重复测试报错",
					CreatedAt:    fixedNow,
				},
			}, nil
		}),
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// 1. GET /healthz & HEAD /healthz
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("GET /healthz 失败: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("HEAD /healthz 期望 200，实际 %d", rec.Code)
	}

	// 2. GET /v1/status
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/status 期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var statusResp StatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &statusResp); err != nil {
		t.Fatalf("反序列化 /v1/status 失败: %v", err)
	}
	if len(statusResp.Nodes) != 1 || statusResp.Nodes[0].NodeID != "node-main" {
		t.Fatalf("/v1/status 节点池不符合预期: %+v", statusResp.Nodes)
	}
	if statusResp.ActiveSwarms != 1 || statusResp.TotalSwarms != 2 || len(statusResp.Swarms) != 1 || statusResp.Swarms[0].ID != activeSwarm.ID {
		t.Fatalf("/v1/status 活跃蜂群摘要不符合预期: %+v", statusResp)
	}
	if statusResp.Swarms[0].Head != 3 || statusResp.Swarms[0].AgentCount != 2 || statusResp.Swarms[0].ActiveAgents != 2 || statusResp.Swarms[0].DebateCount != 1 {
		t.Fatalf("/v1/status 蜂群统计字段不符合预期: %+v", statusResp.Swarms[0])
	}

	// 3. GET /v1/swarms 全部、状态过滤与 400
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms", nil))
	var listResp ListSwarmsResponse
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &listResp) != nil || len(listResp.Swarms) != 2 {
		t.Fatalf("GET /v1/swarms 期望 2 条蜂群，实际 %d: %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms?status=stopped", nil))
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &listResp) != nil || len(listResp.Swarms) != 1 || listResp.Swarms[0].ID != stoppedSwarm.ID {
		t.Fatalf("GET /v1/swarms?status=stopped 不符合预期: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms?status=unknown", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("非法 status 参数期望 400，实际 %d", rec.Code)
	}

	// 4. POST /v1/swarms（默认创建 + 400 非法 JSON / 未知字段）
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms", strings.NewReader(`{"title":"新蜂群"}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /v1/swarms 期望 201，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var createdResp SwarmResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &createdResp); err != nil || createdResp.Swarm.WorkDir != "/repo/default" || createdResp.Swarm.Title != "新蜂群" {
		t.Fatalf("POST /v1/swarms 响应不符合预期: %+v err=%v", createdResp, err)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms", strings.NewReader(`{"bad_field":1}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("包含未知字段期望 400，实际 %d", rec.Code)
	}

	// 5. POST /v1/swarms/{id}/stop（正常与 404）
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/"+createdResp.Swarm.ID+"/stop", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"stopped"`) {
		t.Fatalf("POST /v1/swarms/{id}/stop 失败: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/nonexistent/stop", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("停止不存在蜂群期望 404，实际 %d", rec.Code)
	}

	// 6. GET /v1/swarms/{id}（完整快照 + 404）
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/"+activeSwarm.ID, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/swarms/{id} 期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var detailResp SwarmDetailResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &detailResp); err != nil {
		t.Fatalf("反序列化 /v1/swarms/{id} 失败: %v", err)
	}
	if detailResp.Head != 3 || len(detailResp.Agents) != 2 || len(detailResp.Debates) != 1 || len(detailResp.ArbiterRecords) != 1 {
		t.Fatalf("蜂群完整快照字段计数不符合预期: %+v", detailResp)
	}
	var workerView *AgentView
	for i := range detailResp.Agents {
		if detailResp.Agents[i].Name == "api-dev" {
			workerView = &detailResp.Agents[i]
		}
	}
	if workerView == nil || workerView.Footprint == nil || workerView.Footprint.Badge != core.HealthBadgeAging {
		t.Fatalf("Agent ContextFootprint 缺失或不匹配: %+v", workerView)
	}
	if workerView.WorktreeDiff == nil || !workerView.WorktreeDiff.Dirty || workerView.WorktreeDiff.Insertions != 120 {
		t.Fatalf("Agent 实时 worktree_diff 缺失或不匹配: %+v", workerView)
	}
	if detailResp.ArbiterRecords[0].Decision != core.ArbiterDecisionNudge {
		t.Fatalf("ArbiterRecords 裁决内容不匹配: %+v", detailResp.ArbiterRecords)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/not-exists", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("查询不存在蜂群期望 404，实际 %d", rec.Code)
	}

	// 7. GET /v1/swarms/{id}/messages（过滤、分页、恒返 head 与 truncated、400 与 404）
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/"+activeSwarm.ID+"/messages?since=1&limit=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET messages 期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var msgResp MessagesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &msgResp); err != nil {
		t.Fatalf("反序列化 messages 失败: %v", err)
	}
	if len(msgResp.Messages) != 1 || msgResp.Messages[0].Seq != 2 || msgResp.Head != 3 || !msgResp.Truncated {
		t.Fatalf("since+limit 查询结果不匹配: %+v", msgResp)
	}

	// 按频道过滤时，即使未截断 JSON 中也必须显式出现 head 和 truncated 字段
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/"+activeSwarm.ID+"/messages?channel=%23build", nil))
	rawJSON := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(rawJSON, `"head":3`) || !strings.Contains(rawJSON, `"truncated":false`) {
		t.Fatalf("未截断消息响应必须恒返 head 与 truncated，实际 %d: %s", rec.Code, rawJSON)
	}

	// tail 查询
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/"+activeSwarm.ID+"/messages?tail=1", nil))
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &msgResp) != nil || len(msgResp.Messages) != 1 || msgResp.Messages[0].Seq != 3 || !msgResp.Truncated {
		t.Fatalf("tail=1 查询不符合预期: %d %+v", rec.Code, msgResp)
	}

	// 非法参数 -> 400；不存在蜂群 -> 404
	for _, badQuery := range []string{"since=-1", "since=abc", "tail=-2", "limit=xyz"} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/"+activeSwarm.ID+"/messages?"+badQuery, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("非法消息查询参数 %s 期望 400，实际 %d", badQuery, rec.Code)
		}
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/missing/messages", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("不存在蜂群读消息期望 404，实际 %d", rec.Code)
	}

	// 8. GET /v1/artifacts/{sha256}（内容模式、?meta=1、400 与 404）
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/artifacts/"+storedArt.SHA256, nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), artPayload) {
		t.Fatalf("读取 Artifact 内容失败: code=%d body=%q", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Nerv-Artifact-SHA256") != storedArt.SHA256 || rec.Header().Get("X-Nerv-Artifact-URI") != storedArt.URI {
		t.Fatalf("Artifact 响应头不符合预期: %+v", rec.Header())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/artifacts/"+storedArt.SHA256+"?meta=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("读取 Artifact 元数据期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var artMeta core.Artifact
	if err := json.Unmarshal(rec.Body.Bytes(), &artMeta); err != nil || artMeta.SHA256 != storedArt.SHA256 || artMeta.Size != int64(len(artPayload)) || artMeta.Filename != "build.log" {
		t.Fatalf("Artifact 元数据不匹配: %+v err=%v", artMeta, err)
	}
	if strings.Contains(rec.Body.String(), "line1") {
		t.Fatalf("?meta=1 严禁内联原始对象正文，实际: %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/artifacts/not-a-sha", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("非法 Artifact SHA256 期望 400，实际 %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/artifacts/"+storedArt.SHA256+"?meta=maybe", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("非法 meta 参数期望 400，实际 %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/artifacts/"+strings.Repeat("0", 64), nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("不存在 Artifact 期望 404，实际 %d", rec.Code)
	}

	// 9. GET /v1/memory（检索、limit、缺失 project_id 400）
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/memory?project_id=project.nerv&q=SSE&limit=5", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/memory 期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var memResp MemorySearchResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &memResp); err != nil || len(memResp.Entries) != 1 || memResp.Entries[0].ID != "m1" {
		t.Fatalf("活记忆检索结果不符合预期: %+v err=%v", memResp, err)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/memory?q=SSE", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("缺少 project_id 期望 400，实际 %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/memory?project_id=project.nerv&limit=-1", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("负数 limit 期望 400，实际 %d", rec.Code)
	}
}

func TestPostChatWakesCoordinatorSpillsAndEnforcesHumanOnly(t *testing.T) {
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	swarmID := "swarm-chat"
	_ = store.SaveSwarm(context.Background(), core.SwarmInfo{
		ID:      swarmID,
		Title:   "人类单对话测试",
		WorkDir: "/repo/nerv",
		Status:  core.SwarmStatusActive,
	})
	_ = store.SaveSwarm(context.Background(), core.SwarmInfo{
		ID:      "swarm-closed",
		WorkDir: "/repo/nerv",
		Status:  core.SwarmStatusStopped,
	})

	tokAuth, err := NewTokenAuth(map[string]core.Actor{
		"human-tok":  {ID: "user-1", Kind: core.ActorKindHuman, OwnerID: "team-1", Name: "coordinator"}, // 故意同名 coordinator 验证防自发过滤
		"worker-tok": {ID: "worker-1", Kind: core.ActorKindAgent, OwnerID: "team-1", Name: "worker-1"},
	})
	if err != nil {
		t.Fatalf("构造 TokenAuth 失败: %v", err)
	}

	srv, err := NewServer(Deps{
		Store: store,
		Bus:   bus,
		Auth:  tokAuth,
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// 启动模拟 Coordinator 在 EventBus.Wait(MentionsOnly:true) 休眠等待唤醒
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer waitCancel()
	wokeCh := make(chan []core.BusEvent, 1)
	waitErrCh := make(chan error, 1)
	go func() {
		evs, werr := bus.Wait(waitCtx, core.WaitFilter{
			SwarmID:      swarmID,
			MemberName:   "coordinator",
			Since:        0,
			MentionsOnly: true,
		})
		if werr != nil {
			waitErrCh <- werr
			return
		}
		wokeCh <- evs
	}()
	// 稍等 waiter 注册到 MemoryBus
	time.Sleep(20 * time.Millisecond)

	// 1. Worker 身份尝试调用人类主对话入口 -> 403
	reqBot := httptest.NewRequest(http.MethodPost, "/v1/swarms/"+swarmID+"/chat", strings.NewReader(`{"text":"越权发言"}`))
	reqBot.Header.Set(HeaderAuthorization, "Bearer worker-tok")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, reqBot)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("非人类主体调用 /chat 期望 403，实际 %d: %s", rec.Code, rec.Body.String())
	}

	// 2. 合法人类主体投递指令 -> 201 并唤醒 Coordinator
	reqHuman := httptest.NewRequest(http.MethodPost, "/v1/swarms/"+swarmID+"/chat", strings.NewReader(`{"text":"请先推进 Cut 4 并同步 @api-dev","refs":["mem://m1"]}`))
	reqHuman.Header.Set(HeaderAuthorization, "Bearer human-tok")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqHuman)
	if rec.Code != http.StatusCreated {
		t.Fatalf("人类 /chat 期望 201，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var chatResp ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &chatResp); err != nil {
		t.Fatalf("反序列化 /chat 响应失败: %v", err)
	}
	if chatResp.Message.Seq != 1 || chatResp.Head != 1 || chatResp.Message.ActorID != "user-1" || chatResp.Message.OwnerID != "team-1" {
		t.Fatalf("/chat 返回消息不符合预期: %+v", chatResp)
	}
	if !slices.Contains(chatResp.Message.Mentions, "coordinator") || !slices.Contains(chatResp.Message.Mentions, "api-dev") {
		t.Fatalf("/chat 必须自动附带 coordinator 并提取正文 @mention，实际: %v", chatResp.Message.Mentions)
	}

	select {
	case werr := <-waitErrCh:
		t.Fatalf("Coordinator 等待唤醒失败: %v", werr)
	case evs := <-wokeCh:
		if len(evs) != 1 || evs[0].Seq != 1 || evs[0].Message == nil || evs[0].Message.ActorID != "user-1" {
			t.Fatalf("Coordinator 收到的唤醒事件不符合预期: %+v", evs)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("超时未收到 /chat 触发的 Coordinator 唤醒事件")
	}

	// 3. 超 4 KiB 人类大文本自动 Spill 至对象柜并可通过 /v1/artifacts 读取
	bigText := strings.Repeat("需求详情行内容0123456789\n", 300)
	bodyBytes, _ := json.Marshal(ChatRequest{Text: bigText})
	reqBig := httptest.NewRequest(http.MethodPost, "/v1/swarms/"+swarmID+"/chat", bytes.NewReader(bodyBytes))
	reqBig.Header.Set(HeaderAuthorization, "Bearer human-tok")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqBig)
	if rec.Code != http.StatusCreated {
		t.Fatalf("超大文本 /chat 期望 201，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var bigResp ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &bigResp); err != nil || bigResp.Message.SpilledURI == "" {
		t.Fatalf("超大文本 /chat 应自动 Spill 生成 spilled_uri，实际: %+v err=%v", bigResp, err)
	}
	shaHex, err := core.ParseArtifactURI(bigResp.Message.SpilledURI)
	if err != nil {
		t.Fatalf("解析 spilled_uri 失败: %v", err)
	}
	reqArt := httptest.NewRequest(http.MethodGet, "/v1/artifacts/"+shaHex, nil)
	reqArt.Header.Set(HeaderAuthorization, "Bearer human-tok")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqArt)
	if rec.Code != http.StatusOK || rec.Body.String() != bigText {
		t.Fatalf("通过 /v1/artifacts 读取 /chat 溢出对象内容不一致: code=%d len=%d", rec.Code, rec.Body.Len())
	}

	// 4. 空文本 400、已停止蜂群 409、不存在蜂群 404
	reqEmpty := httptest.NewRequest(http.MethodPost, "/v1/swarms/"+swarmID+"/chat", strings.NewReader(`{"text":"   "}`))
	reqEmpty.Header.Set(HeaderAuthorization, "Bearer human-tok")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqEmpty)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("空文本 /chat 期望 400，实际 %d", rec.Code)
	}

	reqStopped := httptest.NewRequest(http.MethodPost, "/v1/swarms/swarm-closed/chat", strings.NewReader(`{"text":"继续"}`))
	reqStopped.Header.Set(HeaderAuthorization, "Bearer human-tok")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqStopped)
	if rec.Code != http.StatusConflict {
		t.Fatalf("向已停止蜂群发 /chat 期望 409，实际 %d", rec.Code)
	}

	reqMissing := httptest.NewRequest(http.MethodPost, "/v1/swarms/does-not-exist/chat", strings.NewReader(`{"text":"你好"}`))
	reqMissing.Header.Set(HeaderAuthorization, "Bearer human-tok")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqMissing)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("向不存在蜂群发 /chat 期望 404，实际 %d", rec.Code)
	}
}

func TestSwarmControllerDelegation(t *testing.T) {
	store := newMemStore()
	var startCalled, stopCalled, chatCalled atomic.Int32
	ctrl := &fakeController{
		startFn: func(_ context.Context, actor core.Actor, req StartSwarmRequest) (core.SwarmInfo, error) {
			startCalled.Add(1)
			return core.SwarmInfo{
				ID:      "swarm-ctrl-1",
				Title:   req.Title,
				WorkDir: req.WorkDir,
				OwnerID: actor.OwnerID,
				Status:  core.SwarmStatusActive,
			}, nil
		},
		stopFn: func(_ context.Context, _ core.Actor, swarmID string) (core.SwarmInfo, error) {
			stopCalled.Add(1)
			return core.SwarmInfo{ID: swarmID, Status: core.SwarmStatusStopped}, nil
		},
		chatFn: func(_ context.Context, actor core.Actor, swarmID string, req ChatRequest) (core.Message, error) {
			chatCalled.Add(1)
			return core.Message{
				Seq:        7,
				SwarmID:    swarmID,
				SenderName: actor.Name,
				ActorID:    actor.ID,
				Text:       req.Text,
			}, nil
		},
	}

	srv, err := NewServer(Deps{
		Store:           store,
		SwarmController: ctrl,
		DefaultWorkDir:  "/repo/from-default",
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms", strings.NewReader(`{"title":"托管启动"}`)))
	if rec.Code != http.StatusCreated || startCalled.Load() != 1 || !strings.Contains(rec.Body.String(), `"/repo/from-default"`) {
		t.Fatalf("StartSwarm 委托失败: code=%d called=%d body=%s", rec.Code, startCalled.Load(), rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/swarm-ctrl-1/chat", strings.NewReader(`{"text":"hello"}`)))
	if rec.Code != http.StatusCreated || chatCalled.Load() != 1 || !strings.Contains(rec.Body.String(), `"head":7`) {
		t.Fatalf("SendHumanMessage 委托失败: code=%d called=%d body=%s", rec.Code, chatCalled.Load(), rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/swarm-ctrl-1/stop", nil))
	if rec.Code != http.StatusOK || stopCalled.Load() != 1 {
		t.Fatalf("StopSwarm 委托失败: code=%d called=%d body=%s", rec.Code, stopCalled.Load(), rec.Body.String())
	}
}

type sseFrame struct {
	ID      string
	Event   string
	Data    string
	Comment string
}

// readSSEFrame 使用 bufio.Reader 解析单条 SSE 事件或心跳注释帧。
func readSSEFrame(r *bufio.Reader) (sseFrame, error) {
	var f sseFrame
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return sseFrame{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if f.Event != "" || f.Data != "" || f.ID != "" || f.Comment != "" {
				return f, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			f.Comment = strings.TrimSpace(line[1:])
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		v = strings.TrimPrefix(v, " ")
		switch k {
		case "id":
			f.ID = v
		case "event":
			f.Event = v
		case "data":
			if f.Data != "" {
				f.Data += "\n"
			}
			f.Data += v
		}
	}
}

func waitForStreams(t *testing.T, srv *Server, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if srv.ActiveStreams() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待活跃 SSE 流计数变为 %d 超时，当前为 %d", want, srv.ActiveStreams())
}

func TestSSERealtimeAllEventTypesAndCleanDisconnect(t *testing.T) {
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	swarmID := "swarm-sse"
	_ = store.SaveSwarm(context.Background(), core.SwarmInfo{
		ID:      swarmID,
		WorkDir: "/repo/nerv",
		Status:  core.SwarmStatusActive,
	})

	srv, err := NewServer(Deps{
		Store:        store,
		Bus:          bus,
		SSEHeartbeat: 5 * time.Second, // 避免与实时事件断言交错
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 先验证 404 与非法 Last-Event-ID 返回 400 JSON
	resp404, err := http.Get(ts.URL + "/v1/swarms/no-such-swarm/events")
	if err != nil {
		t.Fatalf("请求 404 SSE 失败: %v", err)
	}
	_ = resp404.Body.Close()
	if resp404.StatusCode != http.StatusNotFound {
		t.Fatalf("不存在蜂群订阅 SSE 期望 404，实际 %d", resp404.StatusCode)
	}

	reqBadID, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/events", nil)
	reqBadID.Header.Set("Last-Event-ID", "not-a-number")
	resp400, err := http.DefaultClient.Do(reqBadID)
	if err != nil {
		t.Fatalf("请求非法 Last-Event-ID 失败: %v", err)
	}
	_ = resp400.Body.Close()
	if resp400.StatusCode != http.StatusBadRequest {
		t.Fatalf("非法 Last-Event-ID 期望 400，实际 %d", resp400.StatusCode)
	}

	// 建立真实 SSE 订阅
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("建立 SSE 连接失败: %v", err)
	}
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		cancel()
		_ = resp.Body.Close()
		t.Fatalf("SSE 响应状态或 Content-Type 不符: %d %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	waitForStreams(t, srv, 1, 2*time.Second)

	// 依次发布 4 种标准事件类型（以及一条其他蜂群的隔离事件，验证不会被串流）
	bus.Publish(core.BusEvent{Kind: core.BusEventMessage, SwarmID: "other-swarm", Seq: 99, Sender: "x"})
	msg1, _ := store.AppendMessage(context.Background(), core.Message{
		SwarmID:    swarmID,
		SenderName: "coordinator",
		ActorID:    "coordinator",
		OwnerID:    "local",
		Text:       "实时消息 1",
	})
	bus.Publish(core.NewMessageEvent(msg1))
	bus.Publish(core.BusEvent{
		Kind:    core.BusEventAgentState,
		SwarmID: swarmID,
		Agent:   &core.AgentInfo{Name: "api-dev", State: core.AgentStateWorking},
	})
	bus.Publish(core.BusEvent{
		Kind:    core.BusEventDebate,
		SwarmID: swarmID,
		Debate:  &core.Debate{ID: "deb-9", SwarmID: swarmID, Status: core.DebateStatusDone, Summary: "达成共识"},
	})
	bus.Publish(core.BusEvent{
		Kind:    core.BusEventArbiter,
		SwarmID: swarmID,
		Sender:  "arbiter",
		Agent:   &core.AgentInfo{Name: "api-dev", State: core.AgentStateWorking},
	})

	reader := bufio.NewReader(resp.Body)
	wantKinds := []core.BusEventKind{
		core.BusEventMessage,
		core.BusEventAgentState,
		core.BusEventDebate,
		core.BusEventArbiter,
	}
	for _, wantKind := range wantKinds {
		f, rerr := readSSEFrame(reader)
		if rerr != nil {
			cancel()
			_ = resp.Body.Close()
			t.Fatalf("读取 SSE 事件 %s 失败: %v", wantKind, rerr)
		}
		if f.Event != string(wantKind) {
			cancel()
			_ = resp.Body.Close()
			t.Fatalf("SSE event 字段不匹配：期望 %q，实际 %q (frame=%+v)", wantKind, f.Event, f)
		}
		if wantKind == core.BusEventMessage && f.ID != "1" {
			t.Fatalf("message 事件必须携带 id: 1，实际 %q", f.ID)
		}
		if wantKind != core.BusEventMessage && f.ID != "" {
			t.Fatalf("非消息事件不应覆盖客户端 Last-Event-ID，实际 id=%q", f.ID)
		}
		var ev core.BusEvent
		if err := json.Unmarshal([]byte(f.Data), &ev); err != nil {
			t.Fatalf("SSE data 不是合法 JSON: %v (raw=%q)", err, f.Data)
		}
		if ev.SwarmID != swarmID || ev.Kind != wantKind {
			t.Fatalf("SSE 反序列化事件不匹配: %+v", ev)
		}
	}

	// 客户端取消上下文后，服务端订阅 goroutine 必须干净退出且活跃流计数归零
	cancel()
	_ = resp.Body.Close()
	waitForStreams(t, srv, 0, 2*time.Second)
}

func TestSSELastEventIDReplayDedupAndHeartbeat(t *testing.T) {
	store := newMemStore()
	store.readPageLimit = 2 // 强制触发分页游标回放，验证截断游标铁律
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	swarmID := "swarm-replay"
	_ = store.SaveSwarm(context.Background(), core.SwarmInfo{
		ID:      swarmID,
		WorkDir: "/repo/nerv",
		Status:  core.SwarmStatusActive,
	})

	// 写入 5 条历史消息（seq 1..5）
	for i := 1; i <= 5; i++ {
		_, _ = store.AppendMessage(context.Background(), core.Message{
			SwarmID:    swarmID,
			SenderName: "worker",
			ActorID:    "worker",
			OwnerID:    "local",
			Text:       fmt.Sprintf("msg-%d", i),
		})
	}

	srv, err := NewServer(Deps{
		Store:        store,
		Bus:          bus,
		SSEHeartbeat: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 携带 Last-Event-ID: 1 连接，期望严格补发 seq 2, 3, 4, 5（跨 2 页无遗漏）
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/events", nil)
	req.Header.Set("Last-Event-ID", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("重连 SSE 失败: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	var gotSeqs []int64
	for len(gotSeqs) < 4 {
		f, rerr := readSSEFrame(reader)
		if rerr != nil {
			t.Fatalf("读取历史回放帧失败: %v", rerr)
		}
		if f.Comment != "" {
			continue
		}
		var ev core.BusEvent
		if err := json.Unmarshal([]byte(f.Data), &ev); err != nil {
			t.Fatalf("解析回放 JSON 失败: %v", err)
		}
		gotSeqs = append(gotSeqs, ev.Seq)
	}
	if !slices.Equal(gotSeqs, []int64{2, 3, 4, 5}) {
		t.Fatalf("Last-Event-ID=1 补发序列不匹配: 期望 [2 3 4 5]，实际 %v", gotSeqs)
	}

	// 验证去重：重推已回放的 seq 5 应被忽略，仅接收新消息 seq 6 与心跳 `: ping`
	bus.Publish(core.BusEvent{
		Kind:    core.BusEventMessage,
		SwarmID: swarmID,
		Seq:     5,
		Message: &core.Message{Seq: 5, SwarmID: swarmID, Text: "dup-5"},
	})
	msg6, _ := store.AppendMessage(context.Background(), core.Message{
		SwarmID:    swarmID,
		SenderName: "worker",
		ActorID:    "worker",
		OwnerID:    "local",
		Text:       "msg-6",
	})
	bus.Publish(core.NewMessageEvent(msg6))

	gotPing := false
	gotSeq6 := false
	for !gotPing || !gotSeq6 {
		f, rerr := readSSEFrame(reader)
		if rerr != nil {
			t.Fatalf("等待心跳与新消息失败: %v", rerr)
		}
		if f.Comment == "ping" {
			gotPing = true
			continue
		}
		var ev core.BusEvent
		if err := json.Unmarshal([]byte(f.Data), &ev); err != nil {
			t.Fatalf("解析实时事件失败: %v", err)
		}
		if ev.Seq == 5 {
			t.Fatalf("已回放的历史消息 seq=5 被重复推送")
		}
		if ev.Seq == 6 {
			gotSeq6 = true
		}
	}

	// 测试并发多订阅者下 Server.Close() 立即优雅退出且零残留流
	cancel()
	_ = resp.Body.Close()
	waitForStreams(t, srv, 0, 2*time.Second)

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, gerr := http.Get(ts.URL + "/v1/swarms/" + swarmID + "/events")
			if gerr != nil {
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}()
	}
	waitForStreams(t, srv, 3, 2*time.Second)

	srv.Close()
	srv.Close() // 验证幂等
	waitForStreams(t, srv, 0, 2*time.Second)
	wg.Wait()

	// 服务关闭后新的 SSE 订阅返回 503
	respClosed, err := http.Get(ts.URL + "/v1/swarms/" + swarmID + "/events")
	if err != nil {
		t.Fatalf("验证关闭态订阅失败: %v", err)
	}
	_ = respClosed.Body.Close()
	if respClosed.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("服务关闭后 SSE 期望返回 503，实际 %d", respClosed.StatusCode)
	}
}

type nonFlusherWriter struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (w *nonFlusherWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *nonFlusherWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.body.Write(p)
}

func (w *nonFlusherWriter) WriteHeader(statusCode int) {
	w.code = statusCode
}

func TestSSERequiresFlusher(t *testing.T) {
	store := newMemStore()
	_ = store.SaveSwarm(context.Background(), core.SwarmInfo{ID: "sw-nf", WorkDir: "/repo", Status: core.SwarmStatusActive})
	srv, err := NewServer(Deps{Store: store})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	w := &nonFlusherWriter{}
	srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-nf/events", nil))
	if w.code != http.StatusInternalServerError || !strings.Contains(w.body.String(), "streaming_unsupported") {
		t.Fatalf("不支持 Flusher 时应返回 500 JSON，实际 %d: %s", w.code, w.body.String())
	}
}

func TestBodyLimitWorktreeErrorAndSSEAuthZeroGoroutineLeak(t *testing.T) {
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	swarmID := "swarm-edge"
	_ = store.SaveSwarm(context.Background(), core.SwarmInfo{ID: swarmID, WorkDir: "/repo", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(context.Background(), core.AgentInfo{
		ID:        "ag-err",
		SwarmID:   swarmID,
		Name:      "broken-wt",
		Role:      core.AgentRoleWorker,
		State:     core.AgentStateWorking,
		Workspace: core.WorkspaceModeWorktree,
		WorkDir:   "/repo/wt-err",
	})

	tokAuth, err := NewTokenAuth(map[string]core.Actor{
		"ok-tok": {ID: "alice", OwnerID: "local"},
	})
	if err != nil {
		t.Fatalf("构造 TokenAuth 失败: %v", err)
	}

	srv, err := NewServer(Deps{
		Store:        store,
		Bus:          bus,
		Auth:         tokAuth,
		MaxBodyBytes: 64,
		SSEHeartbeat: 50 * time.Millisecond,
		WorktreeDiff: &fakeWorktreeDiff{
			errs: map[string]error{"/repo/wt-err": errors.New("git diff 命令异常")},
		},
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// 1. 请求体超限 -> 413 JSON
	reqBig := httptest.NewRequest(http.MethodPost, "/v1/swarms", strings.NewReader(`{"title":"`+strings.Repeat("a", 128)+`"}`))
	reqBig.Header.Set(HeaderAuthorization, "Bearer ok-tok")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, reqBig)
	if rec.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rec.Body.String(), "payload_too_large") {
		t.Fatalf("超限请求体期望 413 JSON，实际 %d: %s", rec.Code, rec.Body.String())
	}

	// 2. WorktreeDiff 非预期错误应如实写入 worktree_diff_error，不破坏整张快照
	reqDetail := httptest.NewRequest(http.MethodGet, "/v1/swarms/"+swarmID, nil)
	reqDetail.Header.Set(HeaderAuthorization, "Bearer ok-tok")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqDetail)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "git diff 命令异常") {
		t.Fatalf("WorktreeDiff 错误未如实暴露: %d %s", rec.Code, rec.Body.String())
	}

	// 3. SSE 未认证必须返回 401 JSON
	ts := httptest.NewServer(srv)
	defer ts.Close()
	resp401, err := http.Get(ts.URL + "/v1/swarms/" + swarmID + "/events")
	if err != nil {
		t.Fatalf("SSE 未认证请求失败: %v", err)
	}
	_ = resp401.Body.Close()
	if resp401.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(resp401.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("SSE 未认证期望 401 JSON，实际 %d %q", resp401.StatusCode, resp401.Header.Get("Content-Type"))
	}

	// 4. 多轮并发 SSE 连接/发布/取消循环，验证零竞态且零 goroutine 泄漏
	baseGoroutines := runtime.NumGoroutine()
	var pubWG sync.WaitGroup
	pubStop := make(chan struct{})
	pubWG.Add(1)
	go func() {
		defer pubWG.Done()
		var seq int64 = 100
		for {
			select {
			case <-pubStop:
				return
			default:
				seq++
				bus.Publish(core.BusEvent{
					Kind:    core.BusEventMessage,
					SwarmID: swarmID,
					Seq:     seq,
					Message: &core.Message{Seq: seq, SwarmID: swarmID, Text: "burst"},
				})
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	for i := 0; i < 10; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/events", nil)
		req.Header.Set(HeaderAuthorization, "Bearer ok-tok")
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			cancel()
			close(pubStop)
			pubWG.Wait()
			t.Fatalf("第 %d 轮 SSE 建连失败: %v", i, derr)
		}
		reader := bufio.NewReader(resp.Body)
		if _, rerr := readSSEFrame(reader); rerr != nil {
			cancel()
			_ = resp.Body.Close()
			close(pubStop)
			pubWG.Wait()
			t.Fatalf("第 %d 轮读取 SSE 帧失败: %v", i, rerr)
		}
		cancel()
		_ = resp.Body.Close()
		waitForStreams(t, srv, 0, 2*time.Second)
	}

	close(pubStop)
	pubWG.Wait()
	http.DefaultClient.CloseIdleConnections()

	// 允许少量运行时/传输层短暂波动，但 10 轮循环结束后绝不能出现线性增长的 goroutine 泄漏
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+4 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > baseGoroutines+4 {
		t.Fatalf("SSE 多轮断连后疑似存在 goroutine 泄漏: before=%d after=%d activeStreams=%d", baseGoroutines, after, srv.ActiveStreams())
	}
}
