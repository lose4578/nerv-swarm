package arbiter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

// ==================== 纯标准库测试桩与真实临时 Git Worktree 管理器 ====================

type memStore struct {
	mu             sync.Mutex
	swarms         map[string]core.SwarmInfo
	agents         map[string]core.AgentInfo
	messages       map[string][]core.Message
	artifacts      map[string]core.Artifact
	memories       map[string]core.MemoryEntry
	debates        map[string]core.Debate
	arbiterRecords []core.ArbiterRecord
	escalations    []core.ArbiterEscalation
}

func newMemStore() *memStore {
	return &memStore{
		swarms:    make(map[string]core.SwarmInfo),
		agents:    make(map[string]core.AgentInfo),
		messages:  make(map[string][]core.Message),
		artifacts: make(map[string]core.Artifact),
		memories:  make(map[string]core.MemoryEntry),
		debates:   make(map[string]core.Debate),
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
	s.mu.Lock()
	defer s.mu.Unlock()
	all := s.messages[q.SwarmID]
	head := int64(len(all))
	var out []core.Message
	for _, m := range all {
		if q.Since > 0 && m.Seq <= q.Since {
			continue
		}
		if q.Channel != "" && m.Channel != q.Channel {
			continue
		}
		out = append(out, m)
	}
	if q.Tail > 0 && len(out) > q.Tail {
		out = out[len(out)-q.Tail:]
	}
	return core.ReadMessagesResult{Messages: slices.Clone(out), Head: head}, nil
}

func (s *memStore) HeadSeq(_ context.Context, swarmID string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.messages[swarmID])), nil
}

func (s *memStore) PutArtifact(_ context.Context, art core.Artifact) (core.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if art.SHA256 == "" {
		sum := sha256.Sum256(art.Data)
		art.SHA256 = hex.EncodeToString(sum[:])
	}
	if art.URI == "" {
		art.URI = core.ArtifactURI(art.SHA256)
	}
	cp := art
	cp.Data = slices.Clone(art.Data)
	s.artifacts[strings.ToLower(art.SHA256)] = cp
	return cp, nil
}

func (s *memStore) GetArtifact(_ context.Context, sha256OrURI string) (core.Artifact, error) {
	sha, err := core.ParseArtifactURI(sha256OrURI)
	if err != nil {
		return core.Artifact{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	art, ok := s.artifacts[sha]
	if !ok {
		return core.Artifact{}, core.ErrNotFound
	}
	cp := art
	cp.Data = slices.Clone(art.Data)
	return cp, nil
}

func (s *memStore) AddMemory(_ context.Context, entry core.MemoryEntry) (core.MemoryEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.memories[entry.ID] = entry
	return entry, nil
}

func (s *memStore) SearchMemory(_ context.Context, _, _ string, _ int) ([]core.MemoryEntry, error) {
	return nil, nil
}

func (s *memStore) GetMemory(_ context.Context, id string) (core.MemoryEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
	s.mu.Lock()
	defer s.mu.Unlock()
	sw, ok := s.swarms[swarmID]
	if !ok {
		return core.SwarmInfo{}, core.ErrNotFound
	}
	return sw, nil
}

func (s *memStore) ListSwarms(_ context.Context) ([]core.SwarmInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]core.SwarmInfo, 0, len(s.swarms))
	for _, sw := range s.swarms {
		out = append(out, sw)
	}
	return out, nil
}

func (s *memStore) SaveAgent(_ context.Context, agent core.AgentInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.agents[agent.SwarmID+"\x00"+strings.ToLower(agent.Name)] = agent
	return nil
}

func (s *memStore) GetAgent(_ context.Context, swarmID, name string) (core.AgentInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.agents[swarmID+"\x00"+strings.ToLower(name)]
	if !ok {
		return core.AgentInfo{}, core.ErrNotFound
	}
	return a, nil
}

func (s *memStore) ListAgents(_ context.Context, swarmID string) ([]core.AgentInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []core.AgentInfo
	for _, a := range s.agents {
		if a.SwarmID == swarmID {
			out = append(out, a)
		}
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
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.debates[debateID]
	if !ok {
		return core.Debate{}, core.ErrNotFound
	}
	return d, nil
}

func (s *memStore) ListDebates(_ context.Context, swarmID string) ([]core.Debate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []core.Debate
	for _, d := range s.debates {
		if d.SwarmID == swarmID {
			out = append(out, d)
		}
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
	s.mu.Lock()
	defer s.mu.Unlock()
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
	cp := cloneEscalation(esc)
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
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []core.ArbiterEscalation
	for _, esc := range s.escalations {
		if swarmID != "" && esc.SwarmID != swarmID {
			continue
		}
		if !includeResolved && esc.Resolved {
			continue
		}
		out = append(out, cloneEscalation(esc))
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

func (s *memStore) SaveRoom(_ context.Context, _ core.Room) error { return nil }
func (s *memStore) GetRoom(_ context.Context, _ string) (core.Room, error) {
	return core.Room{}, core.ErrNotFound
}
func (s *memStore) ListRooms(_ context.Context, _ string) ([]core.Room, error) { return nil, nil }
func (s *memStore) AppendRoomMessage(_ context.Context, msg core.RoomMessage) (core.RoomMessage, error) {
	return msg, nil
}
func (s *memStore) ListRoomMessages(_ context.Context, _ string, _ uint64, _ int) ([]core.RoomMessage, uint64, error) {
	return nil, 0, nil
}
func (s *memStore) SaveForumThread(_ context.Context, _ core.ForumThread) error { return nil }
func (s *memStore) GetForumThread(_ context.Context, _ string) (core.ForumThread, error) {
	return core.ForumThread{}, core.ErrNotFound
}
func (s *memStore) ListForumThreads(_ context.Context, _, _, _ string, _ int) ([]core.ForumThread, error) {
	return nil, nil
}
func (s *memStore) SearchForumThreads(_ context.Context, _, _ string, _ int) ([]core.ForumThread, error) {
	return nil, nil
}
func (s *memStore) AppendForumReply(_ context.Context, reply core.ForumReply) (core.ForumReply, error) {
	return reply, nil
}
func (s *memStore) ListForumReplies(_ context.Context, _ string, _ uint64, _ int) ([]core.ForumReply, uint64, error) {
	return nil, 0, nil
}

func (s *memStore) Close() error { return nil }

type mockRunner struct {
	mu          sync.Mutex
	harnesses   []core.HarnessCapability
	spawned     []core.SpawnRequest
	killed      []core.SessionHandle
	sentTurns   []sentTurnRecord
	cancelled   []string
	onSendTurn  func(ctx context.Context, handle core.SessionHandle, req core.TurnRequest, evCh chan core.RunnerEvent)
	eventChans  map[string]chan core.RunnerEvent
	nextSession atomic.Int64
}

type sentTurnRecord struct {
	Handle core.SessionHandle
	Req    core.TurnRequest
}

func newMockRunner(harnesses ...core.HarnessCapability) *mockRunner {
	return &mockRunner{
		harnesses:  harnesses,
		eventChans: make(map[string]chan core.RunnerEvent),
	}
}

func (r *mockRunner) Spawn(_ context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spawned = append(r.spawned, req)
	sid := fmt.Sprintf("sess-%d", r.nextSession.Add(1))
	h := core.SessionHandle{AgentID: req.AgentID, Harness: req.Harness, SessionID: sid}
	r.eventChans[h.AgentID] = make(chan core.RunnerEvent, 16)
	return h, nil
}

func (r *mockRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	return r.Spawn(ctx, req.Spawn)
}

func (r *mockRunner) SendTurn(ctx context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	r.mu.Lock()
	r.sentTurns = append(r.sentTurns, sentTurnRecord{Handle: handle, Req: req})
	ch := r.eventChans[handle.AgentID]
	cb := r.onSendTurn
	r.mu.Unlock()
	if cb != nil {
		go cb(ctx, handle, req, ch)
	}
	return "turn-1", nil
}

func (r *mockRunner) CancelTurn(_ context.Context, handle core.SessionHandle, turnID string) error {
	r.mu.Lock()
	r.cancelled = append(r.cancelled, handle.AgentID+":"+turnID)
	r.mu.Unlock()
	return nil
}

func (r *mockRunner) Kill(_ context.Context, handle core.SessionHandle) error {
	r.mu.Lock()
	r.killed = append(r.killed, handle)
	if ch, ok := r.eventChans[handle.AgentID]; ok {
		delete(r.eventChans, handle.AgentID)
		close(ch)
	}
	r.mu.Unlock()
	return nil
}

func (r *mockRunner) Events(_ context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ch, ok := r.eventChans[handle.AgentID]
	if !ok {
		ch = make(chan core.RunnerEvent, 16)
		r.eventChans[handle.AgentID] = ch
	}
	return ch, nil
}

func (r *mockRunner) SupportsNativeFork(_ string) bool { return false }

func (r *mockRunner) Harnesses(_ context.Context) ([]core.HarnessCapability, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.harnesses), nil
}

// realGitWorktree 使用真实临时 Git 仓实现 core.WorktreeManager（零外部依赖），
// 用于端到端实测 snapshot 与 base_commit 两种脏 Worktree 换血协议。
type realGitWorktree struct {
	mu      sync.Mutex
	baseDir string
	seq     int
}

func newRealGitWorktree(baseDir string) *realGitWorktree {
	return &realGitWorktree{baseDir: baseDir}
}

func runTestGit(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s 失败: %s (%w)", strings.Join(args, " "), strings.TrimSpace(stderr.String()), err)
	}
	return stdout.String(), nil
}

func (w *realGitWorktree) IsGitRepo(dir string) bool {
	_, err := runTestGit(context.Background(), "-C", dir, "rev-parse", "--show-toplevel")
	return err == nil
}

func (w *realGitWorktree) Create(ctx context.Context, repoDir, swarmID, agentName string) (core.WorktreeInfo, error) {
	return w.BranchFrom(ctx, repoDir, "HEAD", swarmID, agentName)
}

func (w *realGitWorktree) BranchFrom(ctx context.Context, repoDir, baseRef, swarmID, agentName string) (core.WorktreeInfo, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.seq++
	baseCommit, err := runTestGit(ctx, "-C", repoDir, "rev-parse", "--verify", baseRef+"^{commit}")
	if err != nil {
		return core.WorktreeInfo{}, err
	}
	baseCommit = strings.TrimSpace(baseCommit)
	branch := fmt.Sprintf("nerv-swarm/%s/%s-%d", swarmID, agentName, w.seq)
	wtDir := filepath.Join(w.baseDir, swarmID, fmt.Sprintf("%s-%d", agentName, w.seq))
	if err := os.MkdirAll(filepath.Dir(wtDir), 0o755); err != nil {
		return core.WorktreeInfo{}, err
	}
	if _, err := runTestGit(ctx, "-C", repoDir, "worktree", "add", "-b", branch, wtDir, baseCommit); err != nil {
		return core.WorktreeInfo{}, err
	}
	return core.WorktreeInfo{
		RepoDir:    repoDir,
		Dir:        wtDir,
		Branch:     branch,
		BaseCommit: baseCommit,
	}, nil
}

func (w *realGitWorktree) DiffStat(ctx context.Context, worktreeDir string) (core.WorktreeDiff, error) {
	return w.DiffStatAgainstBase(ctx, worktreeDir, "HEAD")
}

func (w *realGitWorktree) DiffStatAgainstBase(ctx context.Context, worktreeDir, baseCommit string) (core.WorktreeDiff, error) {
	out, err := runTestGit(ctx, "-C", worktreeDir, "status", "--porcelain=v1", "-uall")
	if err != nil {
		return core.WorktreeDiff{}, err
	}
	dirty := strings.TrimSpace(out) != ""
	ref := strings.TrimSpace(baseCommit)
	if ref == "" {
		ref = "HEAD"
	}
	if !dirty && ref == "HEAD" {
		return core.WorktreeDiff{}, nil
	}
	fileSet := make(map[string]struct{})
	if dirty {
		for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
			if len(line) >= 4 {
				fileSet[strings.TrimSpace(line[3:])] = struct{}{}
			}
		}
	}
	numstat, err := runTestGit(ctx, "-C", worktreeDir, "diff", "--numstat", ref)
	if err != nil {
		return core.WorktreeDiff{}, err
	}
	ins, del := 0, 0
	for _, line := range strings.Split(strings.TrimSpace(numstat), "\n") {
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) >= 3 {
			if n, e := strconv.Atoi(parts[0]); e == nil {
				ins += n
			}
			if n, e := strconv.Atoi(parts[1]); e == nil {
				del += n
			}
			if p := strings.TrimSpace(parts[2]); p != "" {
				fileSet[p] = struct{}{}
			}
		}
	}
	files := make([]string, 0, len(fileSet))
	for p := range fileSet {
		files = append(files, p)
	}
	slices.Sort(files)
	return core.WorktreeDiff{
		ChangedFiles: files,
		Insertions:   ins,
		Deletions:    del,
		Dirty:        dirty,
	}, nil
}

func (w *realGitWorktree) DiffPatch(ctx context.Context, worktreeDir, baseRef, file string, _ int) (core.WorktreePatch, error) {
	ref := strings.TrimSpace(baseRef)
	if ref == "" {
		ref = "HEAD"
	}
	args := []string{"-C", worktreeDir, "diff", ref}
	if strings.TrimSpace(file) != "" {
		args = append(args, "--", file)
	}
	out, err := runTestGit(ctx, args...)
	if err != nil {
		return core.WorktreePatch{}, err
	}
	return core.WorktreePatch{BaseCommit: ref, File: file, Patch: out}, nil
}

func (w *realGitWorktree) SnapshotDirty(ctx context.Context, worktreeDir, agentName string) (core.WorktreeSnapshot, error) {
	parentSHA, err := runTestGit(ctx, "-C", worktreeDir, "rev-parse", "HEAD")
	if err != nil {
		return core.WorktreeSnapshot{}, err
	}
	parentSHA = strings.TrimSpace(parentSHA)

	stat, err := w.DiffStat(ctx, worktreeDir)
	if err != nil {
		return core.WorktreeSnapshot{}, err
	}
	if !stat.Dirty {
		return core.WorktreeSnapshot{CommitSHA: parentSHA, Dirty: false}, nil
	}
	if _, err := runTestGit(ctx, "-C", worktreeDir, "add", "-A"); err != nil {
		return core.WorktreeSnapshot{}, err
	}
	if _, err := runTestGit(ctx, "-C", worktreeDir, "-c", "commit.gpgsign=false", "-c", "user.name=nerv-arbiter", "-c", "user.email=arbiter@nerv.local",
		"commit", "--no-verify", "-m", fmt.Sprintf("nerv: arbiter-snapshot (%s)", agentName)); err != nil {
		return core.WorktreeSnapshot{}, err
	}
	commitSHA, err := runTestGit(ctx, "-C", worktreeDir, "rev-parse", "HEAD")
	if err != nil {
		return core.WorktreeSnapshot{}, err
	}
	commitSHA = strings.TrimSpace(commitSHA)
	diffRaw, err := runTestGit(ctx, "-C", worktreeDir, "diff", parentSHA, commitSHA)
	if err != nil {
		return core.WorktreeSnapshot{}, err
	}
	return core.WorktreeSnapshot{
		CommitSHA: commitSHA,
		Diff:      diffRaw,
		Dirty:     true,
	}, nil
}

func (w *realGitWorktree) Cleanup(ctx context.Context, repoDir, worktreeDir, branch string, force bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !force {
		stat, err := w.DiffStat(ctx, worktreeDir)
		if err != nil {
			return err
		}
		if stat.Dirty {
			return core.ErrDirtyWorktree
		}
	}
	args := []string{"-C", repoDir, "worktree", "remove"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, worktreeDir)
	if _, err := runTestGit(ctx, args...); err != nil {
		return err
	}
	if branch != "" {
		if force {
			_, _ = runTestGit(ctx, "-C", repoDir, "branch", "-D", branch)
		} else {
			_, _ = runTestGit(ctx, "-C", repoDir, "branch", "-d", branch)
		}
	}
	return nil
}

func initTestGitRepo(t *testing.T) (repoDir string, baseCommit string) {
	t.Helper()
	ctx := context.Background()
	repoDir = filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("创建临时仓库目录失败: %v", err)
	}
	if _, err := runTestGit(ctx, "-C", repoDir, "init"); err != nil {
		t.Fatalf("初始化临时 Git 仓库失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "main.go"), []byte("package demo\n\nfunc Answer() int { return 1 }\n"), 0o644); err != nil {
		t.Fatalf("写入初始文件失败: %v", err)
	}
	if _, err := runTestGit(ctx, "-C", repoDir, "add", "-A"); err != nil {
		t.Fatalf("暂存初始文件失败: %v", err)
	}
	if _, err := runTestGit(ctx, "-C", repoDir, "-c", "commit.gpgsign=false", "-c", "user.name=tester", "-c", "user.email=tester@nerv.local", "commit", "-m", "init"); err != nil {
		t.Fatalf("提交初始文件失败: %v", err)
	}
	sha, err := runTestGit(ctx, "-C", repoDir, "rev-parse", "HEAD")
	if err != nil {
		t.Fatalf("读取初始 HEAD 失败: %v", err)
	}
	return repoDir, strings.TrimSpace(sha)
}

// ==================== 核心功能与全路径端到端测试 ====================

func TestGroundTruthPackExcludesOldChatHistoryAndSelectsHeterogeneousHarness(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	runner := newMockRunner(
		core.HarnessCapability{Name: "claude", Available: true},
		core.HarnessCapability{Name: "codex", Available: true},
	)

	repoDir, baseCommit := initTestGitRepo(t)
	wt := newRealGitWorktree(filepath.Join(t.TempDir(), "worktrees"))
	wInfo, err := wt.Create(ctx, repoDir, "sw-gt", "worker-1")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wInfo.Dir, "main.go"), []byte("package demo\n\nfunc Answer() int { return 42 }\n"), 0o644); err != nil {
		t.Fatalf("修改工作树文件失败: %v", err)
	}

	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-gt", Title: "实现零污染换血引擎", WorkDir: repoDir, OwnerID: "local", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-1", SwarmID: "sw-gt", Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking,
		Harness: "claude", Workspace: core.WorkspaceModeWorktree, WorkDir: wInfo.Dir, WorktreeBranch: wInfo.Branch,
		Brief: "实现 foo.go 校验逻辑",
	})

	// 写入包含旧 Agent 自由文本自述的群板消息，外加一条客观 artifact:// 指针。
	validSHA := strings.Repeat("a", 64)
	validURI := core.ArtifactURI(validSHA)
	_, _ = store.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-gt",
		SenderName: "worker-1",
		Text:       "旧会话污染自述：我觉得肯定不是我的错，一定是编译器有鬼！SECRET_CHAT_LEAK",
		Refs:       []string{validURI},
	})

	var capturedReq ArbiterRequest
	eng, err := NewEngine(Config{
		Store:      store,
		Runner:     runner,
		Bus:        bus,
		Worktree:   wt,
		MCPBaseURL: "http://127.0.0.1:7620",
		Now:        clk.Now,
		Executor: func(_ context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
			capturedReq = req
			return core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "确认正常推进"}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}

	eng.TrackAgent(AgentMeta{
		SwarmID:        "sw-gt",
		SliceID:        "worker-1",
		AgentID:        "ag-1",
		AgentName:      "worker-1",
		Role:           core.AgentRoleWorker,
		Harness:        "claude",
		WorkDir:        wInfo.Dir,
		WorktreeBranch: wInfo.Branch,
		BaseCommit:     baseCommit,
		OriginalBrief:  "实现 foo.go 校验逻辑",
		StartedAt:      clk.Now().Add(-10 * time.Minute),
	}, nil)

	res, err := eng.HandleAlert(ctx, Alert{
		SwarmID:    "sw-gt",
		SliceID:    "worker-1",
		AgentID:    "ag-1",
		AgentName:  "worker-1",
		AgentRole:  core.AgentRoleWorker,
		Harness:    "claude",
		AgeTurns:   6,
		StartedAt:  clk.Now().Add(-10 * time.Minute),
		ObservedAt: clk.Now(),
		Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "连续 3 次测试失败"}},
		RecentErrors: []ErrorEvidence{
			{Command: "go test ./...", Fingerprint: "abc123", RawError: "FAIL: expected 1 got 2", ObservedAt: clk.Now()},
		},
	})
	if err != nil {
		t.Fatalf("HandleAlert 失败: %v", err)
	}
	if res.Record == nil || res.Status != RecordStatusApplied {
		t.Fatalf("期望裁决成功落盘，实际: %+v", res)
	}

	// 验证异构驱动选择：被审 worker 用 claude，裁判应优先选 codex。
	if capturedReq.Harness != "codex" {
		t.Fatalf("被审 Worker 使用 claude 时应优先选择异构裁判 codex，实际为 %q", capturedReq.Harness)
	}
	if capturedReq.MCPEndpoint != "http://127.0.0.1:7620/mcp/arbiter" {
		t.Fatalf("Arbiter MCP 端点应挂载 /mcp/arbiter，实际为 %q", capturedReq.MCPEndpoint)
	}
	wantCard, _ := skills.Get("arbiter")
	if capturedReq.SystemPrompt != wantCard {
		t.Fatal("Arbiter SystemPrompt 必须严格来源于 skills.Get(\"arbiter\")")
	}

	// 验证一手地面真相包：含 Goal、Brief、DiffStat、报错原文、artifact 指针，严禁泄露旧聊天自述！
	if strings.Contains(capturedReq.Prompt, "SECRET_CHAT_LEAK") || strings.Contains(capturedReq.Prompt, "旧会话污染自述") {
		t.Fatalf("Ground-Truth Pack 严禁泄露旧 Agent 自由文本聊天史，实际 Prompt:\n%s", capturedReq.Prompt)
	}
	for _, want := range []string{"实现零污染换血引擎", "实现 foo.go 校验逻辑", "main.go", "FAIL: expected 1 got 2", validURI} {
		if !strings.Contains(capturedReq.Prompt, want) {
			t.Fatalf("Ground-Truth Pack 缺少客观事实 %q，实际 Prompt:\n%s", want, capturedReq.Prompt)
		}
	}
}

func TestEngineAllFourVerdictsAndRunnerCallbackPath(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)

	// 仅单个可用驱动时退化同驱动，同时验证默认 Runner + ReceiveVerdict MCP 回调路径。
	runner := newMockRunner(core.HarnessCapability{Name: "codex", Available: true})
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-4v", Title: "四裁决测试", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-c", SwarmID: "sw-4v", Name: "worker-c", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "codex", Workspace: core.WorkspaceModeInherit, Brief: "slice-c"})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-n", SwarmID: "sw-4v", Name: "worker-n", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "codex", Workspace: core.WorkspaceModeInherit, Brief: "slice-n"})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-e", SwarmID: "sw-4v", Name: "worker-e", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "codex", Workspace: core.WorkspaceModeInherit, Brief: "slice-e"})

	var eng *Engine
	var verdictByTarget sync.Map
	verdictByTarget.Store("worker-c", core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "正在推进有效实现"})
	verdictByTarget.Store("worker-n", core.ArbiterVerdict{Decision: core.ArbiterDecisionNudge, Reason: "缺少关键约束", NudgeText: "第 1 行约束\n第 2 行检查\n第 3 行测试\n第 4 行应被截断"})
	verdictByTarget.Store("worker-e", core.ArbiterVerdict{Decision: core.ArbiterDecisionEscalateHuman, Reason: "需求接口存在歧义", HumanQuestion: "请确认是否兼容旧版 JSON 字段名？"})

	runner.onSendTurn = func(sendCtx context.Context, handle core.SessionHandle, req core.TurnRequest, _ chan core.RunnerEvent) {
		if !strings.HasPrefix(handle.AgentID, "arb-") {
			return
		}
		var target string
		for _, cand := range []string{"worker-c", "worker-n", "worker-e"} {
			if strings.Contains(req.Prompt, "目标成员: "+cand) {
				target = cand
				break
			}
		}
		rawV, ok := verdictByTarget.Load(target)
		if !ok {
			return
		}
		runner.mu.Lock()
		var arbName string
		for _, sp := range runner.spawned {
			if sp.AgentID == handle.AgentID {
				arbName = sp.AgentName
				break
			}
		}
		runner.mu.Unlock()
		_ = eng.ReceiveVerdict(sendCtx, "sw-4v", arbName, rawV.(core.ArbiterVerdict))
	}

	var err error
	eng, err = NewEngine(Config{
		Store:      store,
		Runner:     runner,
		Bus:        bus,
		MCPBaseURL: "http://127.0.0.1:7620",
		Now:        clk.Now,
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}

	evCh, unsub := bus.Subscribe("sw-4v")
	defer unsub()

	started := clk.Now().Add(-10 * time.Minute)
	eng.TrackAgent(AgentMeta{SwarmID: "sw-4v", SliceID: "worker-c", AgentID: "ag-c", AgentName: "worker-c", Role: core.AgentRoleWorker, Harness: "codex", StartedAt: started}, nil)
	nudgeHandle := core.SessionHandle{AgentID: "ag-n", Harness: "codex", SessionID: "sess-n"}
	eng.TrackAgent(AgentMeta{SwarmID: "sw-4v", SliceID: "worker-n", AgentID: "ag-n", AgentName: "worker-n", Role: core.AgentRoleWorker, Harness: "codex", StartedAt: started}, &nudgeHandle)
	eng.TrackAgent(AgentMeta{SwarmID: "sw-4v", SliceID: "worker-e", AgentID: "ag-e", AgentName: "worker-e", Role: core.AgentRoleWorker, Harness: "codex", StartedAt: started}, nil)

	// 1. continue：经默认 Runner + ReceiveVerdict 回调，退化同驱动 codex，顺延软预算。
	r1, err := eng.HandleAlert(ctx, Alert{SwarmID: "sw-4v", SliceID: "worker-c", AgentID: "ag-c", AgentName: "worker-c", AgentRole: core.AgentRoleWorker, Harness: "codex", AgeTurns: 30, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalBudgetStalled, Detail: "soft"}}})
	if err != nil || r1.Record == nil || r1.Record.Decision != core.ArbiterDecisionContinue {
		t.Fatalf("continue 裁决异常: res=%+v err=%v", r1, err)
	}
	if r1.Record.ArbiterHarness != "codex" {
		t.Fatalf("仅单一可用驱动时应退化同驱动 codex，实际 %q", r1.Record.ArbiterHarness)
	}

	// 2. nudge：裁剪至 <= 3 行，经 Runner.SendTurn 与群板消息双路投递。
	r2, err := eng.HandleAlert(ctx, Alert{SwarmID: "sw-4v", SliceID: "worker-n", AgentID: "ag-n", AgentName: "worker-n", AgentRole: core.AgentRoleWorker, Harness: "codex", AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "err"}}})
	if err != nil || r2.Record == nil || r2.Record.Decision != core.ArbiterDecisionNudge {
		t.Fatalf("nudge 裁决异常: res=%+v err=%v", r2, err)
	}
	runner.mu.Lock()
	var nudgePrompt string
	for _, st := range runner.sentTurns {
		if st.Handle.AgentID == "ag-n" {
			nudgePrompt = st.Req.Prompt
		}
	}
	runner.mu.Unlock()
	if strings.Contains(nudgePrompt, "第 4 行") || len(strings.Split(nudgePrompt, "\n")) > 3 {
		t.Fatalf("nudge 必须严格裁剪至 <= 3 行，实际: %q", nudgePrompt)
	}

	// 3. escalate_human：写入聚合待问记录，并仅发 1 条 @coordinator [arbiter escalate] 汇总帖。
	r3, err := eng.HandleAlert(ctx, Alert{SwarmID: "sw-4v", SliceID: "worker-e", AgentID: "ag-e", AgentName: "worker-e", AgentRole: core.AgentRoleWorker, Harness: "codex", AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "ambiguous"}}})
	if err != nil || r3.Record == nil || r3.Record.Decision != core.ArbiterDecisionEscalateHuman {
		t.Fatalf("escalate_human 裁决异常: res=%+v err=%v", r3, err)
	}
	escs := eng.Escalations("sw-4v")
	if len(escs) != 1 || escs[0].Question != "请确认是否兼容旧版 JSON 字段名？" || escs[0].EscalatedTo != "coordinator" {
		t.Fatalf("期望写入 1 条聚合待问记录，实际: %+v", escs)
	}
	msgs, _ := store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-4v"})
	foundEscalationPost := false
	for _, m := range msgs.Messages {
		if strings.Contains(m.Text, "@coordinator [arbiter escalate]") && slices.Equal(m.Mentions, []string{"coordinator"}) {
			foundEscalationPost = true
		}
	}
	if !foundEscalationPost {
		t.Fatalf("期望群板存在发往 @coordinator 的 [arbiter escalate] 汇总帖，实际消息: %+v", msgs.Messages)
	}

	// 验证所有一次性只读裁判进程均以 AgentRoleArbiter + ReadOnly=true 启动并已 Kill 回收。
	runner.mu.Lock()
	arbSpawned := 0
	arbKilled := 0
	for _, sp := range runner.spawned {
		if sp.Role == core.AgentRoleArbiter {
			arbSpawned++
			if !sp.ReadOnly || sp.UseHolder {
				t.Fatalf("一次性白纸裁判必须 ReadOnly=true 且 UseHolder=false，实际: %+v", sp)
			}
		}
	}
	for _, kh := range runner.killed {
		if strings.HasPrefix(kh.AgentID, "arb-") {
			arbKilled++
		}
	}
	runner.mu.Unlock()
	if arbSpawned != 3 || arbKilled != 3 {
		t.Fatalf("3 次白纸裁判必须全部干净回收，spawned=%d killed=%d", arbSpawned, arbKilled)
	}

	// 验证 Records(swarmID) 与 EventBus BusEventArbiter 广播。
	recs := eng.Records("sw-4v")
	if len(recs) != 3 {
		t.Fatalf("期望 Records(sw-4v) 返回 3 条历史记录，实际 %d", len(recs))
	}
	arbEvents := 0
	for len(evCh) > 0 {
		ev := <-evCh
		if ev.Kind == core.BusEventArbiter {
			arbEvents++
		}
	}
	if arbEvents != 3 {
		t.Fatalf("期望收到 3 条 BusEventArbiter 广播事件，实际 %d", arbEvents)
	}
}

func TestDirtyWorktreeReplaceSnapshotAndBaseCommitRealGit(t *testing.T) {
	t.Run("snapshot模式保护脏现场零字节丢失且旧目录安全回收新分支独立", func(t *testing.T) {
		ctx := context.Background()
		clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
		store := newMemStore()
		bus, _ := core.NewMemoryBus(0)
		runner := newMockRunner(
			core.HarnessCapability{Name: "claude", Available: true},
			core.HarnessCapability{Name: "codex", Available: true},
		)

		repoDir, baseCommit := initTestGitRepo(t)
		wt := newRealGitWorktree(filepath.Join(t.TempDir(), "worktrees"))
		oldWT, err := wt.Create(ctx, repoDir, "sw-snap", "worker-1")
		if err != nil {
			t.Fatalf("创建旧 worktree 失败: %v", err)
		}

		// 在旧 worktree 制造未提交修改与未追踪新文件（含中文多字节内容）。
		dirtyMain := "package demo\n\n// 半成品改动：保留零字节丢失\nfunc Answer() int { return 99 }\n"
		dirtyUntracked := "package demo\n\nfunc Helper() string { return \"未追踪半成品\" }\n"
		if err := os.WriteFile(filepath.Join(oldWT.Dir, "main.go"), []byte(dirtyMain), 0o644); err != nil {
			t.Fatalf("写入脏修改失败: %v", err)
		}
		if err := os.WriteFile(filepath.Join(oldWT.Dir, "helper.go"), []byte(dirtyUntracked), 0o644); err != nil {
			t.Fatalf("写入未追踪文件失败: %v", err)
		}

		_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-snap", Title: "脏现场快照换血", WorkDir: repoDir, OwnerID: "local", Status: core.SwarmStatusActive})
		_ = store.SaveAgent(ctx, core.AgentInfo{
			ID: "ag-old", SwarmID: "sw-snap", Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking,
			Harness: "claude", Workspace: core.WorkspaceModeWorktree, WorkDir: oldWT.Dir, WorktreeBranch: oldWT.Branch,
			Brief: "实现 Answer 与 Helper",
		})
		oldHandle := core.SessionHandle{AgentID: "ag-old", Harness: "claude", SessionID: "sess-old"}

		eng, err := NewEngine(Config{
			Store:    store,
			Runner:   runner,
			Bus:      bus,
			Worktree: wt,
			Now:      clk.Now,
			Executor: func(_ context.Context, _ ArbiterRequest) (core.ArbiterVerdict, error) {
				return core.ArbiterVerdict{
					Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
					Reason:           "旧会话上下文腐化，但半成品有价值",
					ReplaceBase:      core.ReplaceBaseSnapshot,
					GroundTruthBrief: "基于快照继续补齐边界单测，不要重复改写已完成的 Helper。",
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		eng.TrackAgent(AgentMeta{
			SwarmID:        "sw-snap",
			SliceID:        "worker-1",
			AgentID:        "ag-old",
			AgentName:      "worker-1",
			Role:           core.AgentRoleWorker,
			Harness:        "claude",
			WorkDir:        oldWT.Dir,
			WorktreeBranch: oldWT.Branch,
			BaseCommit:     baseCommit,
			OriginalBrief:  "实现 Answer 与 Helper",
			StartedAt:      clk.Now().Add(-10 * time.Minute),
		}, &oldHandle)

		res, err := eng.HandleAlert(ctx, Alert{
			SwarmID:    "sw-snap",
			SliceID:    "worker-1",
			AgentID:    "ag-old",
			AgentName:  "worker-1",
			AgentRole:  core.AgentRoleWorker,
			Harness:    "claude",
			AgeTurns:   10,
			StartedAt:  clk.Now().Add(-10 * time.Minute),
			ObservedAt: clk.Now(),
			Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "同错误连撞 3 次"}},
		})
		if err != nil {
			t.Fatalf("snapshot 换血执行失败: %v", err)
		}
		rec := res.Record
		if rec == nil || res.Status != RecordStatusApplied {
			t.Fatalf("期望换血记录 applied，实际: %+v", rec)
		}
		if rec.ReplacementAgent != "worker-1-r1" {
			t.Fatalf("期望换血新成员名为 worker-1-r1，实际 %q", rec.ReplacementAgent)
		}
		if rec.SnapshotCommit == "" || rec.SnapshotCommit == baseCommit {
			t.Fatalf("必须生成新的脏现场快照提交，实际 SnapshotCommit=%q base=%q", rec.SnapshotCommit, baseCommit)
		}
		if rec.SnapshotArtifact == "" {
			t.Fatal("必须将完整快照 diff 存入对象柜并返回 artifact:// URI")
		}
		art, err := store.GetArtifact(ctx, rec.SnapshotArtifact)
		if err != nil {
			t.Fatalf("从对象柜读取快照 diff 失败: %v", err)
		}
		if !strings.Contains(string(art.Data), "未追踪半成品") || !strings.Contains(string(art.Data), "return 99") {
			t.Fatalf("对象柜快照 diff 内容不完整:\n%s", string(art.Data))
		}

		// 断言旧进程已 Kill 且旧状态已标记 killed。
		oldAgentAfter, _ := store.GetAgent(ctx, "sw-snap", "worker-1")
		if oldAgentAfter.State != core.AgentStateKilled {
			t.Fatalf("旧成员状态应为 killed，实际 %s", oldAgentAfter.State)
		}
		runner.mu.Lock()
		killedOld := false
		for _, kh := range runner.killed {
			if kh.AgentID == "ag-old" {
				killedOld = true
			}
		}
		var newSpawnReq core.SpawnRequest
		for _, sp := range runner.spawned {
			if sp.AgentName == "worker-1-r1" {
				newSpawnReq = sp
			}
		}
		runner.mu.Unlock()
		if !killedOld {
			t.Fatal("换血第一步必须调用 Runner.Kill 终止旧进程")
		}

		// 断言旧 worktree 目录已安全回收。
		if !res.OldWorktreeCleaned {
			t.Fatal("快照提交后旧 worktree 已干净，应安全回收")
		}
		if _, statErr := os.Stat(oldWT.Dir); !os.IsNotExist(statErr) {
			t.Fatalf("旧 worktree 目录 %s 应已被清理", oldWT.Dir)
		}

		// 断言新 worktree 分支完全独立且零字节代码丢失。
		newAgent, err := store.GetAgent(ctx, "sw-snap", "worker-1-r1")
		if err != nil {
			t.Fatalf("读取新成员失败: %v", err)
		}
		if newAgent.WorktreeBranch == "" || newAgent.WorktreeBranch == oldWT.Branch {
			t.Fatalf("新成员必须拥有全新独立分支，old=%q new=%q", oldWT.Branch, newAgent.WorktreeBranch)
		}
		gotMain, err := os.ReadFile(filepath.Join(newAgent.WorkDir, "main.go"))
		if err != nil || string(gotMain) != dirtyMain {
			t.Fatalf("新 worktree 中 main.go 必须零字节丢失，want=%q got=%q err=%v", dirtyMain, string(gotMain), err)
		}
		gotHelper, err := os.ReadFile(filepath.Join(newAgent.WorkDir, "helper.go"))
		if err != nil || string(gotHelper) != dirtyUntracked {
			t.Fatalf("新 worktree 中未追踪文件 helper.go 必须零字节丢失，want=%q got=%q err=%v", dirtyUntracked, string(gotHelper), err)
		}

		// 验证分支独立性：在新 worktree 提交新改动不影响主仓库与旧快照提交。
		if err := os.WriteFile(filepath.Join(newAgent.WorkDir, "fresh.go"), []byte("package demo\n"), 0o644); err != nil {
			t.Fatalf("在新分支写文件失败: %v", err)
		}
		if _, err := runTestGit(ctx, "-C", newAgent.WorkDir, "add", "-A"); err != nil {
			t.Fatalf("新分支 git add 失败: %v", err)
		}
		if _, err := runTestGit(ctx, "-C", newAgent.WorkDir, "-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "new work"); err != nil {
			t.Fatalf("新分支 git commit 失败: %v", err)
		}
		mainHead, _ := runTestGit(ctx, "-C", repoDir, "rev-parse", "HEAD")
		if strings.TrimSpace(mainHead) != baseCommit {
			t.Fatalf("新分支提交不得污染主仓库 HEAD，want=%s got=%s", baseCommit, strings.TrimSpace(mainHead))
		}
		if !strings.Contains(newSpawnReq.InitialPrompt, rec.SnapshotArtifact) || !strings.Contains(newSpawnReq.InitialPrompt, "实现 Answer 与 Helper") {
			t.Fatalf("新 Worker 启动提示词必须包含一手原始目标与快照 diff 指针:\n%s", newSpawnReq.InitialPrompt)
		}
	})

	t.Run("base_commit模式回滚改烂现场同时仍保留快照diff至对象柜", func(t *testing.T) {
		ctx := context.Background()
		clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
		store := newMemStore()
		bus, _ := core.NewMemoryBus(0)
		runner := newMockRunner(core.HarnessCapability{Name: "codex", Available: true})

		repoDir, baseCommit := initTestGitRepo(t)
		wt := newRealGitWorktree(filepath.Join(t.TempDir(), "worktrees"))
		oldWT, err := wt.Create(ctx, repoDir, "sw-base", "worker-bad")
		if err != nil {
			t.Fatalf("创建旧 worktree 失败: %v", err)
		}

		// 制造被改烂的工作树现场。
		if err := os.WriteFile(filepath.Join(oldWT.Dir, "main.go"), []byte("BROKEN SYNTAX {{{{"), 0o644); err != nil {
			t.Fatalf("写入改烂文件失败: %v", err)
		}
		if err := os.WriteFile(filepath.Join(oldWT.Dir, "junk.tmp"), []byte("garbage"), 0o644); err != nil {
			t.Fatalf("写入垃圾文件失败: %v", err)
		}

		_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-base", Title: "回滚基线换血", WorkDir: repoDir, OwnerID: "local", Status: core.SwarmStatusActive})
		_ = store.SaveAgent(ctx, core.AgentInfo{
			ID: "ag-bad", SwarmID: "sw-base", Name: "worker-bad", Role: core.AgentRoleWorker, State: core.AgentStateWorking,
			Harness: "codex", Workspace: core.WorkspaceModeWorktree, WorkDir: oldWT.Dir, WorktreeBranch: oldWT.Branch,
			Brief: "干净重构 Answer",
		})

		eng, err := NewEngine(Config{
			Store:    store,
			Runner:   runner,
			Bus:      bus,
			Worktree: wt,
			Now:      clk.Now,
			Executor: func(_ context.Context, _ ArbiterRequest) (core.ArbiterVerdict, error) {
				return core.ArbiterVerdict{
					Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
					Reason:           "旧工作树已被改烂，应从干净 base_commit 重新开始",
					ReplaceBase:      core.ReplaceBaseBaseCommit,
					GroundTruthBrief: "从干净基线重新实现 Answer，避开原语法破坏路径。",
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		eng.TrackAgent(AgentMeta{
			SwarmID:        "sw-base",
			SliceID:        "worker-bad",
			AgentID:        "ag-bad",
			AgentName:      "worker-bad",
			Role:           core.AgentRoleWorker,
			Harness:        "codex",
			WorkDir:        oldWT.Dir,
			WorktreeBranch: oldWT.Branch,
			BaseCommit:     baseCommit,
			OriginalBrief:  "干净重构 Answer",
			StartedAt:      clk.Now().Add(-10 * time.Minute),
		}, nil)

		res, err := eng.HandleAlert(ctx, Alert{
			SwarmID:    "sw-base",
			SliceID:    "worker-bad",
			AgentID:    "ag-bad",
			AgentName:  "worker-bad",
			AgentRole:  core.AgentRoleWorker,
			Harness:    "codex",
			AgeTurns:   8,
			StartedAt:  clk.Now().Add(-10 * time.Minute),
			ObservedAt: clk.Now(),
			Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalEditOscillation, Detail: "来回震荡"}},
		})
		if err != nil {
			t.Fatalf("base_commit 换血失败: %v", err)
		}

		// 仍必须先落盘快照 diff 至对象柜（零字节丢失用于审计）。
		if res.Record.SnapshotArtifact == "" {
			t.Fatal("即使回滚 base_commit 也必须把旧脏现场 diff 落盘至对象柜")
		}
		art, err := store.GetArtifact(ctx, res.Record.SnapshotArtifact)
		if err != nil || !strings.Contains(string(art.Data), "BROKEN SYNTAX") {
			t.Fatalf("对象柜应完整留存旧脏现场 diff，err=%v data=%q", err, string(art.Data))
		}

		// 新 worktree 必须回滚至干净 base_commit，不含改烂内容与 junk.tmp。
		newAgent, err := store.GetAgent(ctx, "sw-base", res.Record.ReplacementAgent)
		if err != nil {
			t.Fatalf("读取新成员失败: %v", err)
		}
		gotMain, err := os.ReadFile(filepath.Join(newAgent.WorkDir, "main.go"))
		if err != nil || !strings.Contains(string(gotMain), "return 1") || strings.Contains(string(gotMain), "BROKEN SYNTAX") {
			t.Fatalf("base_commit 模式新 worktree 必须恢复为干净基线，实际: %q", string(gotMain))
		}
		if _, err := os.Stat(filepath.Join(newAgent.WorkDir, "junk.tmp")); !os.IsNotExist(err) {
			t.Fatal("base_commit 模式新 worktree 不应包含旧垃圾文件 junk.tmp")
		}
		if !res.OldWorktreeCleaned {
			t.Fatal("旧 worktree 目录应已被安全回收")
		}
		if _, err := os.Stat(oldWT.Dir); !os.IsNotExist(err) {
			t.Fatalf("旧 worktree 目录 %s 应不存在", oldWT.Dir)
		}
	})
}

func TestEngineSliceReplacementCapAutoEscalateAndSwarmCaps(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	runner := newMockRunner(core.HarnessCapability{Name: "codex", Available: true})

	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-r2", Title: "换血上限测试", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-0", SwarmID: "sw-r2", Name: "worker-x", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "codex", Workspace: core.WorkspaceModeInherit, Brief: "slice-x"})

	var execCalls atomic.Int32
	eng, err := NewEngine(Config{
		Store:  store,
		Runner: runner,
		Bus:    bus,
		Now:    clk.Now,
		GuardConfig: GuardConfig{
			Cooldown:                5 * time.Minute,
			MaxReplacementsPerSlice: 2,
			Now:                     clk.Now,
		},
		Executor: func(_ context.Context, _ ArbiterRequest) (core.ArbiterVerdict, error) {
			execCalls.Add(1)
			return core.ArbiterVerdict{
				Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
				Reason:           "持续卡死，换血重试",
				GroundTruthBrief: "重新执行 slice-x",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	started := clk.Now().Add(-10 * time.Minute)
	eng.TrackAgent(AgentMeta{SwarmID: "sw-r2", SliceID: "worker-x", AgentID: "ag-0", AgentName: "worker-x", Role: core.AgentRoleWorker, Harness: "codex", OriginalBrief: "slice-x", StartedAt: started}, nil)

	// 换血 1: worker-x -> worker-x-r1
	r1, err := eng.HandleAlert(ctx, Alert{SwarmID: "sw-r2", SliceID: "worker-x", AgentName: "worker-x", AgentRole: core.AgentRoleWorker, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "fail-1"}}})
	if err != nil || r1.Record.ReplacementAgent != "worker-x-r1" {
		t.Fatalf("第 1 次换血失败: res=%+v err=%v", r1, err)
	}

	// 换血 2: worker-x-r1 -> worker-x-r2（越过冷却窗）
	clk.Advance(6 * time.Minute)
	r2, err := eng.HandleAlert(ctx, Alert{SwarmID: "sw-r2", SliceID: "worker-x", AgentName: "worker-x-r1", AgentRole: core.AgentRoleWorker, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "fail-2"}}})
	if err != nil || r2.Record.ReplacementAgent != "worker-x-r2" {
		t.Fatalf("第 2 次换血失败: res=%+v err=%v", r2, err)
	}

	// 第 3 次触发：已达单切片换血上限 2，必须自动聚合 escalate_human，不再调用 LLM 裁判也不再派生 worker-x-r3！
	clk.Advance(6 * time.Minute)
	r3, err := eng.HandleAlert(ctx, Alert{SwarmID: "sw-r2", SliceID: "worker-x", AgentName: "worker-x-r2", AgentRole: core.AgentRoleWorker, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "fail-3"}}})
	if err != nil {
		t.Fatalf("第 3 次触发自动升级不应返回错误: %v", err)
	}
	if r3.Action != GuardEscalateHuman || r3.Record == nil || !r3.AutoEscalated || r3.Record.Decision != core.ArbiterDecisionEscalateHuman {
		t.Fatalf("超过 2 次换血后必须自动升级为 escalate_human，实际: %+v", r3)
	}
	if execCalls.Load() != 2 {
		t.Fatalf("第 3 次自动升级不应再调用白纸裁判，期望调用 2 次，实际 %d 次", execCalls.Load())
	}
	if _, err := store.GetAgent(ctx, "sw-r2", "worker-x-r3"); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("超限后绝不得继续盲换派生 worker-x-r3")
	}
	if len(eng.Escalations("sw-r2")) != 1 {
		t.Fatalf("期望写入 1 条聚合待问升级记录，实际 %d", len(eng.Escalations("sw-r2")))
	}
}

func TestEngineSingleFlightConcurrentTriggersAndTimeoutDegradationZeroRecursion(t *testing.T) {
	t.Run("并发触发同一切片自动单飞合并为1次裁决", func(t *testing.T) {
		ctx := context.Background()
		clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
		store := newMemStore()
		bus, _ := core.NewMemoryBus(0)
		_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-sf2", Title: "并发单飞", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
		_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-sf", SwarmID: "sw-sf2", Name: "worker-sf", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "claude", Workspace: core.WorkspaceModeInherit})

		var calls atomic.Int32
		releaseExec := make(chan struct{})
		enteredExec := make(chan struct{}, 1)

		eng, err := NewEngine(Config{
			Store: store,
			Bus:   bus,
			Now:   clk.Now,
			Executor: func(_ context.Context, _ ArbiterRequest) (core.ArbiterVerdict, error) {
				calls.Add(1)
				select {
				case enteredExec <- struct{}{}:
				default:
				}
				<-releaseExec
				return core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "并发合并后仅裁决一次"}, nil
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}

		started := clk.Now().Add(-10 * time.Minute)
		eng.TrackAgent(AgentMeta{SwarmID: "sw-sf2", SliceID: "worker-sf", AgentID: "ag-sf", AgentName: "worker-sf", Role: core.AgentRoleWorker, Harness: "claude", StartedAt: started}, nil)

		const n = 8
		var wg sync.WaitGroup
		wg.Add(n)
		results := make([]HandleResult, n)
		errs := make([]error, n)

		// 先启动 1 个进入执行态，确保其余并发调用全部命中 Single-Flight 合并。
		go func() {
			defer wg.Done()
			results[0], errs[0] = eng.HandleAlert(ctx, Alert{SwarmID: "sw-sf2", SliceID: "worker-sf", AgentName: "worker-sf", AgentRole: core.AgentRoleWorker, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "s0"}}})
		}()
		<-enteredExec

		for i := 1; i < n; i++ {
			go func(idx int) {
				defer wg.Done()
				results[idx], errs[idx] = eng.HandleAlert(ctx, Alert{SwarmID: "sw-sf2", SliceID: "worker-sf", AgentName: "worker-sf", AgentRole: core.AgentRoleWorker, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalEditOscillation, Detail: fmt.Sprintf("s%d", idx)}}})
			}(i)
		}
		// 稍等让并发请求汇入单飞等待，再放行唯一一次执行。
		time.Sleep(30 * time.Millisecond)
		close(releaseExec)
		wg.Wait()

		for i := 0; i < n; i++ {
			if errs[i] != nil {
				t.Fatalf("goroutine %d 返回错误: %v", i, errs[i])
			}
		}
		if calls.Load() != 1 {
			t.Fatalf("并发触发同一切片必须仅执行 1 次 Arbiter，实际 %d 次", calls.Load())
		}
		if len(eng.Records("sw-sf2")) != 1 {
			t.Fatalf("历史记录应仅有 1 条单飞裁决记录，实际 %d 条", len(eng.Records("sw-sf2")))
		}
	})

	t.Run("Arbiter超时保守降级记日志温和通知且零递归零误杀", func(t *testing.T) {
		ctx := context.Background()
		clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
		store := newMemStore()
		bus, _ := core.NewMemoryBus(0)
		runner := newMockRunner(core.HarnessCapability{Name: "claude", Available: true}, core.HarnessCapability{Name: "codex", Available: true})

		_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-to", Title: "超时降级", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
		_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-live", SwarmID: "sw-to", Name: "worker-live", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "claude", Workspace: core.WorkspaceModeInherit})

		var logs []string
		var logMu sync.Mutex
		eng, err := NewEngine(Config{
			Store:  store,
			Runner: runner,
			Bus:    bus,
			Now:    clk.Now,
			GuardConfig: GuardConfig{
				ArbiterTimeout: 60 * time.Millisecond,
				Now:            clk.Now,
			},
			Logger: func(format string, args ...any) {
				logMu.Lock()
				logs = append(logs, fmt.Sprintf(format, args...))
				logMu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}

		// 默认 Runner 路径下白纸裁判永不回传 verdict -> 命中 60ms 硬超时。
		started := clk.Now().Add(-10 * time.Minute)
		eng.TrackAgent(AgentMeta{SwarmID: "sw-to", SliceID: "worker-live", AgentID: "ag-live", AgentName: "worker-live", Role: core.AgentRoleWorker, Harness: "claude", StartedAt: started}, nil)

		res, err := eng.HandleAlert(ctx, Alert{
			SwarmID:    "sw-to",
			SliceID:    "worker-live",
			AgentID:    "ag-live",
			AgentName:  "worker-live",
			AgentRole:  core.AgentRoleWorker,
			Harness:    "claude",
			AgeTurns:   6,
			StartedAt:  started,
			ObservedAt: clk.Now(),
			Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "err"}},
		})
		if err != nil {
			t.Fatalf("Arbiter 超时应保守降级而非向上抛致命错误，实际 err=%v", err)
		}
		if res.Record == nil || res.Status != RecordStatusDegraded {
			t.Fatalf("超时后记录状态必须为 degraded，实际: %+v", res.Record)
		}

		// 验证零递归：仅启动过 1 个 Arbiter 且已回收，绝未拉起第 2 个 Arbiter；原 Worker 仍为 working 未被误杀。
		runner.mu.Lock()
		arbCount := 0
		killedWorker := false
		for _, sp := range runner.spawned {
			if sp.Role == core.AgentRoleArbiter {
				arbCount++
			}
		}
		for _, kh := range runner.killed {
			if kh.AgentID == "ag-live" {
				killedWorker = true
			}
		}
		runner.mu.Unlock()
		if arbCount != 1 {
			t.Fatalf("超时降级绝不得递归拉起新 Arbiter，期望启动 1 次，实际 %d 次", arbCount)
		}
		if killedWorker {
			t.Fatal("超时降级必须保守保留原 Worker，不得误杀")
		}
		workerAfter, _ := store.GetAgent(ctx, "sw-to", "worker-live")
		if workerAfter.State != core.AgentStateWorking {
			t.Fatalf("原 Worker 状态应保持 working，实际 %s", workerAfter.State)
		}

		// 验证记日志与温和无 @mention 通知。
		logMu.Lock()
		logCount := len(logs)
		logMu.Unlock()
		if logCount == 0 {
			t.Fatal("超时降级应输出日志记录")
		}
		msgs, _ := store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-to"})
		if len(msgs.Messages) != 1 || !strings.Contains(msgs.Messages[0].Text, "[arbiter degraded]") || len(msgs.Messages[0].Mentions) != 0 {
			t.Fatalf("超时降级应写入 1 条无 @mention 的温和通知，实际: %+v", msgs.Messages)
		}
		if eng.Guard().ActiveArbiters("sw-to") != 0 {
			t.Fatalf("超时退出后活跃 Arbiter 计数必须归零，实际 %d", eng.Guard().ActiveArbiters("sw-to"))
		}
	})
}

func TestEngineObserveEventEndToEndColdStartAndSwarmHardCaps(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-e2e", Title: "端到端护栏测试", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
	for i := 1; i <= 7; i++ {
		name := fmt.Sprintf("worker-%d", i)
		_ = store.SaveAgent(ctx, core.AgentInfo{
			ID: fmt.Sprintf("ag-%d", i), SwarmID: "sw-e2e", Name: name, Role: core.AgentRoleWorker,
			State: core.AgentStateWorking, Harness: "claude", Workspace: core.WorkspaceModeInherit, Brief: "slice-" + name,
		})
	}

	var execCount atomic.Int32
	gate := make(chan struct{})
	inExec := make(chan struct{}, 2)

	eng, err := NewEngine(Config{
		Store: store,
		Bus:   bus,
		Now:   clk.Now,
		GuardConfig: GuardConfig{
			ColdStartGraceTurns:    3,
			ColdStartGraceDuration: 3 * time.Minute,
			MaxConcurrentArbiters:  2,
			MaxArbitersPerSwarm:    6,
			Now:                    clk.Now,
		},
		Executor: func(_ context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
			n := execCount.Add(1)
			if len(req.Pack.RecentErrors) > DefaultMaxRecentErrors {
				t.Errorf("Ground-Truth Pack 最多仅包含 5 条客观报错，实际 %d 条", len(req.Pack.RecentErrors))
			}
			if n <= 2 {
				inExec <- struct{}{}
				<-gate
			}
			return core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "放行"}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}

	// 1. 新 Worker 在冷启动宽限期内（第 1 分钟）连续 3 次同错误测试失败，应被 Guard 抑制（防 TDD 红测误报）。
	eng.TrackAgent(AgentMeta{SwarmID: "sw-e2e", SliceID: "worker-1", AgentID: "ag-1", AgentName: "worker-1", Role: core.AgentRoleWorker, Harness: "claude", StartedAt: clk.Now()}, nil)
	clk.Advance(time.Minute)
	var coldRes HandleResult
	for i := 0; i < 3; i++ {
		coldRes, err = eng.ObserveEvent(ctx, "sw-e2e", "worker-1", core.RunnerEvent{
			Kind: core.RunnerEventToolCall, AgentID: "ag-1", ToolName: "bash", ToolArgs: `{"command":"go test ./..."}`, Error: "FAIL: red test", ObservedAt: clk.Now(),
		})
		if err != nil {
			t.Fatalf("ObserveEvent 失败: %v", err)
		}
	}
	if !coldRes.Suppressed || coldRes.Action != GuardColdStartGrace {
		t.Fatalf("冷启动 TDD 红测阶段应返回 GuardColdStartGrace，实际: %+v", coldRes)
	}
	if execCount.Load() != 0 {
		t.Fatalf("冷启动宽限抑制时绝不应调用 Arbiter，实际 %d", execCount.Load())
	}

	// 2. 冷启动期内遇到 CONTEXT_OVERFLOW 硬触发，必须立即绕过宽限并占用 1 个 Swarm 并发名额。
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		res, err := eng.ObserveEvent(ctx, "sw-e2e", "worker-1", core.RunnerEvent{
			Kind: core.RunnerEventTurnFailed, AgentID: "ag-1", Error: "CONTEXT_OVERFLOW: max window", ObservedAt: clk.Now(),
		})
		if err != nil || res.Record == nil {
			t.Errorf("worker-1 硬触发应放行执行: res=%+v err=%v", res, err)
		}
	}()

	// 同时注册 worker-2..7 为已过冷启动期的老成员。
	oldStart := clk.Now().Add(-10 * time.Minute)
	for i := 2; i <= 7; i++ {
		name := fmt.Sprintf("worker-%d", i)
		eng.TrackAgent(AgentMeta{SwarmID: "sw-e2e", SliceID: name, AgentID: fmt.Sprintf("ag-%d", i), AgentName: name, Role: core.AgentRoleWorker, Harness: "claude", StartedAt: oldStart}, nil)
	}

	go func() {
		defer wg.Done()
		res, err := eng.HandleAlert(ctx, Alert{
			SwarmID: "sw-e2e", SliceID: "worker-2", AgentID: "ag-2", AgentName: "worker-2", AgentRole: core.AgentRoleWorker,
			AgeTurns: 8, StartedAt: oldStart, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "e2"}},
		})
		if err != nil || res.Record == nil {
			t.Errorf("worker-2 应放行执行: res=%+v err=%v", res, err)
		}
	}()

	// 等待 2 个并发 Arbiter 全部进入执行态后，第 3 个切片必须命中 MaxConcurrentArbiters=2 硬顶。
	<-inExec
	<-inExec
	resCap, err := eng.HandleAlert(ctx, Alert{
		SwarmID: "sw-e2e", SliceID: "worker-3", AgentID: "ag-3", AgentName: "worker-3", AgentRole: core.AgentRoleWorker,
		AgeTurns: 8, StartedAt: oldStart, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "e3"}},
	})
	if err != nil {
		t.Fatalf("并发硬顶拦截不应返回错误: %v", err)
	}
	if !resCap.Suppressed || resCap.Action != GuardSwarmConcurrencyCap {
		t.Fatalf("第 3 个并发切片应命中 GuardSwarmConcurrencyCap，实际: %+v", resCap)
	}

	close(gate)
	wg.Wait()

	// 3. 继续执行 worker-3..6 共 4 次达到 Swarm 总配额 6/6，第 7 次（worker-7）必须命中 GuardSwarmQuotaExhausted。
	for i := 3; i <= 6; i++ {
		name := fmt.Sprintf("worker-%d", i)
		res, err := eng.HandleAlert(ctx, Alert{
			SwarmID: "sw-e2e", SliceID: name, AgentID: fmt.Sprintf("ag-%d", i), AgentName: name, AgentRole: core.AgentRoleWorker,
			AgeTurns: 8, StartedAt: oldStart, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "err"}},
		})
		if err != nil || res.Record == nil {
			t.Fatalf("%s 未达总配额应放行: res=%+v err=%v", name, res, err)
		}
	}
	resQuota, err := eng.HandleAlert(ctx, Alert{
		SwarmID: "sw-e2e", SliceID: "worker-7", AgentID: "ag-7", AgentName: "worker-7", AgentRole: core.AgentRoleWorker,
		AgeTurns: 8, StartedAt: oldStart, ObservedAt: clk.Now(), Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "err"}},
	})
	if err != nil {
		t.Fatalf("总配额硬顶拦截不应返回错误: %v", err)
	}
	if !resQuota.Suppressed || resQuota.Action != GuardSwarmQuotaExhausted {
		t.Fatalf("第 7 次应命中 GuardSwarmQuotaExhausted，实际: %+v", resQuota)
	}
	if execCount.Load() != 6 {
		t.Fatalf("Swarm 级硬顶 6 次下 Arbiter 总执行次数应恰好为 6，实际 %d", execCount.Load())
	}
}

func TestEngineLifecycleHelpersAndEvaluateDue(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-due", Title: "默认标题", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-due", SwarmID: "sw-due", Name: "worker-due", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "claude", Workspace: core.WorkspaceModeInherit, Brief: "slice-due"})

	var capturedGoal string
	eng, err := NewEngine(Config{
		Store: store,
		Bus:   bus,
		Now:   clk.Now,
		MonitorConfig: MonitorConfig{
			AuditDuration:      20 * time.Minute,
			SoftDurationBudget: 30 * time.Minute,
			Now:                clk.Now,
		},
		Executor: func(_ context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
			capturedGoal = req.Pack.Goal
			return core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "定期抽检通过"}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}

	// Arbiter 角色直接发入 HandleAlert 也必须被硬拦截。
	arbRes, err := eng.HandleAlert(ctx, Alert{SwarmID: "sw-due", AgentName: "arbiter-x", AgentRole: core.AgentRoleArbiter, Hard: true})
	if err != nil || !arbRes.Suppressed || arbRes.Action != GuardRejectedArbiterRole {
		t.Fatalf("HandleAlert 必须硬拒 Arbiter 角色，实际: %+v err=%v", arbRes, err)
	}

	eng.SetSwarmGoal("sw-due", "顶层目标：完成全链路旁路监测")
	eng.TrackAgent(AgentMeta{
		SwarmID:       "sw-due",
		SliceID:       "worker-due",
		AgentID:       "ag-due",
		AgentName:     "worker-due",
		Role:          core.AgentRoleWorker,
		Harness:       "claude",
		OriginalBrief: "slice-due",
		StartedAt:     clk.Now(),
	}, nil)

	// 记录真实原生 compact_count=2 与一次有效进度，推进至 21 分钟后由 EvaluateDue 触发 L3 抽检。
	if _, err := eng.ObserveEvent(ctx, "sw-due", "worker-due", core.RunnerEvent{
		Kind: core.RunnerEventCompacted, AgentID: "ag-due", CompactCount: intPtr(2), ObservedAt: clk.Now(),
	}); err != nil {
		t.Fatalf("ObserveEvent 失败: %v", err)
	}
	eng.RecordProgress("sw-due", "worker-due", ProgressReport{Kind: "checkpoint", ObservedAt: clk.Now()})
	if _, err := eng.RecordDiffStat(ctx, "sw-due", "worker-due", core.WorktreeDiff{ChangedFiles: []string{"x.go"}, Insertions: 5, Dirty: true}); err != nil {
		t.Fatalf("RecordDiffStat 失败: %v", err)
	}

	clk.Advance(21 * time.Minute)
	results, err := eng.EvaluateDue(ctx)
	if err != nil {
		t.Fatalf("EvaluateDue 失败: %v", err)
	}
	if len(results) != 1 || results[0].Record == nil || results[0].Status != RecordStatusApplied {
		t.Fatalf("期望 EvaluateDue 触发 1 次 L3 定期抽检，实际: %+v", results)
	}
	if capturedGoal != "顶层目标：完成全链路旁路监测" {
		t.Fatalf("SetSwarmGoal 未生效，实际 Goal=%q", capturedGoal)
	}
	if len(eng.Records("")) != 1 {
		t.Fatalf("Records(\"\") 应返回跨蜂群聚合记录，实际 %d", len(eng.Records("")))
	}

	eng.UntrackAgent("sw-due", "worker-due")
	if _, ok := eng.Monitor().Footprint("sw-due", "worker-due"); ok {
		t.Fatal("UntrackAgent 后不应再保留监测轨迹")
	}
}

// TestArbiterEndpointFuncInjectionAndCleanup 验证 P0-1 白纸裁判动态归因端点注入、defer cleanup 释放与默认回退。
func TestArbiterEndpointFuncInjectionAndCleanup(t *testing.T) {
	t.Run("注入 ArbiterEndpointFunc 传递 /mcp/a/<tok>/arbiter 并在裁决结束后自动 cleanup", func(t *testing.T) {
		ctx := context.Background()
		clk := newFakeClock(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC))
		store := newMemStore()
		bus, _ := core.NewMemoryBus(0)
		_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-arb-ep", Title: "裁判归因测试", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
		_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-1", SwarmID: "sw-arb-ep", Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "antigravity", Workspace: core.WorkspaceModeInherit, Brief: "slice-1"})

		runner := newMockRunner(
			core.HarnessCapability{Name: "antigravity", Available: true, Binary: "agy"},
			core.HarnessCapability{Name: "claude", Available: true, Binary: "claude"},
		)

		var (
			eng          *Engine
			cleanupCount atomic.Int32
			boundArbName string
			boundURL     string
		)
		runner.onSendTurn = func(sendCtx context.Context, handle core.SessionHandle, _ core.TurnRequest, _ chan core.RunnerEvent) {
			if !strings.HasPrefix(handle.AgentID, "arb-") {
				return
			}
			// 模拟裁判进程经归因路径回调 verdict，ReceiveVerdict 精准匹配动态生成的 arbiterName。
			_ = eng.ReceiveVerdict(sendCtx, "sw-arb-ep", boundArbName, core.ArbiterVerdict{
				Decision: core.ArbiterDecisionContinue,
				Reason:   "归因路径裁决闭环成功",
			})
		}

		var err error
		eng, err = NewEngine(Config{
			Store:      store,
			Runner:     runner,
			Bus:        bus,
			MCPBaseURL: "http://127.0.0.1:17620",
			Now:        clk.Now,
			ArbiterEndpointFunc: func(swarmID, arbiterName string) (string, func()) {
				boundArbName = arbiterName
				boundURL = fmt.Sprintf("http://127.0.0.1:17620/mcp/a/tok-%s/arbiter", arbiterName)
				return boundURL, func() {
					cleanupCount.Add(1)
				}
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}

		res, err := eng.HandleAlert(ctx, Alert{
			SwarmID:    "sw-arb-ep",
			SliceID:    "worker-1",
			AgentID:    "ag-1",
			AgentName:  "worker-1",
			AgentRole:  core.AgentRoleWorker,
			Harness:    "antigravity",
			Hard:       true,
			AgeTurns:   4,
			StartedAt:  clk.Now().Add(-5 * time.Minute),
			ObservedAt: clk.Now(),
			Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalContextOverflow, Detail: "context overflow"}},
		})
		if err != nil {
			t.Fatalf("HandleAlert 失败: %v", err)
		}
		if res.Record == nil || res.Status != RecordStatusApplied {
			t.Fatalf("期望裁决成功 applied，实际: %+v", res)
		}
		if cleanupCount.Load() != 1 {
			t.Fatalf("裁判结束后必须恰好调用 1 次 cleanup，实际 %d", cleanupCount.Load())
		}

		runner.mu.Lock()
		if len(runner.spawned) != 1 {
			runner.mu.Unlock()
			t.Fatalf("期望 Spawn 1 次白纸裁判，实际 %d", len(runner.spawned))
		}
		gotURL := runner.spawned[0].MCPEndpointURL
		runner.mu.Unlock()
		if gotURL != boundURL || !strings.Contains(gotURL, "/mcp/a/") || !strings.HasSuffix(gotURL, "/arbiter") {
			t.Fatalf("白纸裁判 SpawnRequest.MCPEndpointURL 应为动态归因 URL %q，实际 %q", boundURL, gotURL)
		}
	})

	t.Run("裁判超时降级时仍保证调用 defer cleanup", func(t *testing.T) {
		ctx := context.Background()
		clk := newFakeClock(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC))
		store := newMemStore()
		_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-arb-to", Title: "超时清理测试", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
		_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-1", SwarmID: "sw-arb-to", Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "claude", Workspace: core.WorkspaceModeInherit})

		runner := newMockRunner(core.HarnessCapability{Name: "codex", Available: true})
		var cleanupCount atomic.Int32
		eng, err := NewEngine(Config{
			Store:       store,
			Runner:      runner,
			Now:         clk.Now,
			GuardConfig: GuardConfig{ArbiterTimeout: 40 * time.Millisecond, Now: clk.Now},
			ArbiterEndpointFunc: func(_, arbiterName string) (string, func()) {
				return "http://127.0.0.1:17620/mcp/a/tok-timeout/arbiter", func() {
					cleanupCount.Add(1)
				}
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}

		res, err := eng.HandleAlert(ctx, Alert{
			SwarmID:    "sw-arb-to",
			SliceID:    "worker-1",
			AgentID:    "ag-1",
			AgentName:  "worker-1",
			AgentRole:  core.AgentRoleWorker,
			Harness:    "claude",
			Hard:       true,
			StartedAt:  clk.Now().Add(-5 * time.Minute),
			ObservedAt: clk.Now(),
			Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalAbnormalExit, Detail: "exit 137"}},
		})
		if err != nil {
			t.Fatalf("保守降级不应返回上层错误: %v", err)
		}
		if res.Record == nil || res.Status != RecordStatusDegraded {
			t.Fatalf("期望超时后保守降级为 degraded，实际: %+v", res)
		}
		if cleanupCount.Load() != 1 {
			t.Fatalf("超时降级路径也必须调用 1 次 defer cleanup，实际 %d", cleanupCount.Load())
		}
	})

	t.Run("未注入 ArbiterEndpointFunc 时默认回退 MCPBaseURL + /mcp/arbiter", func(t *testing.T) {
		ctx := context.Background()
		clk := newFakeClock(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC))
		store := newMemStore()
		_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-arb-fb", Title: "回退测试", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
		_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-1", SwarmID: "sw-arb-fb", Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "claude", Workspace: core.WorkspaceModeInherit})

		runner := newMockRunner(core.HarnessCapability{Name: "codex", Available: true})
		var eng *Engine
		runner.onSendTurn = func(sendCtx context.Context, handle core.SessionHandle, _ core.TurnRequest, _ chan core.RunnerEvent) {
			runner.mu.Lock()
			var arbName string
			for _, sp := range runner.spawned {
				if sp.AgentID == handle.AgentID {
					arbName = sp.AgentName
				}
			}
			runner.mu.Unlock()
			_ = eng.ReceiveVerdict(sendCtx, "sw-arb-fb", arbName, core.ArbiterVerdict{
				Decision: core.ArbiterDecisionContinue,
				Reason:   "ok",
			})
		}

		var err error
		eng, err = NewEngine(Config{
			Store:      store,
			Runner:     runner,
			MCPBaseURL: "http://127.0.0.1:17620",
			Now:        clk.Now,
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}

		if _, err := eng.HandleAlert(ctx, Alert{
			SwarmID:    "sw-arb-fb",
			SliceID:    "worker-1",
			AgentID:    "ag-1",
			AgentName:  "worker-1",
			AgentRole:  core.AgentRoleWorker,
			Harness:    "claude",
			Hard:       true,
			StartedAt:  clk.Now().Add(-5 * time.Minute),
			ObservedAt: clk.Now(),
			Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalAbnormalExit, Detail: "exit 137"}},
		}); err != nil {
			t.Fatalf("HandleAlert 失败: %v", err)
		}
		runner.mu.Lock()
		gotURL := runner.spawned[0].MCPEndpointURL
		runner.mu.Unlock()
		if gotURL != "http://127.0.0.1:17620/mcp/arbiter" {
			t.Fatalf("未注入 ArbiterEndpointFunc 应默认回退 /mcp/arbiter，实际 %q", gotURL)
		}
	})
}

// TestSelectArbiterHarnessFamilyDeduplication 验证 P1-1c 裁判驱动按真实模型家族去重选型，
// 过滤 acp 与未配置二进制的 sdk，杜绝 antigravity 选出 acp(同为 agy) 伪异构。
func TestSelectArbiterHarnessFamilyDeduplication(t *testing.T) {
	cases := []struct {
		name          string
		targetHarness string
		caps          []core.HarnessCapability
		want          string
	}{
		{
			name:          "antigravity 被审时跳过 acp 和未配置 sdk 优先选 claude",
			targetHarness: "antigravity",
			caps: []core.HarnessCapability{
				{Name: "acp", Available: true, Binary: "/usr/local/bin/agy"},
				{Name: "antigravity", Available: true, Binary: "/usr/local/bin/agy"},
				{Name: "claude", Available: true, Binary: "/usr/local/bin/claude"},
				{Name: "codex", Available: true, Binary: "/usr/local/bin/codex"},
				{Name: "sdk", Available: true, Binary: "nerv-sdk-worker"},
			},
			want: "claude",
		},
		{
			name:          "claude 被审且仅剩 antigravity+acp+sdk 时选 antigravity",
			targetHarness: "claude",
			caps: []core.HarnessCapability{
				{Name: "acp", Available: true, Binary: "agy"},
				{Name: "antigravity", Available: true, Binary: "agy"},
				{Name: "claude", Available: true},
				{Name: "sdk", Available: true, Binary: ""},
			},
			want: "antigravity",
		},
		{
			name:          "仅单一真实家族 antigravity+acp+sdk 时退化用 antigravity 绝不选 acp/sdk",
			targetHarness: "antigravity",
			caps: []core.HarnessCapability{
				{Name: "acp", Available: true, Binary: "agy"},
				{Name: "antigravity", Available: true, Binary: "agy"},
				{Name: "sdk", Available: true, Binary: "nerv-sdk-worker"},
			},
			want: "antigravity",
		},
		{
			name:          "配置了真实二进制的 sdk 可作为异构裁判",
			targetHarness: "antigravity",
			caps: []core.HarnessCapability{
				{Name: "acp", Available: true, Binary: "agy"},
				{Name: "antigravity", Available: true, Binary: "agy"},
				{Name: "sdk", Available: true, Binary: "/opt/nerv/custom-sdk-worker"},
			},
			want: "sdk",
		},
		{
			name:          "无任何真实驱动时才允许兜底使用 acp",
			targetHarness: "antigravity",
			caps: []core.HarnessCapability{
				{Name: "acp", Available: true, Binary: "agy"},
			},
			want: "acp",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng, err := NewEngine(Config{
				Store:  newMemStore(),
				Runner: newMockRunner(tc.caps...),
			})
			if err != nil {
				t.Fatalf("创建 Engine 失败: %v", err)
			}
			got := eng.selectArbiterHarness(context.Background(), tc.targetHarness)
			if got != tc.want {
				t.Fatalf("selectArbiterHarness(%q) = %q, want %q", tc.targetHarness, got, tc.want)
			}
		})
	}
}
