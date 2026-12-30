package clitui

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// 本文件使用纯 Go 标准库 net/http + encoding/json 对接 vnext/api HTTP/JSON + 双路 SSE 契约。
// 零 vnext/**、internal/**、pkg/spi 导入，内置回环免代理 Transport 防止本机 socks5/HTTP 代理劫持。

const (
	defaultVNextBaseURL        = "http://127.0.0.1:7620"
	vnextServeAddrSubpath      = ".nerv-swarm"
	vnextServeAddrFilename     = "serve.addr"
	vnextDefaultRequestTimeout = 10 * time.Second
	vnextHealthzTimeout        = 600 * time.Millisecond
	vnextMaxJSONBytes          = 8 * 1024 * 1024
	vnextMaxArtifactBytes      = 2 * 1024 * 1024
	vnextDefaultMessageTail    = 100
	vnextDefaultMemoryLimit    = 50
	vnextDefaultForumLimit     = 50
)

// VNextBackendConfig 配置 vNext HTTP/JSON + SSE 客户端适配器。
type VNextBackendConfig struct {
	BaseURL string
	Token   string
	NowFn   func() time.Time
}

// VNextBackend 实现 BoardBackend，驱动主线新 TUI 作为 vNext 纯玻璃观察窗与干净主对话入口。
type VNextBackend struct {
	baseURL    string
	token      string
	httpClient *http.Client
	sseClient  *http.Client
	nowFn      func() time.Time
}

var _ BoardBackend = (*VNextBackend)(nil)

// NewVNextBackend 构造带回环免代理保护的 vNext REST + SSE 客户端适配器。
func NewVNextBackend(cfg VNextBackendConfig) *VNextBackend {
	base := NormalizeVNextBaseURL(cfg.BaseURL)
	if base == "" {
		base = defaultVNextBaseURL
	}
	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}
	return &VNextBackend{
		baseURL: base,
		token:   strings.TrimSpace(cfg.Token),
		httpClient: &http.Client{
			Transport: newVNextLoopbackSafeTransport(),
			Timeout:   vnextDefaultRequestTimeout,
		},
		sseClient: &http.Client{
			Transport: newVNextLoopbackSafeTransport(),
			Timeout:   0, // SSE 长连接不设整请求超时，由上下文与心跳控制生命周期
		},
		nowFn: nowFn,
	}
}

// BaseURL 返回归一化后的 nerv-swarm 服务基地址。
func (b *VNextBackend) BaseURL() string { return b.baseURL }

// NormalizeVNextBaseURL 规范化 HTTP(S) 基地址，去掉尾部斜杠并补齐默认 http:// 协议头。
func NormalizeVNextBaseURL(raw string) string {
	s := strings.TrimRight(strings.TrimSpace(raw), "/")
	if s == "" {
		return ""
	}
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "http://" + s
	}
	return s
}

// DiscoverServeAddr 读取 <dataDir>/serve.addr（dataDir 留空时默认探测 <homeDir>/.nerv-swarm/serve.addr）。
func DiscoverServeAddr(dataDir, homeDir string) (string, bool) {
	dir := strings.TrimSpace(dataDir)
	if dir != "" {
		dir = expandHomePath(dir, homeDir)
	} else {
		home := strings.TrimSpace(homeDir)
		if home == "" {
			var err error
			home, err = os.UserHomeDir()
			if err != nil || home == "" {
				return "", false
			}
		}
		dir = filepath.Join(home, vnextServeAddrSubpath)
	}
	raw, err := os.ReadFile(filepath.Join(dir, vnextServeAddrFilename))
	if err != nil {
		return "", false
	}
	addr := NormalizeVNextBaseURL(string(raw))
	if addr == "" {
		return "", false
	}
	return addr, true
}

// ResolveServeAddr 按优先级解析 nerv-swarm HTTP 地址：
// 显式 --addr → NERV_SWARM_ADDR → <NERV_SWARM_DATA_DIR|~/.nerv-swarm>/serve.addr → http://127.0.0.1:7620。
func ResolveServeAddr(explicitAddr, envAddr, dataDir, homeDir string) string {
	if addr := NormalizeVNextBaseURL(explicitAddr); addr != "" {
		return addr
	}
	if addr := NormalizeVNextBaseURL(envAddr); addr != "" {
		return addr
	}
	if discovered, ok := DiscoverServeAddr(dataDir, homeDir); ok {
		return discovered
	}
	return defaultVNextBaseURL
}

func expandHomePath(raw, homeDir string) string {
	s := strings.TrimSpace(raw)
	if s == "~" || strings.HasPrefix(s, "~/") {
		home := strings.TrimSpace(homeDir)
		if home == "" {
			home, _ = os.UserHomeDir()
		}
		if home != "" {
			if s == "~" {
				return home
			}
			return filepath.Join(home, s[2:])
		}
	}
	return s
}

// ProbeVNextHealthz 使用回环免代理短超时探测目标地址的 GET /healthz 是否返回 {"ok": true}。
func ProbeVNextHealthz(ctx context.Context, baseURL string) error {
	endpoint := NormalizeVNextBaseURL(baseURL)
	if endpoint == "" {
		return errors.New("vNext 服务地址为空")
	}
	probeCtx, cancel := context.WithTimeout(parentOrBg(ctx), vnextHealthzTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, endpoint+"/healthz", nil)
	if err != nil {
		return fmt.Errorf("构造 /healthz 探活请求失败: %w", err)
	}
	cli := &http.Client{
		Transport: newVNextLoopbackSafeTransport(),
		Timeout:   vnextHealthzTimeout,
	}
	defer cli.CloseIdleConnections()

	resp, err := cli.Do(req)
	if err != nil {
		return fmt.Errorf("探测 %s/healthz 失败: %w", endpoint, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return fmt.Errorf("读取 /healthz 响应失败: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("/healthz 返回状态码 %d", resp.StatusCode)
	}
	var out struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(body, &out); err != nil || !out.OK {
		return fmt.Errorf("/healthz 响应不符合 vNext 契约: %s", strings.TrimSpace(string(body)))
	}
	return nil
}

// newVNextLoopbackSafeTransport 构造回环地址（127.0.0.1 / ::1 / localhost）强制直连的 HTTP Transport，
// 防止宿主机 HTTP_PROXY / ALL_PROXY (socks5) 劫持本机 vNext 服务连接。
func newVNextLoopbackSafeTransport() *http.Transport {
	var tr *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = dt.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.Proxy = func(req *http.Request) (*url.URL, error) {
		if req != nil && req.URL != nil && isVNextLoopbackHost(req.URL.Hostname()) {
			return nil, nil
		}
		return http.ProxyFromEnvironment(req)
	}
	return tr
}

func isVNextLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

// vnextProjectIDForWorkDir 与 vnext/mcp 保持一致的确定性工作目录项目 ID 推导（仅用于兼容未下发 project_id 的旧响应）。
func vnextProjectIDForWorkDir(workDir string) string {
	cleaned := filepath.Clean(strings.TrimSpace(workDir))
	if cleaned == "" || cleaned == "." {
		return "project.default"
	}
	sum := sha256.Sum256([]byte(cleaned))
	return "project." + hex.EncodeToString(sum[:8])
}

func vnextProjectNameForWorkDir(workDir string) string {
	cleaned := filepath.Clean(strings.TrimSpace(workDir))
	if cleaned == "" || cleaned == "." {
		return "默认项目"
	}
	base := filepath.Base(cleaned)
	if base == "" || base == "." || base == string(filepath.Separator) {
		return cleaned
	}
	return base
}

// ---------- Wire DTO（严格对齐 vnext/api HTTP/JSON 契约） ----------

type vnextErrorResponse struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

type vnextHarnessCapWire struct {
	Name        string   `json:"name"`
	Available   bool     `json:"available"`
	Binary      string   `json:"binary"`
	Version     string   `json:"version"`
	Models      []string `json:"models"`
	NativeFork  bool     `json:"native_fork"`
	NativeSteer bool     `json:"native_steer"`
}

type vnextPoolNodeWire struct {
	NodeID       string                `json:"node_id"`
	Name         string                `json:"name"`
	Local        bool                  `json:"local"`
	Online       bool                  `json:"online"`
	OS           string                `json:"os"`
	Arch         string                `json:"arch"`
	Harnesses    []vnextHarnessCapWire `json:"harnesses"`
	ActiveAgents int                   `json:"active_agents"`
	MaxAgents    int                   `json:"max_agents"`
	LastSeenAt   *time.Time            `json:"last_seen_at"`
}

type vnextSwarmSummaryWire struct {
	ID                 string        `json:"id"`
	Title              string        `json:"title"`
	WorkDir            string        `json:"work_dir"`
	ProjectID          string        `json:"project_id"`
	OwnerID            string        `json:"owner_id"`
	Status             string        `json:"status"`
	ActiveAgents       int           `json:"active_agents"`
	WorkingAgents      int           `json:"working_agents"`
	WaitingAgents      int           `json:"waiting_agents"`
	PendingEscalations int           `json:"pending_escalations"`
	Usage              *UsageSummary `json:"usage"`
	Head               int64         `json:"head"`
	UpdatedAt          *time.Time    `json:"updated_at"`
}

type vnextSwarmInfoWire struct {
	ID        string     `json:"id"`
	Title     string     `json:"title"`
	WorkDir   string     `json:"work_dir"`
	ProjectID string     `json:"project_id"`
	OwnerID   string     `json:"owner_id"`
	Status    string     `json:"status"`
	CreatedAt *time.Time `json:"created_at"`
	UpdatedAt *time.Time `json:"updated_at"`
}

type vnextStatusResponse struct {
	NodeID string                  `json:"node_id"`
	Nodes  []vnextPoolNodeWire     `json:"nodes"`
	Swarms []vnextSwarmSummaryWire `json:"swarms"`
}

type vnextFootprintWire struct {
	OwnedScope           string     `json:"owned_scope"`
	TouchedPaths         []string   `json:"touched_paths"`
	ActiveChannels       []string   `json:"active_channels"`
	AgeTurns             int        `json:"age_turns"`
	ErrorStreak          int        `json:"error_streak"`
	LastErrorFingerprint string     `json:"last_error_fingerprint"`
	LastProgressAt       *time.Time `json:"last_progress_at"`
	CompactCount         *int       `json:"compact_count"`
	FillRatio            *float64   `json:"fill_ratio"`
	Badge                string     `json:"badge"`
}

type vnextWorktreeDiffWire struct {
	ChangedFiles []string `json:"changed_files"`
	Insertions   int      `json:"insertions"`
	Deletions    int      `json:"deletions"`
	Dirty        bool     `json:"dirty"`
}

type vnextAgentWire struct {
	ID                string                 `json:"id"`
	SwarmID           string                 `json:"swarm_id"`
	Name              string                 `json:"name"`
	Role              string                 `json:"role"`
	State             string                 `json:"state"`
	ParentName        string                 `json:"parent_name"`
	Depth             int                    `json:"depth"`
	OwnerID           string                 `json:"owner_id"`
	NodeID            string                 `json:"node_id"`
	Harness           string                 `json:"harness"`
	Model             string                 `json:"model"`
	Effort            string                 `json:"effort"`
	Workspace         string                 `json:"workspace"`
	WorkDir           string                 `json:"work_dir"`
	WorktreeBranch    string                 `json:"worktree_branch"`
	SessionID         string                 `json:"session_id"`
	HolderUDS         string                 `json:"holder_uds"`
	ForkFrom          string                 `json:"fork_from"`
	ForkMode          string                 `json:"fork_mode"`
	Brief             string                 `json:"brief"`
	Footprint         *vnextFootprintWire    `json:"footprint"`
	Usage             *UsageSummary          `json:"usage"`
	LastSeq           int64                  `json:"last_seq"`
	CreatedAt         *time.Time             `json:"created_at"`
	UpdatedAt         *time.Time             `json:"updated_at"`
	WorktreeDiff      *vnextWorktreeDiffWire `json:"worktree_diff"`
	WorktreeDiffError string                 `json:"worktree_diff_error"`
}

type vnextListSwarmsResponse struct {
	Swarms []vnextSwarmSummaryWire `json:"swarms"`
	Agents []vnextAgentWire        `json:"agents"`
}

type vnextArbiterVerdictLegacy struct {
	Decision    string `json:"decision"`
	Reason      string `json:"reason"`
	ReplaceBase string `json:"replace_base"`
}

type vnextArbiterRecordWire struct {
	ID                string                     `json:"id"`
	SwarmID           string                     `json:"swarm_id"`
	SliceID           string                     `json:"slice_id"`
	TargetAgent       string                     `json:"target_agent"`
	AgentName         string                     `json:"agent_name"` // 兼容早期字段名
	ArbiterName       string                     `json:"arbiter_name"`
	ArbiterHarness    string                     `json:"arbiter_harness"`
	TriggerLayer      string                     `json:"trigger_layer"`
	TriggerKind       string                     `json:"trigger_kind"`
	Trigger           string                     `json:"trigger"` // 兼容早期字段名
	TriggerReason     string                     `json:"trigger_reason"`
	Decision          string                     `json:"decision"`
	Reason            string                     `json:"reason"`
	ReplaceBase       string                     `json:"replace_base"`
	Verdict           *vnextArbiterVerdictLegacy `json:"verdict"` // 兼容早期嵌套结构
	SnapshotCommit    string                     `json:"snapshot_commit"`
	SnapshotArtifact  string                     `json:"snapshot_artifact"`
	ReplacementAgent  string                     `json:"replacement_agent"`
	ReplacementBranch string                     `json:"replacement_branch"`
	EscalatedTo       string                     `json:"escalated_to"`
	DurationMs        int64                      `json:"duration_ms"`
	Error             string                     `json:"error"`
	CreatedAt         *time.Time                 `json:"created_at"`
}

type vnextEscalationWire struct {
	ID           string     `json:"id"`
	SwarmID      string     `json:"swarm_id"`
	SliceID      string     `json:"slice_id"`
	TargetAgent  string     `json:"target_agent"`
	EscalatedTo  string     `json:"escalated_to"`
	Question     string     `json:"question"`
	Reason       string     `json:"reason"`
	ArtifactRefs []string   `json:"artifact_refs"`
	Resolved     bool       `json:"resolved"`
	ResolvedAt   *time.Time `json:"resolved_at"`
	CreatedAt    *time.Time `json:"created_at"`
}

type vnextDebateParticipantWire struct {
	Name        string     `json:"name"`
	Harness     string     `json:"harness"`
	Model       string     `json:"model"`
	Effort      string     `json:"effort"`
	NodeID      string     `json:"node_id"`
	Round       int        `json:"round"`
	Position    string     `json:"position"`
	ArtifactURI string     `json:"artifact_uri"`
	DurationMs  int64      `json:"duration_ms"`
	SubmittedAt *time.Time `json:"submitted_at"`
	Error       string     `json:"error"`
}

type vnextDebateWire struct {
	ID           string                       `json:"id"`
	SwarmID      string                       `json:"swarm_id"`
	OwnerID      string                       `json:"owner_id"`
	Topic        string                       `json:"topic"`
	Channel      string                       `json:"channel"`
	Blind        bool                         `json:"blind"`
	Rounds       int                          `json:"rounds"`
	ContextRefs  []string                     `json:"context_refs"`
	Participants []vnextDebateParticipantWire `json:"participants"`
	Status       string                       `json:"status"`
	Summary      string                       `json:"summary"`
	ResultURI    string                       `json:"result_uri"`
	CreatedAt    *time.Time                   `json:"created_at"`
	UpdatedAt    *time.Time                   `json:"updated_at"`
	CompletedAt  *time.Time                   `json:"completed_at"`
}

type vnextRoomWire struct {
	ID           string     `json:"id"`
	SwarmID      string     `json:"swarm_id"`
	OwnerID      string     `json:"owner_id"`
	Topic        string     `json:"topic"`
	Mode         string     `json:"mode"`
	Status       string     `json:"status"`
	CreatedBy    string     `json:"created_by"`
	AuthorType   string     `json:"author_type"`
	DebateID     string     `json:"debate_id"`
	Summary      string     `json:"summary"`
	ResultURI    string     `json:"result_uri"`
	MessageCount int        `json:"message_count"`
	CreatedAt    *time.Time `json:"created_at"`
	UpdatedAt    *time.Time `json:"updated_at"`
	ClosedAt     *time.Time `json:"closed_at"`
}

type vnextRoomMessageWire struct {
	ID          string     `json:"id"`
	RoomID      string     `json:"room_id"`
	SwarmID     string     `json:"swarm_id"`
	Seq         uint64     `json:"seq"`
	Author      string     `json:"author"`
	AuthorType  string     `json:"author_type"`
	Harness     string     `json:"harness"`
	Model       string     `json:"model"`
	Round       int        `json:"round"`
	Body        string     `json:"body"`
	ArtifactURI string     `json:"artifact_uri"`
	Refs        []string   `json:"refs"`
	Mentions    []string   `json:"mentions"`
	ReplyToSeq  uint64     `json:"reply_to_seq"`
	CreatedAt   *time.Time `json:"created_at"`
}

type vnextRoomsResponse struct {
	Rooms []vnextRoomWire `json:"rooms"`
}

type vnextRoomResponse struct {
	Room vnextRoomWire `json:"room"`
}

type vnextRoomDetailResponse struct {
	Room     vnextRoomWire          `json:"room"`
	Messages []vnextRoomMessageWire `json:"messages"`
	Head     uint64                 `json:"head"`
	Debate   *vnextDebateWire       `json:"debate"`
}

type vnextRoomMessageResponse struct {
	Message vnextRoomMessageWire `json:"message"`
	Head    uint64               `json:"head"`
}

type vnextForumThreadWire struct {
	ID          string     `json:"id"`
	ProjectID   string     `json:"project_id"`
	SwarmID     string     `json:"swarm_id"`
	OwnerID     string     `json:"owner_id"`
	Category    string     `json:"category"`
	Title       string     `json:"title"`
	Body        string     `json:"body"`
	ArtifactURI string     `json:"artifact_uri"`
	Author      string     `json:"author"`
	AuthorType  string     `json:"author_type"`
	Status      string     `json:"status"`
	Tags        []string   `json:"tags"`
	Refs        []string   `json:"refs"`
	ReplyCount  int        `json:"reply_count"`
	CreatedAt   *time.Time `json:"created_at"`
	UpdatedAt   *time.Time `json:"updated_at"`
}

type vnextForumReplyWire struct {
	ID          string     `json:"id"`
	ThreadID    string     `json:"thread_id"`
	Seq         uint64     `json:"seq"`
	Author      string     `json:"author"`
	AuthorType  string     `json:"author_type"`
	Body        string     `json:"body"`
	ArtifactURI string     `json:"artifact_uri"`
	Refs        []string   `json:"refs"`
	Mentions    []string   `json:"mentions"`
	CreatedAt   *time.Time `json:"created_at"`
}

type vnextForumThreadsResponse struct {
	ProjectID string                 `json:"project_id"`
	Threads   []vnextForumThreadWire `json:"threads"`
}

type vnextForumThreadResponse struct {
	Thread vnextForumThreadWire `json:"thread"`
}

type vnextForumThreadDetailResponse struct {
	Thread  vnextForumThreadWire  `json:"thread"`
	Replies []vnextForumReplyWire `json:"replies"`
	Head    uint64                `json:"head"`
}

type vnextForumReplyResponse struct {
	Reply vnextForumReplyWire `json:"reply"`
	Head  uint64              `json:"head"`
}

type vnextSwarmDetailResponse struct {
	Swarm          vnextSwarmInfoWire       `json:"swarm"`
	Agents         []vnextAgentWire         `json:"agents"`
	Debates        []vnextDebateWire        `json:"debates"`
	Rooms          []vnextRoomWire          `json:"rooms"`
	ArbiterRecords []vnextArbiterRecordWire `json:"arbiter_records"`
	Escalations    []vnextEscalationWire    `json:"escalations"`
	Usage          *UsageSummary            `json:"usage"`
	Head           int64                    `json:"head"`
}

type vnextResolveEscalationResponse struct {
	SwarmID       string              `json:"swarm_id"`
	EscalationID  string              `json:"escalation_id"`
	ResolvedCount int                 `json:"resolved_count"`
	Escalation    vnextEscalationWire `json:"escalation"`
}

type vnextMessageWire struct {
	Seq        int64      `json:"seq"`
	SwarmID    string     `json:"swarm_id"`
	Channel    string     `json:"channel"`
	SenderName string     `json:"sender_name"`
	ActorID    string     `json:"actor_id"`
	OwnerID    string     `json:"owner_id"`
	Mentions   []string   `json:"mentions"`
	Text       string     `json:"text"`
	Summary    string     `json:"summary"`
	SpilledURI string     `json:"spilled_uri"`
	Links      []string   `json:"links"`
	Refs       []string   `json:"refs"`
	Done       bool       `json:"done"`
	MemoryNote string     `json:"memory_note"`
	CreatedAt  *time.Time `json:"created_at"`
}

type vnextMessagesResponse struct {
	Messages  []vnextMessageWire `json:"messages"`
	Head      int64              `json:"head"`
	Truncated bool               `json:"truncated"`
}

type vnextChatResponse struct {
	Message vnextMessageWire `json:"message"`
	Head    int64            `json:"head"`
}

type vnextSwarmCreateResponse struct {
	Swarm vnextSwarmInfoWire `json:"swarm"`
}

type vnextMemoryEntryWire struct {
	ID         string     `json:"id"`
	URI        string     `json:"uri"`
	ProjectID  string     `json:"project_id"`
	SwarmID    string     `json:"swarm_id"`
	OwnerID    string     `json:"owner_id"`
	Author     string     `json:"author"`
	Note       string     `json:"note"`
	SourceRefs []string   `json:"source_refs"`
	CreatedAt  *time.Time `json:"created_at"`
}

type vnextMemoryResponse struct {
	ProjectID string                 `json:"project_id"`
	Entries   []vnextMemoryEntryWire `json:"entries"`
}

// ---------- REST 调用封装 ----------

func (b *VNextBackend) applyAuthHeaders(req *http.Request) {
	if b.token != "" {
		req.Header.Set("Authorization", "Bearer "+b.token)
		req.Header.Set("X-Nerv-Token", b.token)
	}
}

func (b *VNextBackend) doJSON(ctx context.Context, method, pathWithQuery string, reqBody, respOut any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("编码请求体失败: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(parentOrBg(ctx), method, b.baseURL+pathWithQuery, bodyReader)
	if err != nil {
		return fmt.Errorf("构造请求 %s %s 失败: %w", method, pathWithQuery, err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	b.applyAuthHeaders(req)

	resp, err := b.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("请求 %s %s 失败: %w", method, pathWithQuery, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, vnextMaxJSONBytes))
	if err != nil {
		return fmt.Errorf("读取 %s %s 响应失败: %w", method, pathWithQuery, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return formatVNextHTTPError(resp.StatusCode, raw)
	}
	if respOut == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, respOut); err != nil {
		return fmt.Errorf("解析 %s %s 响应 JSON 失败: %w", method, pathWithQuery, err)
	}
	return nil
}

func formatVNextHTTPError(statusCode int, body []byte) error {
	var apiErr vnextErrorResponse
	if json.Unmarshal(body, &apiErr) == nil && strings.TrimSpace(apiErr.Error) != "" {
		if apiErr.Code != "" {
			return fmt.Errorf("HTTP %d (%s): %s", statusCode, apiErr.Code, apiErr.Error)
		}
		return fmt.Errorf("HTTP %d: %s", statusCode, apiErr.Error)
	}
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = http.StatusText(statusCode)
	}
	return fmt.Errorf("HTTP %d: %s", statusCode, msg)
}

// FetchSnapshot 通过两波并发 HTTP 请求聚合全局算力池、全部蜂群与轻量成员、当前蜂群详情/消息与项目活记忆。
func (b *VNextBackend) FetchSnapshot(ctx context.Context, requestedSwarmID, cwd string) (BoardSnapshot, error) {
	now := b.nowFn()
	snap := BoardSnapshot{
		Swarms:         []BoardSwarmItem{},
		Nodes:          []BoardNodeItem{},
		Agents:         []BoardAgentItem{},
		Messages:       []BoardMessageItem{},
		Debates:        []BoardDebate{},
		Rooms:          []BoardRoom{},
		ForumThreads:   []BoardForumThread{},
		ArbiterRecords: []BoardArbiterRecord{},
		Escalations:    []BoardArbiterEscalation{},
		MemoryEntries:  []BoardMemoryEntry{},
		UpdatedAt:      now.UTC().Format(time.RFC3339),
	}

	reqCtx, cancel := context.WithTimeout(parentOrBg(ctx), vnextDefaultRequestTimeout)
	defer cancel()

	// 第一波并发：GET /v1/status + GET /v1/swarms?include=agents（1 次 RTT 拉齐左栏树与 M 全局拓扑）。
	var (
		statusResp vnextStatusResponse
		statusErr  error
		swarmsResp vnextListSwarmsResponse
		swarmsErr  error
	)
	var wg1 sync.WaitGroup
	wg1.Add(2)
	go func() {
		defer wg1.Done()
		statusErr = b.doJSON(reqCtx, http.MethodGet, "/v1/status", nil, &statusResp)
	}()
	go func() {
		defer wg1.Done()
		swarmsErr = b.doJSON(reqCtx, http.MethodGet, "/v1/swarms?include=agents", nil, &swarmsResp)
	}()
	wg1.Wait()

	if statusErr != nil {
		return snap, statusErr
	}
	if swarmsErr != nil {
		return snap, swarmsErr
	}

	snap.NodeID = statusResp.NodeID
	for _, nd := range statusResp.Nodes {
		item := mapVNextNode(nd)
		if item.Online {
			snap.Summary.NodesOnline++
		}
		snap.Nodes = append(snap.Nodes, item)
	}
	slices.SortStableFunc(snap.Nodes, func(a, b BoardNodeItem) int {
		if a.Online != b.Online {
			if a.Online {
				return -1
			}
			return 1
		}
		if a.Local != b.Local {
			if a.Local {
				return -1
			}
			return 1
		}
		return strings.Compare(a.NodeID, b.NodeID)
	})
	snap.Summary.NodesTotal = len(snap.Nodes)

	normCWD := normalizeMatchPath(cwd)
	for _, sw := range swarmsResp.Swarms {
		snap.Swarms = append(snap.Swarms, mapVNextSwarmSummary(sw, normCWD))
	}
	slices.SortStableFunc(snap.Swarms, func(a, b BoardSwarmItem) int {
		if a.CWDMatched != b.CWDMatched {
			if a.CWDMatched {
				return -1
			}
			return 1
		}
		aStopped := strings.EqualFold(a.Status, "stopped")
		bStopped := strings.EqualFold(b.Status, "stopped")
		if aStopped != bStopped {
			if !aStopped {
				return -1
			}
			return 1
		}
		return cmp.Or(strings.Compare(b.UpdatedAt, a.UpdatedAt), strings.Compare(a.SwarmID, b.SwarmID))
	})

	allAgents := make([]BoardAgentItem, 0, len(swarmsResp.Agents))
	for _, ag := range swarmsResp.Agents {
		allAgents = append(allAgents, mapVNextAgent(ag))
	}

	snap.Projects = aggregateBoardProjects(nil, snap.Swarms, allAgents, normCWD)

	selectedID := strings.TrimSpace(requestedSwarmID)
	if selectedID == "" {
		selectedID = defaultBoardSwarmID(snap)
	}
	snap.SelectedSwarmID = selectedID

	selectedProjectID := ""
	for _, sw := range snap.Swarms {
		if sw.SwarmID == selectedID {
			selectedProjectID = sw.ProjectID
			break
		}
	}
	if selectedProjectID == "" && len(snap.Projects) > 0 {
		selectedProjectID = snap.Projects[0].ProjectID
	}
	if selectedProjectID == "" && normCWD != "" {
		selectedProjectID = vnextProjectIDForWorkDir(normCWD)
	}

	// 第二波并发：选中蜂群详情（含 WorktreeDiff/Debates/Rooms/ArbiterRecords/Escalations）+ 消息流 + 当前项目活记忆与论坛帖子。
	var (
		detailResp   vnextSwarmDetailResponse
		detailErr    error
		msgResp      vnextMessagesResponse
		msgErr       error
		listRooms    []BoardRoom
		listRoomsErr error
		memEntries   []BoardMemoryEntry
		memErr       error
		forumThreads []BoardForumThread
		forumErr     error
	)
	var wg2 sync.WaitGroup
	if selectedID != "" {
		wg2.Add(3)
		go func() {
			defer wg2.Done()
			detailErr = b.doJSON(reqCtx, http.MethodGet, "/v1/swarms/"+url.PathEscape(selectedID), nil, &detailResp)
		}()
		go func() {
			defer wg2.Done()
			path := fmt.Sprintf("/v1/swarms/%s/messages?tail=%d", url.PathEscape(selectedID), vnextDefaultMessageTail)
			msgErr = b.doJSON(reqCtx, http.MethodGet, path, nil, &msgResp)
		}()
		go func() {
			defer wg2.Done()
			listRooms, listRoomsErr = b.ListRooms(reqCtx, selectedID)
		}()
	}
	if selectedProjectID != "" {
		wg2.Add(2)
		go func() {
			defer wg2.Done()
			memEntries, memErr = b.SearchMemory(reqCtx, selectedProjectID, "", vnextDefaultMemoryLimit)
		}()
		go func() {
			defer wg2.Done()
			forumThreads, forumErr = b.ListForumThreads(reqCtx, ListForumThreadsQuery{
				ProjectID: selectedProjectID,
				Limit:     vnextDefaultForumLimit,
			})
		}()
	}
	wg2.Wait()

	if selectedID != "" {
		if detailErr != nil {
			return snap, detailErr
		}
		if msgErr != nil {
			return snap, msgErr
		}
		snap.Head = max(detailResp.Head, msgResp.Head)
		snap.Usage = cloneUsageSummary(detailResp.Usage)

		// 用带 WorktreeDiff 的完整 AgentView 替换选中蜂群的轻量成员，同时保留其余蜂群轻量成员供 M 全局拓扑。
		richAgents := make([]BoardAgentItem, 0, len(detailResp.Agents))
		for _, ag := range detailResp.Agents {
			richAgents = append(richAgents, mapVNextAgent(ag))
		}
		richAgents = sortVNextSwarmAgents(richAgents)

		mergedAgents := make([]BoardAgentItem, 0, len(richAgents)+len(allAgents))
		mergedAgents = append(mergedAgents, richAgents...)
		for _, ag := range allAgents {
			if ag.SwarmID != selectedID {
				mergedAgents = append(mergedAgents, ag)
			}
		}
		allAgents = mergedAgents

		for _, msg := range msgResp.Messages {
			snap.Messages = append(snap.Messages, mapVNextMessage(msg))
		}
		for _, db := range detailResp.Debates {
			snap.Debates = append(snap.Debates, mapVNextDebate(db))
		}
		slices.SortStableFunc(snap.Debates, func(a, b BoardDebate) int {
			aRun := a.Status == "running"
			bRun := b.Status == "running"
			if aRun != bRun {
				if aRun {
					return -1
				}
				return 1
			}
			return strings.Compare(b.CreatedAt, a.CreatedAt)
		})
		if detailResp.Rooms != nil {
			for _, rm := range detailResp.Rooms {
				snap.Rooms = append(snap.Rooms, mapVNextRoom(rm))
			}
		} else if listRoomsErr == nil && listRooms != nil {
			snap.Rooms = append(snap.Rooms, listRooms...)
		}
		sortBoardRooms(snap.Rooms)
		for _, rec := range detailResp.ArbiterRecords {
			snap.ArbiterRecords = append(snap.ArbiterRecords, mapVNextArbiterRecord(rec))
		}
		slices.SortStableFunc(snap.ArbiterRecords, func(a, b BoardArbiterRecord) int {
			return strings.Compare(b.CreatedAt, a.CreatedAt)
		})
		unresolvedInSelected := 0
		for _, esc := range detailResp.Escalations {
			mapped := mapVNextEscalation(esc)
			if !mapped.Resolved {
				unresolvedInSelected++
			}
			snap.Escalations = append(snap.Escalations, mapped)
		}
		slices.SortStableFunc(snap.Escalations, func(a, b BoardArbiterEscalation) int {
			return strings.Compare(b.CreatedAt, a.CreatedAt)
		})
		for i := range snap.Swarms {
			if snap.Swarms[i].SwarmID == selectedID {
				if unresolvedInSelected > snap.Swarms[i].PendingEscalations {
					snap.Swarms[i].PendingEscalations = unresolvedInSelected
				}
				if detailResp.Swarm.Status != "" {
					snap.Swarms[i].Status = detailResp.Swarm.Status
				}
				if detailResp.Usage != nil {
					snap.Swarms[i].Usage = cloneUsageSummary(detailResp.Usage)
				} else if snap.Usage == nil && snap.Swarms[i].Usage != nil {
					snap.Usage = cloneUsageSummary(snap.Swarms[i].Usage)
				}
				break
			}
		}
	}

	if memErr == nil && memEntries != nil {
		snap.MemoryEntries = memEntries
	}
	if forumErr == nil && forumThreads != nil {
		snap.ForumThreads = forumThreads
	}

	snap.Agents = allAgents
	snap.Projects = aggregateBoardProjects(nil, snap.Swarms, snap.Agents, normCWD)
	for i := range snap.Projects {
		if snap.Projects[i].ProjectID == selectedProjectID {
			snap.Projects[i].MemoryCount = len(snap.MemoryEntries)
			snap.Projects[i].ForumCount = len(snap.ForumThreads)
		}
	}

	// 汇总全集群计数
	snap.Summary.SwarmsTotal = len(snap.Swarms)
	var totalEscalations int
	for _, sw := range snap.Swarms {
		totalEscalations += sw.PendingEscalations
	}
	snap.Summary.PendingEscalations = totalEscalations

	if len(snap.Agents) > 0 {
		for _, ag := range snap.Agents {
			switch strings.ToLower(ag.State) {
			case "working", "running":
				snap.Summary.WorkingAgents++
				snap.Summary.LiveAgents++
			case "waiting":
				snap.Summary.WaitingAgents++
				snap.Summary.LiveAgents++
			case "stopped", "killed", "dead":
				snap.Summary.DeadAgents++
			default:
				snap.Summary.LiveAgents++
			}
		}
	} else {
		for _, sw := range snap.Swarms {
			snap.Summary.WorkingAgents += int(sw.WorkingAgents)
			snap.Summary.WaitingAgents += int(sw.WaitingAgents)
			snap.Summary.LiveAgents += int(sw.WorkingAgents + sw.WaitingAgents)
		}
	}

	return snap, nil
}

// SearchMemory 调用 GET /v1/memory?project_id=&q=&limit= 检索项目活记忆。
func (b *VNextBackend) SearchMemory(ctx context.Context, projectID, query string, limit int) ([]BoardMemoryEntry, error) {
	vals := url.Values{}
	if pid := strings.TrimSpace(projectID); pid != "" {
		vals.Set("project_id", pid)
	}
	if q := strings.TrimSpace(query); q != "" {
		vals.Set("q", q)
	}
	if limit > 0 {
		vals.Set("limit", fmt.Sprint(limit))
	}
	path := "/v1/memory"
	if encoded := vals.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp vnextMemoryResponse
	if err := b.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	out := make([]BoardMemoryEntry, 0, len(resp.Entries))
	for _, e := range resp.Entries {
		out = append(out, mapVNextMemoryEntry(e))
	}
	return out, nil
}

// GetArtifact 调用 GET /v1/artifacts/{sha256} 拉取溢出正文或归档原文。
func (b *VNextBackend) GetArtifact(ctx context.Context, uriOrSHA string) (BoardArtifactContent, error) {
	sha := strings.TrimPrefix(strings.TrimSpace(uriOrSHA), "artifact://")
	if sha == "" {
		return BoardArtifactContent{}, errors.New("artifact 标识不能为空")
	}
	req, err := http.NewRequestWithContext(parentOrBg(ctx), http.MethodGet, b.baseURL+"/v1/artifacts/"+url.PathEscape(sha), nil)
	if err != nil {
		return BoardArtifactContent{}, fmt.Errorf("构造 Artifact 请求失败: %w", err)
	}
	b.applyAuthHeaders(req)

	resp, err := b.httpClient.Do(req)
	if err != nil {
		return BoardArtifactContent{}, fmt.Errorf("读取 Artifact %s 失败: %w", sha, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, vnextMaxArtifactBytes+1))
	if err != nil {
		return BoardArtifactContent{}, fmt.Errorf("读取 Artifact 响应内容失败: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return BoardArtifactContent{}, formatVNextHTTPError(resp.StatusCode, raw)
	}

	truncated := len(raw) > vnextMaxArtifactBytes
	if truncated {
		raw = raw[:vnextMaxArtifactBytes]
	}
	artSHA := firstNonEmpty(strings.TrimSpace(resp.Header.Get("X-Nerv-Artifact-SHA256")), sha)
	artURI := firstNonEmpty(strings.TrimSpace(resp.Header.Get("X-Nerv-Artifact-URI")), "artifact://"+artSHA)
	filename := ""
	if disp := resp.Header.Get("Content-Disposition"); disp != "" {
		if _, params, pErr := mime.ParseMediaType(disp); pErr == nil {
			filename = params["filename"]
		}
	}
	isBinary := !utf8.Valid(raw)
	body := ""
	if !isBinary {
		body = string(raw)
	}
	return BoardArtifactContent{
		SHA256:      artSHA,
		URI:         artURI,
		ContentType: strings.TrimSpace(resp.Header.Get("Content-Type")),
		Filename:    filename,
		Size:        int64(len(raw)),
		Body:        body,
		Binary:      isBinary,
		Truncated:   truncated,
	}, nil
}

// GetWorktreeDiff 调用 GET /v1/swarms/{id}/agents/{name}/diff 读取成员工作树只读 Unified Diff。
func (b *VNextBackend) GetWorktreeDiff(ctx context.Context, swarmID, agentName, file string) (BoardWorktreePatch, error) {
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		return BoardWorktreePatch{}, errors.New("swarm_id 与 agent_name 不能为空")
	}
	path := fmt.Sprintf("/v1/swarms/%s/agents/%s/diff", url.PathEscape(sid), url.PathEscape(name))
	if f := strings.TrimSpace(file); f != "" {
		path += "?file=" + url.QueryEscape(f)
	}
	var patch BoardWorktreePatch
	if err := b.doJSON(ctx, http.MethodGet, path, nil, &patch); err != nil {
		return BoardWorktreePatch{}, err
	}
	return patch, nil
}

// StartSwarm 调用 POST /v1/swarms 发起新蜂群（2 字段：work_dir + title）。
func (b *VNextBackend) StartSwarm(ctx context.Context, workDir, title string) (BoardSwarmItem, error) {
	payload := map[string]string{
		"work_dir": strings.TrimSpace(workDir),
		"title":    strings.TrimSpace(title),
	}
	var resp vnextSwarmCreateResponse
	if err := b.doJSON(ctx, http.MethodPost, "/v1/swarms", payload, &resp); err != nil {
		return BoardSwarmItem{}, err
	}
	sw := resp.Swarm
	pid := firstNonEmpty(sw.ProjectID, vnextProjectIDForWorkDir(sw.WorkDir))
	return BoardSwarmItem{
		SwarmID:     sw.ID,
		ProjectID:   pid,
		ProjectName: vnextProjectNameForWorkDir(sw.WorkDir),
		Title:       sw.Title,
		WorkDir:     sw.WorkDir,
		OwnerID:     sw.OwnerID,
		Status:      firstNonEmpty(sw.Status, "active"),
		RepoPaths:   nonEmptySlice(sw.WorkDir),
		UpdatedAt:   formatTimePtrRFC3339(sw.UpdatedAt),
	}, nil
}

// StopSwarm 调用 POST /v1/swarms/{id}/stop 停止整个蜂群。
func (b *VNextBackend) StopSwarm(ctx context.Context, swarmID string) error {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return errors.New("swarm_id 不能为空")
	}
	return b.doJSON(ctx, http.MethodPost, "/v1/swarms/"+url.PathEscape(sid)+"/stop", nil, nil)
}

// SendChat 调用 POST /v1/swarms/{id}/chat 发送唯一干净人类主对话，自动 @coordinator；
// 仅当显式传入 resolveEscalationIDs 时定向消解对应升级项。
func (b *VNextBackend) SendChat(ctx context.Context, swarmID, text string, refs []string, resolveEscalationIDs ...string) (BoardMessageItem, int64, error) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return BoardMessageItem{}, 0, errors.New("swarm_id 不能为空")
	}
	payload := map[string]any{
		"text": text,
	}
	if len(refs) > 0 {
		payload["refs"] = refs
	}
	var cleanIDs []string
	for _, rawID := range resolveEscalationIDs {
		if id := strings.TrimSpace(rawID); id != "" && !slices.Contains(cleanIDs, id) {
			cleanIDs = append(cleanIDs, id)
		}
	}
	if len(cleanIDs) > 0 {
		payload["resolve_escalation_ids"] = cleanIDs
	}
	var resp vnextChatResponse
	if err := b.doJSON(ctx, http.MethodPost, "/v1/swarms/"+url.PathEscape(sid)+"/chat", payload, &resp); err != nil {
		return BoardMessageItem{}, 0, err
	}
	return mapVNextMessage(resp.Message), resp.Head, nil
}

// ResolveEscalation 调用 POST /v1/swarms/{id}/escalations/{esc_id}/resolve 逐条标记升级事项已处理。
func (b *VNextBackend) ResolveEscalation(ctx context.Context, swarmID, escID string) (BoardResolveEscalationResult, error) {
	sid := strings.TrimSpace(swarmID)
	eid := strings.TrimSpace(escID)
	if sid == "" || eid == "" {
		return BoardResolveEscalationResult{}, errors.New("swarm_id 与 esc_id 不能为空")
	}
	path := fmt.Sprintf("/v1/swarms/%s/escalations/%s/resolve", url.PathEscape(sid), url.PathEscape(eid))
	var resp vnextResolveEscalationResponse
	if err := b.doJSON(ctx, http.MethodPost, path, nil, &resp); err != nil {
		return BoardResolveEscalationResult{}, err
	}
	return BoardResolveEscalationResult{
		SwarmID:       firstNonEmpty(resp.SwarmID, sid),
		EscalationID:  firstNonEmpty(resp.EscalationID, eid),
		ResolvedCount: resp.ResolvedCount,
		Escalation:    mapVNextEscalation(resp.Escalation),
	}, nil
}

// ListRooms 调用 GET /v1/rooms?swarm_id= 获取会议室列表。
func (b *VNextBackend) ListRooms(ctx context.Context, swarmID string) ([]BoardRoom, error) {
	path := "/v1/rooms"
	if sid := strings.TrimSpace(swarmID); sid != "" {
		path += "?swarm_id=" + url.QueryEscape(sid)
	}
	var resp vnextRoomsResponse
	if err := b.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	out := make([]BoardRoom, 0, len(resp.Rooms))
	for _, rm := range resp.Rooms {
		out = append(out, mapVNextRoom(rm))
	}
	sortBoardRooms(out)
	return out, nil
}

// CreateRoom 调用 POST /v1/rooms 异步创建开放式讨论或盲评对抗会议室。
func (b *VNextBackend) CreateRoom(ctx context.Context, req CreateRoomRequest) (BoardRoom, error) {
	sid := strings.TrimSpace(req.SwarmID)
	topic := strings.TrimSpace(req.Topic)
	if sid == "" {
		return BoardRoom{}, errors.New("swarm_id 不能为空")
	}
	if topic == "" {
		return BoardRoom{}, errors.New("会议室议题不能为空")
	}
	mode := firstNonEmpty(req.Mode, "open")
	author := firstNonEmpty(req.Author, "human")
	payload := map[string]any{
		"swarm_id": sid,
		"topic":    topic,
		"mode":     mode,
		"author":   author,
	}
	if len(req.Participants) > 0 {
		payload["participants"] = req.Participants
	}
	if req.Rounds > 0 {
		payload["rounds"] = req.Rounds
	}
	var resp vnextRoomResponse
	if err := b.doJSON(ctx, http.MethodPost, "/v1/rooms", payload, &resp); err != nil {
		return BoardRoom{}, err
	}
	return mapVNextRoom(resp.Room), nil
}

// GetRoom 调用 GET /v1/rooms/{id}?since=&limit= 拉取会议室详情、讨论消息流及关联盲评立场。
func (b *VNextBackend) GetRoom(ctx context.Context, roomID string, since uint64, limit int) (BoardRoomDetail, error) {
	rid := strings.TrimSpace(roomID)
	if rid == "" {
		return BoardRoomDetail{}, errors.New("room_id 不能为空")
	}
	vals := url.Values{}
	if since > 0 {
		vals.Set("since", fmt.Sprint(since))
	}
	if limit > 0 {
		vals.Set("limit", fmt.Sprint(limit))
	}
	path := "/v1/rooms/" + url.PathEscape(rid)
	if encoded := vals.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp vnextRoomDetailResponse
	if err := b.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return BoardRoomDetail{}, err
	}
	msgs := make([]BoardRoomMessage, 0, len(resp.Messages))
	for _, m := range resp.Messages {
		msgs = append(msgs, mapVNextRoomMessage(m))
	}
	detail := BoardRoomDetail{
		Room:     mapVNextRoom(resp.Room),
		Messages: msgs,
		Head:     resp.Head,
	}
	if resp.Debate != nil {
		db := mapVNextDebate(*resp.Debate)
		detail.Debate = &db
	}
	return detail, nil
}

// PostRoomMessage 调用 POST /v1/rooms/{id}/messages 发表人类异步会议室发言（零阻塞）。
func (b *VNextBackend) PostRoomMessage(ctx context.Context, roomID string, req PostRoomMessageRequest) (BoardRoomMessage, uint64, error) {
	rid := strings.TrimSpace(roomID)
	text := strings.TrimSpace(req.Text)
	if rid == "" {
		return BoardRoomMessage{}, 0, errors.New("room_id 不能为空")
	}
	if text == "" {
		return BoardRoomMessage{}, 0, errors.New("会议室发言正文不能为空")
	}
	payload := map[string]any{
		"text":   text,
		"author": firstNonEmpty(req.Author, "human"),
	}
	if req.ReplyToSeq > 0 {
		payload["reply_to_seq"] = req.ReplyToSeq
	}
	if len(req.Refs) > 0 {
		payload["refs"] = req.Refs
	}
	var resp vnextRoomMessageResponse
	if err := b.doJSON(ctx, http.MethodPost, "/v1/rooms/"+url.PathEscape(rid)+"/messages", payload, &resp); err != nil {
		return BoardRoomMessage{}, 0, err
	}
	return mapVNextRoomMessage(resp.Message), resp.Head, nil
}

// CloseRoom 调用 POST /v1/rooms/{id}/close 关闭会议室。
func (b *VNextBackend) CloseRoom(ctx context.Context, roomID, summary string) (BoardRoom, error) {
	rid := strings.TrimSpace(roomID)
	if rid == "" {
		return BoardRoom{}, errors.New("room_id 不能为空")
	}
	payload := map[string]any{}
	if s := strings.TrimSpace(summary); s != "" {
		payload["summary"] = s
	}
	var resp vnextRoomResponse
	if err := b.doJSON(ctx, http.MethodPost, "/v1/rooms/"+url.PathEscape(rid)+"/close", payload, &resp); err != nil {
		return BoardRoom{}, err
	}
	return mapVNextRoom(resp.Room), nil
}

// ListForumThreads 调用 GET /v1/forum/threads 列出或按 CJK FTS5 搜索项目论坛帖子。
func (b *VNextBackend) ListForumThreads(ctx context.Context, q ListForumThreadsQuery) ([]BoardForumThread, error) {
	vals := url.Values{}
	if pid := strings.TrimSpace(q.ProjectID); pid != "" {
		vals.Set("project_id", pid)
	}
	if kw := strings.TrimSpace(q.Query); kw != "" {
		vals.Set("q", kw)
	}
	if cat := strings.TrimSpace(q.Category); cat != "" {
		vals.Set("category", cat)
	}
	if st := strings.TrimSpace(q.Status); st != "" {
		vals.Set("status", st)
	}
	if q.Limit > 0 {
		vals.Set("limit", fmt.Sprint(q.Limit))
	}
	path := "/v1/forum/threads"
	if encoded := vals.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp vnextForumThreadsResponse
	if err := b.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	out := make([]BoardForumThread, 0, len(resp.Threads))
	for _, th := range resp.Threads {
		out = append(out, mapVNextForumThread(th))
	}
	sortBoardForumThreads(out)
	return out, nil
}

// CreateForumThread 调用 POST /v1/forum/threads 发布项目论坛新帖。
func (b *VNextBackend) CreateForumThread(ctx context.Context, req CreateForumThreadRequest) (BoardForumThread, error) {
	title := strings.TrimSpace(req.Title)
	body := strings.TrimSpace(req.Body)
	if title == "" {
		return BoardForumThread{}, errors.New("帖子标题不能为空")
	}
	if body == "" {
		return BoardForumThread{}, errors.New("帖子正文不能为空")
	}
	payload := map[string]any{
		"category": firstNonEmpty(req.Category, "discussion"),
		"title":    title,
		"body":     body,
		"author":   firstNonEmpty(req.Author, "human"),
	}
	if pid := strings.TrimSpace(req.ProjectID); pid != "" {
		payload["project_id"] = pid
	}
	if sid := strings.TrimSpace(req.SwarmID); sid != "" {
		payload["swarm_id"] = sid
	}
	if len(req.Tags) > 0 {
		payload["tags"] = req.Tags
	}
	if len(req.Refs) > 0 {
		payload["refs"] = req.Refs
	}
	var resp vnextForumThreadResponse
	if err := b.doJSON(ctx, http.MethodPost, "/v1/forum/threads", payload, &resp); err != nil {
		return BoardForumThread{}, err
	}
	return mapVNextForumThread(resp.Thread), nil
}

// GetForumThread 调用 GET /v1/forum/threads/{id}?since=&limit= 读取论坛帖子正文与全部异步回帖。
func (b *VNextBackend) GetForumThread(ctx context.Context, threadID string, since uint64, limit int) (BoardForumThreadDetail, error) {
	tid := strings.TrimSpace(threadID)
	if tid == "" {
		return BoardForumThreadDetail{}, errors.New("thread_id 不能为空")
	}
	vals := url.Values{}
	if since > 0 {
		vals.Set("since", fmt.Sprint(since))
	}
	if limit > 0 {
		vals.Set("limit", fmt.Sprint(limit))
	}
	path := "/v1/forum/threads/" + url.PathEscape(tid)
	if encoded := vals.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp vnextForumThreadDetailResponse
	if err := b.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return BoardForumThreadDetail{}, err
	}
	replies := make([]BoardForumReply, 0, len(resp.Replies))
	for _, rp := range resp.Replies {
		replies = append(replies, mapVNextForumReply(rp))
	}
	return BoardForumThreadDetail{
		Thread:  mapVNextForumThread(resp.Thread),
		Replies: replies,
		Head:    resp.Head,
	}, nil
}

// PostForumReply 调用 POST /v1/forum/threads/{id}/replies 发表人类异步回帖。
func (b *VNextBackend) PostForumReply(ctx context.Context, threadID string, req PostForumReplyRequest) (BoardForumReply, uint64, error) {
	tid := strings.TrimSpace(threadID)
	text := strings.TrimSpace(req.Text)
	if tid == "" {
		return BoardForumReply{}, 0, errors.New("thread_id 不能为空")
	}
	if text == "" {
		return BoardForumReply{}, 0, errors.New("回帖正文不能为空")
	}
	payload := map[string]any{
		"text":   text,
		"author": firstNonEmpty(req.Author, "human"),
	}
	if len(req.Refs) > 0 {
		payload["refs"] = req.Refs
	}
	var resp vnextForumReplyResponse
	if err := b.doJSON(ctx, http.MethodPost, "/v1/forum/threads/"+url.PathEscape(tid)+"/replies", payload, &resp); err != nil {
		return BoardForumReply{}, 0, err
	}
	return mapVNextForumReply(resp.Reply), resp.Head, nil
}

// UpdateForumThreadStatus 调用 PATCH /v1/forum/threads/{id} 更新论坛帖子状态（open / pinned / resolved）。
func (b *VNextBackend) UpdateForumThreadStatus(ctx context.Context, threadID, status string) (BoardForumThread, error) {
	tid := strings.TrimSpace(threadID)
	st := strings.TrimSpace(status)
	if tid == "" {
		return BoardForumThread{}, errors.New("thread_id 不能为空")
	}
	if st == "" {
		return BoardForumThread{}, errors.New("帖子状态不能为空")
	}
	var resp vnextForumThreadResponse
	if err := b.doJSON(ctx, http.MethodPatch, "/v1/forum/threads/"+url.PathEscape(tid), map[string]string{"status": st}, &resp); err != nil {
		return BoardForumThread{}, err
	}
	return mapVNextForumThread(resp.Thread), nil
}

// StartStream 创建双路 SSE 流管理器（全局 /v1/events + 当前蜂群 /v1/swarms/{id}/events）。
func (b *VNextBackend) StartStream(ctx context.Context, send func(any)) BoardStream {
	return newVNextStreamManager(parentOrBg(ctx), b, send)
}

// ---------- Wire → BoardSnapshot 字段映射 ----------

func formatTimePtrRFC3339(ts *time.Time) string {
	if ts == nil || ts.IsZero() {
		return ""
	}
	return ts.UTC().Format(time.RFC3339)
}

func nonEmptySlice(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	return []string{s}
}

func mapVNextNode(nd vnextPoolNodeWire) BoardNodeItem {
	caps := make([]BoardHarnessCapability, 0, len(nd.Harnesses))
	avail := make([]string, 0, len(nd.Harnesses))
	for _, h := range nd.Harnesses {
		caps = append(caps, BoardHarnessCapability{
			Name:        h.Name,
			Available:   h.Available,
			Binary:      h.Binary,
			Version:     h.Version,
			Models:      slices.Clone(h.Models),
			NativeFork:  h.NativeFork,
			NativeSteer: h.NativeSteer,
		})
		if h.Available {
			avail = append(avail, h.Name)
		}
	}
	return BoardNodeItem{
		NodeID:       nd.NodeID,
		Hostname:     firstNonEmpty(nd.Name, nd.NodeID),
		Local:        nd.Local,
		Online:       nd.Online,
		OS:           nd.OS,
		Arch:         nd.Arch,
		Harnesses:    avail,
		HarnessCaps:  caps,
		ActiveAgents: nd.ActiveAgents,
		MaxAgents:    nd.MaxAgents,
		HeartbeatAt:  formatTimePtrRFC3339(nd.LastSeenAt),
	}
}

func mapVNextSwarmSummary(sw vnextSwarmSummaryWire, normCWD string) BoardSwarmItem {
	pid := firstNonEmpty(sw.ProjectID, vnextProjectIDForWorkDir(sw.WorkDir))
	working := sw.WorkingAgents
	waiting := sw.WaitingAgents
	// 兼容仅提供 active_agents 的旧响应：若 working/waiting 均为 0 而 active_agents > 0，记入 waiting。
	if working == 0 && waiting == 0 && sw.ActiveAgents > 0 {
		waiting = sw.ActiveAgents
	}
	return BoardSwarmItem{
		SwarmID:            sw.ID,
		ProjectID:          pid,
		ProjectName:        vnextProjectNameForWorkDir(sw.WorkDir),
		Title:              sw.Title,
		WorkDir:            sw.WorkDir,
		OwnerID:            sw.OwnerID,
		Status:             firstNonEmpty(sw.Status, "active"),
		WorkingAgents:      uint32(max(0, working)),
		WaitingAgents:      uint32(max(0, waiting)),
		PendingEscalations: max(0, sw.PendingEscalations),
		Usage:              cloneUsageSummary(sw.Usage),
		Head:               sw.Head,
		RepoPaths:          nonEmptySlice(sw.WorkDir),
		CWDMatched:         pathMatchesCWD(normCWD, sw.WorkDir),
		UpdatedAt:          formatTimePtrRFC3339(sw.UpdatedAt),
	}
}

func mapVNextAgent(ag vnextAgentWire) BoardAgentItem {
	item := BoardAgentItem{
		AgentID:           firstNonEmpty(ag.ID, ag.SwarmID+":"+ag.Name),
		SwarmID:           ag.SwarmID,
		Name:              firstNonEmpty(ag.Name, ag.ID),
		Role:              ag.Role,
		Harness:           ag.Harness,
		Model:             ag.Model,
		Effort:            ag.Effort,
		NodeID:            ag.NodeID,
		State:             ag.State,
		OwnerID:           ag.OwnerID,
		ParentName:        ag.ParentName,
		Depth:             ag.Depth,
		Workspace:         ag.Workspace,
		WorkDir:           ag.WorkDir,
		WorktreeBranch:    ag.WorktreeBranch,
		SessionID:         ag.SessionID,
		HolderUDS:         ag.HolderUDS,
		ForkFrom:          ag.ForkFrom,
		ForkMode:          ag.ForkMode,
		Brief:             ag.Brief,
		Usage:             cloneUsageSummary(ag.Usage),
		LastSeq:           ag.LastSeq,
		WorktreeDiffError: ag.WorktreeDiffError,
	}
	if ag.Workspace == "worktree" || ag.WorktreeBranch != "" {
		item.Worktree = ag.WorkDir
	}
	if ag.Footprint != nil {
		fp := &BoardContextFootprint{
			OwnedScope:           ag.Footprint.OwnedScope,
			TouchedPaths:         slices.Clone(ag.Footprint.TouchedPaths),
			ActiveChannels:       slices.Clone(ag.Footprint.ActiveChannels),
			AgeTurns:             ag.Footprint.AgeTurns,
			ErrorStreak:          ag.Footprint.ErrorStreak,
			LastErrorFingerprint: ag.Footprint.LastErrorFingerprint,
			LastProgressAt:       formatTimePtrRFC3339(ag.Footprint.LastProgressAt),
			Badge:                ag.Footprint.Badge,
		}
		if ag.Footprint.CompactCount != nil {
			v := *ag.Footprint.CompactCount
			fp.CompactCount = &v
		}
		if ag.Footprint.FillRatio != nil {
			v := *ag.Footprint.FillRatio
			fp.FillRatio = &v
		}
		item.Footprint = fp
	}
	if ag.WorktreeDiff != nil {
		item.WorktreeDiff = &BoardWorktreeDiff{
			ChangedFiles: len(ag.WorktreeDiff.ChangedFiles),
			Files:        slices.Clone(ag.WorktreeDiff.ChangedFiles),
			Insertions:   ag.WorktreeDiff.Insertions,
			Deletions:    ag.WorktreeDiff.Deletions,
			Dirty:        ag.WorktreeDiff.Dirty,
		}
	}
	return item
}

func mapVNextMessage(m vnextMessageWire) BoardMessageItem {
	intent := "MESSAGE"
	if m.Done {
		intent = "DONE"
	}
	return BoardMessageItem{
		Seq:        uint64(max(0, m.Seq)),
		Channel:    m.Channel,
		From:       firstNonEmpty(m.SenderName, m.ActorID),
		Intent:     intent,
		Done:       m.Done,
		Body:       m.Text,
		Summary:    m.Summary,
		SpilledURI: m.SpilledURI,
		Links:      slices.Clone(m.Links),
		RefURIs:    slices.Clone(m.Refs),
		MemoryNote: m.MemoryNote,
		Mentions:   slices.Clone(m.Mentions),
		CreatedAt:  formatTimePtrRFC3339(m.CreatedAt),
	}
}

func mapVNextDebate(db vnextDebateWire) BoardDebate {
	parts := make([]BoardDebateParticipant, 0, len(db.Participants))
	for _, p := range db.Participants {
		parts = append(parts, BoardDebateParticipant{
			Name:        p.Name,
			Harness:     p.Harness,
			Model:       p.Model,
			Effort:      p.Effort,
			NodeID:      p.NodeID,
			Round:       p.Round,
			Position:    p.Position,
			ArtifactURI: p.ArtifactURI,
			DurationMs:  p.DurationMs,
			SubmittedAt: formatTimePtrRFC3339(p.SubmittedAt),
			Error:       p.Error,
		})
	}
	return BoardDebate{
		ID:           db.ID,
		SwarmID:      db.SwarmID,
		OwnerID:      db.OwnerID,
		Topic:        db.Topic,
		Channel:      db.Channel,
		Blind:        db.Blind,
		Rounds:       db.Rounds,
		ContextRefs:  slices.Clone(db.ContextRefs),
		Participants: parts,
		Status:       db.Status,
		Summary:      db.Summary,
		ResultURI:    db.ResultURI,
		CreatedAt:    formatTimePtrRFC3339(db.CreatedAt),
		UpdatedAt:    formatTimePtrRFC3339(db.UpdatedAt),
		CompletedAt:  formatTimePtrRFC3339(db.CompletedAt),
	}
}

func mapVNextArbiterRecord(r vnextArbiterRecordWire) BoardArbiterRecord {
	rec := BoardArbiterRecord{
		ID:                r.ID,
		SwarmID:           r.SwarmID,
		SliceID:           r.SliceID,
		TargetAgent:       firstNonEmpty(r.TargetAgent, r.AgentName),
		ArbiterName:       r.ArbiterName,
		ArbiterHarness:    r.ArbiterHarness,
		TriggerLayer:      r.TriggerLayer,
		TriggerKind:       firstNonEmpty(r.TriggerKind, r.Trigger),
		TriggerReason:     r.TriggerReason,
		Decision:          r.Decision,
		Reason:            r.Reason,
		ReplaceBase:       r.ReplaceBase,
		SnapshotCommit:    r.SnapshotCommit,
		SnapshotArtifact:  r.SnapshotArtifact,
		ReplacementAgent:  r.ReplacementAgent,
		ReplacementBranch: r.ReplacementBranch,
		EscalatedTo:       r.EscalatedTo,
		DurationMs:        r.DurationMs,
		Error:             r.Error,
		CreatedAt:         formatTimePtrRFC3339(r.CreatedAt),
	}
	if r.Verdict != nil {
		rec.Decision = firstNonEmpty(rec.Decision, r.Verdict.Decision)
		rec.Reason = firstNonEmpty(rec.Reason, r.Verdict.Reason)
		rec.ReplaceBase = firstNonEmpty(rec.ReplaceBase, r.Verdict.ReplaceBase)
	}
	return rec
}

func mapVNextEscalation(e vnextEscalationWire) BoardArbiterEscalation {
	return BoardArbiterEscalation{
		ID:           e.ID,
		SwarmID:      e.SwarmID,
		SliceID:      e.SliceID,
		TargetAgent:  e.TargetAgent,
		EscalatedTo:  e.EscalatedTo,
		Question:     e.Question,
		Reason:       e.Reason,
		ArtifactRefs: slices.Clone(e.ArtifactRefs),
		Resolved:     e.Resolved,
		ResolvedAt:   formatTimePtrRFC3339(e.ResolvedAt),
		CreatedAt:    formatTimePtrRFC3339(e.CreatedAt),
	}
}

func mapVNextMemoryEntry(e vnextMemoryEntryWire) BoardMemoryEntry {
	uri := e.URI
	if uri == "" && e.ID != "" {
		uri = "mem://" + e.ID
	}
	return BoardMemoryEntry{
		ID:         e.ID,
		URI:        uri,
		ProjectID:  e.ProjectID,
		SwarmID:    e.SwarmID,
		OwnerID:    e.OwnerID,
		Author:     e.Author,
		Note:       e.Note,
		SourceRefs: slices.Clone(e.SourceRefs),
		CreatedAt:  formatTimePtrRFC3339(e.CreatedAt),
	}
}

func mapVNextRoom(r vnextRoomWire) BoardRoom {
	return BoardRoom{
		ID:           r.ID,
		SwarmID:      r.SwarmID,
		OwnerID:      r.OwnerID,
		Topic:        r.Topic,
		Mode:         firstNonEmpty(r.Mode, "open"),
		Status:       firstNonEmpty(r.Status, "open"),
		CreatedBy:    r.CreatedBy,
		AuthorType:   r.AuthorType,
		DebateID:     r.DebateID,
		Summary:      r.Summary,
		ResultURI:    r.ResultURI,
		MessageCount: r.MessageCount,
		CreatedAt:    formatTimePtrRFC3339(r.CreatedAt),
		UpdatedAt:    formatTimePtrRFC3339(r.UpdatedAt),
		ClosedAt:     formatTimePtrRFC3339(r.ClosedAt),
	}
}

func mapVNextRoomMessage(m vnextRoomMessageWire) BoardRoomMessage {
	return BoardRoomMessage{
		ID:          m.ID,
		RoomID:      m.RoomID,
		SwarmID:     m.SwarmID,
		Seq:         m.Seq,
		Author:      m.Author,
		AuthorType:  m.AuthorType,
		Harness:     m.Harness,
		Model:       m.Model,
		Round:       m.Round,
		Body:        m.Body,
		ArtifactURI: m.ArtifactURI,
		Refs:        slices.Clone(m.Refs),
		Mentions:    slices.Clone(m.Mentions),
		ReplyToSeq:  m.ReplyToSeq,
		CreatedAt:   formatTimePtrRFC3339(m.CreatedAt),
	}
}

func mapVNextForumThread(th vnextForumThreadWire) BoardForumThread {
	return BoardForumThread{
		ID:          th.ID,
		ProjectID:   th.ProjectID,
		SwarmID:     th.SwarmID,
		OwnerID:     th.OwnerID,
		Category:    firstNonEmpty(th.Category, "discussion"),
		Title:       th.Title,
		Body:        th.Body,
		ArtifactURI: th.ArtifactURI,
		Author:      th.Author,
		AuthorType:  th.AuthorType,
		Status:      firstNonEmpty(th.Status, "open"),
		Tags:        slices.Clone(th.Tags),
		Refs:        slices.Clone(th.Refs),
		ReplyCount:  th.ReplyCount,
		CreatedAt:   formatTimePtrRFC3339(th.CreatedAt),
		UpdatedAt:   formatTimePtrRFC3339(th.UpdatedAt),
	}
}

func mapVNextForumReply(rp vnextForumReplyWire) BoardForumReply {
	return BoardForumReply{
		ID:          rp.ID,
		ThreadID:    rp.ThreadID,
		Seq:         rp.Seq,
		Author:      rp.Author,
		AuthorType:  rp.AuthorType,
		Body:        rp.Body,
		ArtifactURI: rp.ArtifactURI,
		Refs:        slices.Clone(rp.Refs),
		Mentions:    slices.Clone(rp.Mentions),
		CreatedAt:   formatTimePtrRFC3339(rp.CreatedAt),
	}
}

func sortBoardRooms(rooms []BoardRoom) {
	slices.SortStableFunc(rooms, func(a, b BoardRoom) int {
		aOpen := !strings.EqualFold(a.Status, "closed")
		bOpen := !strings.EqualFold(b.Status, "closed")
		if aOpen != bOpen {
			if aOpen {
				return -1
			}
			return 1
		}
		return cmp.Or(
			strings.Compare(firstNonEmpty(b.UpdatedAt, b.CreatedAt), firstNonEmpty(a.UpdatedAt, a.CreatedAt)),
			strings.Compare(a.ID, b.ID),
		)
	})
}

func sortBoardForumThreads(threads []BoardForumThread) {
	slices.SortStableFunc(threads, func(a, b BoardForumThread) int {
		aPinned := strings.EqualFold(a.Status, "pinned")
		bPinned := strings.EqualFold(b.Status, "pinned")
		if aPinned != bPinned {
			if aPinned {
				return -1
			}
			return 1
		}
		return cmp.Or(
			strings.Compare(firstNonEmpty(b.UpdatedAt, b.CreatedAt), firstNonEmpty(a.UpdatedAt, a.CreatedAt)),
			strings.Compare(a.ID, b.ID),
		)
	})
}

// sortVNextSwarmAgents 按「coordinator 置顶 → 父子层级深度优先」排序，使 1 成员页的 Depth 缩进清晰自然。
func sortVNextSwarmAgents(agents []BoardAgentItem) []BoardAgentItem {
	if len(agents) <= 1 {
		return agents
	}
	byName := make(map[string]BoardAgentItem, len(agents))
	children := make(map[string][]BoardAgentItem)
	for _, ag := range agents {
		byName[ag.Name] = ag
	}
	var roots []BoardAgentItem
	for _, ag := range agents {
		if ag.ParentName != "" && ag.ParentName != ag.Name {
			if _, ok := byName[ag.ParentName]; ok {
				children[ag.ParentName] = append(children[ag.ParentName], ag)
				continue
			}
		}
		roots = append(roots, ag)
	}
	cmpAgent := func(a, b BoardAgentItem) int {
		aCoord := a.Role == "coordinator"
		bCoord := b.Role == "coordinator"
		if aCoord != bCoord {
			if aCoord {
				return -1
			}
			return 1
		}
		return cmp.Or(a.Depth-b.Depth, strings.Compare(a.Name, b.Name))
	}
	slices.SortStableFunc(roots, cmpAgent)
	for k := range children {
		slices.SortStableFunc(children[k], cmpAgent)
	}

	out := make([]BoardAgentItem, 0, len(agents))
	visited := make(map[string]bool, len(agents))
	var walk func(ag BoardAgentItem)
	walk = func(ag BoardAgentItem) {
		if visited[ag.Name] {
			return
		}
		visited[ag.Name] = true
		out = append(out, ag)
		for _, ch := range children[ag.Name] {
			walk(ch)
		}
	}
	for _, r := range roots {
		walk(r)
	}
	for _, ag := range agents {
		if !visited[ag.Name] {
			walk(ag)
		}
	}
	return out
}

// ---------- 双路 SSE 流管理器（/v1/events + /v1/swarms/{id}/events，180ms 防抖） ----------

type vnextStreamManager struct {
	backend *VNextBackend
	send    func(any)

	rootCtx    context.Context
	rootCancel context.CancelFunc
	wg         sync.WaitGroup

	publishMu sync.Mutex

	mu            sync.Mutex
	globalLive    bool
	swarmLive     bool
	swarmGen      uint64
	lastLive      bool
	lastEmitAt     time.Time
	trailingTimer  *time.Timer
	trailingSource string
	trailingEvent  string
	activeSwarmID  string
	swarmCancel   context.CancelFunc
	swarmWG       sync.WaitGroup
	lastEventByID map[string]string
}

func newVNextStreamManager(parent context.Context, backend *VNextBackend, send func(any)) *vnextStreamManager {
	rootCtx, rootCancel := context.WithCancel(parent)
	return &vnextStreamManager{
		backend:       backend,
		send:          send,
		rootCtx:       rootCtx,
		rootCancel:    rootCancel,
		lastEventByID: make(map[string]string),
	}
}

// Start 启动全局 /v1/events SSE 与初始蜂群 /v1/swarms/{id}/events SSE。
func (sm *vnextStreamManager) Start(initialSwarmID string) {
	if sm == nil || sm.backend == nil {
		return
	}
	sm.wg.Add(1)
	go sm.runGlobalSSELoop()
	if sid := strings.TrimSpace(initialSwarmID); sid != "" {
		sm.SwitchTarget(sid)
	}
}

// SwitchTarget 切换当前蜂群 SSE 订阅，严格取消旧连接避免协程泄漏。
func (sm *vnextStreamManager) SwitchTarget(swarmID string) {
	if sm == nil || sm.backend == nil {
		return
	}
	sid := strings.TrimSpace(swarmID)
	sm.mu.Lock()
	if sm.activeSwarmID == sid && sm.swarmCancel != nil {
		sm.mu.Unlock()
		return
	}
	prevCancel := sm.swarmCancel
	sm.swarmGen++
	gen := sm.swarmGen
	sm.activeSwarmID = sid
	sm.swarmLive = false
	var sCtx context.Context
	sm.swarmCancel = nil
	if sid != "" {
		sCtx, sm.swarmCancel = context.WithCancel(sm.rootCtx)
	}
	sm.swarmWG.Add(1)
	sm.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}
	go func() {
		defer sm.swarmWG.Done()
		sm.publishLiveState()
		if sid != "" {
			sm.runSwarmSSELoop(sCtx, gen, sid)
		}
	}()
}

// Close 终止全部 SSE 流并等待后台协程回收。
func (sm *vnextStreamManager) Close() {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	if sm.trailingTimer != nil {
		sm.trailingTimer.Stop()
		sm.trailingTimer = nil
	}
	if sm.swarmCancel != nil {
		sm.swarmCancel()
		sm.swarmCancel = nil
	}
	sm.mu.Unlock()
	sm.rootCancel()
	sm.swarmWG.Wait()
	sm.wg.Wait()
}

func (sm *vnextStreamManager) setGlobalLive(live bool) {
	sm.mu.Lock()
	sm.globalLive = live
	sm.mu.Unlock()
	sm.publishLiveState()
}

func (sm *vnextStreamManager) setSwarmLive(gen uint64, live bool) {
	sm.mu.Lock()
	if sm.swarmGen != gen {
		sm.mu.Unlock()
		return
	}
	sm.swarmLive = live
	sm.mu.Unlock()
	sm.publishLiveState()
}

func (sm *vnextStreamManager) publishLiveState() {
	sm.publishMu.Lock()
	defer sm.publishMu.Unlock()
	sm.mu.Lock()
	nowLive := sm.globalLive || sm.swarmLive
	changed := nowLive != sm.lastLive
	sm.lastLive = nowLive
	sm.mu.Unlock()
	if changed && sm.send != nil {
		sm.send(streamStatusMsg{live: nowLive})
	}
}

// emitThrottledEvent 对高频 SSE 事件执行 180ms 前缘+尾缘防抖节流。
func (sm *vnextStreamManager) emitThrottledEvent(source, event string) {
	const window = 180 * time.Millisecond
	now := time.Now()
	sm.mu.Lock()
	if sm.rootCtx.Err() != nil {
		sm.mu.Unlock()
		return
	}
	elapsed := now.Sub(sm.lastEmitAt)
	if sm.lastEmitAt.IsZero() || elapsed >= window {
		sm.lastEmitAt = now
		if sm.trailingTimer != nil {
			sm.trailingTimer.Stop()
			sm.trailingTimer = nil
		}
		sm.mu.Unlock()
		if sm.send != nil {
			sm.send(streamEventMsg{source: source, event: event})
		}
		return
	}
	sm.trailingSource = source
	sm.trailingEvent = event
	if sm.trailingTimer == nil {
		wait := window - elapsed
		sm.trailingTimer = time.AfterFunc(wait, func() {
			sm.mu.Lock()
			sm.trailingTimer = nil
			if sm.rootCtx.Err() != nil {
				sm.mu.Unlock()
				return
			}
			src, ev := sm.trailingSource, sm.trailingEvent
			sm.lastEmitAt = time.Now()
			sm.mu.Unlock()
			if sm.send != nil {
				sm.send(streamEventMsg{source: src, event: ev})
			}
		})
	}
	sm.mu.Unlock()
}

func (sm *vnextStreamManager) runGlobalSSELoop() {
	defer sm.wg.Done()
	sm.runSSEEndpoint(sm.rootCtx, "/v1/events", "", "vnext_global", sm.setGlobalLive)
}

func (sm *vnextStreamManager) runSwarmSSELoop(ctx context.Context, gen uint64, swarmID string) {
	path := "/v1/swarms/" + url.PathEscape(swarmID) + "/events"
	sm.runSSEEndpoint(ctx, path, swarmID, "vnext_swarm", func(live bool) {
		sm.setSwarmLive(gen, live)
	})
}

func (sm *vnextStreamManager) getLastEventID(key string) string {
	if key == "" {
		return ""
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.lastEventByID[key]
}

func (sm *vnextStreamManager) setLastEventID(key, id string) {
	if key == "" || id == "" {
		return
	}
	sm.mu.Lock()
	sm.lastEventByID[key] = id
	sm.mu.Unlock()
}

func (sm *vnextStreamManager) runSSEEndpoint(
	ctx context.Context,
	path string,
	cursorKey string,
	source string,
	setLive func(bool),
) {
	backoff := 500 * time.Millisecond
	const maxBackoff = 8 * time.Second

	for {
		if ctx.Err() != nil {
			setLive(false)
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, sm.backend.baseURL+path, nil)
		if err != nil {
			setLive(false)
			return
		}
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Cache-Control", "no-cache")
		sm.backend.applyAuthHeaders(req)
		if lastID := sm.getLastEventID(cursorKey); lastID != "" {
			req.Header.Set("Last-Event-ID", lastID)
		}

		resp, err := sm.backend.sseClient.Do(req)
		if err != nil {
			setLive(false)
			if ctx.Err() != nil || !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			setLive(false)
			// 404/405/501 表示该端点不存在（如旧版未挂载 /v1/events），停止空转重试。
			if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
				return
			}
			if ctx.Err() != nil || !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		backoff = 500 * time.Millisecond
		setLive(true)
		_ = sm.consumeSSEStream(resp.Body, cursorKey, source)
		_ = resp.Body.Close()
		setLive(false)

		if ctx.Err() != nil || !sleepCtx(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// consumeSSEStream 逐行解析标准 text/event-stream 帧（基于 bufio.Reader，无 64KB 行长上限）。
func (sm *vnextStreamManager) consumeSSEStream(r io.Reader, cursorKey, source string) error {
	reader := bufio.NewReaderSize(r, 16*1024)
	var (
		evName string
		evID   string
		hasDat bool
	)
	flush := func() {
		if evID != "" {
			sm.setLastEventID(cursorKey, evID)
		}
		if hasDat && isVNextRefreshSSEEvent(evName) {
			sm.emitThrottledEvent(source, strings.ToLower(strings.TrimSpace(evName)))
		}
		evName, evID, hasDat = "", "", false
	}
	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimRight(line, "\r\n")
			switch {
			case line == "":
				flush()
			case strings.HasPrefix(line, ":"):
				// SSE 心跳注释（如 ": ping"），保持链路活跃不触发重拉
			case strings.HasPrefix(line, "event:"):
				evName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "id:"):
				evID = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
			case strings.HasPrefix(line, "data:"):
				hasDat = true
			}
		}
		if err != nil {
			if hasDat {
				flush()
			}
			return err
		}
	}
}

func isVNextRefreshSSEEvent(eventName string) bool {
	switch strings.ToLower(strings.TrimSpace(eventName)) {
	case "", "message", "agent_state", "debate", "arbiter", "snapshot", "room", "forum":
		return true
	default:
		return false
	}
}
