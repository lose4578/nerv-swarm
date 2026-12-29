package opencode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/proto"
)

var (
	_ spi.HarnessDriver   = (*Driver)(nil)
	_ spi.HolderInspector = (*Driver)(nil)
)

// Option 配置 opencode.Driver 实例。
type Option func(*Driver)

// WithStateRootDir 指定按次隔离的 XDG 运行目录根路径（未设时自动创建临时目录）。
func WithStateRootDir(dir string) Option {
	return func(d *Driver) { d.stateRootDir = dir }
}

// WithCapabilityMatrix 注入离线实测能力矩阵供 Probe 查表。
func WithCapabilityMatrix(matrix *shared.CapabilityMatrix) Option {
	return func(d *Driver) { d.capMatrix = matrix }
}

// WithOwnerNode 指定归属 OwnerID 与 NodeID（用于 10 元组 RequestKey 构造）。
func WithOwnerNode(ownerID, nodeID string) Option {
	return func(d *Driver) {
		if ownerID != "" {
			d.ownerID = ownerID
		}
		if nodeID != "" {
			d.nodeID = nodeID
		}
	}
}

// WithHTTPClient 注入自定义 HTTP 客户端（便于测试桩与 TLS/超时控制）。
func WithHTTPClient(client *http.Client) Option {
	return func(d *Driver) { d.httpClient = client }
}

// WithEndpoint 指定直连的外部或测试用 opencode serve 端点（跳过拉起本地子进程）。
func WithEndpoint(endpoint string) Option {
	return func(d *Driver) { d.defaultEndpoint = strings.TrimRight(endpoint, "/") }
}

// WithBinary 指定默认 opencode 可执行文件路径（默认 "opencode"）。
func WithBinary(binary string) Option {
	return func(d *Driver) {
		if binary != "" {
			d.defaultBinary = binary
		}
	}
}

// WithMaxSSELineBytes 设置 SSE 单行最大允许字节数（默认 16 MiB）。
func WithMaxSSELineBytes(maxBytes int) Option {
	return func(d *Driver) {
		if maxBytes > 0 {
			d.maxSSELineBytes = maxBytes
		}
	}
}

// WithMCPTimeoutMs 设置注入 OPENCODE_CONFIG_CONTENT 的 MCP 工具调用超时毫秒数（默认 210000ms）。
func WithMCPTimeoutMs(ms int) Option {
	return func(d *Driver) {
		if ms > 0 {
			d.mcpTimeoutMs = ms
		}
	}
}

// Driver 实现面向 opencode serve（HTTP + SSE）的 16 方法 spi.HarnessDriver。
type Driver struct {
	stateRootDir    string
	capMatrix       *shared.CapabilityMatrix
	ownerID         string
	nodeID          string
	httpClient      *http.Client
	defaultEndpoint string
	defaultBinary   string
	maxSSELineBytes int
	mcpTimeoutMs    int

	ops      *shared.OpTracker
	mu       sync.RWMutex
	sessions map[string]*ocSession
}

// New 创建 opencode 驱动实例。
func New(opts ...Option) *Driver {
	d := &Driver{
		ownerID:         "local-owner",
		nodeID:          "local-node",
		httpClient:      &http.Client{Timeout: 30 * time.Second},
		defaultBinary:   "opencode",
		maxSSELineBytes: DefaultMaxSSELineBytes,
		mcpTimeoutMs:    DefaultMCPTimeoutMs,
		ops:             shared.NewOpTracker(),
		sessions:        make(map[string]*ocSession),
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// ocSession 维护单个受管（Spawned）或纳管（Adopted）opencode 会话的运行时状态。
type ocSession struct {
	driver          *Driver
	handle          spi.Handle
	nativeSessionID string
	model           *modelRef
	variant         string
	client          *apiClient

	// 仅 Spawned 自拉起本地 opencode serve 进程时非空
	cmd      *exec.Cmd
	pid      int
	pgid     int
	tempDir  string
	waitDone chan struct{}

	// SSE 后台读循环生命周期
	sseCancel context.CancelFunc
	sseDone   chan struct{}
	closing   atomic.Bool

	// 回合状态与已知本驱动提交消息集合（用于 ForeignInputDetected 判别）
	turnMu            sync.Mutex
	lastMsgTS         int64
	lastMsgCounter    uint64
	activeTurnID      spi.TurnID
	turnOpen          bool
	turnOpenedEmitted bool
	submittedMsgIDs   map[string]struct{}
	seenUserMsgIDs    map[string]struct{}
	partTextLen       map[string]int
	partDeltaSeen     map[string]bool

	// 权限请求缓存与已答集合（防 opencode 服务端对重复回送静默返回 200 true）
	permMu       sync.Mutex
	reqGen       atomic.Uint64
	pendingPerms map[string]spi.PendingNativeRequest
	repliedPerms map[string]struct{}
	inFlightPerm map[string]struct{}

	// 客观事实事件流扇出（基于 shared.FactBroadcaster 无损游标泵，严禁丢弃 FactProcExited）
	facts *shared.FactBroadcaster
}

const maxFactsHistory = 4096

// ============================================================================
// 1. Probe
// ============================================================================

// Probe 按五元组 (binary, version, mode, bridge, security_profile) 返回诚实能力实测证据。
func (d *Driver) Probe(ctx context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = d.defaultBinary
	}
	mode := spec.Mode
	if mode == "" {
		mode = "serve"
	}
	bridge := spec.Bridge
	if bridge == "" {
		bridge = "none"
	}
	sec := spec.SecurityProfile
	if sec == "" {
		sec = "open"
	}

	// 清洗 socks5:// 代理并隔离 XDG 配置目录后探测版本，防 Bun UnsupportedProxyProtocol 或全局插件告警污染版本号
	probeDir, _ := os.MkdirTemp("", "nerv-oc-probe-*")
	if probeDir != "" {
		defer os.RemoveAll(probeDir)
	}
	probeEnv := buildSanitizedOpenCodeProbeEnv(os.Environ(), probeDir)
	_, version, installed := shared.DetectBinaryVersionWithEnv(ctx, bin, probeEnv, "--version")
	if d.capMatrix != nil {
		if ev := d.capMatrix.LookupEvidence(bin, version, mode, bridge, sec); ev != nil {
			return ev, nil
		}
	}

	supportedIfInstalled := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
	if installed {
		supportedIfInstalled = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	}

	// 未命中能力矩阵时不回退到通用轨迹引用（避免版本/OS 漂移时伪造实机轨迹引用）
	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", supportedIfInstalled, "",
			"独立 opencode serve 进程组，显式预分配临时端口，按次 XDG 隔离并清洗 socks5 代理"),
		shared.CapEntry("Resume", supportedIfInstalled, "",
			"经 GET /session/{id} 校验原生会话存在性并跨重启恢复"),
		shared.CapEntry("ForkFromHandoff", supportedIfInstalled, "",
			"支持 POST /session/{id}/fork 或新建干净会话"),
		shared.CapEntry("Adopt", supportedIfInstalled, "",
			"Shared 非排他多客户端纳管，经 SSE message.updated 检测外来用户输入"),
		shared.CapEntry("Bridge", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "",
			"HTTP/SSE 服务端架构无进程内宿主上行桥"),
		shared.CapEntry("Observe", supportedIfInstalled, "",
			"只读校验会话，不接管写控制权"),
		shared.CapEntry("SubmitTurn", supportedIfInstalled, "",
			"POST /session/{id}/prompt_async 投递，以 SSE session.idle / session.error 精确闭环"),
		shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "",
			"无原生 turn_id/StaleTurn 热转向，prompt_async 仅入队不中断在途工具"),
		shared.CapEntry("CancelTurn", supportedIfInstalled, "",
			"非阻塞调用 POST /session/{id}/abort 清理在途回合与子进程树"),
		shared.CapEntry("PermissionCallback", supportedIfInstalled, "",
			"SSE permission.asked + 10 元组 RequestKey 校验 + POST /permission/{id}/reply"),
		shared.CapEntry("ListPending", supportedIfInstalled, "",
			"经 GET /permission 直接查询未决权限，支持 SSE 断连重连后补查"),
		shared.CapEntry("Quiesce", supportedIfInstalled, "",
			"Spawned 观测受管进程树；Adopted 外部服务端诚实返回 QUIESCE_STATE_UNOBSERVABLE"),
		shared.CapEntry("MCPReconnect", supportedIfInstalled, "",
			"MCP 断连不自动重连，提供显式 ReconnectMCP (POST /mcp/{name}/connect)"),
	}
	return shared.BuildCapabilityEvidence(spec, bin, version, mode, entries), nil
}

// ============================================================================
// 2. Spawn
// ============================================================================

// Spawn 隔离拉起受管 opencode serve（或直连测试/外部托管端点）并建立受管会话与 SSE 订阅。
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("opencode.spawn",
		[]byte(spec.InstanceID),
		[]byte(fmt.Sprintf("%d", spec.RunEpoch)),
		[]byte(spec.WorkDir),
		[]byte(spec.Model),
		[]byte(spec.McpEndpointURL),
		[]byte(spec.PermissionMode.String()),
		[]byte(spec.Effort),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		if existing.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			if h, ok := d.handleByInstance(spec.InstanceID); ok {
				return h, existing, nil
			}
		}
		return spi.Handle{}, existing, nil
	}

	if spec.InstanceID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SpawnSpec.InstanceID 不能为空")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	proc, client, err := d.prepareServeEndpoint(ctx, spec)
	if err != nil {
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	created, err := client.createSession(ctx, "nerv:"+spec.InstanceID)
	if err != nil {
		proc.cleanup()
		res := rejectFromErr(key, fmt.Errorf("创建 opencode 会话失败: %w", err))
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	sess, err := d.registerAndStartSession(ctx, spec.InstanceID, spec.RunEpoch, nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, created.ID, parseModelRef(spec.Model), strings.TrimSpace(spec.Effort), client, proc)
	if err != nil {
		proc.cleanup()
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     sess.nativeSessionID,
	})
	d.ops.Record(key, digest, res)
	return sess.handle, res, nil
}

// ============================================================================
// 3. Adopt
// ============================================================================

// Adopt 纳管既有外部 opencode serve 会话，诚实声明 AdoptShared 并启用外来用户输入检测。
func (d *Driver) Adopt(ctx context.Context, key *nervv1.OpKey, endpoint spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("opencode.adopt",
		[]byte(endpoint.Address),
		[]byte(endpoint.SessionID),
		[]byte(endpoint.WorkDir),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.AdoptResult{}, nil, err
	} else if found {
		if existing.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			if h, ok := d.handleByInstance(endpoint.SessionID); ok {
				return spi.AdoptResult{
					Handle:      h,
					Exclusivity: spi.AdoptShared,
					Detail:      "opencode serve 属多 SSE 客户端共享纳管，已开启外来输入检测",
				}, existing, nil
			}
		}
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported}, existing, nil
	}

	if strings.TrimSpace(endpoint.Address) == "" || strings.TrimSpace(endpoint.SessionID) == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "Adopt 必须同时提供 Endpoint.Address 与 Endpoint.SessionID")
		d.ops.Record(key, digest, res)
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: res.GetReason()}, res, nil
	}

	client := newAPIClient(endpoint.Address, endpoint.AuthHeader, endpoint.WorkDir, d.httpClient)
	health, err := client.health(ctx)
	if err != nil {
		res := rejectFromErr(key, fmt.Errorf("校验外部 opencode /global/health 失败: %w", err))
		d.ops.Record(key, digest, res)
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: res.GetReason()}, res, nil
	}
	if !health.Healthy {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "外部 opencode 服务端健康检查返回 unhealthy")
		d.ops.Record(key, digest, res)
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: res.GetReason()}, res, nil
	}

	if _, err := client.getSession(ctx, endpoint.SessionID); err != nil {
		res := rejectFromErr(key, fmt.Errorf("校验外部会话 %s 失败: %w", endpoint.SessionID, err))
		d.ops.Record(key, digest, res)
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: res.GetReason()}, res, nil
	}

	sess, err := d.registerAndStartSession(ctx, endpoint.SessionID, 1, nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED, endpoint.SessionID, nil, "", client, nil)
	if err != nil {
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: res.GetReason()}, res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     sess.nativeSessionID,
	})
	d.ops.Record(key, digest, res)
	return spi.AdoptResult{
		Handle:      sess.handle,
		Exclusivity: spi.AdoptShared,
		Detail:      "opencode serve 允许多 SSE 客户端并发接入（非排他），已通过 message.updated 启用 ForeignInputDetected",
	}, res, nil
}

// ============================================================================
// 4. Bridge
// ============================================================================

// Bridge 对 opencode serve 诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("opencode.bridge", []byte(hs.InstanceID), []byte(hs.HostSessionID))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return spi.Handle{}, existing, nil
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
		"opencode serve 采用独立 HTTP/SSE 架构，不支持宿主进程内 Bridge 上行握手")
	d.ops.Record(key, digest, res)
	return spi.Handle{}, res, nil
}

// ============================================================================
// 5. ForkFromHandoff
// ============================================================================

// ForkFromHandoff 支持基于既有源会话执行原生 POST /session/{id}/fork，或新建干净受管会话。
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	sourceID := ""
	if spec.Spawn.ExtraEnv != nil {
		sourceID = strings.TrimSpace(spec.Spawn.ExtraEnv["NERV_OPENCODE_SOURCE_SESSION_ID"])
	}
	handoffID := ""
	if spec.Handoff != nil {
		handoffID = spec.Handoff.GetHandoffId()
		if sourceID == "" && strings.HasPrefix(spec.Handoff.GetSourceAgentId(), "ses_") {
			sourceID = spec.Handoff.GetSourceAgentId()
		}
	}

	digest := shared.SemanticDigest("opencode.fork",
		[]byte(spec.Spawn.InstanceID),
		[]byte(fmt.Sprintf("%d", spec.Spawn.RunEpoch)),
		[]byte(sourceID),
		[]byte(handoffID),
		[]byte(spec.Spawn.PermissionMode.String()),
		[]byte(spec.Spawn.Effort),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		if existing.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			if h, ok := d.handleByInstance(spec.Spawn.InstanceID); ok {
				return h, existing, nil
			}
		}
		return spi.Handle{}, existing, nil
	}

	if spec.Spawn.InstanceID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ForkFromHandoff 缺少 Spawn.InstanceID")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	proc, client, err := d.prepareServeEndpoint(ctx, spec.Spawn)
	if err != nil {
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	var target sessionInfo
	if sourceID != "" {
		target, err = client.forkSession(ctx, sourceID)
		if err != nil {
			proc.cleanup()
			res := rejectFromErr(key, fmt.Errorf("原生 fork 源会话 %s 失败: %w", sourceID, err))
			d.ops.Record(key, digest, res)
			return spi.Handle{}, res, nil
		}
	} else {
		target, err = client.createSession(ctx, "nerv-handoff:"+spec.Spawn.InstanceID)
		if err != nil {
			proc.cleanup()
			res := rejectFromErr(key, fmt.Errorf("新建交接会话失败: %w", err))
			d.ops.Record(key, digest, res)
			return spi.Handle{}, res, nil
		}
	}

	sess, err := d.registerAndStartSession(ctx, spec.Spawn.InstanceID, spec.Spawn.RunEpoch, nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, target.ID, parseModelRef(spec.Spawn.Model), strings.TrimSpace(spec.Spawn.Effort), client, proc)
	if err != nil {
		proc.cleanup()
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     sess.nativeSessionID,
	})
	d.ops.Record(key, digest, res)
	return sess.handle, res, nil
}

// ============================================================================
// 6. Observe
// ============================================================================

// Observe 只读校验现存 opencode 会话并返回只读旁观句柄（绝不接管写权）。
func (d *Driver) Observe(ctx context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	endpoint := strings.TrimSpace(loc.Endpoint)
	if endpoint == "" {
		endpoint = d.defaultEndpoint
	}
	if endpoint == "" || strings.TrimSpace(loc.SessionID) == "" {
		return spi.ObserverHandle{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"Observe 必须提供 Endpoint 与 SessionID")
	}

	client := newAPIClient(endpoint, "", loc.WorkDir, d.httpClient)
	if _, err := client.health(ctx); err != nil {
		return spi.ObserverHandle{}, err
	}
	if _, err := client.getSession(ctx, loc.SessionID); err != nil {
		if code, ok := mapHTTPError(err); ok {
			return spi.ObserverHandle{}, spi.NewError(code, "只读校验会话 %s 失败: %v", loc.SessionID, err)
		}
		return spi.ObserverHandle{}, err
	}

	return spi.ObserverHandle{
		DriverName: DriverName,
		SessionID:  loc.SessionID,
		ReadOnly:   true,
	}, nil
}

// ============================================================================
// 7. Resume
// ============================================================================

// Resume 校验原生 session_id 存在性（404 明确拒绝）并接续事件流与控制通道。
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("opencode.resume",
		[]byte(spec.Spawn.InstanceID),
		[]byte(fmt.Sprintf("%d", spec.Spawn.RunEpoch)),
		[]byte(spec.NativeSessionID),
		[]byte(spec.Spawn.PermissionMode.String()),
		[]byte(spec.Spawn.Effort),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		if existing.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			if h, ok := d.handleByInstance(spec.Spawn.InstanceID); ok {
				return h, existing, nil
			}
		}
		return spi.Handle{}, existing, nil
	}

	if strings.TrimSpace(spec.Spawn.InstanceID) == "" || strings.TrimSpace(spec.NativeSessionID) == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"Resume 必须提供 Spawn.InstanceID 与 NativeSessionID")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	proc, client, err := d.prepareServeEndpoint(ctx, spec.Spawn)
	if err != nil {
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	if _, err := client.getSession(ctx, spec.NativeSessionID); err != nil {
		proc.cleanup()
		res := rejectFromErr(key, fmt.Errorf("校验待恢复会话 %s 失败: %w", spec.NativeSessionID, err))
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	sess, err := d.registerAndStartSession(ctx, spec.Spawn.InstanceID, spec.Spawn.RunEpoch, nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, spec.NativeSessionID, parseModelRef(spec.Spawn.Model), strings.TrimSpace(spec.Spawn.Effort), client, proc)
	if err != nil {
		proc.cleanup()
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     sess.nativeSessionID,
	})
	d.ops.Record(key, digest, res)
	return sess.handle, res, nil
}

// ============================================================================
// 8. SubmitTurn
// ============================================================================

// SubmitTurn 经 POST /session/{id}/prompt_async 异步投递回合，并在 SSE 闭环时发射 FactTurnClosed。
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if frame == nil {
		return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DeliveryFrame 不能为空"), nil
	}
	digest := shared.SemanticDigest("opencode.submit_turn",
		[]byte(h.InstanceID),
		[]byte(fmt.Sprintf("%d:%d", h.RunEpoch, h.ConnEpoch)),
		[]byte(frame.GetDeliveryId()),
		frame.GetPayload(),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := d.getSession(h)
	if err != nil {
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return res, nil
	}

	// 在发 HTTP 请求前生成符合 opencode Identifier.ascending("message") 字典序的单调消息 ID，
	// 并预登记至本驱动已知集合，避免 SSE 先于 HTTP 返回时误报 ForeignInputDetected 或乱序闭环
	sess.turnMu.Lock()
	msgID := sess.nextAscendingMessageIDLocked(time.Now().UnixMilli())
	turnID := spi.TurnID(msgID)
	sess.submittedMsgIDs[msgID] = struct{}{}
	sess.activeTurnID = turnID
	sess.turnOpen = true
	sess.turnOpenedEmitted = false
	clear(sess.partTextLen)
	clear(sess.partDeltaSeen)
	sess.turnMu.Unlock()

	req := promptAsyncRequest{
		MessageID: msgID,
		Model:     sess.model,
		Variant:   sess.variant,
		Parts: []promptTextPart{
			{Type: "text", Text: string(frame.GetPayload())},
		},
	}

	serverMsgID, err := sess.client.promptAsync(ctx, sess.nativeSessionID, req)
	if err != nil {
		if code, isHTTP := mapHTTPError(err); isHTTP {
			sess.turnMu.Lock()
			delete(sess.submittedMsgIDs, msgID)
			if sess.activeTurnID == turnID && !sess.turnOpenedEmitted {
				sess.turnOpen = false
				sess.activeTurnID = ""
			}
			sess.turnMu.Unlock()
			res := shared.NewRejectedResult(key, code, fmt.Sprintf("prompt_async 被服务端拒绝: %v", err))
			d.ops.Record(key, digest, res)
			return res, nil
		}
		// 传输层故障结果未明，必须返回 UNKNOWN 禁止上游盲重试
		res := shared.NewUnknownResult(key, fmt.Sprintf("prompt_async 通信异常，回合状态未明: %v", err))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	// 若服务端返回了覆盖后的消息 ID，一并记入已知集合
	sess.turnMu.Lock()
	if serverMsgID != "" && serverMsgID != msgID {
		sess.submittedMsgIDs[serverMsgID] = struct{}{}
	}
	shouldEmitOpen := sess.activeTurnID == turnID && !sess.turnOpenedEmitted
	if shouldEmitOpen {
		sess.turnOpenedEmitted = true
	}
	sess.turnMu.Unlock()

	if shouldEmitOpen {
		sess.emitFact(spi.DriverFact{
			Kind:       spi.FactTurnOpened,
			InstanceID: sess.handle.InstanceID,
			RunEpoch:   sess.handle.RunEpoch,
			ConnEpoch:  sess.handle.ConnEpoch,
			TurnID:     turnID,
			ObservedAt: time.Now(),
		})
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryId:    frame.GetDeliveryId(),
		DeliveryStage: "driver_accepted",
		EffectRef:     string(turnID),
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// ============================================================================
// 9. Steer
// ============================================================================

// Steer 诚实返回 REJECTED(UNSUPPORTED_FEATURE)：实测 opencode 1.1.51 无原生热转向接口。
func (d *Driver) Steer(_ context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("opencode.steer", []byte(h.InstanceID), []byte(payload.TurnID))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
		"opencode 1.1.51 无原生回合热转向（Steer）能力，禁止用 prompt_async 伪造转向")
	d.ops.Record(key, digest, res)
	return res, nil
}

// ============================================================================
// 10. CancelTurn
// ============================================================================

// CancelTurn 非阻塞调用 POST /session/{id}/abort 取消在途回合。
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("opencode.cancel_turn",
		[]byte(h.InstanceID),
		[]byte(fmt.Sprintf("%d:%d", h.RunEpoch, h.ConnEpoch)),
		[]byte(turnID),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := d.getSession(h)
	if err != nil {
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return res, nil
	}

	if err := sess.client.abortSession(ctx, sess.nativeSessionID); err != nil {
		if code, isHTTP := mapHTTPError(err); isHTTP {
			res := shared.NewRejectedResult(key, code, fmt.Sprintf("abort 失败: %v", err))
			d.ops.Record(key, digest, res)
			return res, nil
		}
		res := shared.NewUnknownResult(key, fmt.Sprintf("abort 通信异常: %v", err))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     string(turnID),
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// ============================================================================
// 11. StreamEvents
// ============================================================================

// StreamEvents 订阅该会话的纯客观事实事件流（续传 after 之后的缓冲事实，绝不发射 IDLE，无损送达 FactProcExited）。
func (d *Driver) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	sess, err := d.getSession(h)
	if err != nil {
		return nil, err
	}
	return sess.facts.Subscribe(after), nil
}

// ============================================================================
// 12. ListPending
// ============================================================================

// ListPending 直接查询 GET /permission 补查未决原生权限请求并构造 10 元组 RequestKey。
func (d *Driver) ListPending(ctx context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	sess, err := d.getSession(h)
	if err != nil {
		return nil, err
	}

	rawItems, err := sess.client.listPermissions(ctx)
	if err != nil {
		return nil, fmt.Errorf("查询 opencode GET /permission 失败: %w", err)
	}

	activeIDs := make(map[string]struct{}, len(rawItems))
	out := make([]spi.PendingNativeRequest, 0, len(rawItems))

	sess.permMu.Lock()
	for _, item := range rawItems {
		if item.ID == "" {
			continue
		}
		if item.SessionID != "" && item.SessionID != sess.nativeSessionID {
			continue
		}
		activeIDs[item.ID] = struct{}{}
		req, err := sess.upsertPendingLocked(item)
		if err != nil {
			sess.permMu.Unlock()
			return nil, err
		}
		out = append(out, clonePendingRequest(req))
	}
	// 对账：服务端已不再挂起的权限请求从本地挂起集合清除，并记入已处理集合防重复抢答
	for id := range sess.pendingPerms {
		if _, alive := activeIDs[id]; !alive {
			delete(sess.pendingPerms, id)
			sess.repliedPerms[id] = struct{}{}
		}
	}
	sess.permMu.Unlock()

	slices.SortFunc(out, func(a, b spi.PendingNativeRequest) int {
		return strings.Compare(a.RequestKey.GetNativeRequestId(), b.RequestKey.GetNativeRequestId())
	})
	return out, nil
}

// ============================================================================
// 13. ForwardPermissionReply
// ============================================================================

// ForwardPermissionReply 严格核验 10 元组 RequestKey 与挂起集合（防重复抢答静默 200），再回送 POST /permission/{id}/reply。
func (d *Driver) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	if err := spi.ValidateRequestKey(reqKey); err != nil {
		return shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error()), nil
	}
	replyEnum, err := normalizePermissionReply(decision)
	if err != nil {
		return shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error()), nil
	}

	digest := shared.PermissionReplyDigest("opencode.permission_reply", reqKey, decision)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, ok := d.sessionByInstance(reqKey.GetInstanceId())
	if !ok {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
			fmt.Sprintf("未找到实例 %s 对应的活跃会话", reqKey.GetInstanceId()))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	if sess.handle.RunEpoch != reqKey.GetRunEpoch() || sess.handle.ConnEpoch != reqKey.GetConnEpoch() {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			fmt.Sprintf("权限回送代次不匹配: session(run=%d,conn=%d) != request(run=%d,conn=%d)",
				sess.handle.RunEpoch, sess.handle.ConnEpoch, reqKey.GetRunEpoch(), reqKey.GetConnEpoch()))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	nativeID := reqKey.GetNativeRequestId()

	// 第一重校验：先查本地挂起/已答/在途集合并锁定本次回送资格
	sess.permMu.Lock()
	if _, replied := sess.repliedPerms[nativeID]; replied {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED,
			fmt.Sprintf("权限请求 %s 已完成答复，拒绝重复抢答", nativeID))
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if _, busy := sess.inFlightPerm[nativeID]; busy {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED,
			fmt.Sprintf("权限请求 %s 正在回送处理中，拒绝并发抢答", nativeID))
		d.ops.Record(key, digest, res)
		return res, nil
	}
	expected, exists := sess.pendingPerms[nativeID]
	if !exists {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
			fmt.Sprintf("权限请求 %s 不在当前未决集合中（可能已失效或已处理）", nativeID))
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if err := shared.VerifyRequestKeyMatch(expected.RequestKey, reqKey); err != nil {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	sess.inFlightPerm[nativeID] = struct{}{}
	sess.permMu.Unlock()

	releaseInFlight := func() {
		sess.permMu.Lock()
		delete(sess.inFlightPerm, nativeID)
		sess.permMu.Unlock()
	}

	// 第二重校验：发 POST 前向服务端 GET /permission 核对，防多客户端（Adopted）外部抢答后静默 200 true
	serverPending, err := sess.client.listPermissions(ctx)
	if err != nil {
		releaseInFlight()
		res := rejectFromErr(key, fmt.Errorf("回送前核对 GET /permission 失败: %w", err))
		d.ops.Record(key, digest, res)
		return res, nil
	}
	stillPending := false
	for _, item := range serverPending {
		if item.ID == nativeID && (item.SessionID == "" || item.SessionID == sess.nativeSessionID) {
			stillPending = true
			break
		}
	}
	if !stillPending {
		sess.permMu.Lock()
		delete(sess.inFlightPerm, nativeID)
		delete(sess.pendingPerms, nativeID)
		sess.repliedPerms[nativeID] = struct{}{}
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED,
			fmt.Sprintf("服务端 GET /permission 中已无未决请求 %s（已被外部客户端或先前请求处理）", nativeID))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	// 执行实际权限回送（优先透传自由文本 AnswerText，其次 Reason）
	replyMsg := decision.Reason
	if decision.AnswerText != "" {
		replyMsg = decision.AnswerText
	}
	err = sess.client.replyPermission(ctx, nativeID, permissionReplyRequest{
		Reply:   replyEnum,
		Message: replyMsg,
	})
	if err != nil {
		releaseInFlight()
		if code, isHTTP := mapHTTPError(err); isHTTP {
			res := shared.NewRejectedResult(key, code, fmt.Sprintf("权限回送被拒绝: %v", err))
			d.ops.Record(key, digest, res)
			return res, nil
		}
		// 故障边界不确定是否生效，必须返回 UNKNOWN 禁止上游盲重试
		res := shared.NewUnknownResult(key, fmt.Sprintf("权限回送通信异常，结果未明: %v", err))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	sess.permMu.Lock()
	delete(sess.inFlightPerm, nativeID)
	delete(sess.pendingPerms, nativeID)
	sess.repliedPerms[nativeID] = struct{}{}
	sess.permMu.Unlock()

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     fmt.Sprintf("%s:%s", nativeID, replyEnum),
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// ============================================================================
// 14. Quiesce
// ============================================================================

// Quiesce 探测受管进程树静止态；外部 Adopted 服务端诚实返回 QUIESCE_STATE_UNOBSERVABLE。
func (d *Driver) Quiesce(_ context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	sess, err := d.getSession(h)
	if err != nil {
		return nervv1.QuiesceState_QUIESCE_STATE_UNSPECIFIED, err
	}
	if sess.handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED || sess.cmd == nil || sess.pid <= 0 {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, nil
	}

	pids, observable, _ := holder.InspectProcessTree(sess.pid, sess.pgid)
	if !observable {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, nil
	}
	for _, pid := range pids {
		if int(pid) != sess.pid {
			return nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE, nil
		}
	}
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}

// ============================================================================
// 15. Close
// ============================================================================

// Close 显式区分 Detach 与 TerminateOwned：Adopted 严禁执行 TerminateOwned（绝不杀用户共享 server）。
func (d *Driver) Close(_ context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("opencode.close",
		[]byte(h.InstanceID),
		[]byte(fmt.Sprintf("%d:%d", h.RunEpoch, h.ConnEpoch)),
		[]byte(mode),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	if mode != spi.CloseDetach && mode != spi.CloseTerminateOwned {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			fmt.Sprintf("非法的 CloseMode: %q", mode))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	sess, err := d.getSession(h)
	if err != nil {
		res := rejectFromErr(key, err)
		d.ops.Record(key, digest, res)
		return res, nil
	}

	if sess.handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED && mode == spi.CloseTerminateOwned {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"Adopted 外部共享服务端禁止执行 CloseTerminateOwned，仅允许 CloseDetach")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	// 从活跃注册表摘除并关闭 SSE 订阅与事实流
	d.mu.Lock()
	delete(d.sessions, sess.handle.InstanceID)
	d.mu.Unlock()

	sess.stopStreams()

	report := &nervv1.CloseReport{
		OwnershipMode: sess.handle.Ownership.String(),
		CloseMode:     string(mode),
		OutcomeNote:   "已断开 opencode SSE 订阅",
	}

	if mode == spi.CloseTerminateOwned && sess.cmd != nil && sess.pid > 0 {
		rem, _, _ := holder.SignalTree(sess.pid, sess.pgid, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 2*time.Second)
		if len(rem) > 0 {
			rem, _, _ = holder.SignalTree(sess.pid, sess.pgid, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1*time.Second)
		}
		if sess.waitDone != nil {
			select {
			case <-sess.waitDone:
			case <-time.After(2 * time.Second):
			}
		}
		report.RemainingChildPids = rem
		report.OutcomeNote = "已终止受管 opencode serve 进程组"
		if sess.tempDir != "" {
			_ = os.RemoveAll(sess.tempDir)
		}
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		CloseReport:   report,
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// ============================================================================
// 16. Lookup
// ============================================================================

// Lookup 不依赖存活 Handle，经 shared.OpTracker 按 4 元组 OpKey 核查操作结果。
func (d *Driver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	return d.ops.Lookup(key)
}

// ============================================================================
// 独立 MCP 恢复辅助方法（对齐 #38 实测：opencode MCP 断连不自动重连）
// ============================================================================

// ReconnectMCP 显式调用 POST /mcp/{name}/connect 触发 opencode 重新握手并挂回 MCP 工具集。
func (d *Driver) ReconnectMCP(ctx context.Context, h spi.Handle, serverName string) error {
	if strings.TrimSpace(serverName) == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "MCP 服务端名称不能为空")
	}
	sess, err := d.getSession(h)
	if err != nil {
		return err
	}
	if err := sess.client.connectMCP(ctx, serverName); err != nil {
		if code, ok := mapHTTPError(err); ok {
			return spi.NewError(code, "重连 MCP %s 失败: %v", serverName, err)
		}
		return fmt.Errorf("重连 MCP %s 失败: %w", serverName, err)
	}
	return nil
}

// ============================================================================
// 内部生命周期管理、子进程拉起与 SSE 事实转换循环
// ============================================================================

type ownedProcess struct {
	cmd      *exec.Cmd
	pid      int
	pgid     int
	tempDir  string
	waitDone chan struct{}
	exitErr  error
}

func (p *ownedProcess) cleanup() {
	if p == nil {
		return
	}
	if p.pid > 0 {
		rem, _, _ := holder.SignalTree(p.pid, p.pgid, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 1*time.Second)
		if len(rem) > 0 {
			_, _, _ = holder.SignalTree(p.pid, p.pgid, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 500*time.Millisecond)
		}
		if p.waitDone != nil {
			select {
			case <-p.waitDone:
			case <-time.After(1 * time.Second):
			}
		}
	}
	if p.tempDir != "" {
		_ = os.RemoveAll(p.tempDir)
	}
}

func (d *Driver) prepareServeEndpoint(ctx context.Context, spec spi.SpawnSpec) (*ownedProcess, *apiClient, error) {
	authHeader := resolveAuthHeader(spec.ExtraEnv)

	endpoint := ""
	if spec.ExtraEnv != nil {
		endpoint = strings.TrimSpace(spec.ExtraEnv["NERV_OPENCODE_ENDPOINT"])
	}
	if endpoint == "" {
		endpoint = d.defaultEndpoint
	}

	// 直连模式（测试 httptest.Server 或外部托管端口）
	if endpoint != "" {
		client := newAPIClient(endpoint, authHeader, spec.WorkDir, d.httpClient)
		health, err := client.health(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("连接指定 opencode 端点 %s 健康检查失败: %w", endpoint, err)
		}
		if !health.Healthy {
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "opencode 端点 %s 返回 unhealthy", endpoint)
		}
		return nil, client, nil
	}

	// 受管子进程模式：预分配显式临时端口 + 按次 XDG 隔离 + 独立进程组
	port, err := allocEphemeralPort()
	if err != nil {
		return nil, nil, err
	}

	var isoRoot, tempDir string
	if d.stateRootDir != "" {
		isoRoot = filepath.Join(d.stateRootDir, sanitizePathSegment(spec.InstanceID))
		if err := os.MkdirAll(isoRoot, 0o700); err != nil {
			return nil, nil, fmt.Errorf("创建实例隔离目录失败: %w", err)
		}
	} else {
		tempDir, err = os.MkdirTemp("", "nerv-opencode-*")
		if err != nil {
			return nil, nil, fmt.Errorf("创建临时隔离目录失败: %w", err)
		}
		isoRoot = tempDir
	}

	env, err := buildIsolatedEnv(os.Environ(), isoRoot, spec, d.mcpTimeoutMs)
	if err != nil {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, nil, err
	}

	bin := spec.Binary
	if bin == "" {
		bin = d.defaultBinary
	}
	cmd := exec.Command(bin, "serve", "--port", fmt.Sprintf("%d", port), "--hostname", "127.0.0.1")
	cmd.Env = env
	if spec.WorkDir != "" {
		cmd.Dir = spec.WorkDir
	}
	configureServeProcAttr(cmd)
	// 持续排空 stdout/stderr，避免慢读背压影响进程运行
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, nil, fmt.Errorf("启动 opencode serve 失败: %w", err)
	}

	proc := &ownedProcess{
		cmd:      cmd,
		pid:      cmd.Process.Pid,
		pgid:     cmd.Process.Pid,
		tempDir:  tempDir,
		waitDone: make(chan struct{}),
	}
	go func() {
		proc.exitErr = cmd.Wait()
		close(proc.waitDone)
	}()

	addr := fmt.Sprintf("http://127.0.0.1:%d", port)
	client := newAPIClient(addr, authHeader, spec.WorkDir, d.httpClient)

	if err := waitServeHealthy(ctx, client, proc.waitDone); err != nil {
		proc.cleanup()
		return nil, nil, err
	}
	return proc, client, nil
}

func waitServeHealthy(ctx context.Context, client *apiClient, waitDone <-chan struct{}) error {
	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()

	for {
		checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		h, err := client.health(checkCtx)
		cancel()
		if err == nil && h.Healthy {
			return nil
		}
		// 鉴权失败无需继续轮询，立即返回明确错误
		if code, ok := mapHTTPError(err); ok && code == nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			return err
		}

		select {
		case <-waitDone:
			return fmt.Errorf("opencode serve 在健康就绪前提前退出")
		case <-ctx.Done():
			return fmt.Errorf("等待 opencode serve /global/health 就绪超时: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (d *Driver) registerAndStartSession(
	ctx context.Context,
	instanceID string,
	runEpoch uint64,
	ownership nervv1.OwnershipMode,
	nativeSessionID string,
	model *modelRef,
	variant string,
	client *apiClient,
	proc *ownedProcess,
) (*ocSession, error) {
	if runEpoch == 0 {
		runEpoch = 1
	}
	sseCtx, sseCancel := context.WithCancel(context.Background())

	// 同步建立首条 SSE 连接（初始化阶段受调用方 ctx 截止时间约束，建立后切回独立生命周期）
	stopWatch := context.AfterFunc(ctx, sseCancel)
	resp, err := client.openSSE(sseCtx)
	if !stopWatch() {
		if resp != nil {
			_ = resp.Body.Close()
		}
		sseCancel()
		return nil, fmt.Errorf("订阅 opencode SSE /event 已取消: %w", ctx.Err())
	}
	if err != nil {
		sseCancel()
		return nil, fmt.Errorf("订阅 opencode SSE /event 失败: %w", err)
	}

	sess := &ocSession{
		driver: d,
		handle: spi.Handle{
			DriverName: DriverName,
			InstanceID: instanceID,
			RunEpoch:   runEpoch,
			ConnEpoch:  1,
			ControlRev: 1,
			Ownership:  ownership,
		},
		nativeSessionID: nativeSessionID,
		model:           model,
		variant:         variant,
		client:          client,
		sseCancel:       sseCancel,
		sseDone:         make(chan struct{}),
		submittedMsgIDs: make(map[string]struct{}),
		seenUserMsgIDs:  make(map[string]struct{}),
		partTextLen:     make(map[string]int),
		partDeltaSeen:   make(map[string]bool),
		pendingPerms:    make(map[string]spi.PendingNativeRequest),
		repliedPerms:    make(map[string]struct{}),
		inFlightPerm:    make(map[string]struct{}),
		facts:           shared.NewBoundedFactBroadcaster(maxFactsHistory),
	}
	if proc != nil {
		sess.cmd = proc.cmd
		sess.pid = proc.pid
		sess.pgid = proc.pgid
		sess.tempDir = proc.tempDir
		sess.waitDone = proc.waitDone
		go sess.watchOwnedProcessExit(proc)
	}

	d.mu.Lock()
	d.sessions[instanceID] = sess
	d.mu.Unlock()

	go sess.runSSELoop(sseCtx, resp)
	return sess, nil
}

func (s *ocSession) watchOwnedProcessExit(proc *ownedProcess) {
	<-proc.waitDone
	if s.closing.Load() {
		return
	}
	exitCode := 0
	sigName := ""
	if proc.exitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(proc.exitErr, &exitErr) {
			exitCode = exitErr.ExitCode()
			sigName = extractServeSignalName(exitErr)
		} else {
			exitCode = -1
		}
	}
	s.emitFact(spi.DriverFact{
		Kind:       spi.FactProcExited,
		InstanceID: s.handle.InstanceID,
		RunEpoch:   s.handle.RunEpoch,
		ConnEpoch:  s.handle.ConnEpoch,
		ExitCode:   exitCode,
		SignalName: sigName,
		ObservedAt: time.Now(),
	})
}

func (s *ocSession) runSSELoop(ctx context.Context, initialResp *http.Response) {
	defer close(s.sseDone)
	resp := initialResp

	for {
		if resp != nil {
			err := s.consumeSSEStream(resp.Body)
			_ = resp.Body.Close()
			resp = nil

			if s.closing.Load() || ctx.Err() != nil {
				return
			}
			// 意外断流：先发出 FactGap 通知上层（以便补查 ListPending），再按退避重连
			reason := "SSE 事件流意外断开"
			if err != nil {
				reason = fmt.Sprintf("SSE 事件流异常断开: %v", err)
			}
			s.emitFact(spi.DriverFact{
				Kind:       spi.FactGap,
				InstanceID: s.handle.InstanceID,
				RunEpoch:   s.handle.RunEpoch,
				ConnEpoch:  s.handle.ConnEpoch,
				Gap:        &holderv1.GapNotice{Reason: reason},
				ObservedAt: time.Now(),
			})
		}

		// 若受管子进程已退出，则不再重连
		if s.waitDone != nil {
			select {
			case <-s.waitDone:
				return
			default:
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}

		nextResp, err := s.client.openSSE(ctx)
		if err != nil {
			if s.closing.Load() || ctx.Err() != nil {
				return
			}
			continue
		}
		resp = nextResp
	}
}

func (s *ocSession) consumeSSEStream(r io.Reader) error {
	reader := newSSEReader(r, s.driver.maxSSELineBytes)
	for {
		ev, err := reader.Next()
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE {
				// 单行超限时发出 FactGap 但保持流边界对齐继续消费后续事件
				s.emitFact(spi.DriverFact{
					Kind:       spi.FactGap,
					InstanceID: s.handle.InstanceID,
					RunEpoch:   s.handle.RunEpoch,
					ConnEpoch:  s.handle.ConnEpoch,
					Gap:        &holderv1.GapNotice{Reason: err.Error()},
					ObservedAt: time.Now(),
				})
				continue
			}
			return err
		}
		if len(ev.Data) == 0 {
			continue
		}
		s.handleSSEData(ev.Data)
	}
}

func (s *ocSession) handleSSEData(data []byte) {
	var env sseEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return
	}
	evType, props := env.eventTypeAndProps()
	switch evType {
	case "session.idle":
		var p sessionIdleProps
		if err := json.Unmarshal(props, &p); err != nil {
			return
		}
		if p.SessionID != "" && p.SessionID != s.nativeSessionID {
			return
		}
		s.closeActiveTurn(nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")

	case "session.error":
		var p sessionErrorProps
		if err := json.Unmarshal(props, &p); err != nil {
			return
		}
		if p.SessionID != "" && p.SessionID != s.nativeSessionID {
			return
		}
		s.closeActiveTurn(mapOpenCodeErrorToCloseReason(p.Error), formatOpenCodeTurnError(p.Error))

	case "permission.asked":
		var p permissionRequestWire
		if err := json.Unmarshal(props, &p); err != nil || p.ID == "" {
			return
		}
		if p.SessionID != "" && p.SessionID != s.nativeSessionID {
			return
		}
		s.permMu.Lock()
		req, err := s.upsertPendingLocked(p)
		s.permMu.Unlock()
		if err != nil {
			return
		}
		cloned := clonePendingRequest(req)
		s.emitFact(spi.DriverFact{
			Kind:           spi.FactNativeRequestPending,
			InstanceID:     s.handle.InstanceID,
			RunEpoch:       s.handle.RunEpoch,
			ConnEpoch:      s.handle.ConnEpoch,
			PendingRequest: &cloned,
			ObservedAt:     time.Now(),
		})

	case "permission.replied":
		var p permissionRepliedProps
		if err := json.Unmarshal(props, &p); err != nil || p.RequestID == "" {
			return
		}
		if p.SessionID != "" && p.SessionID != s.nativeSessionID {
			return
		}
		s.permMu.Lock()
		delete(s.pendingPerms, p.RequestID)
		s.repliedPerms[p.RequestID] = struct{}{}
		s.permMu.Unlock()

	case "message.updated":
		var p messageUpdatedProps
		if err := json.Unmarshal(props, &p); err != nil {
			return
		}
		if p.Info.SessionID != "" && p.Info.SessionID != s.nativeSessionID {
			return
		}
		if p.Info.Role != "user" || p.Info.ID == "" {
			return
		}
		s.turnMu.Lock()
		if _, seen := s.seenUserMsgIDs[p.Info.ID]; seen {
			s.turnMu.Unlock()
			return
		}
		s.seenUserMsgIDs[p.Info.ID] = struct{}{}
		_, isOwn := s.submittedMsgIDs[p.Info.ID]
		s.turnMu.Unlock()

		if !isOwn {
			s.emitFact(spi.DriverFact{
				Kind:       spi.FactForeignInputDetected,
				InstanceID: s.handle.InstanceID,
				RunEpoch:   s.handle.RunEpoch,
				ConnEpoch:  s.handle.ConnEpoch,
				TurnID:     spi.TurnID(p.Info.ID),
				ObservedAt: time.Now(),
			})
		}

	case "message.part.delta":
		var p struct {
			SessionID string `json:"sessionID"`
			MessageID string `json:"messageID"`
			PartID    string `json:"partID"`
			Field     string `json:"field"`
			Delta     string `json:"delta"`
		}
		if json.Unmarshal(props, &p) != nil {
			return
		}
		if p.SessionID != "" && p.SessionID != s.nativeSessionID {
			return
		}
		if p.Delta == "" || (p.Field != "" && p.Field != "text") {
			return
		}
		s.turnMu.Lock()
		_, isOwnUser := s.submittedMsgIDs[p.MessageID]
		_, isSeenUser := s.seenUserMsgIDs[p.MessageID]
		turnID := s.activeTurnID
		if !isOwnUser && !isSeenUser && p.PartID != "" {
			s.partDeltaSeen[p.PartID] = true
		}
		s.turnMu.Unlock()
		if isOwnUser || isSeenUser {
			return
		}
		if payload := shared.BoundSurfacePayload([]byte(p.Delta)); len(payload) > 0 {
			s.emitFact(spi.DriverFact{
				Kind:             spi.FactSurfaceChunk,
				InstanceID:       s.handle.InstanceID,
				RunEpoch:         s.handle.RunEpoch,
				ConnEpoch:        s.handle.ConnEpoch,
				TurnID:           turnID,
				SurfaceChunkKind: "token_delta",
				SurfacePayload:   payload,
				ObservedAt:       time.Now(),
			})
		}

	case "message.part.updated":
		var p struct {
			SessionID string `json:"sessionID"`
			Part      struct {
				ID        string   `json:"id"`
				SessionID string   `json:"sessionID"`
				MessageID string   `json:"messageID"`
				Type      string   `json:"type"`
				Text      string   `json:"text"`
				Tool      string   `json:"tool"`
				Files     []string `json:"files"`
				State     struct {
					Status string          `json:"status"`
					Title  string          `json:"title"`
					Error  string          `json:"error"`
					Output string          `json:"output"`
					Input  json.RawMessage `json:"input"`
				} `json:"state"`
			} `json:"part"`
		}
		_ = json.Unmarshal(props, &p)
		sid := p.SessionID
		if sid == "" {
			sid = p.Part.SessionID
		}
		if sid != "" && sid != s.nativeSessionID {
			return
		}
		s.turnMu.Lock()
		_, isOwnUser := s.submittedMsgIDs[p.Part.MessageID]
		_, isSeenUser := s.seenUserMsgIDs[p.Part.MessageID]
		turnID := s.activeTurnID
		var chunkKind string
		var rawPayload []byte
		var act *spi.ActivityEvent
		switch p.Part.Type {
		case "tool", "tool-invocation":
			toolName := strings.TrimSpace(p.Part.Tool)
			if toolName == "" {
				toolName = strings.TrimSpace(p.Part.State.Title)
			}
			if toolName == "" {
				toolName = "tool"
			}
			st := strings.ToLower(strings.TrimSpace(p.Part.State.Status))
			lowerTool := strings.ToLower(toolName)
			isCmd := lowerTool == "bash" || lowerTool == "shell" || lowerTool == "command"
			switch st {
			case "completed", "done", "error", "failed":
				chunkKind = "tool_result"
				actStatus := "ok"
				if st == "error" || st == "failed" || p.Part.State.Error != "" {
					actStatus = "error"
				}
				actKind := nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT
				if isCmd {
					actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND
				}
				detail := strings.TrimSpace(p.Part.State.Output)
				if p.Part.State.Error != "" {
					detail = p.Part.State.Error
				}
				summary := strings.TrimSpace(p.Part.State.Title)
				if summary == "" {
					summary = fmt.Sprintf("%s (%s)", toolName, actStatus)
				}
				rawPayload, _ = json.Marshal(map[string]any{"tool": toolName, "status": actStatus, "summary": summary})
				act = &spi.ActivityEvent{
					Kind:    actKind,
					Title:   toolName,
					Summary: summary,
					Detail:  detail,
					Status:  actStatus,
				}
			default:
				chunkKind = "tool_call"
				actKind := nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL
				if isCmd {
					actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND
				}
				summary := strings.TrimSpace(p.Part.State.Title)
				if summary == "" {
					summary = "调用 " + toolName
				}
				rawPayload, _ = json.Marshal(map[string]any{"tool": toolName, "status": "running", "summary": summary})
				act = &spi.ActivityEvent{
					Kind:    actKind,
					Title:   toolName,
					Summary: summary,
					Detail:  strings.TrimSpace(string(p.Part.State.Input)),
					Status:  "running",
				}
			}
		case "patch":
			chunkKind = "tool_diff"
			rawPayload = props
			title := "文件变更"
			if len(p.Part.Files) > 0 {
				title = strings.Join(p.Part.Files, ", ")
			}
			act = &spi.ActivityEvent{
				Kind:    nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE,
				Title:   title,
				Summary: "应用文件补丁: " + title,
				Detail:  strings.TrimSpace(string(props)),
				Status:  "ok",
			}
		case "reasoning":
			chunkKind = "reasoning_delta"
			if p.Part.Text != "" {
				rawPayload = []byte(p.Part.Text)
			}
		case "text":
			if !isOwnUser && !isSeenUser && p.Part.Text != "" {
				partKey := p.Part.ID
				if partKey == "" {
					partKey = p.Part.MessageID
				}
				if !s.partDeltaSeen[partKey] {
					prev := s.partTextLen[partKey]
					if len(p.Part.Text) > prev {
						rawPayload = []byte(p.Part.Text[prev:])
						s.partTextLen[partKey] = len(p.Part.Text)
						chunkKind = "token_delta"
					}
				}
			}
		}
		s.turnMu.Unlock()
		if chunkKind == "" {
			return
		}
		if payload := shared.BoundSurfacePayload(rawPayload); len(payload) > 0 || act != nil {
			s.emitFact(spi.DriverFact{
				Kind:             spi.FactSurfaceChunk,
				InstanceID:       s.handle.InstanceID,
				RunEpoch:         s.handle.RunEpoch,
				ConnEpoch:        s.handle.ConnEpoch,
				TurnID:           turnID,
				SurfaceChunkKind: chunkKind,
				SurfacePayload:   payload,
				Activity:         act,
				ObservedAt:       time.Now(),
			})
		}
	}
}

// nextAscendingMessageIDLocked 需在持有 turnMu 时调用；新毫秒从 counter=0 起步，
// 使本驱动用户消息在同一毫秒内也严格排在 opencode 服务端助手消息（counter>=1）之前。
func (s *ocSession) nextAscendingMessageIDLocked(nowMilli int64) string {
	if nowMilli < s.lastMsgTS {
		nowMilli = s.lastMsgTS
	}
	var seq uint64
	if nowMilli == s.lastMsgTS {
		s.lastMsgCounter++
		if s.lastMsgCounter >= 0x1000 {
			s.lastMsgTS++
			s.lastMsgCounter = 0
		}
		seq = s.lastMsgCounter
	} else {
		s.lastMsgTS = nowMilli
		s.lastMsgCounter = 0
		seq = 0
	}
	return formatAscendingMessageID(s.lastMsgTS, seq)
}

// closeActiveTurn 保证回合终结前已发射 FactTurnOpened，且每回合仅精确发射一次 FactTurnClosed（绝不发 IDLE）。
func (s *ocSession) closeActiveTurn(reason nervv1.TurnCloseReason, errDetail string) {
	s.turnMu.Lock()
	if !s.turnOpen {
		s.turnMu.Unlock()
		return
	}
	turnID := s.activeTurnID
	needOpen := !s.turnOpenedEmitted
	s.turnOpenedEmitted = true
	s.turnOpen = false
	s.activeTurnID = ""
	clear(s.partTextLen)
	clear(s.partDeltaSeen)
	s.turnMu.Unlock()

	now := time.Now()
	if needOpen {
		s.emitFact(spi.DriverFact{
			Kind:       spi.FactTurnOpened,
			InstanceID: s.handle.InstanceID,
			RunEpoch:   s.handle.RunEpoch,
			ConnEpoch:  s.handle.ConnEpoch,
			TurnID:     turnID,
			ObservedAt: now,
		})
	}
	s.emitFact(spi.DriverFact{
		Kind:        spi.FactTurnClosed,
		InstanceID:  s.handle.InstanceID,
		RunEpoch:    s.handle.RunEpoch,
		ConnEpoch:   s.handle.ConnEpoch,
		TurnID:      turnID,
		CloseReason: reason,
		ErrorDetail: errDetail,
		ObservedAt:  now,
	})
}

func formatOpenCodeTurnError(errObj *openCodeErrObj) string {
	if errObj == nil {
		return ""
	}
	name := strings.TrimSpace(errObj.Name)
	msg := strings.TrimSpace(errObj.Data.Message)
	var out string
	switch {
	case name != "" && msg != "":
		out = fmt.Sprintf("%s: %s", name, msg)
	case msg != "":
		out = msg
	case name != "":
		out = name
	}
	if errObj.Data.StatusCode > 0 {
		if out != "" {
			out = fmt.Sprintf("%s (status=%d)", out, errObj.Data.StatusCode)
		} else {
			out = fmt.Sprintf("HTTP status=%d", errObj.Data.StatusCode)
		}
	}
	if len(out) > 512 {
		r := []rune(out)
		if len(r) > 256 {
			return string(r[:256]) + "..."
		}
		return out[:512]
	}
	return out
}

func (s *ocSession) upsertPendingLocked(item permissionRequestWire) (spi.PendingNativeRequest, error) {
	if existing, ok := s.pendingPerms[item.ID]; ok {
		return existing, nil
	}
	// 规范化待签名正文，确保 SSE permission.asked 与 GET /permission 产出完全一致的摘要
	canonicalPayload, err := json.Marshal(item)
	if err != nil {
		return spi.PendingNativeRequest{}, fmt.Errorf("编码权限请求正文失败: %w", err)
	}
	options := buildPermissionOptions()
	reqDigest, optsDigest := shared.ComputeRequestKeyDigests(canonicalPayload, options)
	gen := s.reqGen.Add(1)

	summary := item.Permission
	if len(item.Patterns) > 0 {
		summary = fmt.Sprintf("%s: %s", item.Permission, strings.Join(item.Patterns, "; "))
	}

	req := spi.PendingNativeRequest{
		RequestKey: &nervv1.RequestKey{
			OwnerId:           s.driver.ownerID,
			NodeId:            s.driver.nodeID,
			InstanceId:        s.handle.InstanceID,
			RunEpoch:          s.handle.RunEpoch,
			ConnEpoch:         s.handle.ConnEpoch,
			NativeRequestId:   item.ID,
			RequestGeneration: gen,
			RequestDigest:     reqDigest,
			OptionsDigest:     optsDigest,
			CardRev:           1,
		},
		Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		Summary:    summary,
		RawPayload: canonicalPayload,
		Options:    options,
		CreatedAt:  time.Now(),
	}
	s.pendingPerms[item.ID] = req
	return req, nil
}

func (s *ocSession) emitFact(fact spi.DriverFact) {
	s.facts.Emit(fact)
}

func (s *ocSession) stopStreams() {
	s.closing.Store(true)
	if s.sseCancel != nil {
		s.sseCancel()
	}
	if s.sseDone != nil {
		<-s.sseDone
	}
	s.facts.CloseAll()
}

func (d *Driver) getSession(h spi.Handle) (*ocSession, error) {
	if h.DriverName != "" && h.DriverName != DriverName {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"Handle 归属驱动 %q 与 opencode 不匹配", h.DriverName)
	}
	sess, ok := d.sessionByInstance(h.InstanceID)
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
			"未找到实例 %q 对应的活跃会话", h.InstanceID)
	}
	if sess.handle.RunEpoch != h.RunEpoch || sess.handle.ConnEpoch != h.ConnEpoch {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"Handle 代次不匹配: active(run=%d,conn=%d) != given(run=%d,conn=%d)",
			sess.handle.RunEpoch, sess.handle.ConnEpoch, h.RunEpoch, h.ConnEpoch)
	}
	return sess, nil
}

func (d *Driver) sessionByInstance(instanceID string) (*ocSession, bool) {
	d.mu.RLock()
	sess, ok := d.sessions[instanceID]
	d.mu.RUnlock()
	return sess, ok
}

// InspectHolder 实现 spi.HolderInspector：返回 opencode 受管进程组 PGID 与活跃子进程列表。
func (d *Driver) InspectHolder(_ context.Context, h spi.Handle) (spi.HolderRuntimeInfo, error) {
	sess, ok := d.sessionByInstance(h.InstanceID)
	if !ok || sess == nil {
		return spi.HolderRuntimeInfo{}, nil
	}
	info := spi.HolderRuntimeInfo{
		HolderVersion:  "opencode-serve",
		ProcessGroupID: int32(sess.pgid),
		ConnEpoch:      sess.handle.ConnEpoch,
		ControlRev:     sess.handle.ControlRev,
	}
	if sess.pid > 0 {
		info.LiveChildPIDs = []int32{int32(sess.pid)}
	}
	return info, nil
}

func (d *Driver) handleByInstance(instanceID string) (spi.Handle, bool) {
	sess, ok := d.sessionByInstance(instanceID)
	if !ok {
		return spi.Handle{}, false
	}
	return sess.handle, true
}

func resolveAuthHeader(extraEnv map[string]string) string {
	if extraEnv == nil {
		return ""
	}
	if h := strings.TrimSpace(extraEnv["NERV_OPENCODE_AUTH_HEADER"]); h != "" {
		return h
	}
	if pwd := extraEnv["OPENCODE_SERVER_PASSWORD"]; pwd != "" {
		return buildBasicAuthHeader(extraEnv["OPENCODE_SERVER_USERNAME"], pwd)
	}
	return ""
}

func rejectFromErr(key *nervv1.OpKey, err error) *nervv1.OpResult {
	code := nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE
	if c, ok := mapHTTPError(err); ok {
		code = c
	}
	return shared.NewRejectedResult(key, code, err.Error())
}

func sanitizePathSegment(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "session"
	}
	return b.String()
}

func clonePendingRequest(in spi.PendingNativeRequest) spi.PendingNativeRequest {
	out := in
	if in.RequestKey != nil {
		out.RequestKey = proto.Clone(in.RequestKey).(*nervv1.RequestKey)
	}
	if len(in.RawPayload) > 0 {
		out.RawPayload = append([]byte(nil), in.RawPayload...)
	}
	if len(in.Options) > 0 {
		out.Options = make([]*nervv1.PermissionOption, len(in.Options))
		for i, opt := range in.Options {
			if opt != nil {
				out.Options[i] = proto.Clone(opt).(*nervv1.PermissionOption)
			}
		}
	}
	return out
}
