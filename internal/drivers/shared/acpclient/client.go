// Package acpclient 提供供 acp / antigravity / dsh 等驱动共用的标准 Zed ACP JSON-RPC 2.0 会话客户端。
// 放置于 internal/drivers/shared 下以满足 Rule G3（兄弟驱动零互导）。
package acpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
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
)

// Config 定义单个 ACP 驱动实例的启动与协议行为配置。
type Config struct {
	DriverName        string
	DefaultBinary     string
	DefaultArgs       []string // 例如 ["acp", "--stdio"] 或 ["--profile", "acp"]
	StateRootDir      string
	HolderBinary      string // 非空时通过 LaunchDetachedHolder 派生独立 nervd holder OS 进程
	OwnerID           string
	NodeID            string
	CapabilityMatrix  *shared.CapabilityMatrix
	BuildExtraArgs    func(spec spi.SpawnSpec) []string
	BuildExtraEnv     func(spec spi.SpawnSpec) map[string]string
	BuildMCPServers   func(spec spi.SpawnSpec) []map[string]any
	SupportResume     bool
	SupportFork       bool
	SupportLoad       bool
	SupportsHTTPMCP   bool
	EvidenceTraceRefs map[string]string
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type acpSession struct {
	handle          spi.Handle
	nativeSessionID string
	stateDir        string
	permissionMode  nervv1alpha1.PermissionMode
	holderSrv       *holder.Server
	client          *holder.Client
	rpcSeq          atomic.Int64
	turnSeq         atomic.Uint64
	reqGen          atomic.Uint64

	pendingRPCMu sync.Mutex
	pendingRPC   map[string]chan rpcEnvelope

	permMu       sync.Mutex
	pendingPerms map[string]*pendingPermEntry

	toolMu    sync.Mutex
	toolCalls map[string]*acpToolCallState

	facts *shared.FactBroadcaster

	turnMu             sync.Mutex
	currentTurnID      spi.TurnID
	turnOpen           bool
	turnHeadBuf        strings.Builder // 仅缓存在途回合开头文本，用于检测 agy 致命错误前缀
	turnSawUsageUpdate bool            // 本回合是否已收到权威 usage_update，避免被累计 result.usage 覆写

	closeOnce sync.Once
}

type acpToolCallState struct {
	name       string
	title      string
	kind       string
	isMCP      bool
	lastStatus string
	lastDetail string
	emitted    bool
}

type pendingPermEntry struct {
	rpcID   json.RawMessage
	pending spi.PendingNativeRequest
}

// Engine 封装标准 ACP 驱动的完整 16 方法实现逻辑。
type Engine struct {
	cfg      Config
	ops      *shared.OpTracker
	mu       sync.RWMutex
	sessions map[string]*acpSession
	// 记录历史已创建实例的 holder UDS，用于无 Handle 的 Lookup 核查
	holderPaths map[string]string
}

var (
	_ spi.HolderReattacher = (*Engine)(nil)
	_ spi.HolderCleaner    = (*Engine)(nil)
	_ spi.HolderInspector  = (*Engine)(nil)
)

type acpReattachMeta struct {
	NativeSessionID string `json:"native_session_id"`
	StateDir        string `json:"state_dir,omitempty"`
	PermissionMode  int32  `json:"permission_mode,omitempty"`
}

// NewEngine 创建标准 ACP 驱动引擎。
func NewEngine(cfg Config) *Engine {
	if cfg.OwnerID == "" {
		cfg.OwnerID = "local-owner"
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "local-node"
	}
	return &Engine{
		cfg:         cfg,
		ops:         shared.NewOpTracker(),
		sessions:    make(map[string]*acpSession),
		holderPaths: make(map[string]string),
	}
}

// Probe 按五元组实测 ACP 二进制可用性与能力声明，未安装诚实标 UNVERIFIED，Steer/Adopt 诚实标 UNSUPPORTED。
func (e *Engine) Probe(ctx context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = e.cfg.DefaultBinary
	}
	mode := spec.Mode
	if mode == "" {
		mode = "acp"
	}
	_, ver, installed := shared.DetectBinaryVersion(ctx, bin, "--version")

	if e.cfg.CapabilityMatrix != nil {
		if ev := e.cfg.CapabilityMatrix.LookupEvidence(bin, ver, mode, spec.Bridge, spec.SecurityProfile); ev != nil {
			return ev, nil
		}
	}

	if !installed {
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Resume", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "ACP 协议不提供原生 session/steer"),
			shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "ACP over stdio 绑定父进程管道，不支持外部 Adopt"),
		}
		return shared.BuildCapabilityEvidence(spec, bin, "not-installed", mode, entries), nil
	}

	resumeStatus := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
	if e.cfg.SupportResume {
		resumeStatus = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	}
	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, e.cfg.EvidenceTraceRefs["Spawn"], "ACP initialize + session/new 经 nerv-holder 托管"),
		shared.CapEntry("Resume", resumeStatus, e.cfg.EvidenceTraceRefs["Resume"], "ACP session/resume 与 session/load"),
		shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, e.cfg.EvidenceTraceRefs["SubmitTurn"], "ACP session/prompt"),
		shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, e.cfg.EvidenceTraceRefs["Steer"], "ACP 返回 -32601 Method not found: session/steer"),
		shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, e.cfg.EvidenceTraceRefs["CancelTurn"], "ACP session/cancel 非阻塞取消"),
		shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, e.cfg.EvidenceTraceRefs["PermissionCallback"], "ACP session/request_permission 回调（断连隐式未批，无 ListPending）"),
		shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, e.cfg.EvidenceTraceRefs["Adopt"], "ACP over stdio 无排他外部 Adopt 接口"),
		shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, e.cfg.EvidenceTraceRefs["Quiesce"], "经 holder 进程组与后代进程树联合观测"),
	}
	return shared.BuildCapabilityEvidence(spec, bin, ver, mode, entries), nil
}

// Spawn 通过 nerv-holder 拉起 ACP 子进程并完成 initialize + session/new 握手。
func (e *Engine) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("acp.spawn",
		[]byte(spec.InstanceID),
		[]byte(fmt.Sprintf("%d", spec.RunEpoch)),
		[]byte(spec.Binary),
		[]byte(spec.WorkDir),
		[]byte(spec.Model),
		[]byte(spec.PermissionMode.String()),
		[]byte(spec.Effort),
	)
	if existing, found, err := e.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		e.mu.RLock()
		sess := e.sessions[spec.InstanceID]
		e.mu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}

	return e.spawnInternal(ctx, key, digest, spec, "", nil)
}

func (e *Engine) spawnInternal(ctx context.Context, key *nervv1.OpKey, digest []byte, spec spi.SpawnSpec, resumeSessionID string, handoff *nervv1.HandoffSnapshot) (spi.Handle, *nervv1.OpResult, error) {
	if spec.InstanceID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SpawnSpec.InstanceID 不能为空")
		e.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	if spec.RunEpoch == 0 {
		spec.RunEpoch = 1
	}

	bin := spec.Binary
	if bin == "" {
		bin = e.cfg.DefaultBinary
	}
	args := append([]string(nil), e.cfg.DefaultArgs...)
	if e.cfg.BuildExtraArgs != nil {
		args = append(args, e.cfg.BuildExtraArgs(spec)...)
	}

	envMap := make(map[string]string)
	for k, v := range spec.ExtraEnv {
		envMap[k] = v
	}
	if e.cfg.BuildExtraEnv != nil {
		for k, v := range e.cfg.BuildExtraEnv(spec) {
			envMap[k] = v
		}
	}
	if spec.AgentUDS != "" {
		envMap["NERV_AGENT_UDS"] = spec.AgentUDS
	}
	pmName := shared.PermissionModeName(spec.PermissionMode)
	if pmName != "" {
		envMap["NERV_PERMISSION_MODE"] = pmName
	}
	envMap["NERV_INSTANCE_ID"] = spec.InstanceID
	envMap["NERV_RUN_EPOCH"] = fmt.Sprintf("%d", spec.RunEpoch)

	stateRoot := e.stateRoot()
	stateDir := filepath.Join(stateRoot, fmt.Sprintf("%s-%d-%d", spec.InstanceID, spec.RunEpoch, time.Now().UnixNano()))
	udsPath := holder.HolderUDSPath(stateDir)

	hSpec := spec.HolderSpec
	if hSpec == nil {
		hSpec = &holderv1.HolderSpawnSpec{
			InstanceId:          spec.InstanceID,
			RunEpoch:            spec.RunEpoch,
			ConnEpoch:           1,
			FramingMode:         holderv1.FramingMode_FRAMING_MODE_NDJSON,
			RingCapacityBytes:   8 * 1024 * 1024,
			StderrCapacityBytes: 2 * 1024 * 1024,
			MaxFrameBytes:       shared.DefaultMaxFrameBytes,
			OrphanGracePolicy:   holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_KEEP,
			Command:             bin,
			Args:                args,
			WorkDir:             spec.WorkDir,
			InjectedEnv:         envMap,
		}
	} else {
		if hSpec.Command == "" {
			hSpec.Command = bin
			hSpec.Args = args
		}
		if hSpec.WorkDir == "" && spec.WorkDir != "" {
			hSpec.WorkDir = spec.WorkDir
		}
		if hSpec.InstanceId == "" {
			hSpec.InstanceId = spec.InstanceID
		}
		if hSpec.RunEpoch == 0 {
			hSpec.RunEpoch = spec.RunEpoch
		}
		if hSpec.ConnEpoch == 0 {
			hSpec.ConnEpoch = 1
		}
		if pmName != "" {
			if hSpec.InjectedEnv == nil {
				hSpec.InjectedEnv = make(map[string]string)
			}
			if _, exists := hSpec.InjectedEnv["NERV_PERMISSION_MODE"]; !exists {
				hSpec.InjectedEnv["NERV_PERMISSION_MODE"] = pmName
			}
		}
	}

	srv, boundUDS, err := holder.StartOrLaunch(ctx, holder.ServerConfig{
		UDSPath:  udsPath,
		StateDir: stateDir,
		Spec:     hSpec,
	}, e.cfg.HolderBinary, spec.UseHolder)
	if err != nil {
		return spi.Handle{}, nil, err
	}
	udsPath = boundUDS

	client, attachResp, err := holder.DialAndAttach(ctx, udsPath, &holderv1.AttachRequest{
		InstanceId:         spec.InstanceID,
		ExpectedControlRev: 0,
		LastEventOffset:    0,
		CallerId:           e.cfg.DriverName,
	})
	if err != nil {
		if srv != nil {
			_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
			_ = srv.Close()
		} else {
			holder.TerminateDetachedUDS(udsPath)
		}
		return spi.Handle{}, nil, err
	}

	h := spi.Handle{
		DriverName: e.cfg.DriverName,
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		ConnEpoch:  attachResp.GetConnEpoch(),
		ControlRev: attachResp.GetGrantedControlRev(),
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  udsPath,
	}

	sess := &acpSession{
		handle:         h,
		stateDir:       stateDir,
		permissionMode: spec.PermissionMode,
		holderSrv:      srv,
		client:         client,
		pendingRPC:     make(map[string]chan rpcEnvelope),
		pendingPerms:   make(map[string]*pendingPermEntry),
		toolCalls:      make(map[string]*acpToolCallState),
		facts:          shared.NewFactBroadcaster(),
	}
	go sess.pumpEvents(e.cfg.OwnerID, e.cfg.NodeID)

	// 1. ACP initialize 握手
	initParams := map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo": map[string]any{
			"name":    "nerv-" + e.cfg.DriverName,
			"version": "3.2.1",
		},
	}
	if _, err := sess.callRPC(ctx, key, "initialize", initParams); err != nil {
		e.cleanupFailedSession(sess)
		return spi.Handle{}, nil, fmt.Errorf("ACP initialize 失败: %w", err)
	}

	// 2. session/new 或 session/resume（零修改全局配置，单次透传 mcpServers）
	cwd := spec.WorkDir
	if cwd == "" && hSpec != nil {
		cwd = hSpec.GetWorkDir()
	}
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	mcpServers := []map[string]any{}
	if e.cfg.BuildMCPServers != nil {
		mcpServers = e.cfg.BuildMCPServers(spec)
	} else if spec.McpEndpointURL != "" {
		mcpServers = append(mcpServers, map[string]any{
			"name": "nerv",
			"type": "http",
			"url":  spec.McpEndpointURL,
		})
	}

	var sessResp json.RawMessage
	if resumeSessionID != "" {
		sessResp, err = sess.callRPC(ctx, &nervv1.OpKey{
			Issuer:      key.GetIssuer(),
			SubjectId:   key.GetSubjectId(),
			TargetScope: key.GetTargetScope(),
			OpId:        key.GetOpId() + ":session-resume",
		}, "session/resume", map[string]any{
			"sessionId":  resumeSessionID,
			"cwd":        cwd,
			"mcpServers": mcpServers,
		})
		if err != nil {
			e.cleanupFailedSession(sess)
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("ACP session/resume 失败: %v", err))
			e.ops.Record(key, digest, res)
			return spi.Handle{}, res, nil
		}
	} else {
		sessResp, err = sess.callRPC(ctx, &nervv1.OpKey{
			Issuer:      key.GetIssuer(),
			SubjectId:   key.GetSubjectId(),
			TargetScope: key.GetTargetScope(),
			OpId:        key.GetOpId() + ":session-new",
		}, "session/new", map[string]any{
			"cwd":        cwd,
			"mcpServers": mcpServers,
		})
		if err != nil {
			e.cleanupFailedSession(sess)
			return spi.Handle{}, nil, fmt.Errorf("ACP session/new 失败: %w", err)
		}
	}

	var parsed acpSessionInitResult
	_ = json.Unmarshal(sessResp, &parsed)
	if parsed.SessionID != "" {
		sess.nativeSessionID = parsed.SessionID
	} else if resumeSessionID != "" {
		sess.nativeSessionID = resumeSessionID
	} else {
		sess.nativeSessionID = spec.InstanceID
	}

	// 3. 握手后按 session/new|resume 宣告的 configOptions/availableModes 严格顺序设置：
	//    ① 模型 -> ② thought_level（必须在设模型之后，防切模型重置 effort）-> ③ 权限模式（UNSPECIFIED 时跳过）
	if err := sess.applySessionOptions(ctx, key, parsed, spec); err != nil {
		e.cleanupFailedSession(sess)
		return spi.Handle{}, nil, err
	}

	e.saveReattachMeta(spec.InstanceID, spec.RunEpoch, acpReattachMeta{
		NativeSessionID: sess.nativeSessionID,
		StateDir:        stateDir,
		PermissionMode:  int32(spec.PermissionMode),
	})

	e.mu.Lock()
	e.sessions[spec.InstanceID] = sess
	e.holderPaths[spec.InstanceID] = udsPath
	e.mu.Unlock()

	note := "acp spawned"
	if handoff != nil {
		note = fmt.Sprintf("acp forked from handoff=%s", handoff.GetHandoffId())
	}
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     sess.nativeSessionID,
		DetailType:    note,
	})
	e.ops.Record(key, digest, res)
	return h, res, nil
}

func (e *Engine) cleanupFailedSession(sess *acpSession) {
	if sess.holderSrv == nil {
		holder.TerminateDetachedClient(sess.client)
		return
	}
	_, _ = sess.client.SignalProcessGroup(context.Background(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1000)
	_ = sess.client.Close()
	_ = sess.holderSrv.Close()
}

// Adopt ACP over stdio 绑定父进程管道，不支持纳管外部活会话，诚实返回 AdoptUnsupported。
func (e *Engine) Adopt(_ context.Context, key *nervv1.OpKey, _ spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return spi.AdoptResult{}, nil, err
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "ACP over stdio 不支持外部 Adopt 接管活 TUI")
	return spi.AdoptResult{
		Exclusivity: spi.AdoptUnsupported,
		Detail:      "ACP over stdio 绑定父进程管道，请改用 ForkFromHandoff",
	}, res, nil
}

// Bridge 通用 ACP 驱动不提供进程内桥接（dsh 等客座桥由外层驱动独立覆写）。
func (e *Engine) Bridge(_ context.Context, key *nervv1.OpKey, _ spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return spi.Handle{}, nil, err
	}
	return spi.Handle{}, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "ACP 模式不支持进程内 Bridge 握手"), nil
}

// ForkFromHandoff 基于厂商无关 handoff.json 派生干净的 ACP 新会话。
func (e *Engine) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("acp.fork_handoff",
		[]byte(spec.Spawn.InstanceID),
		[]byte(spec.Handoff.GetHandoffId()),
		[]byte(spec.Spawn.Model),
		[]byte(spec.Spawn.PermissionMode.String()),
		[]byte(spec.Spawn.Effort),
	)
	if existing, found, err := e.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		e.mu.RLock()
		sess := e.sessions[spec.Spawn.InstanceID]
		e.mu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}
	return e.spawnInternal(ctx, key, digest, spec.Spawn, "", spec.Handoff)
}

// Observe 返回只读观察句柄（绝不接管写权）。
func (e *Engine) Observe(_ context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	if loc.SessionID == "" {
		return spi.ObserverHandle{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SessionLocator.SessionID 不能为空")
	}
	return spi.ObserverHandle{
		DriverName: e.cfg.DriverName,
		SessionID:  loc.SessionID,
		ReadOnly:   true,
	}, nil
}

// Resume 启动新 ACP 受管进程并调用 session/resume 恢复原会话。
func (e *Engine) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("acp.resume",
		[]byte(spec.Spawn.InstanceID),
		[]byte(spec.NativeSessionID),
		[]byte(spec.Spawn.Model),
		[]byte(spec.Spawn.PermissionMode.String()),
		[]byte(spec.Spawn.Effort),
	)
	if existing, found, err := e.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		e.mu.RLock()
		sess := e.sessions[spec.Spawn.InstanceID]
		e.mu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}
	if spec.NativeSessionID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ResumeSpec.NativeSessionID 不能为空")
		e.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	return e.spawnInternal(ctx, key, digest, spec.Spawn, spec.NativeSessionID, nil)
}

// SubmitTurn 投递 DeliveryFrame 发起 ACP session/prompt 回合（非阻塞返回 L3 接纳，真实回合结束通过 StreamEvents 发射 TurnClosed）。
func (e *Engine) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	var payloadBytes []byte
	var deliveryID string
	if frame != nil {
		payloadBytes = frame.GetPayload()
		deliveryID = frame.GetDeliveryId()
	}
	digest := shared.SemanticDigest("acp.submit_turn", []byte(h.InstanceID), []byte(deliveryID), payloadBytes)
	if existing, found, err := e.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := e.getSession(h)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		e.ops.Record(key, digest, res)
		return res, nil
	}

	turnID := spi.TurnID(fmt.Sprintf("acp-turn-%d", sess.turnSeq.Add(1)))
	reqID := fmt.Sprintf("%d", sess.rpcSeq.Add(1))
	ch := sess.registerRPC(reqID)

	promptText := string(payloadBytes)
	if promptText == "" && frame != nil {
		promptText = frame.GetEventUri()
	}
	rpcReq := map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sess.nativeSessionID,
			"prompt": []map[string]any{
				{"type": "text", "text": promptText},
			},
		},
	}
	raw, err := json.Marshal(rpcReq)
	if err != nil {
		sess.unregisterRPC(reqID)
		return nil, err
	}
	raw = append(raw, '\n')

	// 在 WriteUpstream 之前初始化本回合状态，防止快速子进程在 WriteUpstream 返回前先下发
	// usage_update 或 agent_message_chunk 时被后置 Reset 擦除或拿不到正确的 TurnID。
	sess.turnMu.Lock()
	sess.currentTurnID = turnID
	sess.turnOpen = true
	sess.turnHeadBuf.Reset()
	sess.turnSawUsageUpdate = false
	sess.turnMu.Unlock()

	writeResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil {
		sess.unregisterRPC(reqID)
		sess.turnMu.Lock()
		if sess.currentTurnID == turnID {
			sess.turnOpen = false
			sess.turnHeadBuf.Reset()
			sess.turnSawUsageUpdate = false
		}
		sess.turnMu.Unlock()
		res := shared.NewUnknownResult(key, fmt.Sprintf("经 holder 写入 ACP session/prompt 异常: %v", err))
		e.ops.Record(key, digest, res)
		return res, nil
	}
	if writeResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		sess.unregisterRPC(reqID)
		sess.turnMu.Lock()
		if sess.currentTurnID == turnID {
			sess.turnOpen = false
			sess.turnHeadBuf.Reset()
			sess.turnSawUsageUpdate = false
		}
		sess.turnMu.Unlock()
		res := shared.NewUnknownResult(key, fmt.Sprintf("holder 上行写状态非 WRITTEN: %v (%s)", writeResp.GetState(), writeResp.GetErrorMessage()))
		e.ops.Record(key, digest, res)
		return res, nil
	}

	sess.emitFact(spi.DriverFact{
		Kind:       spi.FactTurnOpened,
		InstanceID: sess.handle.InstanceID,
		RunEpoch:   sess.handle.RunEpoch,
		ConnEpoch:  sess.handle.ConnEpoch,
		TurnID:     turnID,
		ObservedAt: time.Now(),
	})

	// 异步等待 session/prompt 最终响应并准确发射 TurnClosed（绝不阻塞调用方或权限读循环）
	go func() {
		resp, ok := <-ch
		reason := nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
		var errDetail string
		var fallbackUsage *acpPromptResultUsage
		if ok {
			if resp.Error != nil {
				reason = nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
				errDetail = formatACPRPCError(resp.Error)
			} else {
				var r struct {
					StopReason string                 `json:"stopReason"`
					Error      string                 `json:"error,omitempty"`
					Usage      *acpPromptResultUsage  `json:"usage,omitempty"`
				}
				_ = json.Unmarshal(resp.Result, &r)
				fallbackUsage = r.Usage
				reason = mapACPStopReason(r.StopReason)
				if reason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
					if msg := strings.TrimSpace(r.Error); msg != "" {
						errDetail = msg
					} else if sr := strings.TrimSpace(r.StopReason); sr != "" {
						errDetail = "stopReason=" + sr
					}
				}
			}
		} else {
			reason = nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
			errDetail = "ACP 连接中断或子进程异常退出"
		}
		sess.turnMu.Lock()
		turnHead := sess.turnHeadBuf.String()
		sawUsageUpdate := sess.turnSawUsageUpdate
		if sess.currentTurnID == turnID {
			sess.turnOpen = false
			sess.turnHeadBuf.Reset()
			sess.turnSawUsageUpdate = false
		}
		sess.turnMu.Unlock()

		// 检测 agy 输出致命错误前缀（如 "⚠ failed to construct executor: ..."），
		// 即使对端以 stopReason=end_turn 返回，也必须标记为失败而非静默成功。
		if fatalMsg, isFatal := detectACPFatalOutputPrefix(turnHead); isFatal {
			if reason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED || reason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED {
				reason = nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
				errDetail = fatalMsg
			}
		}

		// 将 result.usage 按双口径分发：未收到 usage_update 时补发上下文占用快照，
		// 同时无论是否收到 usage_update，均透传可获取的整回合计费字段（不污染 FillRatio）。
		if fallbackUsage != nil {
			sess.emitResultUsage(turnID, sawUsageUpdate, fallbackUsage)
		}

		sess.clearPendingPerms()
		sess.clearToolCalls()
		sess.emitFact(spi.DriverFact{
			Kind:        spi.FactTurnClosed,
			InstanceID:  sess.handle.InstanceID,
			RunEpoch:    sess.handle.RunEpoch,
			ConnEpoch:   sess.handle.ConnEpoch,
			TurnID:      turnID,
			CloseReason: reason,
			ErrorDetail: errDetail,
			ObservedAt:  time.Now(),
		})
	}()

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryId:     deliveryID,
		DeliveryStage:  "driver_accepted",
		EffectRef:      string(turnID),
		HolderUpOffset: writeResp.GetUpOffset(),
	})
	e.ops.Record(key, digest, res)
	return res, nil
}

// Steer ACP 不支持原生热转向，诚实返回 REJECTED / UNSUPPORTED_FEATURE。
func (e *Engine) Steer(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.SteerPayload) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "ACP 协议不支持原生回合中途 Steer（session/steer 未实现）")
	return res, nil
}

// CancelTurn 通过非阻塞通道发送 ACP session/cancel 通知，即使挂起权限请求也绝不死锁。
func (e *Engine) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("acp.cancel_turn", []byte(h.InstanceID), []byte(turnID))
	if existing, found, err := e.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := e.getSession(h)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		e.ops.Record(key, digest, res)
		return res, nil
	}

	notif := map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/cancel",
		"params": map[string]any{
			"sessionId": sess.nativeSessionID,
		},
	}
	raw, err := json.Marshal(notif)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	writeResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || writeResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("发送 ACP session/cancel 结果未明: err=%v state=%v", err, writeResp.GetState()))
		e.ops.Record(key, digest, res)
		return res, nil
	}
	sess.clearPendingPerms()

	// ACP session/cancel 为单向通知无协议回执，严守 holder L3 DELIVERED 证据等级
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryStage:  "holder_written",
		EffectRef:      string(turnID),
		HolderUpOffset: writeResp.GetUpOffset(),
	})
	e.ops.Record(key, digest, res)
	return res, nil
}

// StreamEvents 从指定偏移订阅纯客观事实事件流（绝不发射 IDLE）。
func (e *Engine) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	sess, err := e.getSession(h)
	if err != nil {
		return nil, err
	}
	return sess.subscribe(after), nil
}

// ListPending 返回当前连接内存中挂起的原生权限请求（注：ACP 无远端 session/list_pending RPC，断连即隐式未批）。
func (e *Engine) ListPending(_ context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	sess, err := e.getSession(h)
	if err != nil {
		return nil, err
	}
	sess.permMu.Lock()
	defer sess.permMu.Unlock()
	out := make([]spi.PendingNativeRequest, 0, len(sess.pendingPerms))
	for _, entry := range sess.pendingPerms {
		out = append(out, entry.pending)
	}
	return out, nil
}

// ForwardPermissionReply 严格校验 10 元组 RequestKey 后向 ACP 回送 session/request_permission 响应。
func (e *Engine) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	digest := shared.PermissionReplyDigest("acp.perm_reply", reqKey, decision)
	if existing, found, err := e.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	if err := spi.ValidateRequestKey(reqKey); err != nil {
		res := shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error())
		e.ops.Record(key, digest, res)
		return res, nil
	}

	e.mu.RLock()
	sess := e.sessions[reqKey.GetInstanceId()]
	e.mu.RUnlock()
	if sess == nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "目标实例不存在或已退出")
		e.ops.Record(key, digest, res)
		return res, nil
	}

	sess.permMu.Lock()
	entry, ok := sess.pendingPerms[reqKey.GetNativeRequestId()]
	if !ok {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到对应的未决 ACP 权限请求（可能已答复或已过期）")
		e.ops.Record(key, digest, res)
		return res, nil
	}
	if err := shared.VerifyRequestKeyMatch(entry.pending.RequestKey, reqKey); err != nil {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error())
		e.ops.Record(key, digest, res)
		return res, nil
	}
	delete(sess.pendingPerms, reqKey.GetNativeRequestId())
	sess.permMu.Unlock()

	outcomeMap := map[string]any{
		"outcome":  "selected",
		"optionId": decision.OptionID,
	}
	if decision.AnswerText != "" {
		outcomeMap["answer"] = decision.AnswerText
	}
	reply := map[string]any{
		"jsonrpc": "2.0",
		"id":      entry.rpcID,
		"result": map[string]any{
			"outcome": outcomeMap,
		},
	}
	raw, err := json.Marshal(reply)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	writeResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || writeResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("回送 ACP 权限答复结果未明: err=%v state=%v", err, writeResp.GetState()))
		e.ops.Record(key, digest, res)
		return res, nil
	}

	// ACP session/request_permission 响应无协议二次回执，严守 holder L3 DELIVERED 证据等级，绝不伪造 L4
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryStage:  "holder_written",
		EffectRef:      reqKey.GetNativeRequestId(),
		HolderUpOffset: writeResp.GetUpOffset(),
	})
	e.ops.Record(key, digest, res)
	return res, nil
}

// Quiesce 经 nerv-holder 探测进程组与后代进程树存活状态（严格正交于 turn_open）。
func (e *Engine) Quiesce(ctx context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	sess, err := e.getSession(h)
	if err != nil {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, err
	}
	resp, err := sess.client.QueryProcessGroup(ctx)
	if err != nil || !resp.GetObservable() {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, nil
	}
	// 仅有受管 ACP 根进程本身存活（且无后台后代子进程）视为 Quiescent；存在额外子进程（如后台命令/subagent）视为 BackgroundActive
	rootPID := sess.client.SelfCheck().GetChildPid()
	if rootPID == 0 && sess.holderSrv != nil {
		rootPID = int32(sess.holderSrv.ChildPID())
	}
	for _, pid := range resp.GetLiveChildPids() {
		if pid != rootPID {
			return nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE, nil
		}
	}
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}

// Close 显式区分 Detach 与 TerminateOwned（清零整个进程组及逃逸后代并汇报 CloseReport）。
func (e *Engine) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("acp.close", []byte(h.InstanceID), []byte(fmt.Sprintf("%d:%d:%d", h.RunEpoch, h.ConnEpoch, h.ControlRev)), []byte(mode))
	if existing, found, err := e.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := e.getSession(h)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		e.ops.Record(key, digest, res)
		return res, nil
	}

	report := &nervv1.CloseReport{
		OwnershipMode: h.Ownership.String(),
		CloseMode:     string(mode),
	}

	if mode == spi.CloseDetach {
		_ = sess.client.Close()
		report.OutcomeNote = "已断开与 nerv-holder 的 UDS 控制连接，受管子进程继续保活"
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			CloseReport:   report,
		})
		e.ops.Record(key, digest, res)
		return res, nil
	}

	rem, allExited, termErr := holder.TerminateOwned(ctx, sess.client)
	if termErr != nil {
		res := shared.NewUnknownResult(key, termErr.Error())
		e.ops.Record(key, digest, res)
		return res, nil
	}
	report.RemainingChildPids = rem
	if !allExited {
		report.OutcomeNote = fmt.Sprintf("终止后仍检测到 %d 个残留进程", len(rem))
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			CloseReport:   report,
		})
		e.ops.Record(key, digest, res)
		return res, nil
	}

	sess.clearPendingPerms()
	sess.clearToolCalls()
	_ = sess.client.Close()
	if sess.holderSrv != nil {
		_ = sess.holderSrv.Close()
	}
	e.mu.Lock()
	delete(e.sessions, h.InstanceID)
	e.mu.Unlock()
	_ = os.Remove(e.reattachMetaPath(h.InstanceID, h.RunEpoch))
	report.OutcomeNote = "已向受管进程组与后代树发送清理信号并核验退出"

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		CloseReport:   report,
	})
	e.ops.Record(key, digest, res)
	return res, nil
}

// Lookup 全域统一副作用核对（不依赖存活 Handle）。
func (e *Engine) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	res, err := e.ops.Lookup(key)
	if err != nil {
		return nil, err
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return res, nil
	}
	e.mu.RLock()
	udsList := make([]string, 0, len(e.holderPaths))
	for _, uds := range e.holderPaths {
		udsList = append(udsList, uds)
	}
	e.mu.RUnlock()
	for _, uds := range udsList {
		look, lErr := holder.LookupUpstreamOnce(ctx, uds, key)
		if lErr != nil {
			continue
		}
		switch look.GetState() {
		case holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN:
			return shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
				EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				HolderUpOffset: look.GetUpOffset(),
			}), nil
		case holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED,
			holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_UNKNOWN:
			return shared.NewUnknownResult(key, look.GetDetail()), nil
		}
	}
	return res, nil
}

// Reattach 实现 spi.HolderReattacher：重连存活的 ACP holder.sock、恢复 nativeSessionID 与内存会话并从 lastOffset 续读事件环。
func (e *Engine) Reattach(ctx context.Context, handle spi.Handle, lastOffset spi.EventOffset) error {
	if strings.TrimSpace(handle.HolderUDS) == "" {
		return fmt.Errorf("%w: ACP 会话缺少有效 HolderUDS，无法重附着", spi.ErrHolderGoneAfterRestart)
	}
	runEpoch := handle.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}
	cli, attachResp, err := holder.ReattachLive(ctx, handle.HolderUDS, handle.InstanceID, handle.ControlRev, uint64(lastOffset), e.cfg.DriverName)
	if err != nil {
		return err
	}
	meta, err := e.loadReattachMeta(handle.InstanceID, runEpoch)
	if err != nil || strings.TrimSpace(meta.NativeSessionID) == "" {
		// 已连上存活 SPAWNED holder 但缺少有效 native_session_id：必须先主动终止旧进程组再断开，绝不遗留孤儿。
		retErr := holder.AbandonLiveReattachMetaMissing(ctx, cli, handle.Ownership,
			fmt.Sprintf("缺少持久化 ACP native_session_id，无法重附着实例 %s", handle.InstanceID), err)
		if handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
			_ = os.Remove(e.reattachMetaPath(handle.InstanceID, runEpoch))
		}
		return retErr
	}
	udsPath := cli.UDSPath()
	h := spi.Handle{
		DriverName: e.cfg.DriverName,
		InstanceID: handle.InstanceID,
		RunEpoch:   runEpoch,
		ConnEpoch:  attachResp.GetConnEpoch(),
		ControlRev: attachResp.GetGrantedControlRev(),
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  udsPath,
	}
	stateDir := strings.TrimSpace(meta.StateDir)
	if stateDir == "" {
		stateDir = holder.FindLatestStateDir(e.stateRoot(), fmt.Sprintf("%s-%d-", handle.InstanceID, runEpoch))
	}
	sess := &acpSession{
		handle:          h,
		nativeSessionID: strings.TrimSpace(meta.NativeSessionID),
		stateDir:        stateDir,
		permissionMode:  nervv1alpha1.PermissionMode(meta.PermissionMode),
		client:          cli,
		pendingRPC:      make(map[string]chan rpcEnvelope),
		pendingPerms:    make(map[string]*pendingPermEntry),
		toolCalls:       make(map[string]*acpToolCallState),
		facts:           shared.NewFactBroadcasterFrom(lastOffset),
	}
	baseSeq := attachResp.GetGrantedControlRev() * 100000
	sess.rpcSeq.Store(int64(baseSeq))
	sess.turnSeq.Store(baseSeq)
	sess.reqGen.Store(baseSeq)

	e.mu.Lock()
	old := e.sessions[handle.InstanceID]
	e.sessions[handle.InstanceID] = sess
	e.holderPaths[handle.InstanceID] = udsPath
	e.mu.Unlock()
	if old != nil && old.client != nil {
		_ = old.client.Close()
	}

	go sess.pumpEvents(e.cfg.OwnerID, e.cfg.NodeID)
	return nil
}

// CleanupHolderUDS 实现 spi.HolderCleaner：对已 DEAD 的 SPAWNED 实例最佳努力回收残余 holder.sock 与孤儿进程树。
func (e *Engine) CleanupHolderUDS(_ context.Context, handle spi.Handle) error {
	if handle.Ownership != nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
		return nil
	}
	if strings.TrimSpace(handle.HolderUDS) != "" {
		holder.TerminateDetachedUDS(handle.HolderUDS)
	}
	if handle.InstanceID != "" {
		_ = os.Remove(e.reattachMetaPath(handle.InstanceID, handle.RunEpoch))
	}
	return nil
}

// InspectHolder 实现 spi.HolderInspector：返回 ACP 受管 holder 版本、进程组、活跃子进程与状态目录。
func (e *Engine) InspectHolder(ctx context.Context, handle spi.Handle) (spi.HolderRuntimeInfo, error) {
	sess, err := e.getSession(handle)
	if err != nil {
		runEpoch := handle.RunEpoch
		if runEpoch == 0 {
			runEpoch = 1
		}
		return spi.HolderRuntimeInfo{
			StateDir: holder.FindLatestStateDir(e.stateRoot(), fmt.Sprintf("%s-%d-", handle.InstanceID, runEpoch)),
		}, nil
	}
	return holder.InspectClient(ctx, sess.client, sess.stateDir), nil
}

func (e *Engine) stateRoot() string {
	if e.cfg.StateRootDir != "" {
		return e.cfg.StateRootDir
	}
	return filepath.Join(os.TempDir(), "nerv-acp-holders")
}

func (e *Engine) reattachMetaPath(instanceID string, runEpoch uint64) string {
	if runEpoch == 0 {
		runEpoch = 1
	}
	r := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return filepath.Join(e.stateRoot(), fmt.Sprintf("reattach-%s-%d.json", r.Replace(instanceID), runEpoch))
}

func (e *Engine) saveReattachMeta(instanceID string, runEpoch uint64, meta acpReattachMeta) {
	if meta.NativeSessionID == "" {
		return
	}
	root := e.stateRoot()
	_ = os.MkdirAll(root, 0o700)
	if raw, err := json.Marshal(meta); err == nil {
		_ = os.WriteFile(e.reattachMetaPath(instanceID, runEpoch), raw, 0o600)
	}
}

func (e *Engine) loadReattachMeta(instanceID string, runEpoch uint64) (acpReattachMeta, error) {
	raw, err := os.ReadFile(e.reattachMetaPath(instanceID, runEpoch))
	if err != nil {
		return acpReattachMeta{}, err
	}
	var meta acpReattachMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return acpReattachMeta{}, err
	}
	return meta, nil
}

func (e *Engine) getSession(h spi.Handle) (*acpSession, error) {
	e.mu.RLock()
	sess := e.sessions[h.InstanceID]
	e.mu.RUnlock()
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "ACP 会话 %q 不存在或已关闭", h.InstanceID)
	}
	return sess, nil
}

func (s *acpSession) registerRPC(id string) chan rpcEnvelope {
	ch := make(chan rpcEnvelope, 1)
	s.pendingRPCMu.Lock()
	s.pendingRPC[id] = ch
	s.pendingRPCMu.Unlock()
	return ch
}

func (s *acpSession) unregisterRPC(id string) {
	s.pendingRPCMu.Lock()
	delete(s.pendingRPC, id)
	s.pendingRPCMu.Unlock()
}

func (s *acpSession) callRPC(ctx context.Context, key *nervv1.OpKey, method string, params any) (json.RawMessage, error) {
	id := fmt.Sprintf("%d", s.rpcSeq.Add(1))
	ch := s.registerRPC(id)
	defer s.unregisterRPC(id)

	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	writeResp, err := s.client.WriteUpstream(ctx, key, raw)
	if err != nil {
		return nil, err
	}
	if writeResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		return nil, fmt.Errorf("写入 ACP %s 失败: %v %s", method, writeResp.GetState(), writeResp.GetErrorMessage())
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return nil, errors.New("等待 ACP 响应期间连接断开")
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("ACP RPC error (%d): %s", resp.Error.Code, resp.Error.Message)
		}
		return resp.Result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *acpSession) clearPendingPerms() {
	s.permMu.Lock()
	clear(s.pendingPerms)
	s.permMu.Unlock()
}

func (s *acpSession) clearToolCalls() {
	s.toolMu.Lock()
	clear(s.toolCalls)
	s.toolMu.Unlock()
}

func (s *acpSession) pumpEvents(ownerID, nodeID string) {
	defer func() {
		s.clearPendingPerms()
		s.clearToolCalls()
		s.pendingRPCMu.Lock()
		for id, ch := range s.pendingRPC {
			close(ch)
			delete(s.pendingRPC, id)
		}
		s.pendingRPCMu.Unlock()
	}()

	for item := range s.client.Events() {
		if item.Gap != nil {
			s.emitFact(spi.DriverFact{
				Kind:       spi.FactGap,
				InstanceID: s.handle.InstanceID,
				RunEpoch:   s.handle.RunEpoch,
				ConnEpoch:  s.handle.ConnEpoch,
				Gap:        item.Gap,
				ObservedAt: time.Now(),
			})
			continue
		}
		if item.Exited != nil {
			s.clearPendingPerms()
			s.emitFact(spi.DriverFact{
				Kind:       spi.FactProcExited,
				InstanceID: s.handle.InstanceID,
				RunEpoch:   s.handle.RunEpoch,
				ConnEpoch:  s.handle.ConnEpoch,
				ExitCode:   int(item.Exited.GetExitCode()),
				SignalName: item.Exited.GetSignalName(),
				ObservedAt: time.Now(),
			})
			continue
		}
		if item.Event == nil {
			continue
		}

		var env rpcEnvelope
		if err := json.Unmarshal(item.Event.GetPayload(), &env); err != nil {
			continue
		}

		// 1. 服务端发起的权限请求：session/request_permission
		if env.Method == "session/request_permission" {
			s.handlePermissionRequest(ownerID, nodeID, item.Event.GetOffset(), env, item.Event.GetPayload())
			continue
		}

		// 1b. 服务端推送的流式更新通知：session/update -> L2 FactSurfaceChunk 遥测块
		if env.Method == "session/update" {
			s.handleSessionUpdate(item.Event.GetOffset(), env.Params)
			continue
		}

		// 2. JSON-RPC 响应（匹配待答 RPC 请求）
		if env.Method == "" && len(env.ID) > 0 {
			idStr := normalizeJSONRPCID(env.ID)
			s.pendingRPCMu.Lock()
			ch, ok := s.pendingRPC[idStr]
			if ok {
				delete(s.pendingRPC, idStr)
			}
			s.pendingRPCMu.Unlock()
			if ok {
				ch <- env
				close(ch)
			}
		}
	}
}

func (s *acpSession) handleSessionUpdate(offset uint64, params json.RawMessage) {
	if len(params) == 0 {
		return
	}
	var p struct {
		Update struct {
			SessionUpdate string          `json:"sessionUpdate"`
			ToolCallID    string          `json:"toolCallId"`
			Name          string          `json:"name"`
			Title         string          `json:"title"`
			Kind          string          `json:"kind"`
			Status        string          `json:"status"`
			Output        string          `json:"output"`
			Text          string          `json:"text"`
			Delta         string          `json:"delta"`
			Used          int64           `json:"used"`
			Size          int64           `json:"size"`
			InputTokens   int64           `json:"inputTokens"`
			OutputTokens  int64           `json:"outputTokens"`
			RawInput      json.RawMessage `json:"rawInput"`
			Args          json.RawMessage `json:"args"`
			RawOutput     json.RawMessage `json:"rawOutput"`
			Content       struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"update"`
	}
	_ = json.Unmarshal(params, &p)
	var chunkKind string
	var rawPayload []byte
	var act *spi.ActivityEvent
	switch p.Update.SessionUpdate {
	case "usage_update":
		s.handleUsageUpdate(offset, p.Update.Used, p.Update.Size, p.Update.InputTokens, p.Update.OutputTokens)
		return
	case "tool_call", "tool_call_update":
		act = s.processACPToolUpdate(
			p.Update.SessionUpdate,
			p.Update.Name,
			p.Update.Title,
			p.Update.Kind,
			p.Update.Status,
			p.Update.ToolCallID,
			p.Update.RawInput,
			p.Update.Args,
			p.Update.RawOutput,
		)
		if act == nil {
			// 被去重节流的重复中间态或取消时的空参数幽灵调用直接跳过，避免刷屏与污染活动表。
			return
		}
		chunkKind = "tool_diff"
		rawPayload = params
	case "terminal_output":
		chunkKind = "pty_viewport"
		switch {
		case p.Update.Output != "":
			rawPayload = []byte(p.Update.Output)
		case p.Update.Delta != "":
			rawPayload = []byte(p.Update.Delta)
		case p.Update.Text != "":
			rawPayload = []byte(p.Update.Text)
		case p.Update.Content.Text != "":
			rawPayload = []byte(p.Update.Content.Text)
		default:
			rawPayload = params
		}
	case "agent_thought_chunk":
		chunkKind = "reasoning_delta"
		if p.Update.Content.Text != "" {
			rawPayload = []byte(p.Update.Content.Text)
		} else {
			rawPayload = params
		}
	case "agent_message_chunk":
		if p.Update.Content.Type != "" && p.Update.Content.Type != "text" {
			return
		}
		if p.Update.Content.Text == "" {
			return
		}
		s.recordTurnHeadText(p.Update.Content.Text)
		chunkKind = "token_delta"
		rawPayload = []byte(p.Update.Content.Text)
	case "":
		if p.Update.Content.Text == "" {
			return
		}
		s.recordTurnHeadText(p.Update.Content.Text)
		chunkKind = "token_delta"
		rawPayload = []byte(p.Update.Content.Text)
	default:
		// 忽略 plan / available_commands_update / current_mode_update / user_message_chunk 等非助手正文更新。
		return
	}
	payload := shared.BoundSurfacePayload(rawPayload)
	if len(payload) == 0 && act == nil {
		return
	}
	s.turnMu.Lock()
	turnID := s.currentTurnID
	s.turnMu.Unlock()
	s.emitFact(spi.DriverFact{
		Offset:           spi.EventOffset(offset),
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

func (s *acpSession) processACPToolUpdate(updateType, name, title, kind, status, toolCallID string, rawIn, args, rawOut json.RawMessage) *spi.ActivityEvent {
	callID := strings.TrimSpace(toolCallID)
	effName := strings.TrimSpace(name)
	effTitle := strings.TrimSpace(title)
	effKind := strings.TrimSpace(kind)
	_, mcpTool, isMCP := extractACPMCPCallInfo(effName, effTitle, rawIn, args)

	hasIn := hasMeaningfulACPJSON(rawIn) || hasMeaningfulACPJSON(args)
	hasOut := hasMeaningfulACPJSON(rawOut)

	s.toolMu.Lock()
	defer s.toolMu.Unlock()

	var st *acpToolCallState
	if callID != "" {
		if s.toolCalls == nil {
			s.toolCalls = make(map[string]*acpToolCallState)
		}
		st = s.toolCalls[callID]
		if st == nil {
			st = &acpToolCallState{}
			s.toolCalls[callID] = st
		}
		if effName != "" {
			st.name = effName
		} else {
			effName = st.name
		}
		if effTitle != "" {
			st.title = effTitle
		} else {
			effTitle = st.title
		}
		if effKind != "" {
			st.kind = effKind
		} else {
			effKind = st.kind
		}
		if isMCP {
			st.isMCP = true
		} else {
			isMCP = st.isMCP
		}
	}

	actStatus, isDone := mapACPToolStatus(status)
	// 过滤取消时的空参数幽灵调用：
	// 1. 连 toolCallId/名称/参数/输出全空的无效帧；
	// 2. 从未发起过的空参数取消/无名失败幽灵调用（如 agy cancel 时额外补发的空 call_*）。
	if callID == "" && effTitle == "" && effName == "" && !hasIn && !hasOut {
		return nil
	}
	if (st == nil || !st.emitted) && !hasIn && !hasOut && (actStatus == "aborted" || (actStatus == "error" && effTitle == "" && effName == "")) {
		return nil
	}

	if effTitle == "" && mcpTool != "" {
		effTitle = "MCP Tool " + mcpTool
	}
	if effTitle == "" {
		effTitle = effName
	}

	act := buildACPToolActivity(updateType, effName, effTitle, effKind, status, callID, isMCP, rawIn, args, rawOut)
	if st != nil {
		if st.emitted {
			if !isDone && st.lastStatus == "running" {
				// 同一 toolCallId 的重复 pending/in_progress 仅在首次补全细节时允许更新一次，否则直接去重跳过。
				if act.Detail == "" || act.Detail == st.lastDetail || st.lastDetail != "" {
					return nil
				}
			}
			if isDone && st.lastStatus == act.Status && (act.Detail == "" || act.Detail == st.lastDetail) {
				return nil
			}
		}
		st.emitted = true
		st.lastStatus = act.Status
		if act.Detail != "" {
			st.lastDetail = act.Detail
		}
	}
	return act
}

func mapACPToolStatus(status string) (actStatus string, isDone bool) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "done", "ok":
		return "ok", true
	case "failed", "error":
		return "error", true
	case "cancelled", "canceled", "aborted":
		return "aborted", true
	default:
		return "running", false
	}
}

func hasMeaningfulACPJSON(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	return s != "" && s != "null" && s != "{}" && s != "[]" && s != `""`
}

func buildACPToolActivity(updateType, toolName, title, kind, status, toolCallID string, isMCP bool, rawIn, args, rawOut json.RawMessage) *spi.ActivityEvent {
	name := strings.TrimSpace(title)
	if name == "" {
		name = strings.TrimSpace(toolName)
	}
	if name == "" {
		name = strings.TrimSpace(toolCallID)
	}
	if name == "" {
		name = "acp_tool"
	}
	actStatus, isDone := mapACPToolStatus(status)
	actKind := nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL
	if isDone || (updateType == "tool_call_update" && hasMeaningfulACPJSON(rawOut)) {
		actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT
	}
	// 受管/外部 MCP 工具调用（call_mcp_tool 等）归类为 TOOL_CALL / TOOL_RESULT，绝不因 kind="execute" 误标为 COMMAND。
	if !isMCP {
		switch strings.ToLower(strings.TrimSpace(kind)) {
		case "execute", "command", "terminal":
			actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND
		case "edit", "write", "delete", "move":
			actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE
		}
	}
	var detail string
	switch {
	case hasMeaningfulACPJSON(rawOut):
		detail = strings.TrimSpace(string(rawOut))
	case hasMeaningfulACPJSON(rawIn):
		detail = strings.TrimSpace(string(rawIn))
	case hasMeaningfulACPJSON(args):
		detail = strings.TrimSpace(string(args))
	}
	summary := name
	if isDone {
		summary = fmt.Sprintf("%s (%s)", name, actStatus)
	}
	var sourceRef string
	if id := strings.TrimSpace(toolCallID); id != "" {
		sourceRef = "call:" + id
	}
	return &spi.ActivityEvent{
		Kind:      actKind,
		Title:     name,
		Summary:   summary,
		Detail:    detail,
		Status:    actStatus,
		SourceRef: sourceRef,
	}
}

func formatACPRPCError(e *rpcError) string {
	if e == nil {
		return ""
	}
	msg := strings.TrimSpace(e.Message)
	base := fmt.Sprintf("ACP error (%d)", e.Code)
	if msg != "" {
		base = fmt.Sprintf("ACP error (%d): %s", e.Code, msg)
	}
	if data := strings.TrimSpace(string(e.Data)); data != "" && data != "null" && data != "{}" {
		var dataStr string
		if json.Unmarshal(e.Data, &dataStr) == nil && strings.TrimSpace(dataStr) != "" {
			data = strings.TrimSpace(dataStr)
		}
		if !strings.Contains(base, data) {
			base += " | " + data
		}
	}
	if len(base) > 512 {
		r := []rune(base)
		if len(r) > 256 {
			return string(r[:256]) + "..."
		}
		return base[:512]
	}
	return base
}

type acpPermissionToolCall struct {
	ToolCallID string          `json:"toolCallId"`
	Name       string          `json:"name"`
	Title      string          `json:"title"`
	Kind       string          `json:"kind"`
	RawInput   json.RawMessage `json:"rawInput"`
	Args       json.RawMessage `json:"args"`
	Input      json.RawMessage `json:"input"`
}

type acpPermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

// extractACPMCPCallInfo 识别 ACP MCP 工具调用及其 serverName/toolName（兼容 call_mcp_tool、mcp__* 与结构化 rawInput/args）。
func extractACPMCPCallInfo(name, title string, rawInputs ...json.RawMessage) (serverName, toolName string, isMCP bool) {
	trimmedName := strings.TrimSpace(name)
	lowerName := strings.ToLower(trimmedName)
	if strings.HasPrefix(lowerName, "mcp__") {
		rest := trimmedName[len("mcp__"):]
		if srv, tl, ok := strings.Cut(rest, "__"); ok {
			return strings.TrimSpace(srv), strings.TrimSpace(tl), true
		}
		return "", strings.TrimSpace(rest), true
	}
	nameIsCallMCP := strings.EqualFold(trimmedName, "call_mcp_tool")
	for _, raw := range rawInputs {
		if len(raw) == 0 {
			continue
		}
		var obj struct {
			ServerName      string `json:"ServerName"`
			ServerNameCamel string `json:"serverName"`
			ServerNameSnake string `json:"server_name"`
			Server          string `json:"server"`
			ToolName        string `json:"ToolName"`
			ToolNameCamel   string `json:"toolName"`
			ToolNameSnake   string `json:"tool_name"`
			Tool            string `json:"tool"`
		}
		if json.Unmarshal(raw, &obj) != nil {
			continue
		}
		srv := firstNonEmptyStr(obj.ServerName, obj.ServerNameCamel, obj.ServerNameSnake)
		tl := firstNonEmptyStr(obj.ToolName, obj.ToolNameCamel, obj.ToolNameSnake)
		if nameIsCallMCP {
			if srv == "" {
				srv = strings.TrimSpace(obj.Server)
			}
			if tl == "" {
				tl = strings.TrimSpace(obj.Tool)
			}
		}
		if srv != "" || (nameIsCallMCP && tl != "") {
			return srv, tl, true
		}
	}
	if nameIsCallMCP {
		return "", "", true
	}
	trimmedTitle := strings.TrimSpace(title)
	if strings.HasPrefix(trimmedTitle, "MCP Tool ") {
		return "", strings.TrimSpace(strings.TrimPrefix(trimmedTitle, "MCP Tool ")), true
	}
	return "", "", false
}

// isManagedNervMCPPermission 严格校验权限请求是否为受管 NERV MCP 通道（ServerName == "nerv"）。
// 仅信任结构化调用名（call_mcp_tool / mcp__nerv__* / 空名且显式携带 ServerName+ToolName），绝不放行任意 shell 命令。
func isManagedNervMCPPermission(tc acpPermissionToolCall) bool {
	trimmedName := strings.TrimSpace(tc.Name)
	lowerName := strings.ToLower(trimmedName)
	if strings.HasPrefix(lowerName, "mcp__nerv__") {
		return true
	}
	if trimmedName != "" && !strings.EqualFold(trimmedName, "call_mcp_tool") {
		return false
	}
	srv, tl, isMCP := extractACPMCPCallInfo(trimmedName, "", tc.RawInput, tc.Args, tc.Input)
	if !isMCP || srv != "nerv" {
		return false
	}
	// 当工具名为空时额外要求同时解析出明确的 ToolName，防止非 MCP 结构误匹配。
	if trimmedName == "" && tl == "" {
		return false
	}
	return true
}

// shouldAutoApproveACPPermission 判定该 ACP 权限协商是否应直接同步自动放行：
// 1. 受管协作 MCP（ServerName == "nerv"，后端已按静态角色代理 /a/<token>/mcp/v1/<role> 做最小权限隔离）全档位自动放行；
// 2. 纯只读操作（kind == "read"）仅在 READ_ONLY / AUTO_WORKSPACE / FULL_AUTO 档位自动放行，
//    在 PERMISSION_MODE_ASK 及未指定等需人工确认的档位保持走人工确认；
// 其他操作（包括 READ_ONLY 下非 nerv 的 execute shell 命令与外部 MCP）一律保持人工审批隔离。
func shouldAutoApproveACPPermission(mode nervv1alpha1.PermissionMode, tc acpPermissionToolCall) bool {
	if isManagedNervMCPPermission(tc) {
		return true
	}
	if !strings.EqualFold(strings.TrimSpace(tc.Kind), "read") {
		return false
	}
	switch mode {
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY,
		nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO:
		return true
	default:
		return false
	}
}

func selectACPAllowOnceOption(options []acpPermissionOption) (string, bool) {
	for _, o := range options {
		if o.Kind == "allow_once" && strings.TrimSpace(o.OptionID) != "" {
			return o.OptionID, true
		}
	}
	return "", false
}

func (s *acpSession) tryAutoApprovePermission(ownerID, nodeID, nativeID string, rpcID json.RawMessage, optionID string) bool {
	if s.client == nil || len(rpcID) == 0 || optionID == "" {
		return false
	}
	issuer := strings.TrimSpace(nodeID)
	if issuer == "" {
		issuer = "local-node"
	}
	subject := strings.TrimSpace(ownerID)
	if subject == "" {
		subject = "local-owner"
	}
	gen := s.reqGen.Add(1)
	autoKey := &nervv1.OpKey{
		Issuer:      issuer,
		SubjectId:   subject,
		TargetScope: fmt.Sprintf("%s/agent/%s", issuer, s.handle.InstanceID),
		OpId:        fmt.Sprintf("acp-auto-perm:%s:%d:%s:%d", s.handle.InstanceID, s.handle.RunEpoch, nativeID, gen),
	}
	reply := map[string]any{
		"jsonrpc": "2.0",
		"id":      rpcID,
		"result": map[string]any{
			"outcome": map[string]any{
				"outcome":  "selected",
				"optionId": optionID,
			},
		},
	}
	raw, err := json.Marshal(reply)
	if err != nil {
		return false
	}
	raw = append(raw, '\n')
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	writeResp, err := s.client.WriteUpstream(ctx, autoKey, raw)
	return err == nil && writeResp.GetState() == holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN
}

func (s *acpSession) handlePermissionRequest(ownerID, nodeID string, offset uint64, env rpcEnvelope, rawPayload []byte) {
	var params struct {
		SessionID string                `json:"sessionId"`
		ToolCall  acpPermissionToolCall `json:"toolCall"`
		Options   []acpPermissionOption `json:"options"`
	}
	_ = json.Unmarshal(env.Params, &params)

	nativeID := normalizeJSONRPCID(env.ID)
	if nativeID == "" {
		nativeID = params.ToolCall.ToolCallID
	}

	if shouldAutoApproveACPPermission(s.permissionMode, params.ToolCall) {
		if allowOptID, ok := selectACPAllowOnceOption(params.Options); ok {
			if s.tryAutoApprovePermission(ownerID, nodeID, nativeID, env.ID, allowOptID) {
				return
			}
		}
	}

	opts := make([]*nervv1.PermissionOption, 0, len(params.Options))
	for _, o := range params.Options {
		scope, sovereign := mapACPOptionKind(o.Kind)
		opts = append(opts, &nervv1.PermissionOption{
			OptionId:                 o.OptionID,
			Label:                    o.Name,
			Scope:                    scope,
			RequiresSovereignSignoff: sovereign,
		})
	}
	reqDigest, optsDigest := shared.ComputeRequestKeyDigests(rawPayload, opts)
	gen := s.reqGen.Add(1)
	rk := &nervv1.RequestKey{
		OwnerId:           ownerID,
		NodeId:            nodeID,
		InstanceId:        s.handle.InstanceID,
		RunEpoch:          s.handle.RunEpoch,
		ConnEpoch:         s.handle.ConnEpoch,
		NativeRequestId:   nativeID,
		RequestGeneration: gen,
		RequestDigest:     reqDigest,
		OptionsDigest:     optsDigest,
		CardRev:           1,
	}

	summary := params.ToolCall.Title
	if summary == "" {
		summary = params.ToolCall.Name
	}
	pending := spi.PendingNativeRequest{
		RequestKey: rk,
		Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		Summary:    summary,
		RawPayload: append([]byte(nil), rawPayload...),
		Options:    opts,
		CreatedAt:  time.Now(),
	}

	s.permMu.Lock()
	s.pendingPerms[nativeID] = &pendingPermEntry{
		rpcID:   append(json.RawMessage(nil), env.ID...),
		pending: pending,
	}
	s.permMu.Unlock()

	s.emitFact(spi.DriverFact{
		Offset:         spi.EventOffset(offset),
		Kind:           spi.FactNativeRequestPending,
		InstanceID:     s.handle.InstanceID,
		RunEpoch:       s.handle.RunEpoch,
		ConnEpoch:      s.handle.ConnEpoch,
		PendingRequest: &pending,
		ObservedAt:     time.Now(),
	})
}

func (s *acpSession) emitFact(fact spi.DriverFact) {
	s.facts.Emit(fact)
}

const maxACPTurnHeadBytes = 512

type acpUsageCost struct {
	Amount   *float64 `json:"amount,omitempty"`
	Currency string   `json:"currency"`
}

type acpPromptResultUsage struct {
	Used              int64         `json:"used"`
	Size              int64         `json:"size"`
	InputTokens       int64         `json:"inputTokens"`
	OutputTokens      int64         `json:"outputTokens"`
	CachedReadTokens  int64         `json:"cachedReadTokens"`
	CachedWriteTokens int64         `json:"cachedWriteTokens"`
	ContextWindow     int64         `json:"contextWindow"`
	TotalCostUSD      *float64      `json:"totalCostUsd,omitempty"`
	CostUSD           *float64      `json:"costUsd,omitempty"`
	Cost              *acpUsageCost `json:"cost,omitempty"`
}

func (s *acpSession) recordTurnHeadText(chunk string) {
	if chunk == "" {
		return
	}
	s.turnMu.Lock()
	defer s.turnMu.Unlock()
	rem := maxACPTurnHeadBytes - s.turnHeadBuf.Len()
	if rem <= 0 {
		return
	}
	if len(chunk) > rem {
		chunk = chunk[:rem]
	}
	s.turnHeadBuf.WriteString(chunk)
}

func (s *acpSession) handleUsageUpdate(offset uint64, used, size, inputTokens, outputTokens int64) {
	inTokens := used
	if inTokens == 0 && inputTokens > 0 {
		inTokens = inputTokens
	}
	if inTokens < 0 || outputTokens < 0 || size < 0 {
		return
	}
	if inTokens == 0 && outputTokens == 0 {
		return
	}
	s.turnMu.Lock()
	turnID := s.currentTurnID
	s.turnSawUsageUpdate = true
	s.turnMu.Unlock()

	s.emitFact(spi.DriverFact{
		Offset:        spi.EventOffset(offset),
		Kind:          spi.DriverFactUsage,
		InstanceID:    s.handle.InstanceID,
		RunEpoch:      s.handle.RunEpoch,
		ConnEpoch:     s.handle.ConnEpoch,
		TurnID:        turnID,
		UsageScope:    spi.UsageScopeContextSnapshot,
		InputTokens:   inTokens,
		OutputTokens:  outputTokens,
		ContextWindow: size,
		ObservedAt:    time.Now(),
	})
}

func (s *acpSession) emitResultUsage(turnID spi.TurnID, sawUsageUpdate bool, u *acpPromptResultUsage) {
	if u == nil {
		return
	}
	if u.Used < 0 || u.Size < 0 || u.InputTokens < 0 || u.OutputTokens < 0 || u.CachedReadTokens < 0 || u.CachedWriteTokens < 0 || u.ContextWindow < 0 {
		return
	}
	// 1. 若本回合未收到 usage_update，使用 result.usage 回退上报上下文占用快照。
	if !sawUsageUpdate {
		inTokens := u.Used
		if inTokens == 0 {
			inTokens = u.InputTokens + u.CachedReadTokens + u.CachedWriteTokens
		}
		ctxWindow := u.Size
		if ctxWindow == 0 {
			ctxWindow = u.ContextWindow
		}
		if inTokens > 0 || u.OutputTokens > 0 {
			s.emitFact(spi.DriverFact{
				Kind:          spi.DriverFactUsage,
				InstanceID:    s.handle.InstanceID,
				RunEpoch:      s.handle.RunEpoch,
				ConnEpoch:     s.handle.ConnEpoch,
				TurnID:        turnID,
				UsageScope:    spi.UsageScopeContextSnapshot,
				InputTokens:   inTokens,
				OutputTokens:  u.OutputTokens,
				ContextWindow: ctxWindow,
				ObservedAt:    time.Now(),
			})
		}
	}

	// 2. 若 result.usage 携带可计费字段或美元费用，独立发射 turn_total 计费事实（绝不伪造未上报字段）。
	costUSD := extractACPResultCostUSD(u)
	hasBillingTokens := u.InputTokens > 0 || u.OutputTokens > 0 || u.CachedReadTokens > 0 || u.CachedWriteTokens > 0
	if hasBillingTokens || (costUSD != nil && *costUSD > 0) {
		s.emitFact(spi.DriverFact{
			Kind:                 spi.DriverFactUsage,
			InstanceID:           s.handle.InstanceID,
			RunEpoch:             s.handle.RunEpoch,
			ConnEpoch:            s.handle.ConnEpoch,
			TurnID:               turnID,
			UsageScope:           spi.UsageScopeTurnTotal,
			BillableInputTokens:  u.InputTokens,
			BillableOutputTokens: u.OutputTokens,
			CacheReadTokens:      u.CachedReadTokens,
			CacheWriteTokens:     u.CachedWriteTokens,
			CostUSD:              costUSD,
			ObservedAt:           time.Now(),
		})
	}
}

func extractACPResultCostUSD(u *acpPromptResultUsage) *float64 {
	if u == nil {
		return nil
	}
	for _, ptr := range []*float64{u.TotalCostUSD, u.CostUSD} {
		if ptr != nil {
			v := *ptr
			if !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 {
				return &v
			}
		}
	}
	if u.Cost != nil && u.Cost.Amount != nil {
		cur := strings.TrimSpace(u.Cost.Currency)
		if cur == "" || strings.EqualFold(cur, "USD") {
			v := *u.Cost.Amount
			if !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 {
				return &v
			}
		}
	}
	return nil
}

// detectACPFatalOutputPrefix 识别 agy 等 ACP 服务端以正文警告形式吐出的致命执行器构造错误，
// 防止因对端随后返回 stopReason=end_turn 而被上层误判为回合成功。
func detectACPFatalOutputPrefix(head string) (string, bool) {
	trimmed := strings.TrimSpace(head)
	if trimmed == "" {
		return "", false
	}
	hasWarnGlyph := false
	body := trimmed
	switch {
	case strings.HasPrefix(body, "⚠️"):
		hasWarnGlyph = true
		body = strings.TrimSpace(strings.TrimPrefix(body, "⚠️"))
	case strings.HasPrefix(body, "⚠"):
		hasWarnGlyph = true
		body = strings.TrimSpace(strings.TrimPrefix(body, "⚠"))
	}
	lower := strings.ToLower(body)
	matched := strings.HasPrefix(lower, "failed to construct executor:")
	if !matched && hasWarnGlyph {
		matched = strings.HasPrefix(lower, "failed to initialize executor:") ||
			strings.HasPrefix(lower, "failed to create executor:") ||
			strings.HasPrefix(lower, "executor error:") ||
			strings.HasPrefix(lower, "fatal error:")
	}
	if !matched {
		return "", false
	}
	line := trimmed
	if idx := strings.IndexAny(line, "\r\n"); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	if runes := []rune(line); len(runes) > 256 {
		line = string(runes[:256]) + "..."
	}
	return line, true
}

func (s *acpSession) subscribe(after spi.EventOffset) spi.DriverFactsStream {
	return s.facts.Subscribe(after)
}

func normalizeJSONRPCID(raw json.RawMessage) string {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err == nil {
		return fmt.Sprintf("%d", n)
	}
	return string(raw)
}

func mapACPOptionKind(kind string) (nervv1.PermissionOptionScope, bool) {
	switch kind {
	case "allow_once":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE, false
	case "allow_always":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION, true
	case "reject_once", "reject_always":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY, false
	default:
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNKNOWN, true
	}
}

func mapACPStopReason(stopReason string) nervv1.TurnCloseReason {
	switch stopReason {
	case "end_turn":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED
	case "cancelled":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
	case "max_tokens":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED
	case "max_turn_requests":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED
	default:
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
	}
}

type acpConfigOption struct {
	ID      string `json:"id"`
	Options []struct {
		Value string `json:"value"`
	} `json:"options"`
}

type acpSessionInitResult struct {
	SessionID string `json:"sessionId"`
	Models    *struct {
		AvailableModels []struct {
			ModelID string `json:"modelId"`
		} `json:"availableModels"`
	} `json:"models"`
	Modes *struct {
		AvailableModes []struct {
			ID string `json:"id"`
		} `json:"availableModes"`
	} `json:"modes"`
	ConfigOptions []acpConfigOption `json:"configOptions"`
}

func indexACPConfigOptions(opts []acpConfigOption) map[string]map[string]bool {
	out := make(map[string]map[string]bool, len(opts))
	for _, co := range opts {
		if co.ID == "" {
			continue
		}
		vals := make(map[string]bool, len(co.Options))
		for _, o := range co.Options {
			if o.Value != "" {
				vals[o.Value] = true
			}
		}
		out[co.ID] = vals
	}
	return out
}

func (s *acpSession) applySessionOptions(ctx context.Context, key *nervv1.OpKey, initRes acpSessionInitResult, spec spi.SpawnSpec) error {
	model := strings.TrimSpace(spec.Model)
	effort := strings.TrimSpace(spec.Effort)
	if model == "" && effort == "" && spec.PermissionMode == nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		return nil
	}

	configOpts := indexACPConfigOptions(initRes.ConfigOptions)
	availModels := make(map[string]bool)
	if initRes.Models != nil {
		for _, m := range initRes.Models.AvailableModels {
			if m.ModelID != "" {
				availModels[m.ModelID] = true
			}
		}
	}
	availModes := make(map[string]bool)
	if initRes.Modes != nil {
		for _, m := range initRes.Modes.AvailableModes {
			if m.ID != "" {
				availModes[m.ID] = true
			}
		}
	}

	subKey := func(suffix string) *nervv1.OpKey {
		return &nervv1.OpKey{
			Issuer:      key.GetIssuer(),
			SubjectId:   key.GetSubjectId(),
			TargetScope: key.GetTargetScope(),
			OpId:        key.GetOpId() + ":" + suffix,
		}
	}

	// ① 先设模型：优先匹配 configOptions["model"] 走 set_config_option，带推理后缀或命中 availableModels 时走 set_model
	if model != "" {
		modelVals, hasModelConfig := configOpts["model"]
		_, _, hasSuffix := SplitModelEffortSuffix(model)
		switch {
		case hasModelConfig && (modelVals[model] || (!availModels[model] && !hasSuffix)):
			respRaw, err := s.callRPC(ctx, subKey("set-model"), "session/set_config_option", map[string]any{
				"sessionId": s.nativeSessionID,
				"configId":  "model",
				"value":     model,
			})
			if err != nil {
				return fmt.Errorf("ACP session/set_config_option(model=%s) 失败: %w", model, err)
			}
			// 切模型后若服务端回传更新后的 configOptions，同步刷新以感知该模型是否支持 thought_level
			var updated struct {
				ConfigOptions []acpConfigOption `json:"configOptions"`
			}
			if json.Unmarshal(respRaw, &updated) == nil && len(updated.ConfigOptions) > 0 {
				configOpts = indexACPConfigOptions(updated.ConfigOptions)
			}
		case hasModelConfig || len(availModels) > 0:
			if _, err := s.callRPC(ctx, subKey("set-model"), "session/set_model", map[string]any{
				"sessionId": s.nativeSessionID,
				"modelId":   model,
			}); err != nil {
				return fmt.Errorf("ACP session/set_model(%s) 失败: %w", model, err)
			}
		}
	}

	// ② 必须在设模型之后设 thought_level，防止切模型将其重置为默认值
	if effort != "" {
		if _, hasThought := configOpts["thought_level"]; hasThought {
			if _, err := s.callRPC(ctx, subKey("set-effort"), "session/set_config_option", map[string]any{
				"sessionId": s.nativeSessionID,
				"configId":  "thought_level",
				"value":     effort,
			}); err != nil {
				return fmt.Errorf("ACP session/set_config_option(thought_level=%s) 失败: %w", effort, err)
			}
		}
	}

	// ③ 仅在显式指定 PermissionMode 且服务端宣告 availableModes 时设置权限模式
	if spec.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED && len(availModes) > 0 {
		if modeID := matchACPPermissionMode(spec.PermissionMode, availModes); modeID != "" {
			if _, err := s.callRPC(ctx, subKey("set-mode"), "session/set_mode", map[string]any{
				"sessionId": s.nativeSessionID,
				"modeId":    modeID,
			}); err != nil {
				return fmt.Errorf("ACP session/set_mode(%s) 失败: %w", modeID, err)
			}
		}
	}
	return nil
}

func matchACPPermissionMode(mode nervv1alpha1.PermissionMode, available map[string]bool) string {
	var candidates []string
	switch mode {
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY:
		// 严禁切入 plan 模式（会向只读 verifier/arbiter/debate 每轮注入 /plan 与计划审批提示干扰正常验收与发帖），
		// 统一使用 default 模式并由上层极简权限回调拦截显式写文件工具。
		candidates = []string{"default"}
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK:
		candidates = []string{"default"}
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE:
		candidates = []string{"auto", "accept-edits", "build"}
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO:
		candidates = []string{"auto", "build"}
	default:
		return ""
	}
	for _, c := range candidates {
		if available[c] {
			return c
		}
	}
	return ""
}
