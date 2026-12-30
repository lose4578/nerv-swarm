package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

const (
	// DriverName 为 codex 驱动注册名。
	DriverName = "codex"
	// DefaultMode 为 codex 实测受支持的无头协议模式。
	DefaultMode = "app-server"
	// hostMCPServerKey 为 `nervctl install codex` 写入用户配置中的宿主 stdio MCP 键名。
	hostMCPServerKey = "nerv"
	// managedMCPServerKey 为受管 Codex Worker 挂载 HTTP MCP 端点的独立键名，避免与宿主 stdio 配置逐键合并冲突。
	managedMCPServerKey = "nerv_agent"
)

var (
	_ spi.HarnessDriver    = (*Driver)(nil)
	_ spi.HolderReattacher = (*Driver)(nil)
	_ spi.HolderCleaner    = (*Driver)(nil)
	_ spi.HolderInspector  = (*Driver)(nil)
)

type codexReattachMeta struct {
	ThreadID  string `json:"thread_id"`
	Model     string `json:"model,omitempty"`
	Effort    string `json:"effort,omitempty"`
	HandoffID string `json:"handoff_id,omitempty"`
}

// Option 配置 Codex Driver。
type Option func(*Driver)

// WithStateRootDir 指定 holder 状态与 UDS 根目录。
func WithStateRootDir(dir string) Option {
	return func(d *Driver) {
		if dir != "" {
			d.stateRootDir = dir
		}
	}
}

// WithHolderBinary 指定独立 OS nerv-holder 可执行文件（如 nervd），启用跨重启脱离保活。
func WithHolderBinary(bin string) Option {
	return func(d *Driver) {
		d.holderBinary = bin
	}
}

// WithCapabilityMatrix 注入实测能力矩阵，供 Probe 按五元组匹配。
func WithCapabilityMatrix(m *shared.CapabilityMatrix) Option {
	return func(d *Driver) {
		d.matrix = m
	}
}

// WithOwnerNode 指定归属 OwnerID 与 NodeID（用于签发 10 元组 RequestKey）。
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

// WithBinary 指定默认 codex 可执行文件路径（默认 "codex"）。
func WithBinary(bin string) Option {
	return func(d *Driver) {
		if bin != "" {
			d.binary = bin
		}
	}
}

// Driver 实现基于 codex app-server --stdio + nerv-holder 的 16 方法 HarnessDriver。
type Driver struct {
	binary       string
	stateRootDir string
	holderBinary string
	matrix       *shared.CapabilityMatrix
	ownerID      string
	nodeID       string
	rlimitCheck  AddressSpaceChecker

	tracker *shared.OpTracker

	mu       sync.RWMutex
	sessions map[string]*codexSession
	knownUDS map[string]string
}

// New 构造 Codex HarnessDriver 实例。
func New(opts ...Option) *Driver {
	d := &Driver{
		binary:       DriverName,
		stateRootDir: filepath.Join(os.TempDir(), "nerv-codex-driver"),
		ownerID:      "owner-local",
		nodeID:       "node-local",
		rlimitCheck:  CheckAddressSpaceLimit,
		tracker:      shared.NewOpTracker(),
		sessions:     make(map[string]*codexSession),
		knownUDS:     make(map[string]string),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

// Probe 按五元组探测 codex 能力，优先匹配实机能力矩阵，绝不跨模式拼装假表。
func (d *Driver) Probe(ctx context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = DriverName
	}
	mode := spec.Mode
	if mode == "" {
		mode = DefaultMode
	}

	_, version, installed := shared.DetectBinaryVersion(ctx, bin, "--version")
	if d.matrix != nil {
		if ev := d.matrix.LookupEvidence(bin, version, mode, spec.Bridge, spec.SecurityProfile); ev != nil {
			return ev, nil
		}
	}

	modeOK := mode == DefaultMode
	supportedIfReady := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
	if installed && modeOK {
		supportedIfReady = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	}

	nativeSteerStatus := nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	if !modeOK {
		nativeSteerStatus = nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
	}

	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", supportedIfReady, "", "codex app-server --stdio 独立进程组直起（不传 --no-daemon）"),
		shared.CapEntry("Resume", supportedIfReady, "", "支持 thread/resume 按 NativeSessionID 恢复上下文"),
		shared.CapEntry("ForkFromHandoff", supportedIfReady, "", "支持拉起干净受管线程并记录 handoff 元数据"),
		shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "单写锁限制，不支持对活跃 TUI 会话热纳管"),
		shared.CapEntry("Bridge", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "app-server 模式不支持宿主进程内 Bridge 握手"),
		shared.CapEntry("SubmitTurn", supportedIfReady, "", "支持 turn/start 并经 turn/completed 区分 completed/interrupted/failed"),
		shared.CapEntry("NativeSteer", nativeSteerStatus, "", "原生支持 turn/steer（携带 expectedTurnId）"),
		shared.CapEntry("Steer", nativeSteerStatus, "", "原生支持 turn/steer（携带 expectedTurnId）"),
		shared.CapEntry("CancelTurn", supportedIfReady, "", "支持非阻塞 turn/interrupt"),
		shared.CapEntry("PermissionCallback", supportedIfReady, "", "支持服务端审批请求结构化回调"),
		shared.CapEntry("ListPending", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "stdio 协议无远端 ListPending RPC，仅追踪当前连接内存待决请求"),
	}
	return shared.BuildCapabilityEvidence(spec, DriverName, version, DefaultMode, entries), nil
}

// Spawn 启动受管 codex app-server --stdio 会话，完成 initialize -> initialized -> thread/start 握手。
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("codex.spawn",
		[]byte(spec.InstanceID),
		[]byte(spec.WorkDir),
		[]byte(spec.Model),
		[]byte(spec.McpEndpointURL),
		[]byte(spec.PermissionMode.String()),
		[]byte(spec.Effort),
	)
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return d.handleForExisting(spec.InstanceID), existing, nil
	}
	return d.startSession(ctx, key, digest, spec, "", nil)
}

// Resume 启动新受管进程并通过 thread/resume 按 NativeSessionID 恢复既有会话。
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("codex.resume",
		[]byte(spec.Spawn.InstanceID),
		[]byte(spec.NativeSessionID),
		[]byte(spec.Spawn.WorkDir),
		[]byte(spec.Spawn.Model),
		[]byte(spec.Spawn.PermissionMode.String()),
		[]byte(spec.Spawn.Effort),
	)
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return d.handleForExisting(spec.Spawn.InstanceID), existing, nil
	}
	if strings.TrimSpace(spec.NativeSessionID) == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "Resume 必须提供非空 NativeSessionID")
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	return d.startSession(ctx, key, digest, spec.Spawn, spec.NativeSessionID, nil)
}

// ForkFromHandoff 基于厂商无关 handoff 快照拉起干净受管线程并记录 handoff 元数据。
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	handoffID := ""
	if spec.Handoff != nil {
		handoffID = spec.Handoff.GetHandoffId()
	}
	digest := shared.SemanticDigest("codex.fork_handoff",
		[]byte(spec.Spawn.InstanceID),
		[]byte(handoffID),
		[]byte(spec.Spawn.WorkDir),
		[]byte(spec.Spawn.Model),
		[]byte(spec.Spawn.PermissionMode.String()),
		[]byte(spec.Spawn.Effort),
	)
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return d.handleForExisting(spec.Spawn.InstanceID), existing, nil
	}
	return d.startSession(ctx, key, digest, spec.Spawn, "", spec.Handoff)
}

func (d *Driver) startSession(ctx context.Context, key *nervv1.OpKey, digest []byte, spec spi.SpawnSpec, resumeThreadID string, handoff *nervv1.HandoffSnapshot) (spi.Handle, *nervv1.OpResult, error) {
	if strings.TrimSpace(spec.InstanceID) == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SpawnSpec.InstanceID 不能为空")
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	// 启动前校验 RLIMIT_AS，避免 codex-code-mode-host（V8 Sandbox）在首次工具调用时静默 SIGSEGV -> h2 BrokenPipe。
	if d.rlimitCheck != nil {
		if err := d.rlimitCheck(); err != nil {
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, err.Error())
			d.tracker.Record(key, digest, res)
			return spi.Handle{}, res, err
		}
	}

	runEpoch := spec.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}

	holderSpec := buildHolderSpawnSpec(spec, runEpoch)
	stateDir := filepath.Join(d.stateRootDir, fmt.Sprintf("%s-%d", sanitizePathSeg(spec.InstanceID), runEpoch))
	udsPath := holder.HolderUDSPath(stateDir)

	srv, actualUDS, err := holder.StartOrLaunch(ctx, holder.ServerConfig{
		UDSPath:  udsPath,
		StateDir: stateDir,
		Spec:     holderSpec,
	}, d.holderBinary, spec.UseHolder)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, fmt.Sprintf("启动 codex holder 失败: %v", err))
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, err
	}

	cli, _, err := holder.DialAndAttach(ctx, actualUDS, &holderv1.AttachRequest{
		InstanceId:         spec.InstanceID,
		ExpectedControlRev: 0,
		LastEventOffset:    0,
		CallerId:           "driver-codex",
	})
	if err != nil {
		if srv != nil {
			cleanupFailedServer(srv)
		} else {
			holder.TerminateDetachedUDS(actualUDS)
		}
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, fmt.Sprintf("附着 codex holder 失败: %v", err))
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, err
	}

	sess := newCodexSession(d.ownerID, d.nodeID, spec.InstanceID, runEpoch, actualUDS, srv, cli)

	// 1. initialize 握手
	initEnv, wResp, err := sess.callRPC(ctx, subOpKey(key, "init"), "initialize", map[string]any{
		"clientInfo": map[string]string{
			"name":    "nerv-codex-driver",
			"version": "0.1.0",
		},
	})
	if err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN || initEnv.Error != nil {
		reason := formatRPCFailure("initialize 握手失败", err, wResp, initEnv.Error)
		cleanupFailedSession(sess)
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, reason)
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, fmt.Errorf("%s", reason)
	}

	// 2. initialized 通知
	if wResp, err := sess.sendNotification(ctx, subOpKey(key, "initialized"), "initialized", nil); err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		reason := formatRPCFailure("发送 initialized 通知失败", err, wResp, nil)
		cleanupFailedSession(sess)
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, reason)
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, fmt.Errorf("%s", reason)
	}

	// 3. thread/start 或 thread/resume
	method := "thread/start"
	params := map[string]any{}
	effectiveWorkDir := strings.TrimSpace(spec.WorkDir)
	if effectiveWorkDir == "" && spec.HolderSpec != nil {
		effectiveWorkDir = strings.TrimSpace(spec.HolderSpec.GetWorkDir())
	}
	if spec.WorkDir != "" {
		params["cwd"] = spec.WorkDir
	}
	if spec.Model != "" {
		params["model"] = spec.Model
	}
	if sandbox, approval, ok := mapCodexPermissionMode(spec.PermissionMode); ok {
		params["sandbox"] = sandbox
		params["approvalPolicy"] = approval
	}
	threadConfig := map[string]any{}
	effort := strings.TrimSpace(spec.Effort)
	if effort != "" {
		threadConfig["model_reasoning_effort"] = effort
	}
	if writableRoots := codexWorkspaceWritableRoots(spec.PermissionMode, effectiveWorkDir); len(writableRoots) > 0 {
		threadConfig["sandbox_workspace_write"] = map[string]any{
			"writable_roots": writableRoots,
		}
	}
	if len(threadConfig) > 0 {
		params["config"] = threadConfig
	}
	if resumeThreadID != "" {
		method = "thread/resume"
		params["threadId"] = resumeThreadID
	}
	sess.effort = effort

	threadEnv, wResp, err := sess.callRPC(ctx, subOpKey(key, "thread"), method, params)
	if err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN || threadEnv.Error != nil {
		reason := formatRPCFailure(method+" 失败", err, wResp, threadEnv.Error)
		cleanupFailedSession(sess)
		code := nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED
		if threadEnv.Error != nil && resumeThreadID != "" {
			code = nervv1.ErrorCode_ERROR_CODE_NOT_FOUND
		}
		res := shared.NewRejectedResult(key, code, reason)
		d.tracker.Record(key, digest, res)
		if threadEnv.Error != nil {
			return spi.Handle{}, res, nil
		}
		return spi.Handle{}, res, fmt.Errorf("%s", reason)
	}

	var threadRes struct {
		Model  string `json:"model"`
		Thread struct {
			ID    string `json:"id"`
			Model string `json:"model"`
		} `json:"thread"`
	}
	if err := json.Unmarshal(threadEnv.Result, &threadRes); err != nil || threadRes.Thread.ID == "" {
		cleanupFailedSession(sess)
		reason := fmt.Sprintf("解析 %s 响应中的 thread.id 失败", method)
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, reason)
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, fmt.Errorf("%s", reason)
	}
	sess.setThreadID(threadRes.Thread.ID)
	model := strings.TrimSpace(spec.Model)
	if model == "" {
		model = strings.TrimSpace(threadRes.Model)
	}
	if model == "" {
		model = strings.TrimSpace(threadRes.Thread.Model)
	}
	sess.model = model

	ev := &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     threadRes.Thread.ID,
	}
	if handoff != nil {
		sess.handoffID = handoff.GetHandoffId()
		ev.DetailType = "handoff_spawn"
		meta, _ := json.Marshal(map[string]string{
			"handoff_id":      handoff.GetHandoffId(),
			"source_agent_id": handoff.GetSourceAgentId(),
			"brief_ref":       handoff.GetBriefRef(),
		})
		ev.DetailBytes = meta
	}

	d.saveReattachMeta(spec.InstanceID, runEpoch, codexReattachMeta{
		ThreadID:  threadRes.Thread.ID,
		Model:     sess.model,
		Effort:    sess.effort,
		HandoffID: sess.handoffID,
	})

	d.mu.Lock()
	d.sessions[spec.InstanceID] = sess
	d.knownUDS[spec.InstanceID] = actualUDS
	d.mu.Unlock()

	h := spi.Handle{
		DriverName: DriverName,
		InstanceID: spec.InstanceID,
		RunEpoch:   runEpoch,
		ConnEpoch:  sess.connEpoch,
		ControlRev: sess.controlRev,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  actualUDS,
	}
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, ev)
	d.tracker.Record(key, digest, res)
	return h, res, nil
}

// Adopt 诚实声明 codex app-server 不支持对外部活跃会话执行热纳管。
func (d *Driver) Adopt(_ context.Context, key *nervv1.OpKey, endpoint spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("codex.adopt", []byte(endpoint.Address), []byte(endpoint.SessionID))
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.AdoptResult{}, nil, err
	} else if found {
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: existing.GetReason()}, existing, nil
	}
	reason := "codex app-server --stdio 不支持纳管外部活跃 TUI 会话（单写锁限制），请改用 ForkFromHandoff"
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, reason)
	d.tracker.Record(key, digest, res)
	return spi.AdoptResult{
		Exclusivity: spi.AdoptUnsupported,
		Detail:      reason,
	}, res, nil
}

// Bridge 诚实声明 codex 驱动不支持宿主进程内扩展上行桥握手。
func (d *Driver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("codex.bridge", []byte(hs.InstanceID), []byte(hs.HostSessionID))
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return spi.Handle{}, existing, nil
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "codex 驱动不支持宿主进程内 Bridge 握手")
	d.tracker.Record(key, digest, res)
	return spi.Handle{}, res, nil
}

// Observe 返回只读旁观句柄，绝不接管目标会话写控制权。
func (d *Driver) Observe(_ context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	sid := strings.TrimSpace(loc.SessionID)
	if sid == "" {
		sid = strings.TrimSpace(loc.Endpoint)
	}
	if sid == "" {
		return spi.ObserverHandle{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "Observe 必须提供 SessionID 或 Endpoint")
	}
	return spi.ObserverHandle{
		DriverName: DriverName,
		SessionID:  sid,
		ReadOnly:   true,
	}, nil
}

// SubmitTurn 投递 DeliveryFrame，调用 turn/start 并发射 FactTurnOpened。
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if frame == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DeliveryFrame 不能为空")
	}
	digest := shared.SemanticDigest("codex.submit_turn", []byte(h.InstanceID), []byte(frame.GetDeliveryId()), frame.GetPayload())
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, rej := d.lookupSessionForHandle(key, h)
	if rej != nil {
		d.tracker.Record(key, digest, rej)
		return rej, nil
	}

	promptText := renderDeliveryFrame(frame)
	turnParams := map[string]any{
		"threadId": sess.currentThreadID(),
		"input": []map[string]any{
			{"type": "text", "text": promptText},
		},
	}
	if sess.effort != "" {
		turnParams["effort"] = sess.effort
	}
	env, wResp, err := sess.callRPC(ctx, key, "turn/start", turnParams)
	if res := handleUpstreamRPCOutcome(key, wResp, err); res != nil {
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	if env.Error != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, env.Error.Error())
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	var startRes struct {
		Turn struct {
			ID string `json:"id"`
		} `json:"turn"`
	}
	if err := json.Unmarshal(env.Result, &startRes); err != nil || startRes.Turn.ID == "" {
		res := shared.NewUnknownResult(key, "turn/start 已写入但未能解析 turn.id")
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	turnID := spi.TurnID(startRes.Turn.ID)
	sess.emitTurnOpenedOnce(0, turnID)

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryId:     frame.GetDeliveryId(),
		DeliveryStage:  "driver_accepted",
		EffectRef:      string(turnID),
		HolderUpOffset: wResp.GetUpOffset(),
	})
	d.tracker.Record(key, digest, res)
	return res, nil
}

// Steer 原生调用 codex turn/steer（携带 expectedTurnId），过时或无活跃回合明确返回 REJECTED。
func (d *Driver) Steer(ctx context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	if payload.Frame == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SteerPayload.Frame 不能为空")
	}
	digest := shared.SemanticDigest("codex.steer", []byte(h.InstanceID), []byte(payload.TurnID), payload.Frame.GetPayload())
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, rej := d.lookupSessionForHandle(key, h)
	if rej != nil {
		d.tracker.Record(key, digest, rej)
		return rej, nil
	}

	env, wResp, err := sess.callRPC(ctx, key, "turn/steer", map[string]any{
		"threadId":       sess.currentThreadID(),
		"expectedTurnId": string(payload.TurnID),
		"input": []map[string]any{
			{"type": "text", "text": renderDeliveryFrame(payload.Frame)},
		},
	})
	if res := handleUpstreamRPCOutcome(key, wResp, err); res != nil {
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	if env.Error != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, env.Error.Error())
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	var steerRes struct {
		TurnID string `json:"turnId"`
	}
	_ = json.Unmarshal(env.Result, &steerRes)
	ref := steerRes.TurnID
	if ref == "" {
		ref = string(payload.TurnID)
	}
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		DeliveryId:     payload.Frame.GetDeliveryId(),
		EffectRef:      ref,
		HolderUpOffset: wResp.GetUpOffset(),
	})
	d.tracker.Record(key, digest, res)
	return res, nil
}

// CancelTurn 非阻塞发送 turn/interrupt 取消在途回合。
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("codex.cancel_turn", []byte(h.InstanceID), []byte(turnID))
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, rej := d.lookupSessionForHandle(key, h)
	if rej != nil {
		d.tracker.Record(key, digest, rej)
		return rej, nil
	}

	params := map[string]any{
		"threadId": sess.currentThreadID(),
	}
	if turnID != "" {
		params["turnId"] = string(turnID)
	}
	env, wResp, err := sess.callRPC(ctx, key, "turn/interrupt", params)
	if res := handleUpstreamRPCOutcome(key, wResp, err); res != nil {
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	if env.Error != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, env.Error.Error())
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	// 对齐 #61 实机轨迹：codex turn/interrupt 后 unified_exec/codex-linux-sandbox 子进程可能仍残留，
	// 立即经 holder 后代进程树探测并上报客观 ProcessGroupStatus，驱动 M4 准确维护 quiescent 谓词。
	if pgResp, pgErr := sess.client.QueryProcessGroup(ctx); pgErr == nil && pgResp.GetObservable() {
		rootPID := sess.client.SelfCheck().GetChildPid()
		var children []int32
		for _, pid := range pgResp.GetLiveChildPids() {
			if pid != rootPID {
				children = append(children, pid)
			}
		}
		qState := nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT
		if len(children) > 0 {
			qState = nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE
		}
		sess.emitFact(spi.DriverFact{
			Offset:        sess.nextOffset(0),
			Kind:          spi.FactProcessGroupStatus,
			InstanceID:    sess.instanceID,
			RunEpoch:      sess.runEpoch,
			ConnEpoch:     sess.connEpoch,
			TurnID:        turnID,
			Quiesce:       qState,
			LiveChildPIDs: children,
			ObservedAt:    time.Now(),
		})
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:      string(turnID),
		HolderUpOffset: wResp.GetUpOffset(),
	})
	d.tracker.Record(key, digest, res)
	return res, nil
}

// StreamEvents 订阅纯客观事实事件流（绝不发射 IDLE，完整透传 FactGap 与 FactProcExited）。
func (d *Driver) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	sess := d.getSession(h.InstanceID)
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到实例 %s 对应的活跃 codex 会话", h.InstanceID)
	}
	return sess.subscribe(after), nil
}

// ListPending 返回当前连接内存追踪的全部未决服务端审批请求。
func (d *Driver) ListPending(_ context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	sess := d.getSession(h.InstanceID)
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到实例 %s 对应的活跃 codex 会话", h.InstanceID)
	}
	return sess.listPending(), nil
}

// ForwardPermissionReply 严格核验 10 元组 RequestKey 后向 codex app-server 回送结构化审批决定。
func (d *Driver) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	digest := shared.PermissionReplyDigest("codex.perm_reply", reqKey, decision)
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	if err := spi.ValidateRequestKey(reqKey); err != nil {
		res := shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error())
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	sess := d.getSession(reqKey.GetInstanceId())
	if sess == nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("未找到实例 %s 对应的活跃 codex 会话", reqKey.GetInstanceId()))
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	if reqKey.GetConnEpoch() != sess.connEpoch || reqKey.GetRunEpoch() != sess.runEpoch {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			fmt.Sprintf("权限回调代次不匹配: expected(run=%d,conn=%d) != actual(run=%d,conn=%d)",
				sess.runEpoch, sess.connEpoch, reqKey.GetRunEpoch(), reqKey.GetConnEpoch()))
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	sess.stateMu.Lock()
	pending, ok := sess.pending[reqKey.GetNativeRequestId()]
	sess.stateMu.Unlock()
	if !ok {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("待审批请求 %s 不存在或已解决", reqKey.GetNativeRequestId()))
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	if err := shared.VerifyRequestKeyMatch(pending.req.RequestKey, reqKey); err != nil {
		res := shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error())
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	codexDecision := encodeCodexDecision(decision, pending.amendmentPayload)
	resultMap := map[string]any{
		"decision": codexDecision,
	}
	if decision.AnswerText != "" {
		resultMap["answer"] = decision.AnswerText
		if strings.Contains(strings.ToLower(pending.method), "elicitation") || decision.OptionID == "" {
			resultMap["action"] = "accept"
			resultMap["content"] = map[string]any{"answer": decision.AnswerText}
		}
	}
	replyObj := struct {
		ID     json.RawMessage `json:"id"`
		Result map[string]any  `json:"result"`
	}{
		ID:     pending.rawID,
		Result: resultMap,
	}
	raw, err := json.Marshal(replyObj)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, fmt.Sprintf("编码审批响应失败: %v", err))
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	raw = append(raw, '\n')

	// 先注册 serverRequest/resolved 原生终态确认等待器，仅当拿到原生回执才晋升 L4，绝不凭管道写入伪造 L4
	resolvedCh := make(chan struct{})
	sess.stateMu.Lock()
	sess.resolvedWaiters[reqKey.GetNativeRequestId()] = resolvedCh
	sess.stateMu.Unlock()
	defer func() {
		sess.stateMu.Lock()
		if cur, ok := sess.resolvedWaiters[reqKey.GetNativeRequestId()]; ok && cur == resolvedCh {
			delete(sess.resolvedWaiters, reqKey.GetNativeRequestId())
		}
		sess.stateMu.Unlock()
	}()

	wResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil {
		res := shared.NewUnknownResult(key, fmt.Sprintf("写回审批响应失败，结果未明: %v", err))
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	switch wResp.GetState() {
	case holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN:
		// 等待原生 serverRequest/resolved 确认；断链且无法核实时保持 UNKNOWN，未拿到原生终态时严守 L3 DELIVERED
		waitTimer := time.NewTimer(300 * time.Millisecond)
		defer waitTimer.Stop()
		select {
		case <-resolvedCh:
			res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
				EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				DeliveryStage:  "native_resolved",
				EffectRef:      reqKey.GetNativeRequestId(),
				HolderUpOffset: wResp.GetUpOffset(),
				DetailType:     "codex:serverRequest/resolved",
			})
			d.tracker.Record(key, digest, res)
			return res, nil
		case <-sess.doneCh:
			res := shared.NewUnknownResult(key, "已写入 holder stdin（WRITTEN@up_offset），但连接中断未收到 codex serverRequest/resolved 原生确认")
			d.tracker.Record(key, digest, res)
			return res, nil
		case <-waitTimer.C:
			sess.stateMu.Lock()
			delete(sess.pending, reqKey.GetNativeRequestId())
			sess.stateMu.Unlock()
			res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
				EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				DeliveryStage:  "holder_written",
				EffectRef:      reqKey.GetNativeRequestId(),
				HolderUpOffset: wResp.GetUpOffset(),
			})
			d.tracker.Record(key, digest, res)
			return res, nil
		case <-ctx.Done():
			res := shared.NewUnknownResult(key, fmt.Sprintf("已写入 holder stdin（up_offset=%d），等待原生确认时上下文取消: %v", wResp.GetUpOffset(), ctx.Err()))
			d.tracker.Record(key, digest, res)
			return res, nil
		}
	case holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN:
		code := wResp.GetErrorCode()
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH
		}
		res := shared.NewRejectedResult(key, code, wResp.GetErrorMessage())
		d.tracker.Record(key, digest, res)
		return res, nil
	default:
		res := shared.NewUnknownResult(key, wResp.GetErrorMessage())
		d.tracker.Record(key, digest, res)
		return res, nil
	}
}

// Quiesce 调用 holder QueryProcessGroup，精确区分根进程与后台子进程。
func (d *Driver) Quiesce(ctx context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	sess := d.getSession(h.InstanceID)
	if sess == nil {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到实例 %s 对应的活跃 codex 会话", h.InstanceID)
	}
	resp, err := sess.client.QueryProcessGroup(ctx)
	if err != nil {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, err
	}
	if !resp.GetObservable() {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, nil
	}
	rootPID := sess.client.SelfCheck().GetChildPid()
	for _, pid := range resp.GetLiveChildPids() {
		if pid != rootPID {
			return nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE, nil
		}
	}
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}

// Close 按 CloseMode 显式执行 Detach 或 TerminateOwned（SIGTERM -> SIGKILL）并产出 CloseReport。
func (d *Driver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("codex.close", []byte(h.InstanceID), []byte(fmt.Sprintf("%d:%d:%d", h.RunEpoch, h.ConnEpoch, h.ControlRev)), []byte(mode))
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	if h.Ownership != nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED && mode == spi.CloseTerminateOwned {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "非 Spawned 会话仅允许 CloseDetach")
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	sess := d.getSession(h.InstanceID)
	if sess == nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("实例 %s 不存在或已关闭", h.InstanceID))
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	report := &nervv1.CloseReport{
		OwnershipMode: h.Ownership.String(),
		CloseMode:     string(mode),
	}

	switch mode {
	case spi.CloseDetach:
		_ = sess.client.Close()
		d.mu.Lock()
		delete(d.sessions, h.InstanceID)
		d.mu.Unlock()
		report.OutcomeNote = "已断开 holder 控制连接，受管进程树保持存活"

	case spi.CloseTerminateOwned:
		remaining, allExited, termErr := holder.TerminateOwned(ctx, sess.client)
		if termErr != nil {
			res := shared.NewUnknownResult(key, termErr.Error())
			d.tracker.Record(key, digest, res)
			return res, nil
		}
		report.RemainingChildPids = remaining
		if !allExited {
			report.OutcomeNote = fmt.Sprintf("终止后仍检测到 %d 个残留进程", len(remaining))
			res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				CloseReport:   report,
			})
			d.tracker.Record(key, digest, res)
			return res, nil
		}
		_ = sess.client.Close()
		if sess.server != nil {
			_ = sess.server.Close()
		}
		d.mu.Lock()
		delete(d.sessions, h.InstanceID)
		d.mu.Unlock()
		_ = os.Remove(d.reattachMetaPath(h.InstanceID, h.RunEpoch))
		report.OutcomeNote = "受管进程组已彻底终止清零"

	default:
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, fmt.Sprintf("不支持的 CloseMode: %q", mode))
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		CloseReport:   report,
	})
	d.tracker.Record(key, digest, res)
	return res, nil
}

// Lookup 不依赖存活 Handle，经 shared.OpTracker 与 holder 上行写日志双向核查操作结果。
func (d *Driver) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	res, err := d.tracker.Lookup(key)
	if err != nil {
		return nil, err
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return res, nil
	}

	// 无 Handle 回查：遍历已知存活 holder UDS 核对持久化上行写日志
	d.mu.RLock()
	udsList := make([]string, 0, len(d.knownUDS))
	for _, uds := range d.knownUDS {
		udsList = append(udsList, uds)
	}
	d.mu.RUnlock()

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

// Reattach 实现 spi.HolderReattacher：重连存活的 codex holder.sock、恢复 threadID 与内存会话并从 lastOffset 续读事件环。
func (d *Driver) Reattach(ctx context.Context, handle spi.Handle, lastOffset spi.EventOffset) error {
	runEpoch := handle.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}
	cli, _, err := holder.ReattachLive(ctx, handle.HolderUDS, handle.InstanceID, handle.ControlRev, uint64(lastOffset), "driver-codex")
	if err != nil {
		return err
	}
	meta, err := d.loadReattachMeta(handle.InstanceID, runEpoch)
	if err != nil || strings.TrimSpace(meta.ThreadID) == "" {
		// 已连上存活 SPAWNED holder 但缺少有效 thread_id：必须先主动终止旧进程组再断开，绝不遗留孤儿。
		retErr := holder.AbandonLiveReattachMetaMissing(ctx, cli, handle.Ownership,
			fmt.Sprintf("缺少持久化 codex thread_id，无法重附着实例 %s", handle.InstanceID), err)
		if handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
			_ = os.Remove(d.reattachMetaPath(handle.InstanceID, runEpoch))
		}
		return retErr
	}
	udsPath := cli.UDSPath()
	sess := newCodexSessionFrom(d.ownerID, d.nodeID, handle.InstanceID, runEpoch, udsPath, nil, cli, lastOffset, meta.ThreadID)
	sess.model = meta.Model
	sess.effort = meta.Effort
	sess.handoffID = meta.HandoffID

	d.mu.Lock()
	old := d.sessions[handle.InstanceID]
	d.sessions[handle.InstanceID] = sess
	d.knownUDS[handle.InstanceID] = udsPath
	d.mu.Unlock()
	if old != nil && old.client != nil {
		_ = old.client.Close()
	}
	return nil
}

// CleanupHolderUDS 实现 spi.HolderCleaner：对已 DEAD 的 SPAWNED 实例最佳努力回收残余 holder.sock 与孤儿进程树。
func (d *Driver) CleanupHolderUDS(_ context.Context, handle spi.Handle) error {
	if handle.Ownership != nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
		return nil
	}
	if strings.TrimSpace(handle.HolderUDS) != "" {
		holder.TerminateDetachedUDS(handle.HolderUDS)
	}
	if handle.InstanceID != "" {
		_ = os.Remove(d.reattachMetaPath(handle.InstanceID, handle.RunEpoch))
	}
	return nil
}

func (d *Driver) reattachMetaPath(instanceID string, runEpoch uint64) string {
	if runEpoch == 0 {
		runEpoch = 1
	}
	return filepath.Join(d.stateRootDir, fmt.Sprintf("reattach-%s-%d.json", sanitizePathSeg(instanceID), runEpoch))
}

func (d *Driver) saveReattachMeta(instanceID string, runEpoch uint64, meta codexReattachMeta) {
	if d.stateRootDir == "" || meta.ThreadID == "" {
		return
	}
	_ = os.MkdirAll(d.stateRootDir, 0o700)
	if raw, err := json.Marshal(meta); err == nil {
		_ = os.WriteFile(d.reattachMetaPath(instanceID, runEpoch), raw, 0o600)
	}
}

func (d *Driver) loadReattachMeta(instanceID string, runEpoch uint64) (codexReattachMeta, error) {
	raw, err := os.ReadFile(d.reattachMetaPath(instanceID, runEpoch))
	if err != nil {
		return codexReattachMeta{}, err
	}
	var meta codexReattachMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return codexReattachMeta{}, err
	}
	return meta, nil
}

func (d *Driver) getSession(instanceID string) *codexSession {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.sessions[instanceID]
}

func (d *Driver) handleForExisting(instanceID string) spi.Handle {
	sess := d.getSession(instanceID)
	if sess == nil {
		return spi.Handle{}
	}
	return spi.Handle{
		DriverName: DriverName,
		InstanceID: sess.instanceID,
		RunEpoch:   sess.runEpoch,
		ConnEpoch:  sess.connEpoch,
		ControlRev: sess.controlRev,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  sess.udsPath,
	}
}

func (d *Driver) lookupSessionForHandle(key *nervv1.OpKey, h spi.Handle) (*codexSession, *nervv1.OpResult) {
	sess := d.getSession(h.InstanceID)
	if sess == nil {
		return nil, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("未找到实例 %s 对应的活跃 codex 会话", h.InstanceID))
	}
	if h.ConnEpoch != 0 && h.ConnEpoch != sess.connEpoch {
		return nil, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			fmt.Sprintf("Handle.ConnEpoch 不匹配: want=%d got=%d", sess.connEpoch, h.ConnEpoch))
	}
	return sess, nil
}

func buildHolderSpawnSpec(spec spi.SpawnSpec, runEpoch uint64) *holderv1.HolderSpawnSpec {
	bin := spec.Binary
	if bin == "" && spec.HolderSpec != nil {
		bin = spec.HolderSpec.GetCommand()
	}
	if bin == "" {
		bin = DriverName
	}

	env := make(map[string]string)
	if spec.HolderSpec != nil {
		for k, v := range spec.HolderSpec.GetInjectedEnv() {
			env[k] = v
		}
	}
	for k, v := range spec.ExtraEnv {
		env[k] = v
	}
	env["NERV_INSTANCE_ID"] = spec.InstanceID
	env["NERV_RUN_EPOCH"] = fmt.Sprintf("%d", runEpoch)
	if spec.AgentUDS != "" {
		env["NERV_AGENT_UDS"] = spec.AgentUDS
	}

	workDir := spec.WorkDir
	if workDir == "" && spec.HolderSpec != nil {
		workDir = spec.HolderSpec.GetWorkDir()
	}

	var args []string
	if spec.HolderSpec != nil && len(spec.HolderSpec.GetArgs()) > 0 {
		args = append(args, spec.HolderSpec.GetArgs()...)
	}
	// 严禁传 --no-daemon 给 codex app-server（--no-daemon 仅属顶层 TUI）
	args = append(args, "app-server", "--stdio")
	if spec.McpEndpointURL != "" {
		// 单次 MCP 透传，绝不写 ~/.codex/config.toml；
		// 当用户或系统配置定义了宿主 [mcp_servers.nerv] / [mcp_servers.nerv-swarm] / [mcp_servers.nerv_swarm] 时仅显式禁用本工具的宿主 stdio 入口，
		// 避免受管 Worker 误拉宿主 stdio MCP，绝不触碰用户的其他个人 MCP；未定义时严禁注入孤立 enabled=false（Codex 0.180.0 会报 invalid transport）。
		for _, hostKey := range []string{hostMCPServerKey, "nerv-swarm", "nerv_swarm"} {
			if codexStartupConfigHasMCPServer(env, hostKey) {
				args = append(args, "-c", fmt.Sprintf("mcp_servers.%s.enabled=false", hostKey))
			}
		}
		args = append(args, "-c", fmt.Sprintf("mcp_servers.%s.url=%q", managedMCPServerKey, spec.McpEndpointURL))
		if shouldAutoApproveNervMCP(spec.PermissionMode) {
			// Codex 0.180.0 在 approvalPolicy="never" 且非 danger-full-access（如 AUTO_WORKSPACE）下会拒绝未豁免审批的 MCP 工具；
			// 实证确认官方配置项 default_tools_approval_mode="approve" 仅放行受管 nerv_agent 控制面 MCP，保持工作区沙箱不变。
			args = append(args, "-c", fmt.Sprintf(`mcp_servers.%s.default_tools_approval_mode="approve"`, managedMCPServerKey))
		}
	}
	if writableRoots := codexWorkspaceWritableRoots(spec.PermissionMode, workDir); len(writableRoots) > 0 {
		// Codex 0.180.0 workspace-write 沙箱会将 linked git worktree 的 gitdir 只读挂载；
		// 通过启动参数与线程配置同步注入 writable_roots=[gitdir, commondir]，确保在受管 worktree 内可直接 git add/commit。
		args = append(args, "-c", fmt.Sprintf("sandbox_workspace_write.writable_roots=%s", formatTOMLStringArray(writableRoots)))
	}

	var connEpoch uint64 = 1
	var ringCap uint64 = 8 * 1024 * 1024
	var stderrCap uint64 = 1 * 1024 * 1024
	maxFrame := shared.DefaultMaxFrameBytes
	var orphanPolicy holderv1.OrphanGracePolicy
	var orphanGraceMs uint64

	if hs := spec.HolderSpec; hs != nil {
		if hs.GetConnEpoch() > 0 {
			connEpoch = hs.GetConnEpoch()
		}
		if hs.GetRingCapacityBytes() > 0 {
			ringCap = hs.GetRingCapacityBytes()
		}
		if hs.GetStderrCapacityBytes() > 0 {
			stderrCap = hs.GetStderrCapacityBytes()
		}
		if hs.GetMaxFrameBytes() > 0 {
			maxFrame = hs.GetMaxFrameBytes()
		}
		orphanPolicy = hs.GetOrphanGracePolicy()
		orphanGraceMs = hs.GetOrphanGraceMs()
	}

	return &holderv1.HolderSpawnSpec{
		InstanceId:          spec.InstanceID,
		RunEpoch:            runEpoch,
		ConnEpoch:           connEpoch,
		FramingMode:         holderv1.FramingMode_FRAMING_MODE_NDJSON,
		RingCapacityBytes:   ringCap,
		StderrCapacityBytes: stderrCap,
		MaxFrameBytes:       maxFrame,
		OrphanGracePolicy:   orphanPolicy,
		OrphanGraceMs:       orphanGraceMs,
		Command:             bin,
		Args:                args,
		WorkDir:             workDir,
		InjectedEnv:         env,
	}
}

// codexStartupConfigHasMCPServer 检查 Codex 启动阶段加载的 system/user config.toml
// 是否已声明指定 mcp_servers.<name> 节（用于按需注入 enabled=false 禁用宿主 stdio 入口）。
func codexStartupConfigHasMCPServer(env map[string]string, serverName string) bool {
	for _, path := range resolveCodexStartupConfigPaths(env) {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var doc struct {
			MCPServers map[string]any `toml:"mcp_servers"`
		}
		if _, err := toml.Decode(string(raw), &doc); err != nil {
			continue
		}
		if _, exists := doc.MCPServers[serverName]; exists {
			return true
		}
	}
	return false
}

func resolveCodexStartupConfigPaths(env map[string]string) []string {
	var paths []string
	if runtime.GOOS != "windows" {
		paths = append(paths, "/etc/codex/config.toml")
	}
	codexHome := lookupEffectiveEnv(env, "CODEX_HOME")
	if codexHome == "" {
		home := lookupEffectiveEnv(env, "HOME")
		if home == "" {
			home, _ = os.UserHomeDir()
		}
		if home != "" {
			codexHome = filepath.Join(home, ".codex")
		}
	}
	if codexHome != "" {
		paths = append(paths, filepath.Join(codexHome, "config.toml"))
	}
	return paths
}

func lookupEffectiveEnv(env map[string]string, key string) string {
	if v, ok := env[key]; ok {
		return strings.TrimSpace(v)
	}
	return strings.TrimSpace(os.Getenv(key))
}

// shouldAutoApproveNervMCP 判断当前权限档位是否需要为 mcp_servers.nerv_agent 配置 default_tools_approval_mode="approve"。
// NERV MCP 端点已按角色代理（/a/<token>/mcp/v1/<role>）与 Profile 包络统一把关最小权限隔离，
// 因此只要挂载了 spec.McpEndpointURL，全权限档位均放行受管 nerv_agent MCP 工具，避免在非自动档触发冗余审批或阻塞协作。
func shouldAutoApproveNervMCP(_ nervv1alpha1.PermissionMode) bool {
	return true
}

// mapCodexPermissionMode 将 PermissionMode 映射为 codex app-server ThreadStartParams/ThreadResumeParams 官方字段。
func mapCodexPermissionMode(mode nervv1alpha1.PermissionMode) (sandbox, approvalPolicy string, ok bool) {
	switch mode {
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY:
		return "read-only", "on-request", true
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK:
		return "workspace-write", "on-request", true
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE:
		return "workspace-write", "never", true
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO:
		return "danger-full-access", "never", true
	default:
		return "", "", false
	}
}

func encodeCodexDecision(decision spi.PermissionDecision, amendment json.RawMessage) any {
	switch decision.OptionID {
	case "allow_once", "accept":
		return "accept"
	case "allow_session", "acceptForSession":
		return "acceptForSession"
	case "allow_always":
		if len(amendment) > 0 {
			return amendment
		}
		return "acceptForSession"
	case "decline":
		return "decline"
	case "deny", "cancel":
		return "cancel"
	}
	switch decision.Scope {
	case nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE:
		return "accept"
	case nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION:
		return "acceptForSession"
	case nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE,
		nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_GLOBAL:
		if len(amendment) > 0 {
			return amendment
		}
		return "acceptForSession"
	default:
		return "cancel"
	}
}

func handleUpstreamRPCOutcome(key *nervv1.OpKey, wResp *holderv1.UpstreamWriteResponse, err error) *nervv1.OpResult {
	if wResp != nil && wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		if wResp.GetState() == holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN {
			return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, wResp.GetErrorMessage())
		}
		return shared.NewUnknownResult(key, wResp.GetErrorMessage())
	}
	if err != nil {
		return shared.NewUnknownResult(key, fmt.Sprintf("上行写入或等待回执异常: %v", err))
	}
	return nil
}

func formatRPCFailure(prefix string, err error, wResp *holderv1.UpstreamWriteResponse, rpcErr *rpcError) string {
	if rpcErr != nil {
		return fmt.Sprintf("%s: %s", prefix, rpcErr.Error())
	}
	if err != nil {
		return fmt.Sprintf("%s: %v", prefix, err)
	}
	if wResp != nil {
		return fmt.Sprintf("%s: holder 状态=%s (%s)", prefix, wResp.GetState().String(), wResp.GetErrorMessage())
	}
	return prefix
}

func renderDeliveryFrame(frame *nervv1.DeliveryFrame) string {
	return string(frame.GetPayload())
}

func subOpKey(key *nervv1.OpKey, suffix string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      key.GetIssuer(),
		SubjectId:   key.GetSubjectId(),
		TargetScope: key.GetTargetScope(),
		OpId:        key.GetOpId() + ":" + suffix,
	}
}

func sanitizePathSeg(s string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return r.Replace(s)
}

// InspectHolder 实现 spi.HolderInspector：返回 codex 受管 holder 版本、进程组、活跃子进程与状态目录。
func (d *Driver) InspectHolder(ctx context.Context, handle spi.Handle) (spi.HolderRuntimeInfo, error) {
	sess := d.getSession(handle.InstanceID)
	runEpoch := handle.RunEpoch
	if runEpoch == 0 && sess != nil {
		runEpoch = sess.runEpoch
	}
	if runEpoch == 0 {
		runEpoch = 1
	}
	stateDir := ""
	if d.stateRootDir != "" && handle.InstanceID != "" {
		stateDir = filepath.Join(d.stateRootDir, fmt.Sprintf("%s-%d", sanitizePathSeg(handle.InstanceID), runEpoch))
	}
	if sess == nil || sess.client == nil {
		return spi.HolderRuntimeInfo{StateDir: stateDir}, nil
	}
	return holder.InspectClient(ctx, sess.client, stateDir), nil
}

func cleanupFailedServer(srv *holder.Server) {
	if srv == nil {
		return
	}
	_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
	_ = srv.Close()
}

func cleanupFailedSession(sess *codexSession) {
	if sess.server == nil {
		holder.TerminateDetachedClient(sess.client)
		return
	}
	_ = sess.client.Close()
	cleanupFailedServer(sess.server)
}
