package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

const (
	// DriverName 为 claude 驱动注册名。
	DriverName = "claude"
	// DefaultMode 为 claude 实测受支持的无头协议模式。
	DefaultMode = "stream-json"
)

var (
	_ spi.HarnessDriver    = (*Driver)(nil)
	_ spi.HolderReattacher = (*Driver)(nil)
	_ spi.HolderCleaner    = (*Driver)(nil)
	_ spi.HolderInspector  = (*Driver)(nil)
)

type claudeReattachMeta struct {
	SessionID     string `json:"session_id"`
	MCPConfigPath string `json:"mcp_config_path,omitempty"`
	HandoffID     string `json:"handoff_id,omitempty"`
}

// Option 配置 Claude Driver。
type Option func(*Driver)

// WithStateRootDir 指定 holder 状态、临时 mcp-config.json 与 UDS 根目录。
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

// WithBinary 指定默认 claude 可执行文件路径（默认 "claude"）。
func WithBinary(bin string) Option {
	return func(d *Driver) {
		if bin != "" {
			d.binary = bin
		}
	}
}

// Driver 实现基于 claude -p stream-json + nerv-holder 的 16 方法 HarnessDriver。
type Driver struct {
	binary       string
	stateRootDir string
	holderBinary string
	matrix       *shared.CapabilityMatrix
	ownerID      string
	nodeID       string

	tracker *shared.OpTracker

	mu       sync.RWMutex
	sessions map[string]*claudeSession
	knownUDS map[string]string
}

// New 构造 Claude HarnessDriver 实例。
func New(opts ...Option) *Driver {
	d := &Driver{
		binary:       DriverName,
		stateRootDir: filepath.Join(os.TempDir(), "nerv-claude-driver"),
		ownerID:      "owner-local",
		nodeID:       "node-local",
		tracker:      shared.NewOpTracker(),
		sessions:     make(map[string]*claudeSession),
		knownUDS:     make(map[string]string),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

// Probe 按五元组探测 claude 能力，诚实声明 Steer=UNSUPPORTED、Adopt=UNSUPPORTED、PermissionCallback=VERIFIED。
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

	permStatus := nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	if !modeOK {
		permStatus = nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
	}

	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", supportedIfReady, "", "claude -p stream-json + --verbose + --permission-prompt-tool stdio 受管进程组派生"),
		shared.CapEntry("Resume", supportedIfReady, "", "支持 --resume <session_id> 恢复原生会话"),
		shared.CapEntry("ForkFromHandoff", supportedIfReady, "", "同源会话支持 --resume + --fork-session，跨源起干净会话"),
		shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "无公开热接管接口，第三方原位热升迁已证伪"),
		shared.CapEntry("Bridge", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "stream-json 模式不支持宿主进程内 Bridge 握手"),
		shared.CapEntry("SubmitTurn", supportedIfReady, "", "支持 user 帧并按 result.subtype 区分 success/error_max_turns/error_during_execution"),
		shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "无法抢占正在执行的工具（PARTIAL），诚实声明不支持原生 Steer"),
		shared.CapEntry("NativeSteer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "无法抢占正在执行的工具"),
		shared.CapEntry("CancelTurn", supportedIfReady, "", "支持非阻塞 control_request(interrupt)"),
		shared.CapEntry("PermissionCallback", permStatus, "", "支持 --permission-prompt-tool stdio 触发 can_use_tool 结构化回调，区分 allow_once / allow_always(destination=session) / deny"),
		shared.CapEntry("ListPending", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "control_request(list_pending) 返回 unsupported_request，仅追踪当前连接内存待决请求"),
	}
	return shared.BuildCapabilityEvidence(spec, DriverName, version, DefaultMode, entries), nil
}

// Spawn 启动受管 claude stream-json 会话，等待 system/init（或按需发首条握手）。
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("claude.spawn",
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
	return d.startSession(ctx, key, digest, spec, "", false, nil)
}

// Resume 经 --resume <NativeSessionID> 恢复既有 Claude 会话。
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("claude.resume",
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
	return d.startSession(ctx, key, digest, spec.Spawn, spec.NativeSessionID, false, nil)
}

// ForkFromHandoff 若指定同源 Claude session 则使用 --resume + --fork-session，否则新起干净会话。
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	handoffID := ""
	resumeSource := ""
	forkSession := false
	if spec.Handoff != nil {
		handoffID = spec.Handoff.GetHandoffId()
		if strings.EqualFold(spec.Handoff.GetHarness(), DriverName) && strings.TrimSpace(spec.Handoff.GetSourceAgentId()) != "" {
			resumeSource = strings.TrimSpace(spec.Handoff.GetSourceAgentId())
			forkSession = true
		}
	}
	digest := shared.SemanticDigest("claude.fork_handoff",
		[]byte(spec.Spawn.InstanceID),
		[]byte(handoffID),
		[]byte(resumeSource),
		[]byte(spec.Spawn.Model),
		[]byte(spec.Spawn.PermissionMode.String()),
		[]byte(spec.Spawn.Effort),
	)
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return d.handleForExisting(spec.Spawn.InstanceID), existing, nil
	}
	return d.startSession(ctx, key, digest, spec.Spawn, resumeSource, forkSession, spec.Handoff)
}

func (d *Driver) startSession(ctx context.Context, key *nervv1.OpKey, digest []byte, spec spi.SpawnSpec, resumeID string, forkSession bool, handoff *nervv1.HandoffSnapshot) (spi.Handle, *nervv1.OpResult, error) {
	if strings.TrimSpace(spec.InstanceID) == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SpawnSpec.InstanceID 不能为空")
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	runEpoch := spec.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}

	stateDir := filepath.Join(d.stateRootDir, fmt.Sprintf("%s-%d", sanitizePathSeg(spec.InstanceID), runEpoch))
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, fmt.Sprintf("创建会话状态目录失败: %v", err))
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, err
	}

	// 单次 MCP 配置透传：仅写入本次会话临时目录，绝不修改 ~/.claude.json 或 ~/.claude/settings.json
	var mcpConfigPath string
	if spec.McpEndpointURL != "" {
		mcpConfigPath = filepath.Join(stateDir, "mcp-config.json")
		cfgBytes, err := json.Marshal(map[string]any{
			"mcpServers": map[string]any{
				"nerv": map[string]any{
					"type": "http",
					"url":  spec.McpEndpointURL,
				},
			},
		})
		if err != nil {
			return spi.Handle{}, nil, fmt.Errorf("编码临时 mcp-config.json 失败: %w", err)
		}
		if err := os.WriteFile(mcpConfigPath, cfgBytes, 0o600); err != nil {
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, fmt.Sprintf("写入临时 mcp-config.json 失败: %v", err))
			d.tracker.Record(key, digest, res)
			return spi.Handle{}, res, err
		}
	}

	holderSpec := buildHolderSpawnSpec(spec, runEpoch, mcpConfigPath, resumeID, forkSession)
	udsPath := holder.HolderUDSPath(stateDir)

	srv, actualUDS, err := holder.StartOrLaunch(ctx, holder.ServerConfig{
		UDSPath:  udsPath,
		StateDir: stateDir,
		Spec:     holderSpec,
	}, d.holderBinary, spec.UseHolder)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, fmt.Sprintf("启动 claude holder 失败: %v", err))
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, err
	}

	cli, _, err := holder.DialAndAttach(ctx, actualUDS, &holderv1.AttachRequest{
		InstanceId:         spec.InstanceID,
		ExpectedControlRev: 0,
		LastEventOffset:    0,
		CallerId:           "driver-claude",
	})
	if err != nil {
		if srv != nil {
			cleanupFailedServer(srv)
		} else {
			holder.TerminateDetachedUDS(actualUDS)
		}
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, fmt.Sprintf("附着 claude holder 失败: %v", err))
		d.tracker.Record(key, digest, res)
		return spi.Handle{}, res, err
	}

	sess := newClaudeSession(d.ownerID, d.nodeID, spec.InstanceID, runEpoch, mcpConfigPath, actualUDS, srv, cli)
	sessionID, err := sess.waitInit(ctx, key)
	if err != nil {
		cleanupFailedSession(sess)
		code := nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED
		if resumeID != "" {
			code = nervv1.ErrorCode_ERROR_CODE_NOT_FOUND
		}
		res := shared.NewRejectedResult(key, code, fmt.Sprintf("等待 claude system/init 失败: %v", err))
		d.tracker.Record(key, digest, res)
		if resumeID != "" {
			return spi.Handle{}, res, nil
		}
		return spi.Handle{}, res, err
	}

	ev := &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     sessionID,
	}
	if handoff != nil {
		sess.handoffID = handoff.GetHandoffId()
		ev.DetailType = "handoff_spawn"
		meta, _ := json.Marshal(map[string]any{
			"handoff_id":      handoff.GetHandoffId(),
			"source_agent_id": handoff.GetSourceAgentId(),
			"fork_session":    forkSession,
		})
		ev.DetailBytes = meta
	}

	d.saveReattachMeta(spec.InstanceID, runEpoch, claudeReattachMeta{
		SessionID:     sessionID,
		MCPConfigPath: mcpConfigPath,
		HandoffID:     sess.handoffID,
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

// Adopt 诚实声明 claude 不支持对外部活跃 TUI 会话热纳管。
func (d *Driver) Adopt(_ context.Context, key *nervv1.OpKey, endpoint spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("claude.adopt", []byte(endpoint.Address), []byte(endpoint.SessionID))
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.AdoptResult{}, nil, err
	} else if found {
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: existing.GetReason()}, existing, nil
	}
	reason := "claude 无公开热接管协议（私有 cc-sock 已证伪），不支持外部会话热纳管，请改用 ForkFromHandoff"
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, reason)
	d.tracker.Record(key, digest, res)
	return spi.AdoptResult{
		Exclusivity: spi.AdoptUnsupported,
		Detail:      reason,
	}, res, nil
}

// Bridge 诚实声明 claude 驱动不支持宿主进程内扩展上行桥握手。
func (d *Driver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("claude.bridge", []byte(hs.InstanceID), []byte(hs.HostSessionID))
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return spi.Handle{}, existing, nil
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "claude 驱动不支持宿主进程内 Bridge 握手")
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

// SubmitTurn 向 claude stdin 写入 user 消息并发射 FactTurnOpened。
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if frame == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DeliveryFrame 不能为空")
	}
	digest := shared.SemanticDigest("claude.submit_turn", []byte(h.InstanceID), []byte(frame.GetDeliveryId()), frame.GetPayload())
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

	turnID := spi.TurnID(fmt.Sprintf("turn-%d", sess.turnSeq.Add(1)))
	msgBytes, err := json.Marshal(map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": string(frame.GetPayload()),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("编码 claude user 帧失败: %w", err)
	}
	msgBytes = append(msgBytes, '\n')

	sess.stateMu.Lock()
	sess.activeTurnID = turnID
	sess.cancelRequested = false
	sess.turnStreamedText = false
	sess.turnEmittedText = false
	sess.stateMu.Unlock()

	wResp, err := sess.client.WriteUpstream(ctx, key, msgBytes)
	if res := handleUpstreamOutcome(key, wResp, err); res != nil {
		sess.stateMu.Lock()
		if sess.activeTurnID == turnID {
			sess.activeTurnID = ""
		}
		sess.stateMu.Unlock()
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	sess.emitFact(spi.DriverFact{
		Offset:     sess.nextOffset(0),
		Kind:       spi.FactTurnOpened,
		InstanceID: sess.instanceID,
		RunEpoch:   sess.runEpoch,
		ConnEpoch:  sess.connEpoch,
		TurnID:     turnID,
		ObservedAt: time.Now(),
	})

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

// Steer 诚实返回 REJECTED(UNSUPPORTED_FEATURE)（实测 claude stream-json 无法抢占运行中工具）。
func (d *Driver) Steer(_ context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("claude.steer", []byte(h.InstanceID), []byte(payload.TurnID))
	if existing, found, err := d.tracker.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "claude stream-json 无法抢占正在执行的工具，不支持原生 Steer")
	d.tracker.Record(key, digest, res)
	return res, nil
}

// CancelTurn 非阻塞写入 control_request(interrupt) 取消当前在途回合。
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("claude.cancel_turn", []byte(h.InstanceID), []byte(turnID))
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

	sess.stateMu.Lock()
	sess.cancelRequested = true
	sess.stateMu.Unlock()

	resp, wResp, err := sess.sendControlRequest(ctx, key, "interrupt")
	if res := handleUpstreamOutcome(key, wResp, err); res != nil {
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	if resp.Subtype != "success" {
		msg := resp.Error
		if msg == "" {
			msg = fmt.Sprintf("interrupt 控制请求被拒绝 (subtype=%s)", resp.Subtype)
		}
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, msg)
		d.tracker.Record(key, digest, res)
		return res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:      string(turnID),
		HolderUpOffset: wResp.GetUpOffset(),
	})
	d.tracker.Record(key, digest, res)
	return res, nil
}

// StreamEvents 订阅纯客观事实事件流（绝不发射 IDLE，透传 FactGap 与 FactProcExited）。
func (d *Driver) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	sess := d.getSession(h.InstanceID)
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到实例 %s 对应的活跃 claude 会话", h.InstanceID)
	}
	return sess.subscribe(after), nil
}

// ListPending 返回当前连接内存追踪的全部未决 can_use_tool 权限请求。
func (d *Driver) ListPending(_ context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	sess := d.getSession(h.InstanceID)
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到实例 %s 对应的活跃 claude 会话", h.InstanceID)
	}
	return sess.listPending(), nil
}

// ForwardPermissionReply 严格校验 10 元组 RequestKey 后写回 control_response，区分 allow_once / allow_always(destination=session) / deny。
func (d *Driver) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	digest := shared.PermissionReplyDigest("claude.perm_reply", reqKey, decision)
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
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("未找到实例 %s 对应的活跃 claude 会话", reqKey.GetInstanceId()))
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

	innerResp := buildClaudePermissionDecision(pending, decision)
	replyBytes, err := json.Marshal(map[string]any{
		"type": "control_response",
		"response": map[string]any{
			"subtype":    "success",
			"request_id": pending.requestID,
			"response":   innerResp,
		},
	})
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, fmt.Sprintf("编码 control_response 失败: %v", err))
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	replyBytes = append(replyBytes, '\n')

	wResp, err := sess.client.WriteUpstream(ctx, key, replyBytes)
	if err != nil {
		res := shared.NewUnknownResult(key, fmt.Sprintf("写回权限 control_response 失败，结果未明: %v", err))
		d.tracker.Record(key, digest, res)
		return res, nil
	}
	switch wResp.GetState() {
	case holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN:
		sess.stateMu.Lock()
		delete(sess.pending, reqKey.GetNativeRequestId())
		sess.stateMu.Unlock()
		// Claude control_response 无原生二次回执，严守 holder L3 DELIVERED 证据等级，绝不擅自升格 L4 EFFECT_CONFIRMED
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
			EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			DeliveryStage:  "holder_written",
			EffectRef:      reqKey.GetNativeRequestId(),
			HolderUpOffset: wResp.GetUpOffset(),
		})
		d.tracker.Record(key, digest, res)
		return res, nil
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
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到实例 %s 对应的活跃 claude 会话", h.InstanceID)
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

// Close 按 CloseMode 执行 Detach 或 TerminateOwned（SIGTERM -> SIGKILL）并产出 CloseReport。
func (d *Driver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("claude.close", []byte(h.InstanceID), []byte(fmt.Sprintf("%d:%d:%d", h.RunEpoch, h.ConnEpoch, h.ControlRev)), []byte(mode))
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

// Lookup 不依赖存活 Handle，经 shared.OpTracker 与 holder 上行写日志双向查账。
func (d *Driver) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	res, err := d.tracker.Lookup(key)
	if err != nil {
		return nil, err
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return res, nil
	}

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

// Reattach 实现 spi.HolderReattacher：重连存活的 claude holder.sock、恢复内存会话并从 lastOffset 续读事件环。
func (d *Driver) Reattach(ctx context.Context, handle spi.Handle, lastOffset spi.EventOffset) error {
	runEpoch := handle.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}
	cli, _, err := holder.ReattachLive(ctx, handle.HolderUDS, handle.InstanceID, handle.ControlRev, uint64(lastOffset), "driver-claude")
	if err != nil {
		return err
	}
	meta, err := d.loadReattachMeta(handle.InstanceID, runEpoch)
	if err != nil || strings.TrimSpace(meta.SessionID) == "" {
		// 已连上存活 SPAWNED holder 但缺少有效 session_id：必须先主动终止旧进程组再断开，绝不遗留孤儿。
		retErr := holder.AbandonLiveReattachMetaMissing(ctx, cli, handle.Ownership,
			fmt.Sprintf("缺少持久化 claude session_id，无法重附着实例 %s", handle.InstanceID), err)
		if handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
			_ = os.Remove(d.reattachMetaPath(handle.InstanceID, runEpoch))
		}
		return retErr
	}
	udsPath := cli.UDSPath()
	sess := newClaudeSessionFrom(d.ownerID, d.nodeID, handle.InstanceID, runEpoch, meta.MCPConfigPath, udsPath, nil, cli, lastOffset)
	sess.handoffID = meta.HandoffID
	sess.resolveInit(initOutcome{sessionID: strings.TrimSpace(meta.SessionID)})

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

// InspectHolder 实现 spi.HolderInspector：返回 claude 受管 holder 版本、进程组、活跃子进程与状态目录。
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

func (d *Driver) reattachMetaPath(instanceID string, runEpoch uint64) string {
	if runEpoch == 0 {
		runEpoch = 1
	}
	return filepath.Join(d.stateRootDir, fmt.Sprintf("reattach-%s-%d.json", sanitizePathSeg(instanceID), runEpoch))
}

func (d *Driver) saveReattachMeta(instanceID string, runEpoch uint64, meta claudeReattachMeta) {
	if d.stateRootDir == "" {
		return
	}
	_ = os.MkdirAll(d.stateRootDir, 0o700)
	if raw, err := json.Marshal(meta); err == nil {
		_ = os.WriteFile(d.reattachMetaPath(instanceID, runEpoch), raw, 0o600)
	}
}

func (d *Driver) loadReattachMeta(instanceID string, runEpoch uint64) (claudeReattachMeta, error) {
	raw, err := os.ReadFile(d.reattachMetaPath(instanceID, runEpoch))
	if err != nil {
		return claudeReattachMeta{}, err
	}
	var meta claudeReattachMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return claudeReattachMeta{}, err
	}
	return meta, nil
}

func (d *Driver) getSession(instanceID string) *claudeSession {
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

func (d *Driver) lookupSessionForHandle(key *nervv1.OpKey, h spi.Handle) (*claudeSession, *nervv1.OpResult) {
	sess := d.getSession(h.InstanceID)
	if sess == nil {
		return nil, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("未找到实例 %s 对应的活跃 claude 会话", h.InstanceID))
	}
	if h.ConnEpoch != 0 && h.ConnEpoch != sess.connEpoch {
		return nil, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			fmt.Sprintf("Handle.ConnEpoch 不匹配: want=%d got=%d", sess.connEpoch, h.ConnEpoch))
	}
	return sess, nil
}

func buildHolderSpawnSpec(spec spi.SpawnSpec, runEpoch uint64, mcpConfigPath, resumeID string, forkSession bool) *holderv1.HolderSpawnSpec {
	bin := spec.Binary
	if bin == "" && spec.HolderSpec != nil {
		bin = spec.HolderSpec.GetCommand()
	}
	if bin == "" {
		bin = DriverName
	}

	var args []string
	if spec.HolderSpec != nil && len(spec.HolderSpec.GetArgs()) > 0 {
		args = append(args, spec.HolderSpec.GetArgs()...)
	}
	args = append(args,
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--permission-prompt-tool", "stdio",
	)
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if effort := strings.TrimSpace(spec.Effort); effort != "" {
		args = append(args, "--effort", effort)
	}
	switch spec.PermissionMode {
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY:
		// 严禁使用 --permission-mode plan（会诱导 Claude 写入宿主 ~/.claude/plans/ 并误以为不能调 mcp__nerv__post）；
		// 改用 default + --permission-prompt-tool stdio 回调硬拦截，同时原生禁用写工具与计划退出工具。
		args = append(args, "--permission-mode", "default", "--disallowed-tools=Edit,Write,NotebookEdit,ExitPlanMode")
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK:
		// 默认经 --permission-prompt-tool stdio 逐项询问，不追加模式参数以兼容全版本
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE:
		args = append(args, "--permission-mode", "acceptEdits")
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO:
		args = append(args, "--dangerously-skip-permissions")
	}
	if mcpConfigPath != "" {
		args = append(args, "--mcp-config", mcpConfigPath, "--strict-mcp-config")
	}
	if resumeID != "" {
		args = append(args, "--resume", resumeID)
		if forkSession {
			args = append(args, "--fork-session")
		}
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

	workDir := spec.WorkDir
	if workDir == "" && spec.HolderSpec != nil {
		workDir = spec.HolderSpec.GetWorkDir()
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

func buildClaudePermissionDecision(pending *pendingPermission, decision spi.PermissionDecision) map[string]any {
	isDeny := decision.OptionID == "deny" || decision.Scope == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY
	if isDeny {
		msg := decision.Reason
		if msg == "" {
			msg = "已由策略裁决拒绝本次工具调用"
		}
		return map[string]any{
			"behavior":  "deny",
			"message":   msg,
			"interrupt": false,
		}
	}

	out := map[string]any{
		"behavior":     "allow",
		"updatedInput": pending.rawInput,
	}
	if decision.AnswerText != "" {
		out["answer"] = decision.AnswerText
		// 对 AskUserQuestion 自由文本提问将回答注入 updatedInput.answers
		if strings.EqualFold(pending.toolName, "AskUserQuestion") {
			merged := map[string]any{}
			_ = json.Unmarshal(pending.rawInput, &merged)
			merged["answers"] = map[string]string{"answer": decision.AnswerText}
			if b, err := json.Marshal(merged); err == nil {
				out["updatedInput"] = json.RawMessage(b)
			}
		}
	}

	isSessionAlways := decision.OptionID == "allow_always" ||
		decision.Scope == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION ||
		decision.Scope == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE ||
		decision.Scope == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_GLOBAL
	if isSessionAlways {
		// 严格限定 destination="session"，零落盘污染 ~/.claude/settings.json
		var perms []map[string]any
		if len(pending.suggestions) > 0 {
			for _, s := range pending.suggestions {
				cp := make(map[string]any, len(s))
				for k, v := range s {
					cp[k] = v
				}
				cp["destination"] = "session"
				perms = append(perms, cp)
			}
		} else {
			perms = []map[string]any{
				{
					"type":        "addRules",
					"rules":       []map[string]string{{"toolName": pending.toolName}},
					"behavior":    "allow",
					"destination": "session",
				},
			}
		}
		out["updatedPermissions"] = perms
	}
	return out
}

func handleUpstreamOutcome(key *nervv1.OpKey, wResp *holderv1.UpstreamWriteResponse, err error) *nervv1.OpResult {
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

func cleanupFailedServer(srv *holder.Server) {
	if srv == nil {
		return
	}
	_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
	_ = srv.Close()
}

func cleanupFailedSession(sess *claudeSession) {
	if sess.server == nil {
		holder.TerminateDetachedClient(sess.client)
		return
	}
	_ = sess.client.Close()
	cleanupFailedServer(sess.server)
}
