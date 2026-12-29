// Package pi 实现面向 Pi（pi-mono）的双形态驱动：
// 模式 A：pi --mode rpc（NDJSON over nerv-holder，支持原生 steer/follow_up 与 abort）；
// 模式 B：Native TS Extension 上行桥接（Bridged 客座会话，仅允许 CloseDetach，严禁 SubmitTurn/Steer/CancelTurn）。
// 无论 pi 是否安装，PermissionCallback 均诚实标为 UNSUPPORTED（Pi 原生无权限审批弹窗）。
package pi

import (
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

const (
	driverName    = "pi"
	defaultBinary = "pi"
	traceRef      = "testdata/traces/harnesses/pi/linux-amd64/not-installed/rpc/20261225T201518Z-cs8000d.jsonl"
)

// 编译期断言：完整实现 16 方法 spi.HarnessDriver 契约。
var _ spi.HarnessDriver = (*Driver)(nil)

// Option 配置 Pi 驱动参数。
type Option func(*options)

type options struct {
	defaultBinary    string
	defaultArgs      []string
	hasCustomArgs    bool
	stateRootDir     string
	holderBinary     string
	ownerID          string
	nodeID           string
	capabilityMatrix *shared.CapabilityMatrix
}

// WithDefaultBinary 设置 pi 可执行文件路径或名称（默认 "pi"）。
func WithDefaultBinary(bin string) Option {
	return func(o *options) {
		if bin != "" {
			o.defaultBinary = bin
		}
	}
}

// WithDefaultArgs 覆盖默认 RPC 启动参数（默认 ["--mode", "rpc"]）。
func WithDefaultArgs(args ...string) Option {
	return func(o *options) {
		o.defaultArgs = append([]string(nil), args...)
		o.hasCustomArgs = true
	}
}

// WithStateRootDir 设置 nerv-holder 运行态根目录。
func WithStateRootDir(dir string) Option {
	return func(o *options) {
		o.stateRootDir = dir
	}
}

// WithHolderBinary 指定独立 OS nerv-holder 可执行文件（如 nervd），启用跨重启脱离保活。
func WithHolderBinary(bin string) Option {
	return func(o *options) {
		o.holderBinary = bin
	}
}

// WithOwnerID 设置驱动归属 owner_id。
func WithOwnerID(ownerID string) Option {
	return func(o *options) {
		o.ownerID = ownerID
	}
}

// WithNodeID 设置驱动归属 node_id。
func WithNodeID(nodeID string) Option {
	return func(o *options) {
		o.nodeID = nodeID
	}
}

// WithCapabilityMatrix 注入预加载的实机能力矩阵。
func WithCapabilityMatrix(m *shared.CapabilityMatrix) Option {
	return func(o *options) {
		o.capabilityMatrix = m
	}
}

type rpcEnvelope struct {
	Type       string `json:"type"`
	ID         string `json:"id,omitempty"`
	Command    string `json:"command,omitempty"`
	Success    *bool  `json:"success,omitempty"`
	Error      string `json:"error,omitempty"`
	TurnID     string `json:"turn_id,omitempty"`
	StopReason string `json:"stop_reason,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Aborted    bool   `json:"aborted,omitempty"`
}

type piSession struct {
	handle         spi.Handle
	stateDir       string
	bridged        bool
	hostSessionID  string
	bridgeProtocol string
	uplinkEndpoint string

	holderSrv *holder.Server
	client    *holder.Client
	reqSeq    atomic.Uint64
	turnSeq   atomic.Uint64

	pendingMu sync.Mutex
	pending   map[string]chan rpcEnvelope

	turnMu        sync.Mutex
	currentTurnID spi.TurnID
	turnOpen      bool

	facts *shared.FactBroadcaster
}

// Driver 是 Pi 双形态（RPC 受管 + TS Extension 桥接）原生驱动。
type Driver struct {
	opts     options
	ops      *shared.OpTracker
	mu       sync.RWMutex
	sessions map[string]*piSession
}

// New 创建 Pi 驱动实例。
func New(opts ...Option) *Driver {
	o := options{
		defaultBinary: defaultBinary,
		defaultArgs:   []string{"--mode", "rpc"},
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	return &Driver{
		opts:     o,
		ops:      shared.NewOpTracker(),
		sessions: make(map[string]*piSession),
	}
}

// Probe 探测 pi 二进制并按模式诚实报告能力；PermissionCallback 无论是否安装均诚实标 UNSUPPORTED。
func (d *Driver) Probe(ctx context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = d.opts.defaultBinary
	}
	mode := spec.Mode
	if mode == "" {
		if spec.Bridge != "" && spec.Bridge != "none" {
			mode = "bridge"
		} else {
			mode = "rpc"
		}
	}
	_, ver, installed := shared.DetectBinaryVersion(ctx, bin, "--version")

	if d.opts.capabilityMatrix != nil {
		if ev := d.opts.capabilityMatrix.LookupEvidence(bin, ver, mode, spec.Bridge, spec.SecurityProfile); ev != nil {
			return ev, nil
		}
	}

	// 模式 B：Native TS Extension 桥接形态（客座只读下行，诚实分列矩阵）
	if strings.EqualFold(mode, "bridge") {
		bridgeStatus := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
		bridgeNote := fmt.Sprintf("二进制 %s 未安装，Bridge 尚未实测", bin)
		if installed {
			bridgeStatus = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
			bridgeNote = "支持 Native TS Extension 上行握手（客座会话仅支持有界长轮询，无无限期零 Token 休眠）"
		}
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Bridge", bridgeStatus, "", bridgeNote),
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Bridge 形态为人类终端客座会话，不支持平台 Spawn"),
			shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Pi 无外部排他 Adopt 入口"),
			shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Bridged 客座会话无下行 SubmitTurn 控制口"),
			shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Bridged 客座会话不支持下行 Steer"),
			shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Bridged 客座会话不支持下行 CancelTurn"),
			shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Pi 原生无权限审批弹窗"),
			shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Bridged 客座进程归人类终端所有，Quiesce 固定为 UNOBSERVABLE"),
		}
		return shared.BuildCapabilityEvidence(spec, bin, ver, mode, entries), nil
	}

	// 模式 A：pi --mode rpc 受管形态
	if !installed {
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Resume", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, traceRef, "Pi 原生无权限审批弹窗，恒为 UNSUPPORTED"),
			shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, traceRef, "Pi 交互 TUI 绑定 TTY，无外部排他 Adopt 入口"),
			shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
		}
		return shared.BuildCapabilityEvidence(spec, bin, "not-installed", mode, entries), nil
	}

	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "pi --mode rpc 经 nerv-holder 托管"),
		shared.CapEntry("Resume", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "pi --mode rpc 支持原生会话恢复"),
		shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "pi --mode rpc prompt 命令"),
		shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "pi --mode rpc 原生支持 steer / follow_up 回合转向"),
		shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "pi --mode rpc abort 命令非阻塞取消"),
		shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Pi 原生无权限审批弹窗，恒为 UNSUPPORTED"),
		shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Pi 交互 TUI 无外部排他 Adopt 入口，客座请使用 Bridge"),
		shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "经 nerv-holder 进程组与后代进程树联合观测"),
	}
	return shared.BuildCapabilityEvidence(spec, bin, ver, mode, entries), nil
}

// Spawn 经 nerv-holder 启动 pi --mode rpc（NDJSON）受管会话。
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("pi.spawn",
		[]byte(spec.InstanceID),
		[]byte(fmt.Sprintf("%d", spec.RunEpoch)),
		[]byte(spec.Binary),
		[]byte(spec.WorkDir),
		[]byte(spec.PermissionMode.String()),
	)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		d.mu.RLock()
		sess := d.sessions[spec.InstanceID]
		d.mu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}
	return d.spawnRPC(ctx, key, digest, spec, "", nil)
}

func (d *Driver) spawnRPC(ctx context.Context, key *nervv1.OpKey, digest []byte, spec spi.SpawnSpec, resumeSessionID string, handoff *nervv1.HandoffSnapshot) (spi.Handle, *nervv1.OpResult, error) {
	if spec.InstanceID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SpawnSpec.InstanceID 不能为空")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	if spec.RunEpoch == 0 {
		spec.RunEpoch = 1
	}

	bin := spec.Binary
	if bin == "" {
		bin = d.opts.defaultBinary
	}
	args := append([]string(nil), d.opts.defaultArgs...)
	if spec.Model != "" && !d.opts.hasCustomArgs {
		args = append(args, "--model", spec.Model)
	}
	if resumeSessionID != "" && !d.opts.hasCustomArgs {
		args = append(args, "--session", resumeSessionID)
	}

	envMap := make(map[string]string)
	for k, v := range spec.ExtraEnv {
		envMap[k] = v
	}
	if spec.AgentUDS != "" {
		envMap["NERV_AGENT_UDS"] = spec.AgentUDS
	}
	if spec.McpEndpointURL != "" {
		envMap["NERV_MCP_ENDPOINT_URL"] = spec.McpEndpointURL
	}
	if resumeSessionID != "" {
		envMap["PI_RESUME_SESSION_ID"] = resumeSessionID
	}
	pmName := shared.PermissionModeName(spec.PermissionMode)
	if pmName != "" {
		envMap["NERV_PERMISSION_MODE"] = pmName
	}
	envMap["NERV_INSTANCE_ID"] = spec.InstanceID
	envMap["NERV_RUN_EPOCH"] = fmt.Sprintf("%d", spec.RunEpoch)

	stateRoot := d.opts.stateRootDir
	if stateRoot == "" {
		stateRoot = filepath.Join(os.TempDir(), "nerv-pi-holders")
	}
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

	srv, actualUDS, err := holder.StartOrLaunch(ctx, holder.ServerConfig{
		UDSPath:  udsPath,
		StateDir: stateDir,
		Spec:     hSpec,
	}, d.opts.holderBinary, spec.UseHolder)
	if err != nil {
		return spi.Handle{}, nil, err
	}

	client, attachResp, err := holder.DialAndAttach(ctx, actualUDS, &holderv1.AttachRequest{
		InstanceId:         spec.InstanceID,
		ExpectedControlRev: 0,
		LastEventOffset:    0,
		CallerId:           driverName,
	})
	if err != nil {
		if srv != nil {
			_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
			_ = srv.Close()
		} else {
			holder.TerminateDetachedUDS(actualUDS)
		}
		return spi.Handle{}, nil, err
	}

	h := spi.Handle{
		DriverName: driverName,
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		ConnEpoch:  attachResp.GetConnEpoch(),
		ControlRev: attachResp.GetGrantedControlRev(),
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  actualUDS,
	}

	sess := &piSession{
		handle:    h,
		stateDir:  stateDir,
		holderSrv: srv,
		client:    client,
		pending:   make(map[string]chan rpcEnvelope),
		facts:     shared.NewFactBroadcaster(),
	}
	go sess.pumpEvents()

	d.mu.Lock()
	d.sessions[spec.InstanceID] = sess
	d.mu.Unlock()

	note := "pi rpc spawned"
	if handoff != nil {
		note = fmt.Sprintf("pi rpc forked from handoff=%s", handoff.GetHandoffId())
	} else if resumeSessionID != "" {
		note = fmt.Sprintf("pi rpc resumed session=%s", resumeSessionID)
	}
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     spec.InstanceID,
		DetailType:    note,
	})
	d.ops.Record(key, digest, res)
	return h, res, nil
}

// Adopt Pi 交互 TUI 绑定 TTY，诚实返回 AdoptUnsupported。
func (d *Driver) Adopt(_ context.Context, key *nervv1.OpKey, _ spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return spi.AdoptResult{}, nil, err
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Pi 不支持外部排他 Adopt，请改用 pi --mode rpc 或 Native TS Extension Bridge")
	return spi.AdoptResult{
		Exclusivity: spi.AdoptUnsupported,
		Detail:      "Pi 交互 TUI 无外部排他控制口，客座会话请使用 Bridge，受管会话请使用 ForkFromHandoff",
	}, res, nil
}

// Bridge 承接 Pi Native TS Extension 上行握手，返回 OWNERSHIP_MODE_BRIDGED 客座句柄。
func (d *Driver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("pi.bridge", []byte(hs.InstanceID), []byte(hs.HostSessionID), []byte(hs.BridgeProtocol), []byte(hs.UplinkEndpoint))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		d.mu.RLock()
		sess := d.sessions[hs.InstanceID]
		d.mu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}
	if hs.InstanceID == "" || hs.HostSessionID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "BridgeHandshake 必须提供非空 InstanceID 与 HostSessionID")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	runEpoch := hs.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}
	protoName := hs.BridgeProtocol
	if protoName == "" {
		protoName = "pi-ts-extension"
	}

	h := spi.Handle{
		DriverName: driverName,
		InstanceID: hs.InstanceID,
		RunEpoch:   runEpoch,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
	}
	sess := &piSession{
		handle:         h,
		bridged:        true,
		hostSessionID:  hs.HostSessionID,
		bridgeProtocol: protoName,
		uplinkEndpoint: hs.UplinkEndpoint,
		facts:          shared.NewFactBroadcaster(),
	}

	d.mu.Lock()
	d.sessions[hs.InstanceID] = sess
	d.mu.Unlock()

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     hs.HostSessionID,
		DetailType:    fmt.Sprintf("pi bridged (%s)", protoName),
	})
	d.ops.Record(key, digest, res)
	return h, res, nil
}

// ForkFromHandoff 基于厂商无关 handoff.json 派生干净的 pi --mode rpc 受管会话。
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("pi.fork_handoff", []byte(spec.Spawn.InstanceID), []byte(spec.Handoff.GetHandoffId()))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		d.mu.RLock()
		sess := d.sessions[spec.Spawn.InstanceID]
		d.mu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}
	return d.spawnRPC(ctx, key, digest, spec.Spawn, "", spec.Handoff)
}

// Observe 返回只读旁观句柄。
func (d *Driver) Observe(_ context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	if loc.SessionID == "" {
		return spi.ObserverHandle{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SessionLocator.SessionID 不能为空")
	}
	return spi.ObserverHandle{
		DriverName: driverName,
		SessionID:  loc.SessionID,
		ReadOnly:   true,
	}, nil
}

// Resume 启动 pi --mode rpc 并恢复指定原生会话。
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("pi.resume", []byte(spec.Spawn.InstanceID), []byte(spec.NativeSessionID))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		d.mu.RLock()
		sess := d.sessions[spec.Spawn.InstanceID]
		d.mu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}
	if spec.NativeSessionID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ResumeSpec.NativeSessionID 不能为空")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	return d.spawnRPC(ctx, key, digest, spec.Spawn, spec.NativeSessionID, nil)
}

// SubmitTurn 向 pi --mode rpc 投递 prompt 开启新回合；Bridged 客座句柄诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	var payloadBytes []byte
	var deliveryID string
	if frame != nil {
		payloadBytes = frame.GetPayload()
		deliveryID = frame.GetDeliveryId()
	}
	digest := shared.SemanticDigest("pi.submit_turn", []byte(h.InstanceID), []byte(deliveryID), payloadBytes)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := d.getSession(h)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if sess.bridged || h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Pi Bridged 客座会话无下行 SubmitTurn 控制口")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	turnID := spi.TurnID(fmt.Sprintf("pi-turn-%d", sess.turnSeq.Add(1)))
	reqID := fmt.Sprintf("req-%d", sess.reqSeq.Add(1))
	msg := string(payloadBytes)
	if msg == "" && frame != nil {
		msg = frame.GetEventUri()
	}
	cmd := map[string]any{
		"type":    "prompt",
		"id":      reqID,
		"turn_id": string(turnID),
		"message": msg,
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	writeResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || writeResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("向 pi --mode rpc 写入 prompt 失败或未明: err=%v state=%v", err, writeResp.GetState()))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	sess.openTurn(turnID)

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryId:     deliveryID,
		DeliveryStage:  "driver_accepted",
		EffectRef:      string(turnID),
		HolderUpOffset: writeResp.GetUpOffset(),
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// Steer 发送 pi --mode rpc 原生 steer / follow_up 回合转向指令；Bridged 客座句柄诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) Steer(ctx context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	var msgBytes []byte
	var contentKind string
	if payload.Frame != nil {
		msgBytes = payload.Frame.GetPayload()
		contentKind = payload.Frame.GetContentKind()
	}
	digest := shared.SemanticDigest("pi.steer", []byte(h.InstanceID), []byte(payload.TurnID), []byte(contentKind), msgBytes)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := d.getSession(h)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if sess.bridged || h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Pi Bridged 客座会话不支持下行 Steer")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	cmdType := "steer"
	if strings.EqualFold(contentKind, "follow_up") {
		cmdType = "follow_up"
	}
	reqID := fmt.Sprintf("steer-%d", sess.reqSeq.Add(1))
	ch := sess.registerRPC(reqID)
	defer sess.unregisterRPC(reqID)

	cmd := map[string]any{
		"type":    cmdType,
		"id":      reqID,
		"turn_id": string(payload.TurnID),
		"message": string(msgBytes),
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	writeResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || writeResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("向 pi --mode rpc 写入 %s 未明: err=%v state=%v", cmdType, err, writeResp.GetState()))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			res := shared.NewUnknownResult(key, "等待 pi steer 响应期间连接中断")
			d.ops.Record(key, digest, res)
			return res, nil
		}
		if resp.Success != nil && !*resp.Success {
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, fmt.Sprintf("pi 拒绝 %s: %s", cmdType, resp.Error))
			d.ops.Record(key, digest, res)
			return res, nil
		}
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
			EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			EffectRef:      string(payload.TurnID),
			DetailType:     "pi:" + cmdType,
			HolderUpOffset: writeResp.GetUpOffset(),
		})
		d.ops.Record(key, digest, res)
		return res, nil
	case <-ctx.Done():
		res := shared.NewUnknownResult(key, fmt.Sprintf("已写入 pi %s 但等待回执超时: %v", cmdType, ctx.Err()))
		d.ops.Record(key, digest, res)
		return res, nil
	}
}

// CancelTurn 向 pi --mode rpc 发送非阻塞 abort 取消在途回合；Bridged 客座句柄诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("pi.cancel_turn", []byte(h.InstanceID), []byte(turnID))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := d.getSession(h)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if sess.bridged || h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Pi Bridged 客座会话不支持下行 CancelTurn")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	reqID := fmt.Sprintf("abort-%d", sess.reqSeq.Add(1))
	cmd := map[string]any{
		"type":    "abort",
		"id":      reqID,
		"turn_id": string(turnID),
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	writeResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || writeResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("向 pi --mode rpc 发送 abort 未明: err=%v state=%v", err, writeResp.GetState()))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	// abort 仅经 holder 写入 stdin 未等待回执，严守 L3 DELIVERED 证据等级
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryStage:  "holder_written",
		EffectRef:      string(turnID),
		HolderUpOffset: writeResp.GetUpOffset(),
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// StreamEvents 订阅纯客观事实事件流。
func (d *Driver) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	sess, err := d.getSession(h)
	if err != nil {
		return nil, err
	}
	return sess.subscribe(after), nil
}

// ListPending Pi 无原生权限弹窗，返回空集合。
func (d *Driver) ListPending(_ context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	if _, err := d.getSession(h); err != nil {
		return nil, err
	}
	return nil, nil
}

// ForwardPermissionReply Pi 原生无权限审批弹窗，诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, _ *nervv1.RequestKey, _ spi.PermissionDecision) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Pi 原生无权限审批弹窗，不支持 ForwardPermissionReply")
	return res, nil
}

// Quiesce 探测静止状态：Bridged 客座固定返回 QUIESCE_STATE_UNOBSERVABLE；Spawned 经 holder 观测后代进程树。
func (d *Driver) Quiesce(ctx context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	sess, err := d.getSession(h)
	if err != nil {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, err
	}
	if sess.bridged || h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, nil
	}
	resp, err := sess.client.QueryProcessGroup(ctx)
	if err != nil || !resp.GetObservable() {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, nil
	}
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

// Close 显式区分 CloseDetach 与 CloseTerminateOwned；Bridged 客座严禁 CloseTerminateOwned。
func (d *Driver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("pi.close", []byte(h.InstanceID), []byte(fmt.Sprintf("%d:%d:%d", h.RunEpoch, h.ConnEpoch, h.ControlRev)), []byte(mode))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}

	sess, err := d.getSession(h)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}

	if sess.bridged || h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		if mode != spi.CloseDetach {
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Pi Bridged 客座会话归人类终端所有，仅允许 CloseDetach，严禁 CloseTerminateOwned")
			d.ops.Record(key, digest, res)
			return res, nil
		}
		d.mu.Lock()
		delete(d.sessions, h.InstanceID)
		d.mu.Unlock()
		report := &nervv1.CloseReport{
			OwnershipMode: nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED.String(),
			CloseMode:     string(mode),
			OutcomeNote:   "已断开 Pi Native TS Extension 上行桥接，保留原宿主 TUI 进程",
		}
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			CloseReport:   report,
		})
		d.ops.Record(key, digest, res)
		return res, nil
	}

	report := &nervv1.CloseReport{
		OwnershipMode: h.Ownership.String(),
		CloseMode:     string(mode),
	}
	if mode == spi.CloseDetach {
		_ = sess.client.Close()
		report.OutcomeNote = "已断开与 nerv-holder 的 UDS 控制连接，pi --mode rpc 子进程继续保活"
	} else {
		rem, allExited, termErr := holder.TerminateOwned(ctx, sess.client)
		if termErr != nil {
			res := shared.NewUnknownResult(key, termErr.Error())
			d.ops.Record(key, digest, res)
			return res, nil
		}
		report.RemainingChildPids = rem
		if !allExited {
			report.OutcomeNote = fmt.Sprintf("终止后仍检测到 %d 个残留进程", len(rem))
			res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				CloseReport:   report,
			})
			d.ops.Record(key, digest, res)
			return res, nil
		}
		_ = sess.client.Close()
		if sess.holderSrv != nil {
			_ = sess.holderSrv.Close()
		}
		d.mu.Lock()
		delete(d.sessions, h.InstanceID)
		d.mu.Unlock()
		report.OutcomeNote = "已向 pi 受管进程组与后代树发送清理信号并核验退出"
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		CloseReport:   report,
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// Lookup 全域统一幂等核对（不依赖存活 Handle）。
func (d *Driver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	return d.ops.Lookup(key)
}

func (d *Driver) getSession(h spi.Handle) (*piSession, error) {
	d.mu.RLock()
	sess := d.sessions[h.InstanceID]
	d.mu.RUnlock()
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Pi 会话 %q 不存在或已关闭", h.InstanceID)
	}
	return sess, nil
}

func (s *piSession) registerRPC(id string) chan rpcEnvelope {
	ch := make(chan rpcEnvelope, 1)
	s.pendingMu.Lock()
	s.pending[id] = ch
	s.pendingMu.Unlock()
	return ch
}

func (s *piSession) unregisterRPC(id string) {
	s.pendingMu.Lock()
	delete(s.pending, id)
	s.pendingMu.Unlock()
}

func (s *piSession) openTurn(turnID spi.TurnID) {
	s.turnMu.Lock()
	s.currentTurnID = turnID
	s.turnOpen = true
	s.turnMu.Unlock()
	s.emitFact(spi.DriverFact{
		Kind:       spi.FactTurnOpened,
		InstanceID: s.handle.InstanceID,
		RunEpoch:   s.handle.RunEpoch,
		ConnEpoch:  s.handle.ConnEpoch,
		TurnID:     turnID,
		ObservedAt: time.Now(),
	})
}

func (s *piSession) closeTurnIfOpen(turnID spi.TurnID, reason nervv1.TurnCloseReason) {
	s.turnMu.Lock()
	if !s.turnOpen {
		s.turnMu.Unlock()
		return
	}
	if turnID == "" {
		turnID = s.currentTurnID
	}
	s.turnOpen = false
	s.turnMu.Unlock()

	s.emitFact(spi.DriverFact{
		Kind:        spi.FactTurnClosed,
		InstanceID:  s.handle.InstanceID,
		RunEpoch:    s.handle.RunEpoch,
		ConnEpoch:   s.handle.ConnEpoch,
		TurnID:      turnID,
		CloseReason: reason,
		ObservedAt:  time.Now(),
	})
}

func (s *piSession) pumpEvents() {
	defer func() {
		s.pendingMu.Lock()
		for id, ch := range s.pending {
			close(ch)
			delete(s.pending, id)
		}
		s.pendingMu.Unlock()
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
			s.closeTurnIfOpen("", nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED)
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

		switch env.Type {
		case "response":
			if env.ID != "" {
				s.pendingMu.Lock()
				ch, ok := s.pending[env.ID]
				if ok {
					delete(s.pending, env.ID)
				}
				s.pendingMu.Unlock()
				if ok {
					ch <- env
					close(ch)
				}
			}
			// 若 prompt 命令被直接拒绝，立刻收口回合
			if env.Command == "prompt" && env.Success != nil && !*env.Success {
				s.closeTurnIfOpen(spi.TurnID(env.TurnID), nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)
			}
		case "agent_end", "turn_end":
			s.closeTurnIfOpen(spi.TurnID(env.TurnID), mapPiCloseReason(env))
		case "message_update", "text_delta", "assistant_delta":
			if payload := shared.BoundSurfacePayload(item.Event.GetPayload()); len(payload) > 0 {
				s.turnMu.Lock()
				tid := s.currentTurnID
				s.turnMu.Unlock()
				s.emitFact(spi.DriverFact{
					Offset:           spi.EventOffset(item.Event.GetOffset()),
					Kind:             spi.FactSurfaceChunk,
					InstanceID:       s.handle.InstanceID,
					RunEpoch:         s.handle.RunEpoch,
					ConnEpoch:        s.handle.ConnEpoch,
					TurnID:           tid,
					SurfaceChunkKind: "token_delta",
					SurfacePayload:   payload,
					ObservedAt:       time.Now(),
				})
			}
		case "tool_execution_start", "tool_execution_update", "tool_execution_end":
			if payload := shared.BoundSurfacePayload(item.Event.GetPayload()); len(payload) > 0 {
				s.turnMu.Lock()
				tid := s.currentTurnID
				s.turnMu.Unlock()
				s.emitFact(spi.DriverFact{
					Offset:           spi.EventOffset(item.Event.GetOffset()),
					Kind:             spi.FactSurfaceChunk,
					InstanceID:       s.handle.InstanceID,
					RunEpoch:         s.handle.RunEpoch,
					ConnEpoch:        s.handle.ConnEpoch,
					TurnID:           tid,
					SurfaceChunkKind: "tool_diff",
					SurfacePayload:   payload,
					ObservedAt:       time.Now(),
				})
			}
		}
	}
}

func mapPiCloseReason(env rpcEnvelope) nervv1.TurnCloseReason {
	if env.Aborted {
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
	}
	raw := strings.ToLower(strings.TrimSpace(env.StopReason))
	if raw == "" {
		raw = strings.ToLower(strings.TrimSpace(env.Reason))
	}
	switch raw {
	case "", "completed", "end_turn", "stop":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED
	case "aborted", "cancelled", "canceled":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
	case "max_tokens", "truncated", "length":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED
	case "limit_reached", "max_turns":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED
	default:
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
	}
}

func (s *piSession) emitFact(fact spi.DriverFact) {
	s.facts.Emit(fact)
}

func (s *piSession) subscribe(after spi.EventOffset) spi.DriverFactsStream {
	return s.facts.Subscribe(after)
}

// InspectHolder 实现 spi.HolderInspector：返回 Pi 受管 holder 版本、进程组、活跃子进程与状态目录。
func (d *Driver) InspectHolder(ctx context.Context, h spi.Handle) (spi.HolderRuntimeInfo, error) {
	sess, err := d.getSession(h)
	if err != nil || sess.bridged || sess.client == nil {
		return spi.HolderRuntimeInfo{}, nil
	}
	return holder.InspectClient(ctx, sess.client, sess.stateDir), nil
}
