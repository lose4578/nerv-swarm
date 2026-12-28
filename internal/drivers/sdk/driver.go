package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

var (
	_ spi.HarnessDriver    = (*Driver)(nil)
	_ spi.HolderReattacher = (*Driver)(nil)
	_ spi.HolderCleaner    = (*Driver)(nil)
	_ spi.HolderInspector  = (*Driver)(nil)
)

type sdkReattachMeta struct {
	NativeSessionID string `json:"native_session_id"`
	StateDir        string `json:"state_dir,omitempty"`
}

// Option 配置 sdk.Driver 实例。
type Option func(*Driver)

// WithStateRootDir 指定 nerv-holder 状态与 UDS 根目录。
func WithStateRootDir(dir string) Option {
	return func(d *Driver) { d.stateRootDir = dir }
}

// WithHolderBinary 指定用于派生独立 OS 保活 nerv-holder 进程的 nervd 二进制路径。
func WithHolderBinary(bin string) Option {
	return func(d *Driver) { d.holderBinary = bin }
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

// WithDefaultCommand 指定默认拉起的 SDK Worker 二进制与启动参数（测试/E2E 靶机可直接注入）。
func WithDefaultCommand(binary string, args ...string) Option {
	return func(d *Driver) {
		d.defaultBinary = binary
		d.defaultArgs = append([]string(nil), args...)
	}
}

// WithNativeSteer 控制是否启用原生 Steer 能力（默认 true；关闭时 Steer 诚实返回 UNSUPPORTED_FEATURE）。
func WithNativeSteer(enabled bool) Option {
	return func(d *Driver) { d.nativeSteer = enabled }
}

type sdkSession struct {
	handle          spi.Handle
	nativeSessionID string
	stateDir        string
	holderSrv       *holder.Server
	client          *holder.Client
	turnSeq         atomic.Uint64
	reqGen          atomic.Uint64

	readyCh chan string
	doneCh  chan struct{}

	ackMu         sync.Mutex
	permAckWaiter map[string]chan UpMsg
	cancelWaiter  map[string]chan UpMsg

	permMu       sync.Mutex
	pendingPerms map[string]spi.PendingNativeRequest

	facts *shared.FactBroadcaster
}

// Driver 实现精确 16 方法 spi.HarnessDriver，基于 nerv-holder 托管真实 SDK Worker 子进程。
type Driver struct {
	stateRootDir  string
	holderBinary  string
	ownerID       string
	nodeID        string
	defaultBinary string
	defaultArgs   []string
	nativeSteer   bool

	ops         *shared.OpTracker
	mu          sync.RWMutex
	sessions    map[string]*sdkSession
	holderPaths map[string]string
}

// RunCLI 是单二进制多角色 `nervd sdk-worker` 的参考 Worker 子命令入口。
func RunCLI(ctx context.Context, _ []string) error {
	return RunWorkerProcess(ctx, DefaultReferenceHandler())
}

// New 创建 SDK 参考驱动实例。
func New(opts ...Option) *Driver {
	d := &Driver{
		ownerID:     "local-owner",
		nodeID:      "local-node",
		nativeSteer: true,
		ops:         shared.NewOpTracker(),
		sessions:    make(map[string]*sdkSession),
		holderPaths: make(map[string]string),
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// 1. Probe
func (d *Driver) Probe(_ context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = d.defaultBinary
	}
	if bin == "" {
		bin = "nerv-sdk-worker"
	}
	mode := spec.Mode
	if mode == "" {
		mode = "sdk-stdio"
	}
	steerSt := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED
	if d.nativeSteer {
		steerSt = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	}
	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "真实受管子进程经 nerv-holder 托管"),
		shared.CapEntry("Resume", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "透传 native_session_id 至 SDK Worker"),
		shared.CapEntry("ForkFromHandoff", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "透传 handoff.json 派生干净子进程"),
		shared.CapEntry("Bridge", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "支持外部 Worker 上行桥接握手"),
		shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "stdio SDK Worker 绑定父进程管道"),
		shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "双向 NDJSON 回合投递"),
		shared.CapEntry("Steer", steerSt, "", "SDK 原生回合中途转向"),
		shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "非阻塞显式取消回合（挂权限卡不死锁）"),
		shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "10 元组 RequestKey 权限回调"),
		shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "经 holder 观测进程组与后代树"),
	}
	return shared.BuildCapabilityEvidence(spec, bin, "3.2.1", mode, entries), nil
}

// 2. Spawn
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.spawn",
		[]byte(spec.InstanceID),
		[]byte(fmt.Sprintf("%d", spec.RunEpoch)),
		[]byte(spec.Binary),
		[]byte(spec.WorkDir),
		[]byte(spec.Model),
		[]byte(spec.PermissionMode.String()),
		[]byte(spec.Effort),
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
	return d.spawnInternal(ctx, key, digest, spec, "", nil)
}

func (d *Driver) spawnInternal(ctx context.Context, key *nervv1.OpKey, digest []byte, spec spi.SpawnSpec, resumeID string, handoff *nervv1.HandoffSnapshot) (spi.Handle, *nervv1.OpResult, error) {
	if spec.InstanceID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SpawnSpec.InstanceID 不能为空")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	if spec.RunEpoch == 0 {
		spec.RunEpoch = 1
	}

	bin := spec.Binary
	args := []string(nil)
	if bin == "" {
		bin = d.defaultBinary
		args = append(args, d.defaultArgs...)
	} else if bin == d.defaultBinary {
		args = append(args, d.defaultArgs...)
	}
	if bin == "" && spec.HolderSpec != nil {
		bin = spec.HolderSpec.GetCommand()
		args = append(args, spec.HolderSpec.GetArgs()...)
	}
	if bin == "" {
		if envBin := strings.TrimSpace(os.Getenv("NERV_SDK_WORKER_BINARY")); envBin != "" {
			bin = envBin
			if envArgs := strings.TrimSpace(os.Getenv("NERV_SDK_WORKER_ARGS")); envArgs != "" {
				args = strings.Fields(envArgs)
			}
		}
	}
	if bin == "" && d.holderBinary != "" {
		bin = d.holderBinary
		args = []string{"sdk-worker"}
	}
	if bin == "" {
		if nervdPath, lookErr := exec.LookPath("nervd"); lookErr == nil && nervdPath != "" {
			bin = nervdPath
			args = []string{"sdk-worker"}
		}
	}
	if bin == "" {
		return spi.Handle{}, nil, errors.New("sdk.Driver.Spawn 未指定 Worker 二进制（请通过 SpawnSpec.Binary、WithDefaultCommand、NERV_SDK_WORKER_BINARY 或 nervd sdk-worker 配置）")
	}

	envMap := make(map[string]string)
	for k, v := range spec.ExtraEnv {
		envMap[k] = v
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

	root := d.stateRoot()
	stateDir := filepath.Join(root, fmt.Sprintf("%s-%d-%d", spec.InstanceID, spec.RunEpoch, time.Now().UnixNano()))
	udsPath := filepath.Join(stateDir, "holder.sock")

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
		if hSpec.WorkDir == "" && spec.WorkDir != "" {
			hSpec.WorkDir = spec.WorkDir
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
	}, d.holderBinary, spec.UseHolder)
	if err != nil {
		return spi.Handle{}, nil, err
	}
	udsPath = boundUDS

	client, attachResp, err := holder.DialAndAttach(ctx, udsPath, &holderv1.AttachRequest{
		InstanceId:         spec.InstanceID,
		ExpectedControlRev: 0,
		CallerId:           "sdk-driver",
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
		DriverName: "sdk",
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		ConnEpoch:  attachResp.GetConnEpoch(),
		ControlRev: attachResp.GetGrantedControlRev(),
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  udsPath,
	}

	sess := &sdkSession{
		handle:        h,
		stateDir:      stateDir,
		holderSrv:     srv,
		client:        client,
		readyCh:       make(chan string, 1),
		doneCh:        make(chan struct{}),
		permAckWaiter: make(map[string]chan UpMsg),
		cancelWaiter:  make(map[string]chan UpMsg),
		pendingPerms:  make(map[string]spi.PendingNativeRequest),
		facts:         shared.NewFactBroadcaster(),
	}
	go sess.pumpEvents(d.ownerID, d.nodeID)

	initWorkDir := spec.WorkDir
	if initWorkDir == "" && hSpec != nil {
		initWorkDir = hSpec.GetWorkDir()
	}
	initMsg := DownMsg{
		Type:            "init",
		InstanceID:      spec.InstanceID,
		RunEpoch:        spec.RunEpoch,
		WorkDir:         initWorkDir,
		PermissionMode:  pmName,
		Model:           spec.Model,
		Effort:          strings.TrimSpace(spec.Effort),
		ResumeSessionID: resumeID,
		McpEndpointURL:  spec.McpEndpointURL,
	}
	if handoff != nil {
		initMsg.HandoffID = handoff.GetHandoffId()
		initMsg.HandoffNotes = handoff.GetOptionalNotes()
	}
	raw, err := json.Marshal(initMsg)
	if err != nil {
		d.cleanupSession(sess)
		return spi.Handle{}, nil, err
	}
	raw = append(raw, '\n')

	wResp, err := client.WriteUpstream(ctx, key, raw)
	if err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		d.cleanupSession(sess)
		return spi.Handle{}, nil, fmt.Errorf("发送 SDK init 失败: err=%v state=%v", err, wResp.GetState())
	}

	select {
	case sid := <-sess.readyCh:
		sess.nativeSessionID = sid
	case <-ctx.Done():
		d.cleanupSession(sess)
		return spi.Handle{}, nil, fmt.Errorf("等待 SDK Worker ready 超时: %w", ctx.Err())
	}
	if err := ctx.Err(); err != nil {
		d.cleanupSession(sess)
		return spi.Handle{}, nil, fmt.Errorf("SDK Worker 就绪时上下文已取消: %w", err)
	}

	if strings.TrimSpace(sess.nativeSessionID) == "" {
		sess.nativeSessionID = spec.InstanceID
	}
	d.saveReattachMeta(spec.InstanceID, spec.RunEpoch, sdkReattachMeta{
		NativeSessionID: sess.nativeSessionID,
		StateDir:        stateDir,
	})

	d.mu.Lock()
	d.sessions[spec.InstanceID] = sess
	d.holderPaths[spec.InstanceID] = udsPath
	d.mu.Unlock()

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:      sess.nativeSessionID,
		HolderUpOffset: wResp.GetUpOffset(),
	})
	d.ops.Record(key, digest, res)
	return h, res, nil
}

func (d *Driver) cleanupSession(sess *sdkSession) {
	if sess.holderSrv == nil {
		holder.TerminateDetachedClient(sess.client)
		return
	}
	_, _ = sess.client.SignalProcessGroup(context.Background(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1000)
	_ = sess.client.Close()
	_ = sess.holderSrv.Close()
}

// 3. Adopt
func (d *Driver) Adopt(_ context.Context, key *nervv1.OpKey, _ spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return spi.AdoptResult{}, nil, err
	}
	res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "SDK stdio Worker 不支持外部 Adopt，请使用 Spawn 或 Bridge")
	return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported, Detail: "stdio worker"}, res, nil
}

// 4. Bridge
func (d *Driver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.bridge", []byte(hs.InstanceID), []byte(hs.HostSessionID))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return spi.Handle{}, existing, nil
	}
	if hs.InstanceID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "BridgeHandshake.InstanceID 不能为空")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	runEpoch := hs.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}
	h := spi.Handle{
		DriverName: "sdk",
		InstanceID: hs.InstanceID,
		RunEpoch:   runEpoch,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
	}
	sess := &sdkSession{
		handle:          h,
		nativeSessionID: hs.HostSessionID,
		pendingPerms:    make(map[string]spi.PendingNativeRequest),
		facts:           shared.NewFactBroadcaster(),
	}
	d.mu.Lock()
	d.sessions[hs.InstanceID] = sess
	d.mu.Unlock()

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     hs.HostSessionID,
	})
	d.ops.Record(key, digest, res)
	return h, res, nil
}

// 5. ForkFromHandoff
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.fork", []byte(spec.Spawn.InstanceID), []byte(spec.Handoff.GetHandoffId()))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return spi.Handle{}, existing, nil
	}
	return d.spawnInternal(ctx, key, digest, spec.Spawn, "", spec.Handoff)
}

// 6. Observe
func (d *Driver) Observe(_ context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	if loc.SessionID == "" {
		return spi.ObserverHandle{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SessionID 不能为空")
	}
	return spi.ObserverHandle{DriverName: "sdk", SessionID: loc.SessionID, ReadOnly: true}, nil
}

// 7. Resume
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.resume", []byte(spec.Spawn.InstanceID), []byte(spec.NativeSessionID))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return spi.Handle{}, existing, nil
	}
	if spec.NativeSessionID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "NativeSessionID 不能为空")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}
	return d.spawnInternal(ctx, key, digest, spec.Spawn, spec.NativeSessionID, nil)
}

// 8. SubmitTurn
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.submit", []byte(h.InstanceID), []byte(frame.GetDeliveryId()), frame.GetPayload())
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if sess.handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED || sess.client == nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Bridged SDK 会话无下行 SubmitTurn 通道")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	turnID := fmt.Sprintf("sdk-turn-%d", sess.turnSeq.Add(1))
	msg := DownMsg{
		Type:           "submit_turn",
		TurnID:         turnID,
		DeliveryID:     frame.GetDeliveryId(),
		AuthorityClass: frame.GetAuthorityClass().String(),
		From:           frame.GetFrom(),
		Payload:        string(frame.GetPayload()),
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	wResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("写入 SDK submit_turn 结果未明: err=%v state=%v", err, wResp.GetState()))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryId:     frame.GetDeliveryId(),
		DeliveryStage:  "driver_accepted",
		EffectRef:      turnID,
		HolderUpOffset: wResp.GetUpOffset(),
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// 9. Steer
func (d *Driver) Steer(ctx context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.steer", []byte(h.InstanceID), []byte(payload.TurnID), payload.Frame.GetPayload())
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	if !d.nativeSteer {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "当前 SDK 驱动配置未启用原生 Steer")
		d.ops.Record(key, digest, res)
		return res, nil
	}
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if sess.client == nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Bridged 会话不支持 Steer")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	raw, err := json.Marshal(DownMsg{
		Type:    "steer",
		TurnID:  string(payload.TurnID),
		Payload: string(payload.Frame.GetPayload()),
	})
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')
	wResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("写入 SDK steer 失败: err=%v state=%v", err, wResp.GetState()))
		d.ops.Record(key, digest, res)
		return res, nil
	}
	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		EffectRef:      string(payload.TurnID),
		HolderUpOffset: wResp.GetUpOffset(),
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// 10. CancelTurn
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.cancel", []byte(h.InstanceID), []byte(turnID))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if sess.client == nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Bridged 会话不支持 CancelTurn")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	ackCh := make(chan UpMsg, 1)
	sess.ackMu.Lock()
	sess.cancelWaiter[string(turnID)] = ackCh
	sess.ackMu.Unlock()
	defer func() {
		sess.ackMu.Lock()
		if cur, ok := sess.cancelWaiter[string(turnID)]; ok && cur == ackCh {
			delete(sess.cancelWaiter, string(turnID))
		}
		sess.ackMu.Unlock()
	}()

	raw, err := json.Marshal(DownMsg{Type: "cancel_turn", TurnID: string(turnID)})
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')
	wResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("写入 SDK cancel_turn 失败: err=%v state=%v", err, wResp.GetState()))
		d.ops.Record(key, digest, res)
		return res, nil
	}

	// 仅在收到原生 Worker cancel_ack 后晋升 L4，否则严守 L3 DELIVERED，断连报 UNKNOWN
	waitTimer := time.NewTimer(500 * time.Millisecond)
	defer waitTimer.Stop()
	select {
	case ack := <-ackCh:
		level := nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED
		stage := "native_cancel_ack"
		if !ack.Accepted {
			level = nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED
			stage = "holder_written"
		}
		res := shared.NewAcceptedResult(key, level, &nervv1.EffectEvidence{
			EvidenceLevel:  level,
			DeliveryStage:  stage,
			EffectRef:      string(turnID),
			HolderUpOffset: wResp.GetUpOffset(),
		})
		d.ops.Record(key, digest, res)
		return res, nil
	case <-sess.doneCh:
		res := shared.NewUnknownResult(key, "cancel_turn 已写入 stdin，但连接中断未收到原生 cancel_ack")
		d.ops.Record(key, digest, res)
		return res, nil
	case <-waitTimer.C:
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
			EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			DeliveryStage:  "holder_written",
			EffectRef:      string(turnID),
			HolderUpOffset: wResp.GetUpOffset(),
		})
		d.ops.Record(key, digest, res)
		return res, nil
	case <-ctx.Done():
		res := shared.NewUnknownResult(key, fmt.Sprintf("cancel_turn 已写入 stdin，等待确认时上下文取消: %v", ctx.Err()))
		d.ops.Record(key, digest, res)
		return res, nil
	}
}

// 11. StreamEvents
func (d *Driver) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		return nil, err
	}
	return sess.facts.Subscribe(after), nil
}

// 12. ListPending
func (d *Driver) ListPending(_ context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		return nil, err
	}
	sess.permMu.Lock()
	defer sess.permMu.Unlock()
	out := make([]spi.PendingNativeRequest, 0, len(sess.pendingPerms))
	for _, p := range sess.pendingPerms {
		out = append(out, p)
	}
	return out, nil
}

// 13. ForwardPermissionReply
func (d *Driver) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	digest := shared.PermissionReplyDigest("sdk.perm", reqKey, decision)
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := spi.ValidateRequestKey(reqKey); err != nil {
		res := shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	sess, err := d.getSession(reqKey.GetInstanceId())
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}

	sess.permMu.Lock()
	pending, ok := sess.pendingPerms[reqKey.GetNativeRequestId()]
	if !ok {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到挂起的 SDK 原生权限请求")
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if err := shared.VerifyRequestKeyMatch(pending.RequestKey, reqKey); err != nil {
		sess.permMu.Unlock()
		res := shared.NewRejectedResult(key, spi.ErrorCodeOf(err), err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}
	if err := ctx.Err(); err != nil {
		sess.permMu.Unlock()
		return nil, err
	}
	sess.permMu.Unlock()

	ackCh := make(chan UpMsg, 1)
	sess.ackMu.Lock()
	sess.permAckWaiter[reqKey.GetNativeRequestId()] = ackCh
	sess.ackMu.Unlock()
	defer func() {
		sess.ackMu.Lock()
		if cur, ok := sess.permAckWaiter[reqKey.GetNativeRequestId()]; ok && cur == ackCh {
			delete(sess.permAckWaiter, reqKey.GetNativeRequestId())
		}
		sess.ackMu.Unlock()
	}()

	raw, err := json.Marshal(DownMsg{
		Type:            "permission_reply",
		NativeRequestID: reqKey.GetNativeRequestId(),
		OptionID:        decision.OptionID,
		Scope:           decision.Scope.String(),
		Reason:          decision.Reason,
		AnswerText:      decision.AnswerText,
	})
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wResp, err := sess.client.WriteUpstream(ctx, key, raw)
	if err != nil || wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		res := shared.NewUnknownResult(key, fmt.Sprintf("回送 SDK 权限决议未明: err=%v state=%v", err, wResp.GetState()))
		d.ops.Record(key, digest, res)
		return res, nil
	}
	sess.permMu.Lock()
	delete(sess.pendingPerms, reqKey.GetNativeRequestId())
	sess.permMu.Unlock()

	// 等待原生 Worker 返回 permission_ack 后才晋升 L4 EFFECT_CONFIRMED；断连返回 UNKNOWN，未确认严守 L3 DELIVERED
	waitTimer := time.NewTimer(2 * time.Second)
	defer waitTimer.Stop()
	select {
	case ack := <-ackCh:
		if !ack.Accepted {
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "原生 Worker 拒绝权限回送: "+ack.Reason)
			d.ops.Record(key, digest, res)
			return res, nil
		}
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
			EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			DeliveryStage:  "native_permission_ack",
			EffectRef:      "APPLIED:" + reqKey.GetNativeRequestId(),
			HolderUpOffset: wResp.GetUpOffset(),
		})
		d.ops.Record(key, digest, res)
		return res, nil
	case <-sess.doneCh:
		res := shared.NewUnknownResult(key, "权限决议已写入 stdin，但连接中断未收到原生 permission_ack")
		d.ops.Record(key, digest, res)
		return res, nil
	case <-waitTimer.C:
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
			EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			DeliveryStage:  "holder_written",
			EffectRef:      reqKey.GetNativeRequestId(),
			HolderUpOffset: wResp.GetUpOffset(),
		})
		d.ops.Record(key, digest, res)
		return res, nil
	case <-ctx.Done():
		res := shared.NewUnknownResult(key, fmt.Sprintf("权限决议已写入 stdin，等待确认时上下文取消: %v", ctx.Err()))
		d.ops.Record(key, digest, res)
		return res, nil
	}
}

// 14. Quiesce
func (d *Driver) Quiesce(ctx context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, err
	}
	if sess.client == nil {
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

// 15. Close
func (d *Driver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	digest := shared.SemanticDigest("sdk.close", []byte(h.InstanceID), []byte(fmt.Sprintf("%d:%d:%d", h.RunEpoch, h.ConnEpoch, h.ControlRev)), []byte(mode))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return nil, err
	} else if found {
		return existing, nil
	}
	if (h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED || h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED) &&
		mode == spi.CloseTerminateOwned {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "Bridged/Adopted 会话仅允许 CloseDetach")
		d.ops.Record(key, digest, res)
		return res, nil
	}

	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.ops.Record(key, digest, res)
		return res, nil
	}

	report := &nervv1.CloseReport{
		OwnershipMode: h.Ownership.String(),
		CloseMode:     string(mode),
	}
	if mode == spi.CloseDetach {
		if sess.client != nil {
			_ = sess.client.Close()
		}
		report.OutcomeNote = "已分离 holder 控制连接"
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			CloseReport:   report,
		})
		d.ops.Record(key, digest, res)
		return res, nil
	}

	rem, allExited, termErr := holder.TerminateOwned(ctx, sess.client)
	if termErr != nil {
		// 控制连接失效或 control_rev 被新控制端抢占时，严禁伪造 L4 EFFECT_CONFIRMED 或擅自删会话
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
	_ = os.Remove(d.reattachMetaPath(h.InstanceID, h.RunEpoch))
	report.OutcomeNote = "受管进程组与后台子进程已清理"

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		CloseReport:   report,
	})
	d.ops.Record(key, digest, res)
	return res, nil
}

// 16. Lookup
func (d *Driver) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	res, err := d.ops.Lookup(key)
	if err != nil {
		return nil, err
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return res, nil
	}
	d.mu.RLock()
	udsList := make([]string, 0, len(d.holderPaths))
	for _, uds := range d.holderPaths {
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

// Reattach 实现 spi.HolderReattacher：重连存活的 SDK holder.sock、恢复内存会话并从 lastOffset 续读事件环。
func (d *Driver) Reattach(ctx context.Context, handle spi.Handle, lastOffset spi.EventOffset) error {
	if handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED || strings.TrimSpace(handle.HolderUDS) == "" {
		return fmt.Errorf("%w: SDK 会话缺少有效 HolderUDS，无法重附着", spi.ErrHolderGoneAfterRestart)
	}
	runEpoch := handle.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}
	cli, attachResp, err := holder.ReattachLive(ctx, handle.HolderUDS, handle.InstanceID, handle.ControlRev, uint64(lastOffset), "sdk-driver")
	if err != nil {
		return err
	}
	meta, err := d.loadReattachMeta(handle.InstanceID, runEpoch)
	if err != nil || strings.TrimSpace(meta.NativeSessionID) == "" {
		// 已连上存活 SPAWNED holder 但缺少有效 native_session_id：必须先主动终止旧进程组再断开，绝不遗留孤儿。
		retErr := holder.AbandonLiveReattachMetaMissing(ctx, cli, handle.Ownership,
			fmt.Sprintf("缺少持久化 SDK native_session_id，无法重附着实例 %s", handle.InstanceID), err)
		if handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
			_ = os.Remove(d.reattachMetaPath(handle.InstanceID, runEpoch))
		}
		return retErr
	}
	udsPath := holder.NormalizeUDSPath(handle.HolderUDS)
	h := spi.Handle{
		DriverName: "sdk",
		InstanceID: handle.InstanceID,
		RunEpoch:   runEpoch,
		ConnEpoch:  attachResp.GetConnEpoch(),
		ControlRev: attachResp.GetGrantedControlRev(),
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  udsPath,
	}
	stateDir := strings.TrimSpace(meta.StateDir)
	if stateDir == "" {
		stateDir = holder.FindLatestStateDir(d.stateRoot(), fmt.Sprintf("%s-%d-", handle.InstanceID, runEpoch))
	}
	sess := &sdkSession{
		handle:          h,
		nativeSessionID: strings.TrimSpace(meta.NativeSessionID),
		stateDir:        stateDir,
		client:          cli,
		readyCh:         make(chan string, 1),
		doneCh:          make(chan struct{}),
		permAckWaiter:   make(map[string]chan UpMsg),
		cancelWaiter:    make(map[string]chan UpMsg),
		pendingPerms:    make(map[string]spi.PendingNativeRequest),
		facts:           shared.NewFactBroadcasterFrom(lastOffset),
	}
	baseSeq := attachResp.GetGrantedControlRev() * 100000
	sess.turnSeq.Store(baseSeq)
	sess.reqGen.Store(baseSeq)

	d.mu.Lock()
	old := d.sessions[handle.InstanceID]
	d.sessions[handle.InstanceID] = sess
	d.holderPaths[handle.InstanceID] = udsPath
	d.mu.Unlock()
	if old != nil && old.client != nil {
		_ = old.client.Close()
	}

	go sess.pumpEvents(d.ownerID, d.nodeID)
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

// InspectHolder 实现 spi.HolderInspector：返回 SDK 受管 holder 版本、进程组、活跃子进程与状态目录。
func (d *Driver) InspectHolder(ctx context.Context, handle spi.Handle) (spi.HolderRuntimeInfo, error) {
	sess, err := d.getSession(handle.InstanceID)
	if err != nil {
		runEpoch := handle.RunEpoch
		if runEpoch == 0 {
			runEpoch = 1
		}
		return spi.HolderRuntimeInfo{
			StateDir: holder.FindLatestStateDir(d.stateRoot(), fmt.Sprintf("%s-%d-", handle.InstanceID, runEpoch)),
		}, nil
	}
	return holder.InspectClient(ctx, sess.client, sess.stateDir), nil
}

func (d *Driver) stateRoot() string {
	if d.stateRootDir != "" {
		return d.stateRootDir
	}
	return filepath.Join(os.TempDir(), "nerv-sdk-holders")
}

func (d *Driver) reattachMetaPath(instanceID string, runEpoch uint64) string {
	if runEpoch == 0 {
		runEpoch = 1
	}
	r := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return filepath.Join(d.stateRoot(), fmt.Sprintf("reattach-%s-%d.json", r.Replace(instanceID), runEpoch))
}

func (d *Driver) saveReattachMeta(instanceID string, runEpoch uint64, meta sdkReattachMeta) {
	if strings.TrimSpace(meta.NativeSessionID) == "" {
		return
	}
	root := d.stateRoot()
	_ = os.MkdirAll(root, 0o700)
	if raw, err := json.Marshal(meta); err == nil {
		_ = os.WriteFile(d.reattachMetaPath(instanceID, runEpoch), raw, 0o600)
	}
}

func (d *Driver) loadReattachMeta(instanceID string, runEpoch uint64) (sdkReattachMeta, error) {
	raw, err := os.ReadFile(d.reattachMetaPath(instanceID, runEpoch))
	if err != nil {
		return sdkReattachMeta{}, err
	}
	var meta sdkReattachMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return sdkReattachMeta{}, err
	}
	return meta, nil
}

func (d *Driver) getSession(id string) (*sdkSession, error) {
	d.mu.RLock()
	sess := d.sessions[id]
	d.mu.RUnlock()
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "SDK 会话 %q 不存在或已关闭", id)
	}
	return sess, nil
}

func (s *sdkSession) pumpEvents(ownerID, nodeID string) {
	defer close(s.doneCh)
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

		var msg UpMsg
		if err := json.Unmarshal(item.Event.GetPayload(), &msg); err != nil {
			continue
		}
		switch msg.Type {
		case "ready":
			select {
			case s.readyCh <- msg.SessionID:
			default:
			}
		case "turn_opened":
			s.emitFact(spi.DriverFact{
				Offset:     spi.EventOffset(item.Event.GetOffset()),
				Kind:       spi.FactTurnOpened,
				InstanceID: s.handle.InstanceID,
				RunEpoch:   s.handle.RunEpoch,
				ConnEpoch:  s.handle.ConnEpoch,
				TurnID:     spi.TurnID(msg.TurnID),
				ObservedAt: time.Now(),
			})
		case "turn_closed":
			reason := mapWireCloseReason(msg.CloseReason)
			errDetail := strings.TrimSpace(msg.Reason)
			if reason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
				errDetail = ""
			}
			s.emitFact(spi.DriverFact{
				Offset:      spi.EventOffset(item.Event.GetOffset()),
				Kind:        spi.FactTurnClosed,
				InstanceID:  s.handle.InstanceID,
				RunEpoch:    s.handle.RunEpoch,
				ConnEpoch:   s.handle.ConnEpoch,
				TurnID:      spi.TurnID(msg.TurnID),
				CloseReason: reason,
				ErrorDetail: errDetail,
				ObservedAt:  time.Now(),
			})
		case "permission_request", "question_request":
			opts := make([]*nervv1.PermissionOption, 0, len(msg.Options))
			for _, o := range msg.Options {
				sc, sov := mapWireScope(o.Scope)
				opts = append(opts, &nervv1.PermissionOption{
					OptionId:                 o.OptionID,
					Label:                    o.Label,
					Scope:                    sc,
					RequiresSovereignSignoff: sov,
				})
			}
			rawPayload := []byte(msg.RawPayload)
			if len(rawPayload) == 0 {
				rawPayload = item.Event.GetPayload()
			}
			reqDigest, optsDigest := shared.ComputeRequestKeyDigests(rawPayload, opts)
			rk := &nervv1.RequestKey{
				OwnerId:           ownerID,
				NodeId:            nodeID,
				InstanceId:        s.handle.InstanceID,
				RunEpoch:          s.handle.RunEpoch,
				ConnEpoch:         s.handle.ConnEpoch,
				NativeRequestId:   msg.NativeRequestID,
				RequestGeneration: s.reqGen.Add(1),
				RequestDigest:     reqDigest,
				OptionsDigest:     optsDigest,
				CardRev:           1,
			}
			blockedKind := nervv1.BlockedKind_BLOCKED_KIND_PERMISSION
			if msg.Type == "question_request" || strings.EqualFold(msg.RequestKind, "question") {
				blockedKind = nervv1.BlockedKind_BLOCKED_KIND_QUESTION
			}
			pending := spi.PendingNativeRequest{
				RequestKey: rk,
				Kind:       blockedKind,
				Summary:    msg.Summary,
				RawPayload: rawPayload,
				Options:    opts,
				CreatedAt:  time.Now(),
			}
			s.permMu.Lock()
			s.pendingPerms[msg.NativeRequestID] = pending
			s.permMu.Unlock()

			s.emitFact(spi.DriverFact{
				Offset:         spi.EventOffset(item.Event.GetOffset()),
				Kind:           spi.FactNativeRequestPending,
				InstanceID:     s.handle.InstanceID,
				RunEpoch:       s.handle.RunEpoch,
				ConnEpoch:      s.handle.ConnEpoch,
				TurnID:         spi.TurnID(msg.TurnID),
				PendingRequest: &pending,
				ObservedAt:     time.Now(),
			})
		case "permission_ack":
			s.ackMu.Lock()
			if ch, ok := s.permAckWaiter[msg.NativeRequestID]; ok {
				delete(s.permAckWaiter, msg.NativeRequestID)
				ch <- msg
			}
			s.ackMu.Unlock()
		case "cancel_ack":
			s.ackMu.Lock()
			if ch, ok := s.cancelWaiter[msg.TurnID]; ok {
				delete(s.cancelWaiter, msg.TurnID)
				ch <- msg
			}
			s.ackMu.Unlock()
		case "foreign_input":
			s.emitFact(spi.DriverFact{
				Offset:     spi.EventOffset(item.Event.GetOffset()),
				Kind:       spi.FactForeignInputDetected,
				InstanceID: s.handle.InstanceID,
				RunEpoch:   s.handle.RunEpoch,
				ConnEpoch:  s.handle.ConnEpoch,
				ObservedAt: time.Now(),
			})
		case "surface_chunk":
			if msg.ChunkKind != "" && (len(msg.ChunkPayload) > 0 || msg.ActivityTitle != "" || msg.ActivitySummary != "") {
				payload := shared.BoundSurfacePayload([]byte(msg.ChunkPayload))
				var act *spi.ActivityEvent
				if msg.ActivityTitle != "" || msg.ActivitySummary != "" || msg.ActivityStatus != "" {
					act = buildSDKActivityEvent(msg, string(payload))
				}
				s.emitFact(spi.DriverFact{
					Offset:           spi.EventOffset(item.Event.GetOffset()),
					Kind:             spi.FactSurfaceChunk,
					InstanceID:       s.handle.InstanceID,
					RunEpoch:         s.handle.RunEpoch,
					ConnEpoch:        s.handle.ConnEpoch,
					TurnID:           spi.TurnID(msg.TurnID),
					SurfaceChunkKind: msg.ChunkKind,
					SurfacePayload:   payload,
					Activity:         act,
					ObservedAt:       time.Now(),
				})
			}
		}
	}
}

func (s *sdkSession) emitFact(fact spi.DriverFact) {
	s.facts.Emit(fact)
}

func buildSDKActivityEvent(msg UpMsg, detail string) *spi.ActivityEvent {
	kind := nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT
	switch strings.TrimSpace(msg.ChunkKind) {
	case "reasoning_delta":
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING
	case "tool_call":
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL
	case "tool_result":
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT
	case "tool_diff":
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE
	case "pty_viewport":
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND
	case "error":
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR
	case "turn_event":
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED
	}
	status := strings.TrimSpace(msg.ActivityStatus)
	if status == "" {
		if kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR {
			status = "error"
		} else {
			status = "ok"
		}
	}
	title := strings.TrimSpace(msg.ActivityTitle)
	summary := strings.TrimSpace(msg.ActivitySummary)
	if summary == "" {
		summary = title
	}
	return &spi.ActivityEvent{
		Kind:    kind,
		Title:   title,
		Summary: summary,
		Detail:  detail,
		Status:  status,
	}
}
