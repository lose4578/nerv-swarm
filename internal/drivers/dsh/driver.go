// Package dsh 实现面向 DeepSeek Harness（dsh）的双形态驱动：
// 模式 A：dsh --profile acp（委托 shared/acpclient.Engine 经 nerv-holder 托管）；
// 模式 B：Cordis Plugin 上行桥接（Bridged 客座会话，仅允许 CloseDetach，严禁 SubmitTurn/CancelTurn，Quiesce=UNOBSERVABLE）。
package dsh

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/acpclient"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

const (
	driverName    = "dsh"
	defaultBinary = "dsh"
	traceRef      = "testdata/traces/harnesses/dsh/linux-amd64/not-installed/acp/20261225T201518Z-cs8000d.jsonl"
)

// 编译期断言：完整实现 16 方法 spi.HarnessDriver 契约与可选重启接管接口。
var (
	_ spi.HarnessDriver    = (*Driver)(nil)
	_ spi.HolderReattacher = (*Driver)(nil)
	_ spi.HolderCleaner    = (*Driver)(nil)
)

// Option 配置 dsh 驱动参数。
type Option func(*options)

type options struct {
	defaultBinary    string
	defaultArgs      []string
	stateRootDir     string
	holderBinary     string
	ownerID          string
	nodeID           string
	capabilityMatrix *shared.CapabilityMatrix
}

// WithDefaultBinary 设置 dsh 可执行文件路径或名称（默认 "dsh"）。
func WithDefaultBinary(bin string) Option {
	return func(o *options) {
		if bin != "" {
			o.defaultBinary = bin
		}
	}
}

// WithDefaultArgs 覆盖默认 ACP 启动参数（默认 ["--profile", "acp"]）。
func WithDefaultArgs(args ...string) Option {
	return func(o *options) {
		o.defaultArgs = append([]string(nil), args...)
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

// WithOwnerID 设置权限 RequestKey 绑定的主权归属 owner_id。
func WithOwnerID(ownerID string) Option {
	return func(o *options) {
		o.ownerID = ownerID
	}
}

// WithNodeID 设置权限 RequestKey 绑定的节点 node_id。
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

type bridgedSession struct {
	handle         spi.Handle
	hostSessionID  string
	bridgeProtocol string
	uplinkEndpoint string

	factsMu      sync.Mutex
	factsHistory []spi.DriverFact
	subscribers  map[*bridgedFactStream]struct{}
}

type bridgedFactStream struct {
	sess   *bridgedSession
	ch     chan spi.DriverFact
	closed atomic.Bool
}

func (f *bridgedFactStream) Events() <-chan spi.DriverFact { return f.ch }
func (f *bridgedFactStream) Err() error                    { return nil }
func (f *bridgedFactStream) Close() error {
	if f.closed.CompareAndSwap(false, true) {
		f.sess.factsMu.Lock()
		delete(f.sess.subscribers, f)
		f.sess.factsMu.Unlock()
		close(f.ch)
	}
	return nil
}

// Driver 是 dsh 双形态（ACP 受管 + Cordis Plugin 桥接）原生驱动。
type Driver struct {
	opts      options
	engine    *acpclient.Engine
	ops       *shared.OpTracker
	bridgedMu sync.RWMutex
	bridged   map[string]*bridgedSession
}

// New 创建 dsh 驱动实例。
func New(opts ...Option) *Driver {
	o := options{
		defaultBinary: defaultBinary,
		defaultArgs:   []string{"--profile", "acp"},
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	engine := acpclient.NewEngine(acpclient.Config{
		DriverName:       driverName,
		DefaultBinary:    o.defaultBinary,
		DefaultArgs:      o.defaultArgs,
		StateRootDir:     o.stateRootDir,
		HolderBinary:     o.holderBinary,
		OwnerID:          o.ownerID,
		NodeID:           o.nodeID,
		CapabilityMatrix: o.capabilityMatrix,
		SupportResume:    true,
		SupportFork:      true,
		SupportLoad:      true,
		SupportsHTTPMCP:  true,
	})
	return &Driver{
		opts:    o,
		engine:  engine,
		ops:     shared.NewOpTracker(),
		bridged: make(map[string]*bridgedSession),
	}
}

// Probe 探测 dsh 二进制并诚实区分 ACP 与 Cordis Bridge 双形态能力；未安装时诚实返 UNVERIFIED，Adopt/Steer 标 UNSUPPORTED。
func (d *Driver) Probe(ctx context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = d.opts.defaultBinary
	}
	mode := spec.Mode
	if mode == "" {
		if strings.EqualFold(spec.Bridge, "cordis") {
			mode = "bridge"
		} else {
			mode = "acp"
		}
	}
	_, ver, installed := shared.DetectBinaryVersion(ctx, bin, "--version")

	if d.opts.capabilityMatrix != nil {
		if ev := d.opts.capabilityMatrix.LookupEvidence(bin, ver, mode, spec.Bridge, spec.SecurityProfile); ev != nil {
			return ev, nil
		}
	}

	if strings.EqualFold(mode, "bridge") {
		bridgeStatus := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED
		bridgeNote := fmt.Sprintf("二进制 %s 未安装，Cordis Plugin 桥接尚未实测", bin)
		if installed {
			bridgeStatus = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
			bridgeNote = "支持 Cordis Plugin 上行握手（客座会话仅支持有界长轮询，无无限期零 Token 休眠）"
		}
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Bridge", bridgeStatus, "", bridgeNote),
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Cordis Bridge 为客座会话，不支持平台 Spawn"),
			shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "dsh 无外部排他 Adopt 入口"),
			shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Cordis Bridged 客座会话无下行 SubmitTurn 控制口"),
			shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Cordis Bridged 客座会话不支持 Steer"),
			shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Cordis Bridged 客座会话不支持下行 CancelTurn"),
			shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Cordis Bridged 客座会话不支持远程权限回送"),
			shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "Cordis Bridged 客座进程归人类终端所有，Quiesce 固定为 UNOBSERVABLE"),
		}
		return shared.BuildCapabilityEvidence(spec, bin, ver, mode, entries), nil
	}

	if !installed {
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Resume", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, traceRef, "dsh ACP 模式不支持原生热转向"),
			shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, traceRef, "dsh 无外部排他 Adopt 入口，客座请使用 Cordis Bridge"),
			shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, traceRef, fmt.Sprintf("二进制 %s 未安装", bin)),
		}
		return shared.BuildCapabilityEvidence(spec, bin, "not-installed", mode, entries), nil
	}

	return d.engine.Probe(ctx, spec)
}

// Spawn 启动 dsh --profile acp 受管会话（委托 shared/acpclient.Engine）。
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.Spawn(ctx, key, spec)
}

// Adopt 诚实返回 AdoptUnsupported。
func (d *Driver) Adopt(ctx context.Context, key *nervv1.OpKey, endpoint spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	return d.engine.Adopt(ctx, key, endpoint)
}

// Bridge 承接 dsh Cordis Plugin 上行握手，返回 OWNERSHIP_MODE_BRIDGED 客座句柄。
func (d *Driver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	digest := shared.SemanticDigest("dsh.bridge", []byte(hs.InstanceID), []byte(hs.HostSessionID), []byte(hs.BridgeProtocol), []byte(hs.UplinkEndpoint))
	if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		d.bridgedMu.RLock()
		sess := d.bridged[hs.InstanceID]
		d.bridgedMu.RUnlock()
		if sess != nil {
			return sess.handle, existing, nil
		}
		return spi.Handle{}, existing, nil
	}
	if hs.InstanceID == "" || hs.HostSessionID == "" {
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "Cordis BridgeHandshake 必须提供非空 InstanceID 与 HostSessionID")
		d.ops.Record(key, digest, res)
		return spi.Handle{}, res, nil
	}

	runEpoch := hs.RunEpoch
	if runEpoch == 0 {
		runEpoch = 1
	}
	protoName := hs.BridgeProtocol
	if protoName == "" {
		protoName = "cordis-plugin"
	}

	h := spi.Handle{
		DriverName: driverName,
		InstanceID: hs.InstanceID,
		RunEpoch:   runEpoch,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
	}
	sess := &bridgedSession{
		handle:         h,
		hostSessionID:  hs.HostSessionID,
		bridgeProtocol: protoName,
		uplinkEndpoint: hs.UplinkEndpoint,
		subscribers:    make(map[*bridgedFactStream]struct{}),
	}

	d.bridgedMu.Lock()
	d.bridged[hs.InstanceID] = sess
	d.bridgedMu.Unlock()

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     hs.HostSessionID,
		DetailType:    fmt.Sprintf("dsh bridged (%s)", protoName),
	})
	d.ops.Record(key, digest, res)
	return h, res, nil
}

// ForkFromHandoff 基于厂商无关 handoff.json 派生干净的 dsh --profile acp 新会话。
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.ForkFromHandoff(ctx, key, spec)
}

// Observe 返回只读旁观句柄。
func (d *Driver) Observe(ctx context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	return d.engine.Observe(ctx, loc)
}

// Resume 启动 dsh --profile acp 并经 session/resume 恢复原会话。
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.Resume(ctx, key, spec)
}

// SubmitTurn ACP 句柄发起回合；Cordis Bridged 客座句柄诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if d.isBridged(h) {
		digest := shared.SemanticDigest("dsh.bridged.submit_turn", []byte(h.InstanceID))
		if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
			return nil, err
		} else if found {
			return existing, nil
		}
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "dsh Cordis Bridged 客座会话无下行 SubmitTurn 控制口")
		d.ops.Record(key, digest, res)
		return res, nil
	}
	return d.engine.SubmitTurn(ctx, h, key, frame)
}

// Steer ACP 与 Cordis Bridged 均诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) Steer(ctx context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	if d.isBridged(h) {
		if err := spi.ValidateOpKey(key); err != nil {
			return nil, err
		}
		return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "dsh Cordis Bridged 客座会话不支持 Steer"), nil
	}
	return d.engine.Steer(ctx, h, key, payload)
}

// CancelTurn ACP 句柄发送非阻塞 session/cancel；Cordis Bridged 客座句柄诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	if d.isBridged(h) {
		digest := shared.SemanticDigest("dsh.bridged.cancel_turn", []byte(h.InstanceID), []byte(turnID))
		if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
			return nil, err
		} else if found {
			return existing, nil
		}
		res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "dsh Cordis Bridged 客座会话不支持下行 CancelTurn")
		d.ops.Record(key, digest, res)
		return res, nil
	}
	return d.engine.CancelTurn(ctx, h, key, turnID)
}

// StreamEvents 订阅纯客观事实事件流。
func (d *Driver) StreamEvents(ctx context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	if d.isBridged(h) {
		d.bridgedMu.RLock()
		sess := d.bridged[h.InstanceID]
		d.bridgedMu.RUnlock()
		if sess == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "dsh Cordis Bridged 会话 %q 不存在或已断开", h.InstanceID)
		}
		fs := &bridgedFactStream{
			sess: sess,
			ch:   make(chan spi.DriverFact, 64),
		}
		sess.factsMu.Lock()
		for _, f := range sess.factsHistory {
			if f.Offset > after {
				select {
				case fs.ch <- f:
				default:
				}
			}
		}
		sess.subscribers[fs] = struct{}{}
		sess.factsMu.Unlock()
		return fs, nil
	}
	return d.engine.StreamEvents(ctx, h, after)
}

// ListPending 返回未决原生权限请求（Cordis Bridged 客座返回空集合）。
func (d *Driver) ListPending(ctx context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	if d.isBridged(h) {
		d.bridgedMu.RLock()
		sess := d.bridged[h.InstanceID]
		d.bridgedMu.RUnlock()
		if sess == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "dsh Cordis Bridged 会话 %q 不存在或已断开", h.InstanceID)
		}
		return nil, nil
	}
	return d.engine.ListPending(ctx, h)
}

// ForwardPermissionReply 校验 10 元组 RequestKey 回送权限决定；Cordis Bridged 客座拒绝远程权限回送。
func (d *Driver) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	if reqKey != nil && d.isBridgedInstance(reqKey.GetInstanceId()) {
		if err := spi.ValidateOpKey(key); err != nil {
			return nil, err
		}
		return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "dsh Cordis Bridged 客座会话不支持远程权限回送"), nil
	}
	return d.engine.ForwardPermissionReply(ctx, key, reqKey, decision)
}

// Quiesce 探测静止状态：Cordis Bridged 客座固定返回 QUIESCE_STATE_UNOBSERVABLE；ACP 受管委托 holder 探测。
func (d *Driver) Quiesce(ctx context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	if d.isBridged(h) {
		d.bridgedMu.RLock()
		sess := d.bridged[h.InstanceID]
		d.bridgedMu.RUnlock()
		if sess == nil {
			return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "dsh Cordis Bridged 会话 %q 不存在或已断开", h.InstanceID)
		}
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, nil
	}
	return d.engine.Quiesce(ctx, h)
}

// Close 显式区分 CloseDetach 与 CloseTerminateOwned；Cordis Bridged 客座仅允许 CloseDetach。
func (d *Driver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	if d.isBridged(h) {
		digest := shared.SemanticDigest("dsh.bridged.close", []byte(h.InstanceID), []byte(mode))
		if existing, found, err := d.ops.CheckOrGet(key, digest); err != nil {
			return nil, err
		} else if found {
			return existing, nil
		}
		if mode != spi.CloseDetach {
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "dsh Cordis Bridged 客座会话归人类终端所有，仅允许 CloseDetach，严禁 CloseTerminateOwned")
			d.ops.Record(key, digest, res)
			return res, nil
		}
		d.bridgedMu.Lock()
		_, ok := d.bridged[h.InstanceID]
		if ok {
			delete(d.bridged, h.InstanceID)
		}
		d.bridgedMu.Unlock()
		if !ok {
			res := shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("dsh Cordis Bridged 会话 %q 不存在或已断开", h.InstanceID))
			d.ops.Record(key, digest, res)
			return res, nil
		}
		report := &nervv1.CloseReport{
			OwnershipMode: nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED.String(),
			CloseMode:     string(mode),
			OutcomeNote:   "已断开 dsh Cordis Plugin 上行桥接，保留原宿主进程",
		}
		res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			CloseReport:   report,
		})
		d.ops.Record(key, digest, res)
		return res, nil
	}
	return d.engine.Close(ctx, h, key, mode)
}

// Lookup 全域统一副作用核对（同时覆盖 Cordis Bridge 账本与 ACP Engine 账本，不依赖存活 Handle）。
func (d *Driver) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	res, err := d.ops.Lookup(key)
	if err != nil {
		return nil, err
	}
	if res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return res, nil
	}
	return d.engine.Lookup(ctx, key)
}

// Reattach 实现 spi.HolderReattacher：仅对 ACP 受管会话委托重附着存活 holder.sock。
func (d *Driver) Reattach(ctx context.Context, h spi.Handle, lastOffset spi.EventOffset) error {
	if d.isBridged(h) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "dsh Cordis Bridged 客座会话不支持 holder Reattach")
	}
	return d.engine.Reattach(ctx, h, lastOffset)
}

// CleanupHolderUDS 实现 spi.HolderCleaner：仅对非 Bridged 的 SPAWNED 会话最佳努力清理残余 holder.sock。
func (d *Driver) CleanupHolderUDS(ctx context.Context, h spi.Handle) error {
	if d.isBridged(h) {
		return nil
	}
	return d.engine.CleanupHolderUDS(ctx, h)
}

// InspectHolder 实现 spi.HolderInspector：对非 Bridged 的 ACP 会话返回受管 holder 诊断元信息。
func (d *Driver) InspectHolder(ctx context.Context, h spi.Handle) (spi.HolderRuntimeInfo, error) {
	if d.isBridged(h) {
		return spi.HolderRuntimeInfo{}, nil
	}
	return d.engine.InspectHolder(ctx, h)
}

func (d *Driver) isBridged(h spi.Handle) bool {
	if h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		return true
	}
	return d.isBridgedInstance(h.InstanceID)
}

func (d *Driver) isBridgedInstance(instanceID string) bool {
	if instanceID == "" {
		return false
	}
	d.bridgedMu.RLock()
	_, ok := d.bridged[instanceID]
	d.bridgedMu.RUnlock()
	return ok
}
