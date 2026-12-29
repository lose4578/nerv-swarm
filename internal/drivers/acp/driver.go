// Package acp 实现通用 Zed ACP（Agent Client Protocol）驱动，
// 通过配置与 SpawnSpec 适配 agy acp、codex-acp、opencode acp、dsh --profile acp 等标准 ACP 服务端。
package acp

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/acpclient"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

const driverName = "acp"

// 编译期断言：完整实现 16 方法 spi.HarnessDriver 契约与可选重启接管接口。
var (
	_ spi.HarnessDriver    = (*Driver)(nil)
	_ spi.HolderReattacher = (*Driver)(nil)
	_ spi.HolderCleaner    = (*Driver)(nil)
)

// Option 配置通用 ACP 驱动的默认行为。
type Option func(*options)

type options struct {
	defaultBinary     string
	defaultArgs       []string
	hasCustomArgs     bool
	stateRootDir      string
	holderBinary      string
	ownerID           string
	nodeID            string
	capabilityMatrix  *shared.CapabilityMatrix
	evidenceTraceRefs map[string]string
}

// WithDefaultBinary 设置默认 ACP 可执行文件（如 agy / codex-acp / opencode / dsh）。
func WithDefaultBinary(bin string) Option {
	return func(o *options) {
		if bin != "" {
			o.defaultBinary = bin
		}
	}
}

// WithDefaultArgs 设置默认 ACP 子命令与启动参数。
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

// WithEvidenceTraceRefs 注入能力探针证据轨迹引用映射。
func WithEvidenceTraceRefs(refs map[string]string) Option {
	return func(o *options) {
		o.evidenceTraceRefs = refs
	}
}

// Driver 是通用 Zed ACP 协议驱动，组合委托 shared/acpclient.Engine 实现全部 16 项能力。
type Driver struct {
	opts   options
	engine *acpclient.Engine
}

// New 创建通用 Zed ACP 驱动实例。
func New(opts ...Option) *Driver {
	o := options{
		defaultBinary: "agy",
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	d := &Driver{opts: o}
	d.engine = acpclient.NewEngine(acpclient.Config{
		DriverName:        driverName,
		DefaultBinary:     o.defaultBinary,
		StateRootDir:      o.stateRootDir,
		HolderBinary:      o.holderBinary,
		OwnerID:           o.ownerID,
		NodeID:            o.nodeID,
		CapabilityMatrix:  o.capabilityMatrix,
		BuildExtraArgs:    d.resolveArgs,
		SupportResume:     true,
		SupportFork:       true,
		SupportLoad:       true,
		SupportsHTTPMCP:   true,
		EvidenceTraceRefs: o.evidenceTraceRefs,
	})
	return d
}

// resolveTargetBinary 根据 SpawnSpec.Binary / SpawnSpec.Mode 与默认配置解析目标 ACP 可执行文件。
func (d *Driver) resolveTargetBinary(spec spi.SpawnSpec) string {
	if spec.Binary != "" {
		return spec.Binary
	}
	switch strings.ToLower(strings.TrimSpace(spec.Mode)) {
	case "agy", "antigravity":
		return "agy"
	case "codex-acp", "codex":
		return "codex-acp"
	case "opencode", "opencode-acp":
		return "opencode"
	case "dsh", "dsh-acp":
		return "dsh"
	default:
		return d.opts.defaultBinary
	}
}

// resolveArgs 为 agy / codex-acp / opencode / dsh 或自定义默认参数构造 ACP 启动参数。
func (d *Driver) resolveArgs(spec spi.SpawnSpec) []string {
	mode := strings.ToLower(strings.TrimSpace(spec.Mode))
	if d.opts.hasCustomArgs && (spec.Binary == "" || spec.Binary == d.opts.defaultBinary) && (mode == "" || mode == "acp") {
		return append([]string(nil), d.opts.defaultArgs...)
	}

	switch mode {
	case "agy", "antigravity":
		return []string{"acp", "--stdio"}
	case "codex-acp", "codex":
		return nil
	case "opencode", "opencode-acp":
		return []string{"acp"}
	case "dsh", "dsh-acp":
		return []string{"--profile", "acp"}
	}

	bin := spec.Binary
	if bin == "" {
		bin = d.opts.defaultBinary
	}
	switch strings.ToLower(filepath.Base(bin)) {
	case "agy":
		return []string{"acp", "--stdio"}
	case "codex-acp":
		return nil
	case "opencode":
		return []string{"acp"}
	case "dsh":
		return []string{"--profile", "acp"}
	default:
		if d.opts.hasCustomArgs {
			return append([]string(nil), d.opts.defaultArgs...)
		}
		return nil
	}
}

func (d *Driver) normalizeSpawnSpec(spec spi.SpawnSpec) spi.SpawnSpec {
	spec.Binary = d.resolveTargetBinary(spec)
	return spec
}

// Probe 按五元组探测目标 ACP 二进制能力。
func (d *Driver) Probe(ctx context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	if spec.Binary == "" {
		spec.Binary = d.resolveTargetBinary(spi.SpawnSpec{Mode: spec.Mode})
	}
	return d.engine.Probe(ctx, spec)
}

// Spawn 通过 nerv-holder 启动目标 ACP 子进程并完成 initialize + session/new 握手。
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.Spawn(ctx, key, d.normalizeSpawnSpec(spec))
}

// Adopt 诚实返回 AdoptUnsupported（ACP over stdio 绑定父进程管道）。
func (d *Driver) Adopt(ctx context.Context, key *nervv1.OpKey, endpoint spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	return d.engine.Adopt(ctx, key, endpoint)
}

// Bridge 通用 ACP 驱动不支持进程内桥接，诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) Bridge(ctx context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.Bridge(ctx, key, hs)
}

// ForkFromHandoff 基于厂商无关 handoff.json 派生干净的 ACP 新会话。
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	spec.Spawn = d.normalizeSpawnSpec(spec.Spawn)
	return d.engine.ForkFromHandoff(ctx, key, spec)
}

// Observe 返回只读旁观句柄。
func (d *Driver) Observe(ctx context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	return d.engine.Observe(ctx, loc)
}

// Resume 启动 ACP 子进程并调用 session/resume 恢复原会话。
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	spec.Spawn = d.normalizeSpawnSpec(spec.Spawn)
	return d.engine.Resume(ctx, key, spec)
}

// SubmitTurn 发送 ACP session/prompt 开启新回合。
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	return d.engine.SubmitTurn(ctx, h, key, frame)
}

// Steer ACP 不提供原生热转向，诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) Steer(ctx context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	return d.engine.Steer(ctx, h, key, payload)
}

// CancelTurn 经非阻塞通道发送 ACP session/cancel 取消在途回合。
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	return d.engine.CancelTurn(ctx, h, key, turnID)
}

// StreamEvents 订阅纯客观事实事件流。
func (d *Driver) StreamEvents(ctx context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	return d.engine.StreamEvents(ctx, h, after)
}

// ListPending 列举当前连接内存中未决的 ACP 原生权限请求。
func (d *Driver) ListPending(ctx context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	return d.engine.ListPending(ctx, h)
}

// ForwardPermissionReply 校验 10 元组 RequestKey 并回送 ACP session/request_permission 答复。
func (d *Driver) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	return d.engine.ForwardPermissionReply(ctx, key, reqKey, decision)
}

// Quiesce 经 nerv-holder 观测进程组与后代进程树静止状态（正交于 turn_open）。
func (d *Driver) Quiesce(ctx context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	return d.engine.Quiesce(ctx, h)
}

// Close 显式区分 CloseDetach 与 CloseTerminateOwned。
func (d *Driver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	return d.engine.Close(ctx, h, key, mode)
}

// Lookup 全域统一幂等核对（不依赖存活 Handle）。
func (d *Driver) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	return d.engine.Lookup(ctx, key)
}

// Reattach 实现 spi.HolderReattacher，委托底层 ACP Engine 重附着存活的 holder.sock。
func (d *Driver) Reattach(ctx context.Context, h spi.Handle, lastOffset spi.EventOffset) error {
	return d.engine.Reattach(ctx, h, lastOffset)
}

// CleanupHolderUDS 实现 spi.HolderCleaner，委托底层 ACP Engine 最佳努力清理残余 holder.sock。
func (d *Driver) CleanupHolderUDS(ctx context.Context, h spi.Handle) error {
	return d.engine.CleanupHolderUDS(ctx, h)
}

// InspectHolder 实现 spi.HolderInspector，委托底层 ACP Engine 返回受管 holder 诊断元信息。
func (d *Driver) InspectHolder(ctx context.Context, h spi.Handle) (spi.HolderRuntimeInfo, error) {
	return d.engine.InspectHolder(ctx, h)
}
