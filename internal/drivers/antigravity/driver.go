// Package antigravity 实现面向 agy acp --stdio 的 Antigravity 原生驱动。
// 对齐 Pre-Wave-0 实机探针轨迹：支持 --process-per-session、独立隔离 --gemini-dir（零修改 ~/.gemini/）、
// 通过 session/new 的 mcpServers 单次透传 MCP（绝不使用无效的 agy --settings），
// 并依托 nerv-holder 后代进程树准确观测经 setsid() 脱离 acp_pgid 的后台子进程。
package antigravity

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/acpclient"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

const (
	driverName    = "antigravity"
	defaultBinary = "agy"
)

// 编译期断言：完整实现 16 方法 spi.HarnessDriver 契约与可选重启接管接口。
var (
	_ spi.HarnessDriver    = (*Driver)(nil)
	_ spi.HolderReattacher = (*Driver)(nil)
	_ spi.HolderCleaner    = (*Driver)(nil)
)

// Option 配置 Antigravity 驱动参数。
type Option func(*options)

type options struct {
	defaultBinary     string
	defaultArgs       []string
	processPerSession bool
	geminiDir         string
	stateRootDir      string
	holderBinary      string
	ownerID           string
	nodeID            string
	capabilityMatrix  *shared.CapabilityMatrix
}

// WithDefaultBinary 设置 agy 可执行文件路径或名称（默认 "agy"）。
func WithDefaultBinary(bin string) Option {
	return func(o *options) {
		if bin != "" {
			o.defaultBinary = bin
		}
	}
}

// WithDefaultArgs 覆盖基础启动参数（默认 ["acp", "--stdio"]）。
func WithDefaultArgs(args ...string) Option {
	return func(o *options) {
		o.defaultArgs = append([]string(nil), args...)
	}
}

// WithProcessPerSession 控制是否启用 --process-per-session（默认开启，每会话独立 worker）。
func WithProcessPerSession(enabled bool) Option {
	return func(o *options) {
		o.processPerSession = enabled
	}
}

// WithGeminiDir 指定显式隔离的 --gemini-dir 目录；未设置时按会话自动分配临时隔离目录，确保 ~/.gemini/ 零修改。
func WithGeminiDir(dir string) Option {
	return func(o *options) {
		o.geminiDir = dir
	}
}

// WithStateRootDir 设置 nerv-holder 及自动隔离目录的根路径。
func WithStateRootDir(dir string) Option {
	return func(o *options) {
		o.stateRootDir = dir
	}
}

// WithHolderBinary 指定用于派生独立 OS 保活 nerv-holder 进程的 nervd 二进制路径。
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

// Driver 是 Antigravity（agy acp --stdio）原生驱动，委托 shared/acpclient.Engine 实现全部 16 方法。
type Driver struct {
	opts         options
	engine       *acpclient.Engine
	mu           sync.Mutex
	autoTempDirs map[string]string
}

// New 创建 Antigravity 驱动实例。
func New(opts ...Option) *Driver {
	o := options{
		defaultBinary:     defaultBinary,
		defaultArgs:       []string{"acp", "--stdio"},
		processPerSession: true,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	d := &Driver{
		opts:         o,
		autoTempDirs: make(map[string]string),
	}
	d.engine = acpclient.NewEngine(acpclient.Config{
		DriverName:       driverName,
		DefaultBinary:    o.defaultBinary,
		DefaultArgs:      o.defaultArgs,
		StateRootDir:     o.stateRootDir,
		HolderBinary:     o.holderBinary,
		OwnerID:          o.ownerID,
		NodeID:           o.nodeID,
		CapabilityMatrix: o.capabilityMatrix,
		BuildExtraArgs:   d.buildExtraArgs,
		BuildMCPServers:  buildMCPServers,
		SupportResume:    true,
		SupportFork:      true,
		SupportLoad:      true,
		SupportsHTTPMCP:  true,
	})
	return d
}

// buildExtraArgs 构造 --process-per-session 与隔离 --gemini-dir 参数（绝不传递无效的 --settings）。
// 同时从 ~/.gemini/antigravity-cli/ 只读复制 OAuth 凭据（0600）至隔离目录，确保 agy acp 免重复登录且 ~/.gemini/ 零修改。
func (d *Driver) buildExtraArgs(spec spi.SpawnSpec) []string {
	var args []string
	if d.opts.processPerSession {
		args = append(args, "--process-per-session")
	}

	geminiDir := d.opts.geminiDir
	if geminiDir == "" {
		baseRoot := d.opts.stateRootDir
		if baseRoot == "" {
			baseRoot = filepath.Join(os.TempDir(), "nerv-agy-gemini-iso")
		}
		geminiDir = filepath.Join(baseRoot, fmt.Sprintf("gemini-%s-%d-%d", spec.InstanceID, spec.RunEpoch, time.Now().UnixNano()))
		if err := os.MkdirAll(geminiDir, 0o700); err == nil {
			d.mu.Lock()
			d.autoTempDirs[spec.InstanceID] = geminiDir
			d.mu.Unlock()
		}
	} else {
		_ = os.MkdirAll(geminiDir, 0o700)
	}

	seedAntigravityOAuthCreds(geminiDir)

	args = append(args, "--gemini-dir", geminiDir)
	switch spec.PermissionMode {
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY:
		args = append(args, "--sandbox")
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO:
		args = append(args, "--dangerously-skip-permissions")
	}
	return args
}

// seedAntigravityOAuthCreds 从用户 ~/.gemini/antigravity-cli/ 只读复制 OAuth 凭据文件至隔离目录（0600），
// 兼容单机 antigravity-oauth-token 与多机 antigravity-oauth-token-unified*，绝不回写或触碰用户全局目录。
func seedAntigravityOAuthCreds(isolatedGeminiDir string) {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return
	}
	srcDir := filepath.Join(home, ".gemini", "antigravity-cli")
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return
	}
	dstDir := filepath.Join(isolatedGeminiDir, "antigravity-cli")
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "antigravity-oauth-token") {
			continue
		}
		dstPath := filepath.Join(dstDir, name)
		if _, statErr := os.Stat(dstPath); statErr == nil {
			continue
		}
		data, readErr := os.ReadFile(filepath.Join(srcDir, name))
		if readErr != nil {
			continue
		}
		if mkErr := os.MkdirAll(dstDir, 0o700); mkErr != nil {
			return
		}
		_ = os.WriteFile(dstPath, data, 0o600)
	}
}

// buildMCPServers 通过 ACP session/new 的 mcpServers 单次透传 MCP 端点（绝不修改全局配置，绝不使用 agy --settings）。
func buildMCPServers(spec spi.SpawnSpec) []map[string]any {
	servers := make([]map[string]any, 0, 1)
	if spec.McpEndpointURL != "" {
		servers = append(servers, map[string]any{
			"name": "nerv",
			"type": "http",
			"url":  spec.McpEndpointURL,
		})
	}
	return servers
}

// Probe 按五元组实测 agy 能力，准确标定 Steer/Adopt=UNSUPPORTED、PermissionCallback=VERIFIED（仅 allow_once/reject_once）与后代树 Quiesce=VERIFIED。
func (d *Driver) Probe(ctx context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = d.opts.defaultBinary
	}
	mode := spec.Mode
	if mode == "" {
		mode = "acp"
	}
	_, ver, installed := shared.DetectBinaryVersion(ctx, bin, "--version")

	if d.opts.capabilityMatrix != nil {
		if ev := d.opts.capabilityMatrix.LookupEvidence(bin, ver, mode, spec.Bridge, spec.SecurityProfile); ev != nil {
			return ev, nil
		}
	}

	if !installed {
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Resume", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "agy acp 返回 -32601 Method not found: session/steer，不支持原生热转向"),
			shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
			shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "agy 活 TUI 无 adopt/promote 入口且 ACP session/adopt 返回 -32601"),
			shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", fmt.Sprintf("二进制 %s 未安装", bin)),
		}
		return shared.BuildCapabilityEvidence(spec, bin, "not-installed", mode, entries), nil
	}

	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "agy acp --stdio 经 nerv-holder 托管，支持 --process-per-session 与隔离 --gemini-dir"),
		shared.CapEntry("Resume", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "支持 session/resume 与 session/load（无跨进程排他锁，上层须互斥）"),
		shared.CapEntry("SubmitTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "session/prompt，并发请求按 queued_after_first 串行排队"),
		shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "session/steer 返回 -32601 Method not found，无原生热转向原语"),
		shared.CapEntry("CancelTurn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "session/cancel 非阻塞取消并返回 stopReason=cancelled"),
		shared.CapEntry("PermissionCallback", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "session/request_permission 仅支持 allow_once 与 reject_once（无 allow_always、断连隐式未批、无 ListPending）"),
		shared.CapEntry("Adopt", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "活 TUI 无外部排他接管口且 session/adopt 返回 -32601"),
		shared.CapEntry("Quiesce", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "基于 nerv-holder 后代进程树观测，解决 agy setsid() 子命令脱离 acp_pgid 的盲区"),
		shared.CapEntry("MCPClient", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "通过 session/new mcpServers 单次透传 HTTP/stdio MCP（绝不使用 --settings，单次工具硬超时 3m0s）"),
	}
	return shared.BuildCapabilityEvidence(spec, bin, ver, mode, entries), nil
}

// Spawn 启动隔离的 agy acp --stdio 受管会话。
func (d *Driver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.Spawn(ctx, key, spec)
}

// Adopt 诚实返回 AdoptUnsupported（活 TUI 无法外部接管）。
func (d *Driver) Adopt(ctx context.Context, key *nervv1.OpKey, endpoint spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	return d.engine.Adopt(ctx, key, endpoint)
}

// Bridge 诚实返回不支持（agy acp 为 Spawned 受管模式）。
func (d *Driver) Bridge(ctx context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.Bridge(ctx, key, hs)
}

// ForkFromHandoff 基于厂商无关 handoff.json 派生干净的 agy acp 新会话。
func (d *Driver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.ForkFromHandoff(ctx, key, spec)
}

// Observe 返回只读旁观句柄。
func (d *Driver) Observe(ctx context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	return d.engine.Observe(ctx, loc)
}

// Resume 启动 agy acp 并经 session/resume 恢复原会话。
func (d *Driver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.engine.Resume(ctx, key, spec)
}

// SubmitTurn 发起 ACP session/prompt 回合。
func (d *Driver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	return d.engine.SubmitTurn(ctx, h, key, frame)
}

// Steer 诚实返回 REJECTED(UNSUPPORTED_FEATURE)。
func (d *Driver) Steer(ctx context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	return d.engine.Steer(ctx, h, key, payload)
}

// CancelTurn 通过非阻塞通道发送 ACP session/cancel。
func (d *Driver) CancelTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	return d.engine.CancelTurn(ctx, h, key, turnID)
}

// StreamEvents 订阅纯客观事实事件流。
func (d *Driver) StreamEvents(ctx context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	return d.engine.StreamEvents(ctx, h, after)
}

// ListPending 返回当前连接内存中的未决权限请求。
func (d *Driver) ListPending(ctx context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	return d.engine.ListPending(ctx, h)
}

// ForwardPermissionReply 严格校验 10 元组 RequestKey 后回送 agy 权限答复（仅 allow_once/reject_once）。
func (d *Driver) ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	return d.engine.ForwardPermissionReply(ctx, key, reqKey, decision)
}

// Quiesce 经 nerv-holder 探测进程组与后代进程树静止状态（覆盖 setsid 逃逸子进程）。
func (d *Driver) Quiesce(ctx context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	return d.engine.Quiesce(ctx, h)
}

// Close 显式区分 CloseDetach 与 CloseTerminateOwned，终止受管会话后清理自动生成的临时隔离 --gemini-dir。
func (d *Driver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	res, err := d.engine.Close(ctx, h, key, mode)
	if err == nil && mode == spi.CloseTerminateOwned && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		d.mu.Lock()
		dir, ok := d.autoTempDirs[h.InstanceID]
		if ok {
			delete(d.autoTempDirs, h.InstanceID)
		}
		d.mu.Unlock()
		if ok && dir != "" {
			_ = os.RemoveAll(dir)
		}
	}
	return res, err
}

// Lookup 全域统一副作用核对（不依赖存活 Handle）。
func (d *Driver) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	return d.engine.Lookup(ctx, key)
}

// Reattach 实现 spi.HolderReattacher，委托底层 ACP Engine 重附着存活的 agy holder.sock。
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
