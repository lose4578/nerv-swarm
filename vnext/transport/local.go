// Package transport 提供 NERV vNext 的零开销单机默认池、基于嵌入式 NATS/LeafNode 的
// 透明多机算力池、跨节点 Runner 代理以及基于可插拔认证的跨机内容寻址对象传输。
package transport

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// Pool 抽象单机 LocalPool 与多机 MeshPool 的统一资源池门面。
type Pool interface {
	NodeID() string
	Runner() core.Runner
	Store() core.Store
	ListNodes() []core.PoolNode
	Close() error
}

// LocalConfig 配置零开销单机默认资源池。
type LocalConfig struct {
	NodeID       string
	Name         string
	Runner       core.Runner
	Store        core.Store
	MaxAgents    int
	ActiveAgents func() int
}

// LocalPool 封装单机 core.Runner 与 core.Store，零 NATS 启动开销，
// 始终返回单个本机在线节点 core.PoolNode{Local: true, Online: true, ...}。
type LocalPool struct {
	nodeID       string
	name         string
	runner       core.Runner
	store        core.Store
	maxAgents    int
	activeAgents func() int
}

var _ Pool = (*LocalPool)(nil)

// NewLocalPool 构造单机默认资源池，不启动任何网络监听或后台协程。
func NewLocalPool(cfg LocalConfig) (*LocalPool, error) {
	if cfg.Runner == nil {
		return nil, fmt.Errorf("%w: LocalPool.Runner 不能为空", core.ErrInvalidArgument)
	}
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: LocalPool.Store 不能为空", core.ErrInvalidArgument)
	}
	if cfg.MaxAgents < 0 {
		return nil, fmt.Errorf("%w: LocalPool.MaxAgents 不能为负数 (%d)", core.ErrInvalidArgument, cfg.MaxAgents)
	}

	nodeID := strings.TrimSpace(cfg.NodeID)
	if nodeID == "" {
		nodeID = "local"
	}
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = nodeID
	}

	return &LocalPool{
		nodeID:       nodeID,
		name:         name,
		runner:       cfg.Runner,
		store:        cfg.Store,
		maxAgents:    cfg.MaxAgents,
		activeAgents: cfg.ActiveAgents,
	}, nil
}

// NodeID 返回本机节点标识。
func (p *LocalPool) NodeID() string {
	return p.nodeID
}

// Runner 直接返回底层本机 core.Runner，零包装开销。
func (p *LocalPool) Runner() core.Runner {
	return p.runner
}

// Store 直接返回底层本机 core.Store，零包装开销。
func (p *LocalPool) Store() core.Store {
	return p.store
}

// PoolNodes 查询本机实时驱动能力并构造单节点快照（可直接注入 mcp.PoolProvider）。
func (p *LocalPool) PoolNodes(ctx context.Context) ([]core.PoolNode, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	harnesses, err := p.runner.Harnesses(ctx)
	if err != nil {
		return nil, fmt.Errorf("查询本机 Harness 能力失败: %w", err)
	}
	active := 0
	if p.activeAgents != nil {
		active = p.activeAgents()
	}
	return []core.PoolNode{
		{
			NodeID:       p.nodeID,
			Name:         p.name,
			Local:        true,
			Online:       true,
			OS:           runtime.GOOS,
			Arch:         runtime.GOARCH,
			Harnesses:    cloneCapabilities(harnesses),
			ActiveAgents: active,
			MaxAgents:    p.maxAgents,
			LastSeenAt:   time.Now().UTC(),
		},
	}, nil
}

// ListNodes 返回包含单本机在线节点的快照列表（供 agent(pool) 与 vnext/api 消费）。
func (p *LocalPool) ListNodes() []core.PoolNode {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nodes, err := p.PoolNodes(ctx)
	if err == nil {
		return nodes
	}
	active := 0
	if p.activeAgents != nil {
		active = p.activeAgents()
	}
	return []core.PoolNode{
		{
			NodeID:       p.nodeID,
			Name:         p.name,
			Local:        true,
			Online:       true,
			OS:           runtime.GOOS,
			Arch:         runtime.GOARCH,
			ActiveAgents: active,
			MaxAgents:    p.maxAgents,
			LastSeenAt:   time.Now().UTC(),
		},
	}
}

// Close 对单机默认池为空操作（底层 Runner 与 Store 生命周期由调用方管理）。
func (p *LocalPool) Close() error {
	return nil
}

func cloneCapabilities(in []core.HarnessCapability) []core.HarnessCapability {
	if len(in) == 0 {
		return nil
	}
	out := make([]core.HarnessCapability, len(in))
	for i, c := range in {
		cp := c
		if len(c.Models) > 0 {
			cp.Models = append([]string(nil), c.Models...)
		}
		out[i] = cp
	}
	return out
}
