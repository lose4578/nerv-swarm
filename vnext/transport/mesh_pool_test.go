package transport

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestMeshPoolDualNodeIntegration 在单进程内真实拉起 2 个嵌入式 NATS 节点
// （node-hub + node-leaf 经真实 LeafNode TCP 互联）+ 各自 ArtifactHandler HTTP 服务 + 异构 MockRunner，
// 完整端到端验证节点发现、透明跨机 Spawn/流式 Events/CancelTurn/Kill、跨机对象拉取缓存/防篡改与零泄漏关闭。
func TestMeshPoolDualNodeIntegration(t *testing.T) {
	// 预先稳定基线协程数，供末尾零泄漏断言使用。
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	ctx := context.Background()

	hubStore := newTestMemStore()
	leafStore := newTestMemStore()

	hubRunner := newTestMockRunner([]core.HarnessCapability{
		{Name: "claude", Available: true, NativeFork: true, NativeSteer: true, Models: []string{"claude-opus-4-6"}},
	}, nil)
	leafRunner := newTestMockRunner([]core.HarnessCapability{
		{Name: "codex", Available: true, NativeFork: false, NativeSteer: true, Models: []string{"gpt-5.4"}},
	}, nil)

	hubArtSrv := startTestArtifactServer(t, hubStore, nil, nil)
	leafArtSrv := startTestArtifactServer(t, leafStore, nil, nil)

	hub, err := NewMeshPool(MeshConfig{
		Mode:             ModeHub,
		NodeID:           "node-hub",
		Name:             "主控中心",
		ClientListenAddr: "127.0.0.1:0",
		LeafListenAddr:   "127.0.0.1:0",
		LocalRunner:      hubRunner,
		LocalStore:       hubStore,
		ArtifactHTTPAddr: hubArtSrv.URL,
		AnnounceInterval: 150 * time.Millisecond,
		NodeTTL:          600 * time.Millisecond,
		RPCTimeout:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("构造 node-hub MeshPool 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 node-hub 失败: %v", err)
	}

	leaf, err := NewMeshPool(MeshConfig{
		Mode:               ModeLeaf,
		NodeID:             "node-leaf",
		Name:               "远端算力节点",
		ClientListenAddr:   "127.0.0.1:0",
		HubURL:             hub.LeafURL(),
		LocalRunner:        leafRunner,
		LocalStore:         leafStore,
		ArtifactHTTPAddr:   leafArtSrv.URL,
		AnnounceInterval:   150 * time.Millisecond,
		NodeTTL:            600 * time.Millisecond,
		RPCTimeout:         5 * time.Second,
		LeafConnectTimeout: 5 * time.Second,
	})
	if err != nil {
		_ = hub.Close()
		t.Fatalf("构造 node-leaf MeshPool 失败: %v", err)
	}
	if err := leaf.Start(ctx); err != nil {
		_ = hub.Close()
		t.Fatalf("启动 node-leaf 失败: %v", err)
	}

	// 记录端口地址，用于关闭后的端口释放校验。
	hubClientAddr := strings.TrimPrefix(hub.ClientURL(), "nats://")
	hubLeafAddr := hub.LeafListenAddr()
	leafClientAddr := strings.TrimPrefix(leaf.ClientURL(), "nats://")

	// ========== 1. 自动节点发现与异构 Harness 聚合 ==========
	waitUntil(t, 3*time.Second, "node-hub 发现双在线节点及 ArtifactHTTPAddr", func() bool {
		nodes := hub.ListNodes()
		if len(nodes) != 2 {
			return false
		}
		for _, n := range nodes {
			if !n.Online {
				return false
			}
		}
		return len(hub.OnlinePeerArtifactAddrs()) == 1
	})
	waitUntil(t, 3*time.Second, "node-leaf 发现双在线节点", func() bool {
		nodes := leaf.ListNodes()
		return len(nodes) == 2 && nodes[0].Online && nodes[1].Online
	})

	hubNodes := hub.ListNodes()
	if !hubNodes[0].Local || hubNodes[0].NodeID != "node-hub" {
		t.Fatalf("本机节点应排首位，实际: %+v", hubNodes)
	}
	if hubNodes[1].Local || hubNodes[1].NodeID != "node-leaf" || len(hubNodes[1].Harnesses) != 1 || hubNodes[1].Harnesses[0].Name != "codex" {
		t.Fatalf("远端 node-leaf 发现结果异常: %+v", hubNodes[1])
	}

	pooled := hub.PooledRunner()
	caps, err := pooled.Harnesses(ctx)
	if err != nil {
		t.Fatalf("聚合跨节点 Harnesses 失败: %v", err)
	}
	if len(caps) != 2 || caps[0].Name != "claude" || caps[1].Name != "codex" {
		t.Fatalf("跨节点 Harness 聚合去重结果异常: %+v", caps)
	}
	if !leaf.PooledRunner().SupportsNativeFork("claude") {
		t.Fatalf("node-leaf 应通过在线集群能力感知 claude 支持原生 Fork")
	}

	// ========== 2. 透明跨节点 Spawn("codex") + 流式 Events + CancelTurn + Kill ==========
	handle, err := pooled.Spawn(ctx, core.SpawnRequest{
		SwarmID:   "sw-dual",
		AgentID:   "agent-codex-1",
		AgentName: "coder",
		Role:      core.AgentRoleWorker,
		Harness:   "codex",
		WorkDir:   "/tmp/work",
	})
	if err != nil {
		t.Fatalf("在 node-hub 透明 Spawn(codex) 失败: %v", err)
	}
	if nodeID, ok := pooled.NodeOf(handle.AgentID); !ok || nodeID != "node-leaf" {
		t.Fatalf("codex 会话应透明路由至 node-leaf，实际: node=%q ok=%v", nodeID, ok)
	}
	if leafRunner.spawnCount.Load() != 1 || hubRunner.spawnCount.Load() != 0 {
		t.Fatalf("执行计数不符预期: leafSpawn=%d hubSpawn=%d", leafRunner.spawnCount.Load(), hubRunner.spawnCount.Load())
	}

	evCtx, evCancel := context.WithCancel(ctx)
	defer evCancel()
	evCh, err := pooled.Events(evCtx, handle)
	if err != nil {
		t.Fatalf("订阅远端会话事件流失败: %v", err)
	}

	turnID, err := pooled.SendTurn(ctx, handle, core.TurnRequest{Prompt: "ping-leaf"})
	if err != nil {
		t.Fatalf("远端 SendTurn 失败: %v", err)
	}

	// 收取完整流式事件序列：turn_started -> output_delta -> turn_done
	var gotStarted, gotDone bool
	var deltaText strings.Builder
	deadline := time.After(5 * time.Second)
	for !gotDone {
		select {
		case ev, ok := <-evCh:
			if !ok {
				t.Fatalf("收到 turn_done 前远端事件通道意外关闭")
			}
			if ev.TurnID != turnID {
				continue
			}
			switch ev.Kind {
			case core.RunnerEventTurnStarted:
				gotStarted = true
			case core.RunnerEventOutputDelta:
				deltaText.WriteString(ev.Text)
			case core.RunnerEventTurnDone:
				gotDone = true
			}
		case <-deadline:
			t.Fatalf("等待远端流式 RunnerEvent 超时 (started=%v delta=%q done=%v)", gotStarted, deltaText.String(), gotDone)
		}
	}
	if !gotStarted || deltaText.String() != "chunk1:ping-leaf" {
		t.Fatalf("远端流式事件异常: started=%v delta=%q", gotStarted, deltaText.String())
	}

	// 验证远端 CancelTurn：发一个慢回合，收到 turn_started 后远程取消，应收到 turn_failed
	slowTurnID, err := pooled.SendTurn(ctx, handle, core.TurnRequest{Prompt: "slow:long-job"})
	if err != nil {
		t.Fatalf("远端慢回合 SendTurn 失败: %v", err)
	}
	waitForEvent := func(wantKind core.RunnerEventKind, wantTurnID string) core.RunnerEvent {
		t.Helper()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		for {
			select {
			case ev, ok := <-evCh:
				if !ok {
					t.Fatalf("等待事件 %s 时通道提前关闭", wantKind)
				}
				if wantTurnID != "" && ev.TurnID != wantTurnID {
					continue
				}
				if ev.Kind == wantKind {
					return ev
				}
			case <-timer.C:
				t.Fatalf("等待远端事件 %s (turn=%s) 超时", wantKind, wantTurnID)
			}
		}
	}
	waitForEvent(core.RunnerEventTurnStarted, slowTurnID)

	if err := pooled.CancelTurn(ctx, handle, slowTurnID); err != nil {
		t.Fatalf("远端 CancelTurn 失败: %v", err)
	}
	failedEv := waitForEvent(core.RunnerEventTurnFailed, slowTurnID)
	if failedEv.Error == "" {
		t.Fatalf("远端 CancelTurn 后 turn_failed 应携带错误信息")
	}
	if leafRunner.cancelCount.Load() != 1 {
		t.Fatalf("期望 node-leaf 收到 1 次 CancelTurn，实际: %d", leafRunner.cancelCount.Load())
	}

	// 验证远端 Kill 与 RunnerEventExited 送达及通道关闭
	if err := pooled.Kill(ctx, handle); err != nil {
		t.Fatalf("远端 Kill 失败: %v", err)
	}
	waitForEvent(core.RunnerEventExited, "")
	select {
	case _, ok := <-evCh:
		if ok {
			t.Fatalf("收到 RunnerEventExited 后事件通道应立即关闭")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("等待远端事件通道关闭超时")
	}
	if leafRunner.killCount.Load() != 1 {
		t.Fatalf("期望 node-leaf 收到 1 次 Kill，实际: %d", leafRunner.killCount.Load())
	}

	// 验证携带 InitialPrompt 的远端 Spawn 不丢任何早期事件（归功于预订阅 LS+ 保序）
	initHandle, err := pooled.Spawn(ctx, core.SpawnRequest{
		SwarmID:       "sw-dual",
		AgentID:       "agent-codex-init",
		AgentName:     "init-coder",
		Role:          core.AgentRoleWorker,
		Harness:       "codex",
		WorkDir:       "/tmp/work",
		InitialPrompt: "early-hello",
	})
	if err != nil {
		t.Fatalf("携带 InitialPrompt 远端 Spawn 失败: %v", err)
	}
	initEvCh, err := pooled.Events(evCtx, initHandle)
	if err != nil {
		t.Fatalf("订阅 InitialPrompt 远端事件流失败: %v", err)
	}
	var initDelta strings.Builder
	initDone := false
	initDeadline := time.After(5 * time.Second)
	for !initDone {
		select {
		case ev, ok := <-initEvCh:
			if !ok {
				t.Fatalf("InitialPrompt 远端事件流提前关闭")
			}
			if ev.Kind == core.RunnerEventOutputDelta {
				initDelta.WriteString(ev.Text)
			}
			if ev.Kind == core.RunnerEventTurnDone {
				initDone = true
			}
		case <-initDeadline:
			t.Fatalf("等待 InitialPrompt 远端首回合事件超时，当前 delta=%q", initDelta.String())
		}
	}
	if initDelta.String() != "chunk1:early-hello" {
		t.Fatalf("InitialPrompt 首回合流式输出不完整: %q", initDelta.String())
	}
	if err := pooled.Kill(ctx, initHandle); err != nil {
		t.Fatalf("清理 initHandle 失败: %v", err)
	}

	// 验证本机 Harness ("claude") 仍直连本机不走远端
	localHandle, err := pooled.Spawn(ctx, core.SpawnRequest{
		SwarmID:   "sw-dual",
		AgentID:   "agent-claude-local",
		AgentName: "planner",
		Role:      core.AgentRoleWorker,
		Harness:   "claude",
		WorkDir:   "/tmp/work",
	})
	if err != nil {
		t.Fatalf("本机 Spawn(claude) 失败: %v", err)
	}
	if nodeID, ok := pooled.NodeOf(localHandle.AgentID); !ok || nodeID != "node-hub" {
		t.Fatalf("本机 claude 应路由至 node-hub，实际: %q", nodeID)
	}
	if hubRunner.spawnCount.Load() != 1 {
		t.Fatalf("本机 Runner 应被调用 1 次，实际: %d", hubRunner.spawnCount.Load())
	}
	if err := pooled.Kill(ctx, localHandle); err != nil {
		t.Fatalf("清理 localHandle 失败: %v", err)
	}

	// ========== 3. 跨机 TransparentStore 拉取、本地缓存命中与篡改硬报错 ==========
	spillBytes := []byte("在 node-leaf 落盘的大载荷输出：用于验证 TransparentStore 跨机透明拉取与缓存")
	leafArt, err := leafStore.PutArtifact(ctx, core.Artifact{
		SwarmID:     "sw-dual",
		OwnerID:     "local",
		ContentType: "text/plain; charset=utf-8",
		Filename:    "leaf-trace.txt",
		Data:        spillBytes,
	})
	if err != nil {
		t.Fatalf("在 node-leaf 写入对象失败: %v", err)
	}

	// 在 node-hub 经 TransparentStore 透明跨机拉取
	pulled, err := hub.Store().GetArtifact(ctx, leafArt.URI)
	if err != nil {
		t.Fatalf("node-hub 透明跨机拉取 %s 失败: %v", leafArt.URI, err)
	}
	if !bytes.Equal(pulled.Data, spillBytes) || pulled.SHA256 != leafArt.SHA256 || pulled.Filename != "leaf-trace.txt" {
		t.Fatalf("跨机拉取对象内容或元数据不符: %+v", pulled)
	}

	// 关闭 node-leaf 的 HTTP 对象服务后，在 node-hub 二次读取必须直接命中本地缓存
	leafArtSrv.Close()
	cachedAgain, err := hub.Store().GetArtifact(ctx, leafArt.URI)
	if err != nil {
		t.Fatalf("关停远端 HTTP 服务后，node-hub 本机缓存命中失败: %v", err)
	}
	if !bytes.Equal(cachedAgain.Data, spillBytes) {
		t.Fatalf("本地缓存二次读取内容不符")
	}

	// 将 node-leaf 的对象服务切至返回篡改数据的恶意端点，验证硬报错且绝不污染缓存
	tamperSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("evil-corrupted-payload"))
	}))
	defer tamperSrv.Close()
	leaf.SetArtifactHTTPAddr(tamperSrv.URL)
	waitUntil(t, 2*time.Second, "node-hub 收到更新后的篡改端点地址", func() bool {
		addrs := hub.OnlinePeerArtifactAddrs()
		return len(addrs) == 1 && addrs[0] == tamperSrv.URL
	})

	genuineSum := sha256.Sum256([]byte("genuine-unseen-artifact"))
	genuineSHA := hex.EncodeToString(genuineSum[:])
	if _, err := hub.Store().GetArtifact(ctx, core.ArtifactURI(genuineSHA)); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("远端返回篡改内容时 TransparentStore 必须硬报 ErrArtifactCorrupted，实际: %v", err)
	}
	if _, err := hubStore.GetArtifact(ctx, genuineSHA); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("篡改内容不得写入 node-hub 本地存储，实际: %v", err)
	}

	// ========== 4. Close() 干净退出无端口/协程泄漏 ==========
	evCancel()
	if err := leaf.Close(); err != nil {
		t.Fatalf("关闭 node-leaf 失败: %v", err)
	}
	if err := leaf.Close(); err != nil {
		t.Fatalf("重复关闭 node-leaf 应幂等返回 nil，实际: %v", err)
	}
	if err := hub.Close(); err != nil {
		t.Fatalf("关闭 node-hub 失败: %v", err)
	}
	hubArtSrv.Close()
	tamperSrv.Close()

	// 验证所有 NATS 监听端口均已释放，不再接受连接
	for _, addr := range []string{hubClientAddr, hubLeafAddr, leafClientAddr} {
		c, dialErr := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if dialErr == nil {
			_ = c.Close()
			t.Fatalf("Close() 后端口 %s 仍在监听，存在端口泄漏", addr)
		}
	}

	// 验证协程数回落至基线附近（允许 Go HTTP/runtime 后台波动 <= 4）
	waitUntil(t, 3*time.Second, "Close() 后后台协程完全回收无泄漏", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseGoroutines+4
	})
}

func TestMeshPoolTokenAuthAndTTLExpiryAndReconnect(t *testing.T) {
	ctx := context.Background()
	const secret = "nerv-mesh-token-42"

	hubRunner := newTestMockRunner([]core.HarnessCapability{{Name: "claude", Available: true}}, nil)
	leafRunner := newTestMockRunner([]core.HarnessCapability{{Name: "codex", Available: true}}, nil)

	hub, err := NewMeshPool(MeshConfig{
		Mode:             ModeHub,
		NodeID:           "auth-hub",
		ClientListenAddr: "127.0.0.1:0",
		LeafListenAddr:   "127.0.0.1:0",
		Token:            secret,
		LocalRunner:      hubRunner,
		AnnounceInterval: 100 * time.Millisecond,
		NodeTTL:          350 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("构造带 Token 的 Hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动带 Token 的 Hub 失败: %v", err)
	}
	leafListenAddr := hub.LeafListenAddr()
	hubURL := hub.LeafURL()

	// 1. 错误 Token 必须建链失败
	badLeaf, err := NewMeshPool(MeshConfig{
		Mode:               ModeLeaf,
		NodeID:             "bad-leaf",
		HubURL:             hubURL,
		Token:              "wrong-token",
		LocalRunner:        leafRunner,
		AnnounceInterval:   100 * time.Millisecond,
		NodeTTL:            350 * time.Millisecond,
		LeafConnectTimeout: 400 * time.Millisecond,
	})
	if err != nil {
		_ = hub.Close()
		t.Fatalf("构造 bad-leaf 失败: %v", err)
	}
	if err := badLeaf.Start(ctx); err == nil {
		_ = badLeaf.Close()
		_ = hub.Close()
		t.Fatalf("错误 Token 的 LeafNode 应拒绝建链并报错")
	}

	// 2. 正确 Token 正常建链与发现
	leaf, err := NewMeshPool(MeshConfig{
		Mode:                  ModeLeaf,
		NodeID:                "good-leaf",
		HubURL:                hubURL,
		Token:                 secret,
		LocalRunner:           leafRunner,
		AnnounceInterval:      100 * time.Millisecond,
		NodeTTL:               350 * time.Millisecond,
		LeafConnectTimeout:    3 * time.Second,
		LeafReconnectInterval: 100 * time.Millisecond,
	})
	if err != nil {
		_ = hub.Close()
		t.Fatalf("构造 good-leaf 失败: %v", err)
	}
	if err := leaf.Start(ctx); err != nil {
		_ = hub.Close()
		t.Fatalf("正确 Token 的 good-leaf 启动失败: %v", err)
	}
	defer func() { _ = leaf.Close() }()

	waitUntil(t, 3*time.Second, "good-leaf 发现 auth-hub 在线", func() bool {
		_, online := leaf.isPeerOnline("auth-hub")
		return online
	})

	// 3. 模拟 Hub 失联 -> 验证下线/TTL 标记 Online=false -> 原端口重启 Hub -> 验证 Leaf 自动重连恢复 Online=true
	if err := hub.Close(); err != nil {
		t.Fatalf("关闭首个 Hub 失败: %v", err)
	}
	waitUntil(t, 2*time.Second, "Hub 下线后 good-leaf 将其标记为 Online=false", func() bool {
		for _, n := range leaf.ListNodes() {
			if n.NodeID == "auth-hub" {
				return !n.Online
			}
		}
		return false
	})

	// 模拟静默过期（注入一个不发 goodbye 的虚拟节点，等待超过 NodeTTL 后自动变为 Online=false）
	leaf.mu.Lock()
	leaf.peers["ghost-node"] = &peerEntry{
		node:         core.PoolNode{NodeID: "ghost-node", Online: true},
		lastObserved: time.Now().Add(-time.Second),
		online:       true,
	}
	leaf.mu.Unlock()
	if _, online := leaf.isPeerOnline("ghost-node"); online {
		t.Fatalf("超过 NodeTTL 未发心跳的节点必须自动标记为 Online=false")
	}

	// 在相同 LeafListenAddr 上拉起新 Hub，验证 ModeLeaf 自动重连并恢复在线
	hub2, err := NewMeshPool(MeshConfig{
		Mode:             ModeHub,
		NodeID:           "auth-hub",
		ClientListenAddr: "127.0.0.1:0",
		LeafListenAddr:   leafListenAddr,
		Token:            secret,
		LocalRunner:      hubRunner,
		AnnounceInterval: 100 * time.Millisecond,
		NodeTTL:          500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("重建 Hub 失败: %v", err)
	}
	if err := hub2.Start(ctx); err != nil {
		t.Fatalf("重启 Hub 失败: %v", err)
	}
	defer func() { _ = hub2.Close() }()

	waitUntil(t, 4*time.Second, "good-leaf 断线自动重连至重启后的 Hub 并恢复 Online=true", func() bool {
		_, leafSeesHub := leaf.isPeerOnline("auth-hub")
		_, hubSeesLeaf := hub2.isPeerOnline("good-leaf")
		return leafSeesHub && hubSeesLeaf
	})
}

func TestPooledRunnerLoadBalancingAndSpawnOnNodeAndFork(t *testing.T) {
	ctx := context.Background()

	hubRunner := newTestMockRunner([]core.HarnessCapability{
		{Name: "claude", Available: true, NativeFork: true},
	}, nil)
	leaf1Runner := newTestMockRunner([]core.HarnessCapability{
		{Name: "codex", Available: true, NativeFork: false},
		{Name: "opencode", Available: true, NativeFork: true},
	}, nil)
	leaf2Runner := newTestMockRunner([]core.HarnessCapability{
		{Name: "codex", Available: true, NativeFork: false},
	}, nil)

	hub, err := NewMeshPool(MeshConfig{
		Mode:             ModeHub,
		NodeID:           "lb-hub",
		LocalRunner:      hubRunner,
		AnnounceInterval: 100 * time.Millisecond,
		NodeTTL:          600 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("构造 lb-hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 lb-hub 失败: %v", err)
	}
	defer func() { _ = hub.Close() }()

	leaf1, err := NewMeshPool(MeshConfig{
		Mode:             ModeLeaf,
		NodeID:           "lb-leaf-1",
		HubURL:           hub.LeafURL(),
		LocalRunner:      leaf1Runner,
		AnnounceInterval: 100 * time.Millisecond,
		NodeTTL:          600 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("构造 lb-leaf-1 失败: %v", err)
	}
	if err := leaf1.Start(ctx); err != nil {
		t.Fatalf("启动 lb-leaf-1 失败: %v", err)
	}
	defer func() { _ = leaf1.Close() }()

	leaf2, err := NewMeshPool(MeshConfig{
		Mode:             ModeLeaf,
		NodeID:           "lb-leaf-2",
		HubURL:           hub.LeafURL(),
		LocalRunner:      leaf2Runner,
		AnnounceInterval: 100 * time.Millisecond,
		NodeTTL:          600 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("构造 lb-leaf-2 失败: %v", err)
	}
	if err := leaf2.Start(ctx); err != nil {
		t.Fatalf("启动 lb-leaf-2 失败: %v", err)
	}
	defer func() { _ = leaf2.Close() }()

	waitUntil(t, 3*time.Second, "lb-hub 发现 2 个在线远端节点", func() bool {
		_, ok1 := hub.isPeerOnline("lb-leaf-1")
		_, ok2 := hub.isPeerOnline("lb-leaf-2")
		return ok1 && ok2
	})

	pooled := hub.PooledRunner()

	// 先在 lb-leaf-1 显式启动 2 个任务提高其负载（验证 SpawnOnNode 与 WithTargetNode）
	h1, err := pooled.SpawnOnNode(ctx, "lb-leaf-1", core.SpawnRequest{
		SwarmID: "sw-lb", AgentID: "busy-1", AgentName: "busy-1", Role: core.AgentRoleWorker, Harness: "codex",
	})
	if err != nil {
		t.Fatalf("SpawnOnNode(lb-leaf-1) 失败: %v", err)
	}
	defer func() { _ = pooled.Kill(ctx, h1) }()

	h2, err := pooled.Spawn(WithTargetNode(ctx, "lb-leaf-1"), core.SpawnRequest{
		SwarmID: "sw-lb", AgentID: "busy-2", AgentName: "busy-2", Role: core.AgentRoleWorker, Harness: "codex",
	})
	if err != nil {
		t.Fatalf("WithTargetNode(lb-leaf-1) Spawn 失败: %v", err)
	}
	defer func() { _ = pooled.Kill(ctx, h2) }()

	// 等待 lb-leaf-1 心跳汇报 ActiveAgents == 2
	waitUntil(t, 2*time.Second, "lb-hub 感知 lb-leaf-1 ActiveAgents=2", func() bool {
		p, ok := hub.isPeerOnline("lb-leaf-1")
		return ok && p.ActiveAgents == 2
	})

	// 自动按 Harness("codex") 调度：必须择优负载最低的 lb-leaf-2（ActiveAgents=0）
	hAuto, err := pooled.Spawn(ctx, core.SpawnRequest{
		SwarmID: "sw-lb", AgentID: "auto-codex", AgentName: "auto-codex", Role: core.AgentRoleWorker, Harness: "codex",
	})
	if err != nil {
		t.Fatalf("自动负载择优 Spawn(codex) 失败: %v", err)
	}
	defer func() { _ = pooled.Kill(ctx, hAuto) }()
	if nodeID, _ := pooled.NodeOf(hAuto.AgentID); nodeID != "lb-leaf-2" {
		t.Fatalf("应自动择优负载最低的 lb-leaf-2，实际调度至: %q", nodeID)
	}

	// 验证远端原生 Fork 优先路由至持有源会话的节点（lb-leaf-1 支持 opencode 原生 Fork）
	hSrc, err := pooled.Spawn(ctx, core.SpawnRequest{
		SwarmID: "sw-lb", AgentID: "op-src", AgentName: "op-src", Role: core.AgentRoleWorker, Harness: "opencode",
	})
	if err != nil {
		t.Fatalf("Spawn(opencode) 失败: %v", err)
	}
	defer func() { _ = pooled.Kill(ctx, hSrc) }()

	hForked, err := pooled.Fork(ctx, core.ForkRequest{
		Source: hSrc,
		Spawn: core.SpawnRequest{
			SwarmID: "sw-lb", AgentID: "op-fork", AgentName: "op-fork", Role: core.AgentRoleWorker, Harness: "opencode",
		},
	})
	if err != nil {
		t.Fatalf("远端 Fork(opencode) 失败: %v", err)
	}
	defer func() { _ = pooled.Kill(ctx, hForked) }()
	if hForked.ForkMode != core.ForkModeNativeSession {
		t.Fatalf("同节点 opencode Fork 应保留 native_session，实际: %q", hForked.ForkMode)
	}
	if nodeID, _ := pooled.NodeOf(hForked.AgentID); nodeID != "lb-leaf-1" {
		t.Fatalf("Fork 结果应落在 lb-leaf-1，实际: %q", nodeID)
	}
	if hForked.NodeID != "lb-leaf-1" {
		t.Fatalf("Fork 返回的 SessionHandle.NodeID 应为 lb-leaf-1，实际: %q", hForked.NodeID)
	}

	// 验证 SpawnRequest.NodeID 显式定向节点生效且回填 SessionHandle.NodeID
	hByReq, err := pooled.Spawn(ctx, core.SpawnRequest{AgentID: "req-node-1", NodeID: "lb-leaf-2", Harness: "codex"})
	if err != nil {
		t.Fatalf("按 SpawnRequest.NodeID 定向启动失败: %v", err)
	}
	if hByReq.NodeID != "lb-leaf-2" {
		t.Fatalf("SpawnRequest.NodeID 定向启动应回填 NodeID=lb-leaf-2，实际: %q", hByReq.NodeID)
	}
	if _, err := pooled.Spawn(ctx, core.SpawnRequest{NodeID: "offline-node", Harness: "codex"}); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("SpawnRequest.NodeID 指向离线节点应返回 core.ErrNotFound，实际: %v", err)
	}

	// 不存在的 Harness 或节点应显式报错
	if _, err := pooled.Spawn(ctx, core.SpawnRequest{Harness: "nonexistent"}); !errors.Is(err, core.ErrUnsupported) {
		t.Fatalf("无人支持的 Harness 应返回 core.ErrUnsupported，实际: %v", err)
	}
	if _, err := pooled.SpawnOnNode(ctx, "offline-node", core.SpawnRequest{Harness: "codex"}); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在的目标节点应返回 core.ErrNotFound，实际: %v", err)
	}
}

func TestMeshPoolConfigValidationAndEphemeralPortAndLeafTLS(t *testing.T) {
	ctx := context.Background()
	runner := newTestMockRunner([]core.HarnessCapability{{Name: "claude", Available: true}}, nil)

	// 1. 非法配置快速失败
	badConfigs := []MeshConfig{
		{Mode: "invalid", NodeID: "n1", LocalRunner: runner},
		{Mode: ModeHub, NodeID: "bad.node", LocalRunner: runner},
		{Mode: ModeHub, NodeID: "n1"},
		{Mode: ModeLeaf, NodeID: "n1", LocalRunner: runner},
		{Mode: ModeHub, NodeID: "n1", LocalRunner: runner, AnnounceInterval: time.Second, NodeTTL: 500 * time.Millisecond},
	}
	for i, cfg := range badConfigs {
		if _, err := NewMeshPool(cfg); !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("非法配置 #%d 应返回 core.ErrInvalidArgument，实际: %v", i, err)
		}
	}

	// 2. 验证 :0 临时端口与可选轻量 LeafTLS 互联
	srvTLS, cliTLS := newTestSelfSignedTLS(t)

	hub, err := NewMeshPool(MeshConfig{
		Mode:             ModeHub,
		NodeID:           "tls-hub",
		ClientListenAddr: ":0",
		LeafListenAddr:   ":0",
		LeafTLS:          srvTLS,
		LocalRunner:      runner,
		AnnounceInterval: 100 * time.Millisecond,
		NodeTTL:          500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("构造 TLS Hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 TLS Hub 失败: %v", err)
	}
	defer func() { _ = hub.Close() }()

	if !strings.HasPrefix(hub.LeafURL(), "nats-leaf://127.0.0.1:") {
		t.Fatalf(":0 监听解析的 LeafURL 异常: %q", hub.LeafURL())
	}

	leaf, err := NewMeshPool(MeshConfig{
		Mode:               ModeLeaf,
		NodeID:             "tls-leaf",
		HubURL:             hub.LeafURL(),
		LeafTLS:            cliTLS,
		LocalRunner:        runner,
		AnnounceInterval:   100 * time.Millisecond,
		NodeTTL:            500 * time.Millisecond,
		LeafConnectTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("构造 TLS Leaf 失败: %v", err)
	}
	if err := leaf.Start(ctx); err != nil {
		t.Fatalf("启动 TLS Leaf 失败: %v", err)
	}
	defer func() { _ = leaf.Close() }()

	waitUntil(t, 3*time.Second, "TLS 互联双节点互相发现", func() bool {
		_, a := hub.isPeerOnline("tls-leaf")
		_, b := leaf.isPeerOnline("tls-hub")
		return a && b
	})
}

// TestMeshPoolCloseResetsActiveAgentsInOfflineAnnouncement 验证 R2-5b：
// 当 Leaf 节点仍托管着活跃 Agent 时直接调用 Close() 优雅退出，广播给 Hub 的离线通告中
// 必须已将 ActiveAgents 归零（Online=false, ActiveAgents=0），彻底消除离线快照残留 active_agents: 1。
func TestMeshPoolCloseResetsActiveAgentsInOfflineAnnouncement(t *testing.T) {
	ctx := context.Background()

	hubRunner := newTestMockRunner([]core.HarnessCapability{{Name: "claude", Available: true}}, nil)
	leafRunner := newTestMockRunner([]core.HarnessCapability{{Name: "codex", Available: true}}, nil)

	hub, err := NewMeshPool(MeshConfig{
		Mode:             ModeHub,
		NodeID:           "offline-hub",
		ClientListenAddr: "127.0.0.1:0",
		LeafListenAddr:   "127.0.0.1:0",
		LocalRunner:      hubRunner,
		AnnounceInterval: 100 * time.Millisecond,
		NodeTTL:          2 * time.Second,
	})
	if err != nil {
		t.Fatalf("构造 offline-hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 offline-hub 失败: %v", err)
	}
	defer func() { _ = hub.Close() }()

	leaf, err := NewMeshPool(MeshConfig{
		Mode:               ModeLeaf,
		NodeID:             "offline-leaf",
		ClientListenAddr:   "127.0.0.1:0",
		HubURL:             hub.LeafURL(),
		LocalRunner:        leafRunner,
		AnnounceInterval:   100 * time.Millisecond,
		NodeTTL:            2 * time.Second,
		LeafConnectTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("构造 offline-leaf 失败: %v", err)
	}
	if err := leaf.Start(ctx); err != nil {
		t.Fatalf("启动 offline-leaf 失败: %v", err)
	}

	waitUntil(t, 3*time.Second, "offline-hub 发现 offline-leaf 在线", func() bool {
		_, ok := hub.isPeerOnline("offline-leaf")
		return ok
	})

	// 在 offline-leaf 上启动 1 个活跃会话且不提前 Kill，复现优雅退出窗口
	if _, err := hub.PooledRunner().SpawnOnNode(ctx, "offline-leaf", core.SpawnRequest{
		SwarmID:   "sw-close",
		AgentID:   "active-on-leaf",
		AgentName: "bridge-fixer",
		Role:      core.AgentRoleWorker,
		Harness:   "codex",
	}); err != nil {
		t.Fatalf("在 offline-leaf 启动活跃会话失败: %v", err)
	}

	waitUntil(t, 2*time.Second, "offline-hub 观察到 offline-leaf active_agents=1", func() bool {
		p, ok := hub.isPeerOnline("offline-leaf")
		return ok && p.ActiveAgents == 1
	})

	// 直接关闭 leaf：必须先停止本机 runner/心跳并清零 ActiveAgents，再发离线通告
	if err := leaf.Close(); err != nil {
		t.Fatalf("关闭 offline-leaf 失败: %v", err)
	}
	if got := leaf.PooledRunner().localActiveCount(); got != 0 {
		t.Fatalf("leaf.Close() 后本机 localActiveCount 必须归零，实际: %d", got)
	}

	// Hub 应秒级收到离线通告（远早于 2s TTL），且快照 ActiveAgents 严格为 0
	waitUntil(t, 1*time.Second, "offline-hub 收到 offline-leaf 离线通告且 ActiveAgents=0", func() bool {
		for _, peer := range hub.PeerNodes() {
			if peer.NodeID == "offline-leaf" {
				return !peer.Online && peer.ActiveAgents == 0
			}
		}
		return false
	})

	for _, n := range hub.ListNodes() {
		if n.NodeID == "offline-leaf" {
			if n.Online || n.ActiveAgents != 0 {
				t.Fatalf("Hub ListNodes 中离线节点快照异常: Online=%v ActiveAgents=%d", n.Online, n.ActiveAgents)
			}
		}
	}
}

func newTestSelfSignedTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成测试密钥失败: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("签发测试自签证书失败: %v", err)
	}
	cert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("解析测试证书失败: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}, &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
		ServerName: "127.0.0.1",
	}
}
