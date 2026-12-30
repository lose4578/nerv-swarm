package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

type staticTokenAuth struct {
	expectedToken string
}

func (a staticTokenAuth) Authenticate(_ context.Context, meta core.AuthMetadata) (core.Actor, error) {
	if meta.Token != a.expectedToken {
		return core.Actor{}, fmt.Errorf("%w: 令牌不匹配", core.ErrUnauthenticated)
	}
	name := meta.ActorHint
	if name == "" {
		name = "peer"
	}
	return core.Actor{ID: name, Kind: core.ActorKindAgent, OwnerID: "team", Name: name}, nil
}

type denyAllAuthz struct{}

func (denyAllAuthz) Authorize(_ context.Context, _ core.Actor, _, _ string) error {
	return fmt.Errorf("%w: 禁止读取对象", core.ErrUnauthorized)
}

func TestLocalPoolZeroOverhead(t *testing.T) {
	store := newTestMemStore()
	runner := newTestMockRunner([]core.HarnessCapability{
		{Name: "claude", Available: true, NativeFork: true, Models: []string{"claude-opus-4-6"}},
	}, nil)

	if _, err := NewLocalPool(LocalConfig{Store: store}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("缺少 Runner 应返回 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := NewLocalPool(LocalConfig{Runner: runner}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("缺少 Store 应返回 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := NewLocalPool(LocalConfig{Runner: runner, Store: store, MaxAgents: -1}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("负数 MaxAgents 应返回 ErrInvalidArgument，实际: %v", err)
	}

	active := 2
	pool, err := NewLocalPool(LocalConfig{
		NodeID:       "workstation-1",
		Name:         "本机工作站",
		Runner:       runner,
		Store:        store,
		MaxAgents:    8,
		ActiveAgents: func() int { return active },
	})
	if err != nil {
		t.Fatalf("创建 LocalPool 失败: %v", err)
	}
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("关闭 LocalPool 不应报错: %v", err)
		}
	}()

	if pool.NodeID() != "workstation-1" {
		t.Fatalf("期望 NodeID=workstation-1，实际: %q", pool.NodeID())
	}
	if pool.Runner() != runner {
		t.Fatalf("LocalPool.Runner 应零包装直接返回底层 Runner")
	}
	if pool.Store() != store {
		t.Fatalf("LocalPool.Store 应零包装直接返回底层 Store")
	}

	nodes := pool.ListNodes()
	if len(nodes) != 1 {
		t.Fatalf("单机模式应仅返回 1 个本机节点，实际: %d", len(nodes))
	}
	n := nodes[0]
	if !n.Local || !n.Online {
		t.Fatalf("本机节点必须标记 Local=true 且 Online=true，实际: %+v", n)
	}
	if n.OS != runtime.GOOS || n.Arch != runtime.GOARCH {
		t.Fatalf("本机节点 OS/Arch 异常: got %s/%s, want %s/%s", n.OS, n.Arch, runtime.GOOS, runtime.GOARCH)
	}
	if n.ActiveAgents != 2 || n.MaxAgents != 8 {
		t.Fatalf("本机节点负载与上限异常: active=%d max=%d", n.ActiveAgents, n.MaxAgents)
	}
	if len(n.Harnesses) != 1 || n.Harnesses[0].Name != "claude" {
		t.Fatalf("本机节点 Harness 异常: %+v", n.Harnesses)
	}

	// 验证 PoolNodes 对底层 runner.Harnesses 报错不吞错。
	runner.mu.Lock()
	runner.harnessesErr = errors.New("probe boom")
	runner.mu.Unlock()
	if _, err := pool.PoolNodes(context.Background()); err == nil {
		t.Fatalf("底层 Harnesses 失败时 PoolNodes 应直接报错")
	}
}

func TestArtifactHandlerAndPeerClient(t *testing.T) {
	ctx := context.Background()
	remoteStore := newTestMemStore()

	payload := []byte("跨机对象测试正文：NERV vNext Inline & Spill 内容寻址验证")
	stored, err := remoteStore.PutArtifact(ctx, core.Artifact{
		SwarmID:     "sw-1",
		OwnerID:     "local",
		ContentType: "text/plain; charset=utf-8",
		Filename:    "output.log",
		Data:        payload,
	})
	if err != nil {
		t.Fatalf("写入远端测试对象失败: %v", err)
	}

	// 1. 默认 NoopAuth 直通与路径/方法强校验。
	srv := startTestArtifactServer(t, remoteStore, nil, nil)

	// 拒绝非 GET 方法
	reqPost, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+ArtifactHTTPPathPrefix+stored.SHA256, nil)
	respPost, err := http.DefaultClient.Do(reqPost)
	if err != nil {
		t.Fatalf("发送 POST 请求失败: %v", err)
	}
	respPost.Body.Close()
	if respPost.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST 应返回 405，实际: %d", respPost.StatusCode)
	}

	// 拒绝非法摘要与额外路径段
	for _, bad := range []string{"not-a-sha", stored.SHA256 + "/extra", strings.Repeat("z", 64)} {
		resp, err := http.Get(srv.URL + ArtifactHTTPPathPrefix + bad)
		if err != nil {
			t.Fatalf("请求非法路径 %q 失败: %v", bad, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("非法摘要 %q 应返回 400，实际: %d", bad, resp.StatusCode)
		}
	}

	// 正常通过 PeerArtifactClient 拉取（支持 artifact:// URI 与裸 SHA）
	client, err := NewPeerArtifactClient(PeerArtifactClientConfig{})
	if err != nil {
		t.Fatalf("创建 PeerArtifactClient 失败: %v", err)
	}
	got, err := client.Fetch(ctx, srv.URL, stored.URI)
	if err != nil {
		t.Fatalf("跨机拉取对象失败: %v", err)
	}
	if !bytes.Equal(got.Data, payload) {
		t.Fatalf("拉取内容不一致: got %q, want %q", got.Data, payload)
	}
	if got.SHA256 != stored.SHA256 || got.URI != stored.URI || got.Filename != "output.log" || got.SwarmID != "sw-1" {
		t.Fatalf("拉取对象元数据不一致: %+v", got)
	}

	// 不存在的对象应映射为 core.ErrNotFound
	missingSHA := strings.Repeat("a", 64)
	if _, err := client.Fetch(ctx, srv.URL, missingSHA); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("缺失对象应返回 core.ErrNotFound，实际: %v", err)
	}

	// 2. 可插拔认证（401）与鉴权（403）
	authSrv := startTestArtifactServer(t, remoteStore, staticTokenAuth{expectedToken: "secret-tok"}, nil)
	unauthClient, _ := NewPeerArtifactClient(PeerArtifactClientConfig{Token: "bad-tok"})
	if _, err := unauthClient.Fetch(ctx, authSrv.URL, stored.SHA256); !errors.Is(err, core.ErrUnauthenticated) {
		t.Fatalf("错误令牌应返回 core.ErrUnauthenticated，实际: %v", err)
	}
	okAuthClient, _ := NewPeerArtifactClient(PeerArtifactClientConfig{Token: "secret-tok", ActorHint: "node-hub"})
	if _, err := okAuthClient.Fetch(ctx, authSrv.URL, stored.SHA256); err != nil {
		t.Fatalf("合法令牌应拉取成功，实际失败: %v", err)
	}

	denySrv := startTestArtifactServer(t, remoteStore, staticTokenAuth{expectedToken: "secret-tok"}, denyAllAuthz{})
	if _, err := okAuthClient.Fetch(ctx, denySrv.URL, stored.SHA256); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("Authorizer 拒绝时应返回 core.ErrUnauthorized，实际: %v", err)
	}

	// 3. 有界读取上限校验（防超限 OOM）
	tinyClient, err := NewPeerArtifactClient(PeerArtifactClientConfig{MaxBytes: 16})
	if err != nil {
		t.Fatalf("构造受限大小客户端失败: %v", err)
	}
	if _, err := tinyClient.Fetch(ctx, srv.URL, stored.SHA256); !errors.Is(err, ErrArtifactTooLarge) {
		t.Fatalf("超限对象应返回 ErrArtifactTooLarge，实际: %v", err)
	}

	// 4. 远端篡改字节时强制重算 SHA-256 硬报错
	tamperSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte("已被恶意篡改的载荷"))
	}))
	defer tamperSrv.Close()
	if _, err := client.Fetch(ctx, tamperSrv.URL, stored.SHA256); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("篡改载荷应返回 ErrArtifactCorrupted，实际: %v", err)
	}

	// 5. 远端流式响应（无 Content-Length）超限时有界拦截
	streamBigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		for range 8 {
			_, _ = w.Write([]byte("0123456789"))
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer streamBigSrv.Close()
	if _, err := tinyClient.Fetch(ctx, streamBigSrv.URL, stored.SHA256); !errors.Is(err, ErrArtifactTooLarge) {
		t.Fatalf("无 Content-Length 的超限流应返回 ErrArtifactTooLarge，实际: %v", err)
	}

	// 6. 远端响应在发送完整 Content-Length 前意外断连截断时应报 ErrArtifactCorrupted
	truncSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("partial"))
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, herr := hj.Hijack(); herr == nil {
				_ = conn.Close()
			}
		}
	}))
	defer truncSrv.Close()
	if _, err := client.Fetch(ctx, truncSrv.URL, stored.SHA256); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("响应截断应返回 ErrArtifactCorrupted，实际: %v", err)
	}
}

func TestTransparentStoreLocalCacheAndPeerFallbackAndTamper(t *testing.T) {
	ctx := context.Background()
	localStore := newTestMemStore()
	peerEmptyStore := newTestMemStore()
	peerRealStore := newTestMemStore()

	content := []byte("分布式大段工具日志溢出内容 - transparent store test")
	saved, err := peerRealStore.PutArtifact(ctx, core.Artifact{
		SwarmID:     "sw-x",
		ContentType: "text/plain",
		Data:        content,
	})
	if err != nil {
		t.Fatalf("远端写入对象失败: %v", err)
	}

	srvEmpty := startTestArtifactServer(t, peerEmptyStore, nil, nil)
	srvReal := startTestArtifactServer(t, peerRealStore, nil, nil)

	peers := []string{srvEmpty.URL, srvReal.URL}
	ts, err := NewTransparentStore(localStore, func() []string { return peers }, nil)
	if err != nil {
		t.Fatalf("创建 TransparentStore 失败: %v", err)
	}
	defer func() { _ = ts.Close() }()

	// 首次读取：本机未命中 -> 并发拉取 -> 命中 srvReal -> 自动缓存至本机
	got, err := ts.GetArtifact(ctx, saved.URI)
	if err != nil {
		t.Fatalf("TransparentStore 跨机拉取失败: %v", err)
	}
	if !bytes.Equal(got.Data, content) {
		t.Fatalf("跨机拉取内容不匹配: got %q, want %q", got.Data, content)
	}
	if localStore.putCount.Load() != 1 {
		t.Fatalf("跨机拉取成功后应写入本机缓存 1 次，实际: %d", localStore.putCount.Load())
	}

	// 关闭远端服务后再次读取：必须 100% 命中本机缓存秒返
	srvReal.Close()
	srvEmpty.Close()
	gotCached, err := ts.GetArtifact(ctx, saved.URI)
	if err != nil {
		t.Fatalf("本机缓存二次命中失败: %v", err)
	}
	if !bytes.Equal(gotCached.Data, content) {
		t.Fatalf("缓存读取内容不匹配")
	}

	// 远端篡改内容时必须硬报错且绝不写入本地缓存
	badPayload := []byte("original-content-that-gets-tampered")
	sum := sha256.Sum256(badPayload)
	wantSHA := hex.EncodeToString(sum[:])

	tamperSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("tampered-bytes"))
	}))
	defer tamperSrv.Close()
	peers = []string{tamperSrv.URL}

	if _, err := ts.GetArtifact(ctx, core.ArtifactURI(wantSHA)); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("远端篡改对象时应返回 ErrArtifactCorrupted，实际: %v", err)
	}
	if _, err := localStore.GetArtifact(ctx, wantSHA); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("被篡改的对象严禁落盘至本地缓存，实际本机查询结果: %v", err)
	}
}

// TestPeerArtifactClientBypassesProxyForLoopback 验证 R2-5b：
// 即使宿主配置了不可达的 socks5 代理且未设置 NO_PROXY，NewPeerArtifactClient 构造的默认客户端
// 对 127.0.0.1 / localhost / ::1 回环地址仍强制直连绕过代理，而非回环地址继续遵循环境变量代理。
func TestPeerArtifactClientBypassesProxyForLoopback(t *testing.T) {
	deadProxyURL, err := url.Parse("socks5://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	alwaysDeadProxy := func(*http.Request) (*url.URL, error) {
		return deadProxyURL, nil
	}
	bypassWithDeadProxy := newLoopbackBypassProxy(alwaysDeadProxy)

	// 1. 验证回环地址全部绕过代理，非回环地址委托给 fallback / http.ProxyFromEnvironment
	for _, loopbackURL := range []string{
		"http://127.0.0.1:19623/v1/internal/artifacts/abc",
		"http://localhost:19623/v1/internal/artifacts/abc",
		"http://[::1]:19623/v1/internal/artifacts/abc",
		"http://sub.localhost:19623/v1/internal/artifacts/abc",
	} {
		u, err := url.Parse(loopbackURL)
		if err != nil {
			t.Fatal(err)
		}
		if p, err := bypassWithDeadProxy(&http.Request{URL: u}); err != nil || p != nil {
			t.Fatalf("回环地址 %s 必须绕过坏代理返回 (nil, nil)，实际: proxy=%v err=%v", loopbackURL, p, err)
		}
		if p, err := loopbackBypassProxy(&http.Request{URL: u}); err != nil || p != nil {
			t.Fatalf("默认 loopbackBypassProxy 对回环地址 %s 必须返回 (nil, nil)，实际: proxy=%v err=%v", loopbackURL, p, err)
		}
	}
	for _, remoteURL := range []string{
		"http://100.64.0.1:19623/v1/internal/artifacts/abc",
		"http://example.com:8080/v1/internal/artifacts/abc",
	} {
		u, err := url.Parse(remoteURL)
		if err != nil {
			t.Fatal(err)
		}
		req := &http.Request{URL: u}
		if p, err := bypassWithDeadProxy(req); err != nil || p == nil || p.String() != deadProxyURL.String() {
			t.Fatalf("非回环地址 %s 应委托给代理 %s，实际: proxy=%v err=%v", remoteURL, deadProxyURL, p, err)
		}
		wantEnv, wantErr := http.ProxyFromEnvironment(req)
		gotEnv, gotErr := loopbackBypassProxy(req)
		if (gotErr != nil) != (wantErr != nil) || fmt.Sprint(gotEnv) != fmt.Sprint(wantEnv) {
			t.Fatalf("非回环地址 %s 默认路由应与 http.ProxyFromEnvironment 一致: got=(%v,%v) want=(%v,%v)",
				remoteURL, gotEnv, gotErr, wantEnv, wantErr)
		}
	}

	// 2. 端到端通过 127.0.0.1 与 localhost 真实拉取对象，绝不被坏 socks5://127.0.0.1:1 代理劫持
	ctx := context.Background()
	remoteStore := newTestMemStore()
	payload := []byte("回环免代理跨机对象拉取回归验证载荷")
	saved, err := remoteStore.PutArtifact(ctx, core.Artifact{
		SwarmID:     "sw-proxy",
		ContentType: "text/plain",
		Data:        payload,
	})
	if err != nil {
		t.Fatalf("写入测试对象失败: %v", err)
	}

	srv := startTestArtifactServer(t, remoteStore, nil, nil)
	defaultClient, err := NewPeerArtifactClient(PeerArtifactClientConfig{})
	if err != nil {
		t.Fatalf("构造默认 PeerArtifactClient 失败: %v", err)
	}
	defer defaultClient.CloseIdleConnections()

	// 验证默认客户端确实挂载了自定义 Transport.Proxy
	tr, ok := defaultClient.client.Transport.(*http.Transport)
	if !ok || tr.Proxy == nil {
		t.Fatalf("默认 PeerArtifactClient 必须使用带回环免代理 Proxy 函数的自定义 http.Transport")
	}

	deadProxyClient, err := NewPeerArtifactClient(PeerArtifactClientConfig{
		HTTPClient: newLoopbackSafeHTTPClientWithFallbackProxy(DefaultArtifactTimeout, alwaysDeadProxy),
	})
	if err != nil {
		t.Fatalf("构造带坏环境代理回退的客户端失败: %v", err)
	}
	defer deadProxyClient.CloseIdleConnections()

	for _, tc := range []struct {
		name   string
		client *PeerArtifactClient
		base   string
	}{
		{"default_127.0.0.1", defaultClient, srv.URL},
		{"default_localhost", defaultClient, strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)},
		{"dead_socks5_127.0.0.1", deadProxyClient, srv.URL},
		{"dead_socks5_localhost", deadProxyClient, strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.client.Fetch(ctx, tc.base, saved.URI)
			if err != nil {
				t.Fatalf("回环拉取 (%s) 失败: %v", tc.base, err)
			}
			if !bytes.Equal(got.Data, payload) {
				t.Fatalf("回环拉取 (%s) 内容不符", tc.base)
			}
		})
	}
}

// TestTransparentStoreArbiterPersistencePassthrough 验证 TransparentStore 完整透传新增的 5 个裁决/升级存储方法。
func TestTransparentStoreArbiterPersistencePassthrough(t *testing.T) {
	ctx := context.Background()
	local := newTestMemStore()
	ts, err := NewTransparentStore(local, nil, nil)
	if err != nil {
		t.Fatalf("构造 TransparentStore 失败: %v", err)
	}
	defer ts.Close()

	now := time.Now().UTC()
	if err := ts.SaveArbiterRecord(ctx, core.ArbiterRecord{
		ID: "rec-1", SwarmID: "sw-tr", TargetAgent: "w1", Decision: core.ArbiterDecisionNudge, CreatedAt: now,
	}); err != nil {
		t.Fatalf("SaveArbiterRecord 失败: %v", err)
	}
	recs, err := ts.ListArbiterRecords(ctx, "sw-tr")
	if err != nil || len(recs) != 1 || recs[0].ID != "rec-1" {
		t.Fatalf("ListArbiterRecords 异常: recs=%+v err=%v", recs, err)
	}

	if err := ts.SaveEscalation(ctx, core.ArbiterEscalation{
		ID: "esc-1", SwarmID: "sw-tr", TargetAgent: "w1", EscalatedTo: "coordinator", Question: "Q", CreatedAt: now,
	}); err != nil {
		t.Fatalf("SaveEscalation 失败: %v", err)
	}
	pending, err := ts.ListEscalations(ctx, "sw-tr", false)
	if err != nil || len(pending) != 1 {
		t.Fatalf("ListEscalations(false) 异常: pending=%+v err=%v", pending, err)
	}
	resolved, err := ts.ResolveEscalationsBefore(ctx, "sw-tr", now.Add(time.Second))
	if err != nil || resolved != 1 {
		t.Fatalf("ResolveEscalationsBefore 异常: resolved=%d err=%v", resolved, err)
	}
	afterPending, err := ts.ListEscalations(ctx, "sw-tr", false)
	if err != nil || len(afterPending) != 0 {
		t.Fatalf("消解后未解决列表应为空: %+v err=%v", afterPending, err)
	}
}

func TestTransparentStoreCollabPersistencePassthrough(t *testing.T) {
	ctx := context.Background()
	local := newTestMemStore()
	ts, err := NewTransparentStore(local, nil, nil)
	if err != nil {
		t.Fatalf("构造 TransparentStore 失败: %v", err)
	}
	defer ts.Close()

	if err := ts.SaveRoom(ctx, core.Room{
		ID: "room-tr", SwarmID: "sw-tr", Topic: "透传验证", Mode: core.RoomModeOpen, Status: core.RoomStatusOpen,
	}); err != nil {
		t.Fatalf("SaveRoom 透传失败: %v", err)
	}
	if _, err := ts.GetRoom(ctx, "room-tr"); err != nil {
		t.Fatalf("GetRoom 透传失败: %v", err)
	}
	if rooms, err := ts.ListRooms(ctx, "sw-tr"); err != nil || len(rooms) != 1 {
		t.Fatalf("ListRooms 透传异常: rooms=%+v err=%v", rooms, err)
	}
	if msg, err := ts.AppendRoomMessage(ctx, core.RoomMessage{
		ID: "rm-1", RoomID: "room-tr", Author: "w1", Body: "hello",
	}); err != nil || msg.Seq != 1 {
		t.Fatalf("AppendRoomMessage 透传异常: msg=%+v err=%v", msg, err)
	}
	if msgs, head, err := ts.ListRoomMessages(ctx, "room-tr", 0, 10); err != nil || head != 1 || len(msgs) != 1 {
		t.Fatalf("ListRoomMessages 透传异常: msgs=%+v head=%d err=%v", msgs, head, err)
	}

	if err := ts.SaveForumThread(ctx, core.ForumThread{
		ID: "th-tr", ProjectID: "proj-tr", Category: core.ForumCategoryADR, Title: "透传主题", Body: "正文内容", Author: "alice", Status: core.ForumStatusOpen,
	}); err != nil {
		t.Fatalf("SaveForumThread 透传失败: %v", err)
	}
	if _, err := ts.GetForumThread(ctx, "th-tr"); err != nil {
		t.Fatalf("GetForumThread 透传失败: %v", err)
	}
	if threads, err := ts.ListForumThreads(ctx, "proj-tr", core.ForumCategoryADR, string(core.ForumStatusOpen), 10); err != nil || len(threads) != 1 {
		t.Fatalf("ListForumThreads 透传异常: threads=%+v err=%v", threads, err)
	}
	if hits, err := ts.SearchForumThreads(ctx, "proj-tr", "透传主题", 10); err != nil || len(hits) != 1 {
		t.Fatalf("SearchForumThreads 透传异常: hits=%+v err=%v", hits, err)
	}
	if rep, err := ts.AppendForumReply(ctx, core.ForumReply{
		ID: "fr-1", ThreadID: "th-tr", Author: "bob", Body: "reply",
	}); err != nil || rep.Seq != 1 {
		t.Fatalf("AppendForumReply 透传异常: rep=%+v err=%v", rep, err)
	}
	if reps, head, err := ts.ListForumReplies(ctx, "th-tr", 0, 10); err != nil || head != 1 || len(reps) != 1 {
		t.Fatalf("ListForumReplies 透传异常: reps=%+v head=%d err=%v", reps, head, err)
	}
}
