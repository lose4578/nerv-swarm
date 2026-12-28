package server_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/handlers"
	"github.com/nerv-project/nerv/internal/gateway/server"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

type blockingMeshBackend struct {
	started    chan struct{}
	ctxDone    chan struct{}
	ignoreDone bool
}

func (b *blockingMeshBackend) ListNodes(context.Context, *nervv1.ListNodesRequest) (*nervv1.ListNodesResponse, error) {
	return &nervv1.ListNodesResponse{}, nil
}

func (b *blockingMeshBackend) GetNode(context.Context, *nervv1.GetNodeRequest) (*nervv1.GetNodeResponse, error) {
	return &nervv1.GetNodeResponse{}, nil
}

func (b *blockingMeshBackend) ReportNodeBeacon(context.Context, *nervv1.ReportNodeBeaconRequest) (*nervv1.ReportNodeBeaconResponse, error) {
	return &nervv1.ReportNodeBeaconResponse{}, nil
}

func (b *blockingMeshBackend) GetTopology(context.Context, *nervv1.GetTopologyRequest) (*nervv1.GetTopologyResponse, error) {
	return &nervv1.GetTopologyResponse{}, nil
}

func (b *blockingMeshBackend) UpdateNodeState(context.Context, *nervv1.UpdateNodeStateRequest) (*nervv1.UpdateNodeStateResponse, error) {
	return &nervv1.UpdateNodeStateResponse{}, nil
}

func (b *blockingMeshBackend) WatchNodeBeacons(ctx context.Context, _ *nervv1.WatchNodeBeaconsRequest) (<-chan *nervv1.WatchNodeBeaconsResponse, error) {
	ch := make(chan *nervv1.WatchNodeBeaconsResponse, 1)
	ch <- &nervv1.WatchNodeBeaconsResponse{
		Node: &nervv1.Node{NodeId: "node-1", Online: true},
	}
	close(b.started)
	go func() {
		<-ctx.Done()
		close(b.ctxDone)
	}()
	return ch, nil
}

type blockingSurfaceDetailBackend struct {
	started       chan struct{}
	ctxDone       chan struct{}
	cleanupCalled atomic.Bool
}

func (b *blockingSurfaceDetailBackend) WatchSurfaceDetail(
	ctx context.Context,
	_ *nervv1.Principal,
	req *nervv1alpha1.WatchSurfaceDetailRequest,
) (<-chan *nervv1alpha1.WatchSurfaceDetailResponse, func(), error) {
	ch := make(chan *nervv1alpha1.WatchSurfaceDetailResponse, 1)
	ch <- &nervv1alpha1.WatchSurfaceDetailResponse{
		SubscriptionId: req.GetSubscriptionId(),
		InterestRev:    req.GetInterestRev(),
		Frame: &nervv1alpha1.WatchSurfaceDetailResponse_InitialBarriers{
			InitialBarriers: &nervv1.MissedEvents{Reason: "init"},
		},
	}
	close(b.started)
	go func() {
		<-ctx.Done()
		close(b.ctxDone)
	}()
	return ch, func() { b.cleanupCalled.Store(true) }, nil
}

func (b *blockingSurfaceDetailBackend) UpdateSurfaceInterest(
	context.Context,
	*nervv1.Principal,
	*nervv1alpha1.UpdateSurfaceInterestRequest,
) (*nervv1alpha1.UpdateSurfaceInterestResponse, error) {
	return &nervv1alpha1.UpdateSurfaceInterestResponse{}, nil
}

type blockingFedMTLSBackend struct {
	started chan struct{}
	ctxDone chan struct{}
}

func (b *blockingFedMTLSBackend) SubmitSignedIntent(
	context.Context,
	*nervv1.Principal,
	*nervv1alpha1.SubmitSignedIntentRequest,
) (*nervv1alpha1.SubmitSignedIntentResponse, error) {
	return &nervv1alpha1.SubmitSignedIntentResponse{}, nil
}

func (b *blockingFedMTLSBackend) SyncAuthorizedStream(
	ctx context.Context,
	_ *nervv1.Principal,
	req *nervv1alpha1.SyncAuthorizedStreamRequest,
) (<-chan *nervv1alpha1.SyncAuthorizedStreamResponse, error) {
	ch := make(chan *nervv1alpha1.SyncAuthorizedStreamResponse, 4)
	ch <- &nervv1alpha1.SyncAuthorizedStreamResponse{
		Envelope: &nervv1.CanonicalEnvelope{
			TargetStream: req.GetStreamKey(),
			OpId:         "op-sync-1",
		},
	}
	close(b.started)
	go func() {
		<-ctx.Done()
		close(b.ctxDone)
	}()
	return ch, nil
}

type stuckUnaryMeshBackend struct {
	entered chan struct{}
	release chan struct{}
}

func (b *stuckUnaryMeshBackend) ListNodes(context.Context, *nervv1.ListNodesRequest) (*nervv1.ListNodesResponse, error) {
	close(b.entered)
	<-b.release
	return &nervv1.ListNodesResponse{}, nil
}

func (b *stuckUnaryMeshBackend) GetNode(context.Context, *nervv1.GetNodeRequest) (*nervv1.GetNodeResponse, error) {
	return &nervv1.GetNodeResponse{}, nil
}

func (b *stuckUnaryMeshBackend) ReportNodeBeacon(context.Context, *nervv1.ReportNodeBeaconRequest) (*nervv1.ReportNodeBeaconResponse, error) {
	return &nervv1.ReportNodeBeaconResponse{}, nil
}

func (b *stuckUnaryMeshBackend) WatchNodeBeacons(context.Context, *nervv1.WatchNodeBeaconsRequest) (<-chan *nervv1.WatchNodeBeaconsResponse, error) {
	return nil, errors.New("unused")
}

func (b *stuckUnaryMeshBackend) UpdateNodeState(context.Context, *nervv1.UpdateNodeStateRequest) (*nervv1.UpdateNodeStateResponse, error) {
	return &nervv1.UpdateNodeStateResponse{}, nil
}

func (b *stuckUnaryMeshBackend) GetTopology(context.Context, *nervv1.GetTopologyRequest) (*nervv1.GetTopologyResponse, error) {
	return &nervv1.GetTopologyResponse{}, nil
}

func TestGatewayShutdownCancelsLongStreamsImmediately(t *testing.T) {
	meshBackend := &blockingMeshBackend{
		started: make(chan struct{}),
		ctxDone: make(chan struct{}),
	}
	surfaceBackend := &blockingSurfaceDetailBackend{
		started: make(chan struct{}),
		ctxDone: make(chan struct{}),
	}
	srv := server.New(gateway.Config{
		AuthorityID:          "hub-shutdown",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, server.Deps{
		Mesh:          meshBackend,
		SurfaceDetail: surfaceBackend,
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听端口失败: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(context.Background(), ln)
	}()

	h2cTransport := &http.Transport{
		Protocols: func() *http.Protocols {
			var p http.Protocols
			p.SetUnencryptedHTTP2(true)
			return &p
		}(),
	}
	t.Cleanup(h2cTransport.CloseIdleConnections)
	httpCli := &http.Client{Transport: h2cTransport}
	baseURL := "http://" + ln.Addr().String()

	meshCli := nervv1connect.NewMeshServiceClient(httpCli, baseURL, connect.WithGRPC())
	surfaceCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(httpCli, baseURL, connect.WithGRPC())
	streamCli := nervv1connect.NewStreamServiceClient(httpCli, baseURL, connect.WithGRPC())

	beaconStream, err := meshCli.WatchNodeBeacons(context.Background(), connect.NewRequest(&nervv1.WatchNodeBeaconsRequest{}))
	if err != nil {
		t.Fatalf("建链 WatchNodeBeacons 失败: %v", err)
	}
	if !beaconStream.Receive() {
		t.Fatalf("WatchNodeBeacons 未收到首帧: %v", beaconStream.Err())
	}

	sdReq := connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-shut-1",
		InterestRev:    1,
	})
	sdReq.Header().Set(gateway.HeaderPrincipalOwner, "owner_local")
	sdReq.Header().Set(gateway.HeaderPrincipalSubject, "human:local")
	surfaceStream, err := surfaceCli.WatchSurfaceDetail(context.Background(), sdReq)
	if err != nil {
		t.Fatalf("建链 WatchSurfaceDetail 失败: %v", err)
	}
	if !surfaceStream.Receive() {
		t.Fatalf("WatchSurfaceDetail 未收到首帧: %v", surfaceStream.Err())
	}

	summaryStream, err := streamCli.WatchMeshSummary(context.Background(), connect.NewRequest(&nervv1.WatchMeshSummaryRequest{}))
	if err != nil {
		t.Fatalf("建链 WatchMeshSummary 失败: %v", err)
	}
	if !summaryStream.Receive() {
		t.Fatalf("WatchMeshSummary 未收到首帧: %v", summaryStream.Err())
	}

	// 等待两个非 Hub 托管长流确认已在服务端挂起
	<-meshBackend.started
	<-surfaceBackend.started

	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown 应立即释放长流并优雅返回，实际错误: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Shutdown 耗时过长（%v），长流未立即取消", elapsed)
	}

	select {
	case <-meshBackend.ctxDone:
	case <-time.After(time.Second):
		t.Fatal("WatchNodeBeacons 后端上下文未在 Shutdown 时取消")
	}
	select {
	case <-surfaceBackend.ctxDone:
	case <-time.After(time.Second):
		t.Fatal("WatchSurfaceDetail 后端上下文未在 Shutdown 时取消")
	}
	if !surfaceBackend.cleanupCalled.Load() {
		t.Fatal("WatchSurfaceDetail 退出时未执行 cleanup 回调")
	}

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve 退出报错: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve 未在 Shutdown 后退出")
	}

	_ = beaconStream.Close()
	_ = surfaceStream.Close()
	_ = summaryStream.Close()
}

func TestGatewayShutdownFallbackCloseOnStuckHandler(t *testing.T) {
	stuck := &stuckUnaryMeshBackend{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	defer close(stuck.release)

	srv := server.New(gateway.Config{
		AuthorityID:    "hub-stuck",
		LocalTrustOnly: true,
	}, server.Deps{Mesh: stuck})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听端口失败: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(context.Background(), ln)
	}()

	meshCli := nervv1connect.NewMeshServiceClient(&http.Client{}, "http://"+ln.Addr().String())
	reqDone := make(chan error, 1)
	go func() {
		_, err := meshCli.ListNodes(context.Background(), connect.NewRequest(&nervv1.ListNodesRequest{}))
		reqDone <- err
	}()
	<-stuck.entered

	// 给极短超时：httpSrv.Shutdown 超时后必须自动补调 httpSrv.Close() 兜底，绝不挂起。
	shutCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = srv.Shutdown(shutCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("卡死请求超时 Shutdown 应返回 DeadlineExceeded，实际: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Shutdown 超时兜底 Close 耗时过长: %v", elapsed)
	}
	select {
	case err := <-reqDone:
		if err == nil {
			t.Fatal("强制 Close 后在途客户端请求应断开报错")
		}
	case <-time.After(time.Second):
		t.Fatal("强制 Close 后客户端连接未断开")
	}
	select {
	case <-serveDone:
	case <-time.After(time.Second):
		t.Fatal("Serve 未在强制 Close 后返回")
	}
}

func TestGatewayShutdownTCBAndUDSBaseContext(t *testing.T) {
	meshBackend := &blockingMeshBackend{
		started: make(chan struct{}),
		ctxDone: make(chan struct{}),
	}
	srv := server.New(gateway.Config{
		AuthorityID:          "hub-uds-tcb",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, server.Deps{Mesh: meshBackend})

	tcbLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听 TCB 端口失败: %v", err)
	}
	tcbDone := make(chan error, 1)
	go func() {
		tcbDone <- srv.ServeTCB(context.Background(), tcbLn)
	}()

	sockPath := filepath.Join(t.TempDir(), "nervd-shutdown.sock")
	udsDone := make(chan error, 1)
	go func() {
		udsDone <- srv.ListenAndServeUDS(context.Background(), sockPath)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(sockPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	var h2cProto http.Protocols
	h2cProto.SetUnencryptedHTTP2(true)
	udsTransport := &http.Transport{
		Protocols: &h2cProto,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sockPath)
		},
	}
	t.Cleanup(udsTransport.CloseIdleConnections)

	udsCli := nervv1connect.NewMeshServiceClient(&http.Client{Transport: udsTransport}, "http://nervd.local", connect.WithGRPC())
	stream, err := udsCli.WatchNodeBeacons(context.Background(), connect.NewRequest(&nervv1.WatchNodeBeaconsRequest{}))
	if err != nil {
		t.Fatalf("UDS WatchNodeBeacons 建链失败: %v", err)
	}
	if !stream.Receive() {
		t.Fatalf("UDS WatchNodeBeacons 未收到首帧: %v", stream.Err())
	}
	<-meshBackend.started

	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("UDS/TCB Shutdown 失败: %v", err)
	}
	select {
	case <-meshBackend.ctxDone:
	case <-time.After(time.Second):
		t.Fatal("UDS 长流上下文未在 Shutdown 时取消")
	}
	for name, ch := range map[string]chan error{"TCB": tcbDone, "UDS": udsDone} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s 监听器退出报错: %v", name, err)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s 监听器未在 Shutdown 后退出", name)
		}
	}
	_ = stream.Close()
}

func TestFederationMTLSHandlerSyncAuthorizedStreamExitsOnCancel(t *testing.T) {
	backend := &blockingFedMTLSBackend{
		started: make(chan struct{}),
		ctxDone: make(chan struct{}),
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	defer baseCancel()

	mux := http.NewServeMux()
	path, h := nervv1alpha1connect.NewFederationMtlsServiceHandler(handlers.NewFederationMtlsHandler(backend))
	mux.Handle(path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := gateway.WithAuthContext(r.Context(), gateway.AuthContext{
			Principal: &nervv1.Principal{Issuer: "peer-op", SubjectId: "peer-1", OwnerId: "owner-peer"},
		})
		h.ServeHTTP(w, r.WithContext(ctx))
	}))

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听端口失败: %v", err)
	}
	httpSrv := &http.Server{
		Handler:     mux,
		Protocols:   &protocols,
		BaseContext: func(net.Listener) context.Context { return baseCtx },
	}
	go func() { _ = httpSrv.Serve(ln) }()
	defer httpSrv.Close()

	var h2cProto http.Protocols
	h2cProto.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &h2cProto}
	defer tr.CloseIdleConnections()

	cli := nervv1alpha1connect.NewFederationMtlsServiceClient(&http.Client{Transport: tr}, "http://"+ln.Addr().String(), connect.WithGRPC())
	stream, err := cli.SyncAuthorizedStream(context.Background(), connect.NewRequest(&nervv1alpha1.SyncAuthorizedStreamRequest{
		StreamKey: &nervv1.StreamKey{
			AuthorityId: "hub-a",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-1",
			HomeEpoch:   1,
		},
	}))
	if err != nil {
		t.Fatalf("SyncAuthorizedStream 建链失败: %v", err)
	}
	if !stream.Receive() {
		t.Fatalf("SyncAuthorizedStream 未收到首帧: %v", stream.Err())
	}
	<-backend.started

	baseCancel()
	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutCtx); err != nil {
		t.Fatalf("SyncAuthorizedStream 未在 BaseContext 取消后立即退出: %v", err)
	}
	select {
	case <-backend.ctxDone:
	case <-time.After(time.Second):
		t.Fatal("SyncAuthorizedStream 后端上下文未取消")
	}
	_ = stream.Close()
}
