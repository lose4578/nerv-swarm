package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

type stubGlobalForumBackend struct {
	posts []*nervv1.BoardMessage
}

func (s *stubGlobalForumBackend) BrowseGlobalForum(_ context.Context, _ *nervv1alpha1.BrowseGlobalForumRequest) (*nervv1alpha1.BrowseGlobalForumResponse, error) {
	return &nervv1alpha1.BrowseGlobalForumResponse{Posts: s.posts}, nil
}

func (s *stubGlobalForumBackend) SearchGlobalForum(_ context.Context, _ *nervv1alpha1.SearchGlobalForumRequest) (*nervv1alpha1.SearchGlobalForumResponse, error) {
	return &nervv1alpha1.SearchGlobalForumResponse{Matches: s.posts}, nil
}

func (s *stubGlobalForumBackend) PostGlobalForum(_ context.Context, req *nervv1alpha1.PostGlobalForumRequest) (*nervv1alpha1.PostGlobalForumResponse, error) {
	msg := &nervv1.BoardMessage{Title: req.GetTitle(), Body: req.GetBody()}
	s.posts = append(s.posts, msg)
	return &nervv1alpha1.PostGlobalForumResponse{
		Result: &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Post:   msg,
	}, nil
}

type stubSurfaceDetailBackend struct {
	lastViewer string
	lastRev    uint64
}

func (s *stubSurfaceDetailBackend) WatchSurfaceDetail(_ context.Context, viewer *nervv1.Principal, req *nervv1alpha1.WatchSurfaceDetailRequest) (<-chan *nervv1alpha1.WatchSurfaceDetailResponse, func(), error) {
	s.lastViewer = viewer.GetOwnerId()
	s.lastRev = req.GetInterestRev()
	ch := make(chan *nervv1alpha1.WatchSurfaceDetailResponse, 1)
	ch <- &nervv1alpha1.WatchSurfaceDetailResponse{
		SubscriptionId: req.GetSubscriptionId(),
		InterestRev:    req.GetInterestRev(),
		Frame: &nervv1alpha1.WatchSurfaceDetailResponse_InitialBarriers{
			InitialBarriers: &nervv1.MissedEvents{Reason: "ok"},
		},
	}
	close(ch)
	return ch, func() {}, nil
}

func (s *stubSurfaceDetailBackend) UpdateSurfaceInterest(_ context.Context, viewer *nervv1.Principal, req *nervv1alpha1.UpdateSurfaceInterestRequest) (*nervv1alpha1.UpdateSurfaceInterestResponse, error) {
	s.lastViewer = viewer.GetOwnerId()
	s.lastRev = req.GetInterestRev()
	return &nervv1alpha1.UpdateSurfaceInterestResponse{
		SubscriptionId:      req.GetSubscriptionId(),
		AcceptedInterestRev: req.GetInterestRev(),
	}, nil
}

func TestWave2GatewayServicesMountAndValidation(t *testing.T) {
	gf := &stubGlobalForumBackend{}
	sd := &stubSurfaceDetailBackend{}
	srv := New(gateway.Config{
		AuthorityID:          "hub-w2",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, Deps{
		GlobalForum:   gf,
		SurfaceDetail: sd,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. GetCapabilities 应宣告 GlobalForumService 与 SurfaceDetailService。
	diag := nervv1connect.NewDiagnosticServiceClient(http.DefaultClient, ts.URL)
	caps, err := diag.GetCapabilities(context.Background(), connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
	if err != nil {
		t.Fatalf("GetCapabilities 失败: %v", err)
	}
	if !slices.Contains(caps.Msg.GetServices(), nervv1alpha1connect.GlobalForumServiceName) {
		t.Fatalf("Capabilities 缺少 GlobalForumService: %v", caps.Msg.GetServices())
	}
	if !slices.Contains(caps.Msg.GetServices(), nervv1alpha1connect.SurfaceDetailServiceName) {
		t.Fatalf("Capabilities 缺少 SurfaceDetailService: %v", caps.Msg.GetServices())
	}

	// 2. GlobalForumService 校验空 query 与正常 Post/Browse。
	gfCli := nervv1alpha1connect.NewGlobalForumServiceClient(http.DefaultClient, ts.URL)
	if _, err := gfCli.SearchGlobalForum(context.Background(), connect.NewRequest(&nervv1alpha1.SearchGlobalForumRequest{Query: "   "})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("空 query 应返回 InvalidArgument，实际: %v", err)
	}
	if _, err := gfCli.PostGlobalForum(context.Background(), connect.NewRequest(&nervv1alpha1.PostGlobalForumRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-w2", SubjectId: "human:alice", TargetScope: "hub-w2/forum_global/global", OpId: "op-gf-1"},
		Title: "T",
		Body:  "Hello Forum",
	})); err != nil {
		t.Fatalf("PostGlobalForum 失败: %v", err)
	}
	br, err := gfCli.BrowseGlobalForum(context.Background(), connect.NewRequest(&nervv1alpha1.BrowseGlobalForumRequest{}))
	if err != nil || len(br.Msg.GetPosts()) != 1 {
		t.Fatalf("BrowseGlobalForum 失败: resp=%+v err=%v", br, err)
	}

	// 3. SurfaceDetailService 校验非本地信任模式匿名拒绝、interest_rev=0 拒绝与带 Owner 正常流。
	strictSrv := New(gateway.Config{
		AuthorityID:          "hub-w2-strict",
		LocalTrustOnly:       false,
		TrustIdentityHeaders: false,
	}, Deps{SurfaceDetail: sd})
	strictTS := httptest.NewServer(strictSrv.Handler())
	defer strictTS.Close()
	strictSDCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(http.DefaultClient, strictTS.URL)
	if _, err := strictSDCli.UpdateSurfaceInterest(context.Background(), connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-1",
		InterestRev:    1,
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("非本地信任模式无认证主体 UpdateSurfaceInterest 应返回 PermissionDenied，实际: %v", err)
	}

	sdCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(http.DefaultClient, ts.URL)

	req0 := connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-1",
		InterestRev:    0,
	})
	req0.Header().Set(gateway.HeaderPrincipalOwner, "owner_alice")
	req0.Header().Set(gateway.HeaderPrincipalSubject, "human:alice")
	if _, err := sdCli.UpdateSurfaceInterest(context.Background(), req0); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("interest_rev=0 应返回 FailedPrecondition，实际: %v", err)
	}

	watchReq := connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-1",
		InterestRev:    1,
	})
	watchReq.Header().Set(gateway.HeaderPrincipalOwner, "owner_alice")
	watchReq.Header().Set(gateway.HeaderPrincipalSubject, "human:alice")
	stream, err := sdCli.WatchSurfaceDetail(context.Background(), watchReq)
	if err != nil {
		t.Fatalf("WatchSurfaceDetail 失败: %v", err)
	}
	if !stream.Receive() || stream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("未收到 initial_barriers 帧: err=%v", stream.Err())
	}
	if sd.lastViewer != "owner_alice" || sd.lastRev != 1 {
		t.Fatalf("SurfaceDetail 后端未收到预期 viewer/rev: viewer=%q rev=%d", sd.lastViewer, sd.lastRev)
	}
}
