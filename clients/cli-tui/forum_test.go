package clitui

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

type stubGlobalForumServer struct {
	posts       []*nervv1.BoardMessage
	lastQuery   string
	lastPosted  *nervv1alpha1.PostGlobalForumRequest
	lastControl *nervv1.ControlRoomRequest
	nervv1connect.UnimplementedCollabServiceHandler
}

func (s *stubGlobalForumServer) BrowseGlobalForum(_ context.Context, _ *connect.Request[nervv1alpha1.BrowseGlobalForumRequest]) (*connect.Response[nervv1alpha1.BrowseGlobalForumResponse], error) {
	return connect.NewResponse(&nervv1alpha1.BrowseGlobalForumResponse{Posts: s.posts}), nil
}

func (s *stubGlobalForumServer) SearchGlobalForum(_ context.Context, req *connect.Request[nervv1alpha1.SearchGlobalForumRequest]) (*connect.Response[nervv1alpha1.SearchGlobalForumResponse], error) {
	s.lastQuery = req.Msg.GetQuery()
	return connect.NewResponse(&nervv1alpha1.SearchGlobalForumResponse{Matches: s.posts}), nil
}

func (s *stubGlobalForumServer) PostGlobalForum(_ context.Context, req *connect.Request[nervv1alpha1.PostGlobalForumRequest]) (*connect.Response[nervv1alpha1.PostGlobalForumResponse], error) {
	s.lastPosted = req.Msg
	msg := &nervv1.BoardMessage{
		Ref:      &nervv1.EventRef{Seq: 1},
		EventUri: "forum://local/global/1/1",
		From:     req.Msg.GetOpKey().GetSubjectId(),
		Title:    req.Msg.GetTitle(),
		Body:     req.Msg.GetBody(),
	}
	s.posts = append(s.posts, msg)
	return connect.NewResponse(&nervv1alpha1.PostGlobalForumResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Post:   msg,
	}), nil
}

func (s *stubGlobalForumServer) ControlRoom(_ context.Context, req *connect.Request[nervv1.ControlRoomRequest]) (*connect.Response[nervv1.ControlRoomResponse], error) {
	s.lastControl = req.Msg
	return connect.NewResponse(&nervv1.ControlRoomResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
	}), nil
}

func TestForumCommands(t *testing.T) {
	stub := &stubGlobalForumServer{}
	mux := http.NewServeMux()
	mux.Handle(nervv1alpha1connect.NewGlobalForumServiceHandler(stub))
	mux.Handle(nervv1connect.NewCollabServiceHandler(stub))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		app := NewApp(IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
		app.HTTPClient = ts.Client()
		full := append([]string{"--endpoint", ts.URL, "--issuer", "hub-1", "--subject", "human:alice", "--owner", "owner_alice"}, args...)
		code := app.Run(context.Background(), full)
		return code, out.String(), errBuf.String()
	}

	// 1. forum post
	code, out, errOut := run("forum", "post", "--title", "架构公告", "--body", "中文全文索引回归", "--json")
	if code != ExitOK {
		t.Fatalf("forum post 失败: code=%d err=%s", code, errOut)
	}
	if stub.lastPosted == nil || stub.lastPosted.GetTitle() != "架构公告" {
		t.Fatalf("PostGlobalForum 请求未送达: %+v", stub.lastPosted)
	}
	var postJSON map[string]any
	if err := json.Unmarshal([]byte(out), &postJSON); err != nil {
		t.Fatalf("forum post JSON 输出非法: %v\n%s", err, out)
	}

	// 2. forum browse (table)
	code, out, errOut = run("forum", "browse", "--table")
	if code != ExitOK || !strings.Contains(out, "架构公告") {
		t.Fatalf("forum browse 失败: code=%d out=%s err=%s", code, out, errOut)
	}

	// 3. forum search
	code, out, errOut = run("forum", "search", "全文索引", "--json")
	if code != ExitOK || stub.lastQuery != "全文索引" || !strings.Contains(out, "中文全文索引回归") {
		t.Fatalf("forum search 失败: code=%d query=%q out=%s err=%s", code, stub.lastQuery, out, errOut)
	}

	// 4. forum promote (默认目标 forum://<auth>/global/1)
	code, _, errOut = run("forum", "promote", "--from-room", "room://hub-1/review-1/1", "--title", "盲评毕业", "--body", "一致同意合并")
	if code != ExitOK {
		t.Fatalf("forum promote 失败: code=%d err=%s", code, errOut)
	}
	if stub.lastControl == nil ||
		stub.lastControl.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM ||
		stub.lastControl.GetTargetScopeRef() != "forum://hub-1/global/1" {
		t.Fatalf("forum promote ControlRoom 参数不符: %+v", stub.lastControl)
	}
}
