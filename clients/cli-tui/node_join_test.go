package clitui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type nodeJoinCLIStub struct {
	nervv1alpha1connect.UnimplementedNodeJoinServiceHandler
	nervv1connect.UnimplementedMeshServiceHandler
	nervv1connect.UnimplementedInboxServiceHandler

	mu              sync.Mutex
	lastCreateReq   *nervv1alpha1.CreateJoinTokenRequest
	lastRevokeReq   *nervv1alpha1.RevokeJoinTokenRequest
	lastExchangeReq *nervv1alpha1.ExchangeJoinTokenRequest
	lastUpdateReq   *nervv1.UpdateNodeStateRequest
	caPEM           []byte
}

func (s *nodeJoinCLIStub) handler() http.Handler {
	mux := http.NewServeMux()
	p, h := nervv1alpha1connect.NewNodeJoinServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewMeshServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewInboxServiceHandler(s)
	mux.Handle(p, h)
	return mux
}

func (s *nodeJoinCLIStub) CreateJoinToken(_ context.Context, req *connect.Request[nervv1alpha1.CreateJoinTokenRequest]) (*connect.Response[nervv1alpha1.CreateJoinTokenResponse], error) {
	s.mu.Lock()
	s.lastCreateReq = req.Msg
	s.mu.Unlock()
	exp := timestamppb.New(time.Now().UTC().Add(15 * time.Minute))
	rec := &nervv1alpha1.JoinTokenRecord{
		TokenId:         "jt_cli_01",
		OwnerId:         "owner_alice",
		SuggestedNodeId: req.Msg.GetSuggestedNodeId(),
		SuggestedTrack:  req.Msg.GetSuggestedTrack(),
		State:           nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_ACTIVE,
		ExpiresAt:       exp,
	}
	return connect.NewResponse(&nervv1alpha1.CreateJoinTokenResponse{
		Result:      &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		TokenId:     "jt_cli_01",
		JoinToken:   "njt_test_secret_token",
		ExpiresAt:   exp,
		JoinCommand: "nervctl node join --hub " + req.Msg.GetHubEndpointHint() + " --token njt_test_secret_token",
		Token:       rec,
	}), nil
}

func (s *nodeJoinCLIStub) ListJoinTokens(_ context.Context, _ *connect.Request[nervv1alpha1.ListJoinTokensRequest]) (*connect.Response[nervv1alpha1.ListJoinTokensResponse], error) {
	return connect.NewResponse(&nervv1alpha1.ListJoinTokensResponse{
		Tokens: []*nervv1alpha1.JoinTokenRecord{
			{
				TokenId:         "jt_cli_01",
				OwnerId:         "owner_alice",
				SuggestedNodeId: "gpu-01",
				State:           nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_ACTIVE,
				ExpiresAt:       timestamppb.New(time.Now().UTC().Add(10 * time.Minute)),
			},
		},
	}), nil
}

func (s *nodeJoinCLIStub) RevokeJoinToken(_ context.Context, req *connect.Request[nervv1alpha1.RevokeJoinTokenRequest]) (*connect.Response[nervv1alpha1.RevokeJoinTokenResponse], error) {
	s.mu.Lock()
	s.lastRevokeReq = req.Msg
	s.mu.Unlock()
	return connect.NewResponse(&nervv1alpha1.RevokeJoinTokenResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Token: &nervv1alpha1.JoinTokenRecord{
			TokenId: req.Msg.GetTokenId(),
			State:   nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_REVOKED,
		},
	}), nil
}

func (s *nodeJoinCLIStub) ExchangeJoinToken(_ context.Context, req *connect.Request[nervv1alpha1.ExchangeJoinTokenRequest]) (*connect.Response[nervv1alpha1.ExchangeJoinTokenResponse], error) {
	s.mu.Lock()
	s.lastExchangeReq = req.Msg
	ca := append([]byte(nil), s.caPEM...)
	s.mu.Unlock()
	nid := req.Msg.GetNodeId()
	if nid == "" {
		nid = "gpu-01"
	}
	return connect.NewResponse(&nervv1alpha1.ExchangeJoinTokenResponse{
		AuthorityId:     "hub-prod",
		AuthorityName:   "Prod Hub",
		OwnerId:         "owner_alice",
		NodeId:          nid,
		HubNatsUrl:      "nats-leaf://127.0.0.1:7422",
		HubJsDomain:     "hub_hub-prod",
		NatsUser:        "nerv_sequencer",
		NatsPass:        "secret-pass",
		NatsCaPem:       ca,
		HubVerifyPubKey: bytes.Repeat([]byte{0x42}, 32),
		NodeState:       nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING,
		Track:           nervv1.NodeTrack_NODE_TRACK_USER_OWNED,
	}), nil
}

func (s *nodeJoinCLIStub) UpdateNodeState(_ context.Context, req *connect.Request[nervv1.UpdateNodeStateRequest]) (*connect.Response[nervv1.UpdateNodeStateResponse], error) {
	s.mu.Lock()
	s.lastUpdateReq = req.Msg
	s.mu.Unlock()
	resp := &nervv1.UpdateNodeStateResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Node: &nervv1.Node{
			NodeId:         req.Msg.GetNodeId(),
			State:          req.Msg.GetTargetState(),
			NodeStateEpoch: 2,
		},
	}
	if req.Msg.GetTargetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		resp.Node.State = nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING
		resp.Node.NodeStateEpoch = 1
		resp.PendingCardId = "card_node_9988"
	}
	return connect.NewResponse(resp), nil
}

func (s *nodeJoinCLIStub) GetCard(_ context.Context, req *connect.Request[nervv1.GetCardRequest]) (*connect.Response[nervv1.GetCardResponse], error) {
	return connect.NewResponse(&nervv1.GetCardResponse{
		Card: &nervv1.PendingConfirmationCard{
			CardId:        req.Msg.GetCardId(),
			AuthorityId:   "hub-prod",
			AuthorityName: "Prod Hub",
			ShortCode:     "AB12-CD34",
		},
	}), nil
}

func TestCLINodeJoinAndStateCommands(t *testing.T) {
	stub := &nodeJoinCLIStub{
		caPEM: []byte("-----BEGIN CERTIFICATE-----\nTESTCA\n-----END CERTIFICATE-----\n"),
	}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	runCLI := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		tty := true
		app := clitui.NewApp(clitui.IOStreams{Out: &out, Err: &errBuf, ForceTTY: &tty})
		app.HTTPClient = ts.Client()
		code := app.Run(context.Background(), args)
		return code, out.String(), errBuf.String()
	}

	// 1. node token create / list / revoke
	code, out, errOut := runCLI("--endpoint", ts.URL, "node", "token", "create", "--ttl", "600", "--node-id", "gpu-01", "--allowed-swarms", "sw-1,sw-2")
	if code != clitui.ExitOK {
		t.Fatalf("node token create 失败: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "njt_test_secret_token") || !strings.Contains(out, "nervctl node join --hub "+ts.URL) {
		t.Fatalf("node token create 输出应含令牌与入网命令，实际:\n%s", out)
	}
	if stub.lastCreateReq.GetTtlSeconds() != 600 || len(stub.lastCreateReq.GetAllowedSwarms()) != 2 {
		t.Fatalf("CreateJoinTokenRequest 参数传递异常: %+v", stub.lastCreateReq)
	}

	code, out, errOut = runCLI("--endpoint", ts.URL, "node", "token", "list")
	if code != clitui.ExitOK || !strings.Contains(out, "jt_cli_01") || strings.Contains(out, "njt_test_secret_token") {
		t.Fatalf("node token list 应展示元数据且不含明文: code=%d out=%s err=%s", code, out, errOut)
	}

	code, out, errOut = runCLI("--endpoint", ts.URL, "node", "token", "revoke", "jt_cli_01", "--reason", "不再需要")
	if code != clitui.ExitOK || !strings.Contains(out, "JOIN_TOKEN_STATE_REVOKED") {
		t.Fatalf("node token revoke 失败: code=%d out=%s err=%s", code, out, errOut)
	}

	// 2. node join --hub --token --data-dir --start（用假 nervd 脚本验证参数并落盘 0600 凭据与 CA PEM）
	dataDir := t.TempDir()
	markerFile := filepath.Join(dataDir, "started-args.txt")
	fakeNervd := filepath.Join(dataDir, "fake-nervd.sh")
	script := "#!/bin/sh\necho \"$@\" > \"" + markerFile + "\"\n"
	if err := os.WriteFile(fakeNervd, []byte(script), 0o700); err != nil {
		t.Fatalf("写入假 nervd 脚本失败: %v", err)
	}

	code, out, errOut = runCLI("node", "join", "--hub", ts.URL, "--token", "njt_test_secret_token", "--node-id", "gpu-01", "--data-dir", dataDir, "--start", "--nervd-bin", fakeNervd)
	if code != clitui.ExitOK {
		t.Fatalf("node join --start 失败: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "gpu-01") || !strings.Contains(out, "node-join.json") || !strings.Contains(out, "hub-nats-ca.pem") {
		t.Fatalf("node join 输出缺少关键信息:\n%s", out)
	}

	joinPath := filepath.Join(dataDir, "node-join.json")
	info, err := os.Stat(joinPath)
	if err != nil {
		t.Fatalf("node-join.json 未落盘: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("node-join.json 权限必须为 0600，实际: %o", info.Mode().Perm())
	}
	rawJoin, err := os.ReadFile(joinPath)
	if err != nil {
		t.Fatalf("读取 node-join.json 失败: %v", err)
	}
	var saved map[string]any
	if err := json.Unmarshal(rawJoin, &saved); err != nil {
		t.Fatalf("解析 node-join.json 失败: %v", err)
	}
	if saved["node_id"] != "gpu-01" || saved["authority_id"] != "hub-prod" || saved["nats_user"] != "nerv_sequencer" {
		t.Fatalf("node-join.json 字段不符预期: %+v", saved)
	}

	caPath := filepath.Join(dataDir, "hub-nats-ca.pem")
	caInfo, err := os.Stat(caPath)
	if err != nil || caInfo.Mode().Perm() != 0o600 {
		t.Fatalf("hub-nats-ca.pem 落盘或权限异常: info=%v err=%v", caInfo, err)
	}

	// 等待后台假 nervd 脚本写出启动参数
	dl := time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		if b, err := os.ReadFile(markerFile); err == nil && strings.Contains(string(b), "node --data-dir "+dataDir) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if b, err := os.ReadFile(markerFile); err != nil || !strings.Contains(string(b), "node --data-dir "+dataDir) {
		t.Fatalf("--start 未按预期拉起 nervd node --data-dir: content=%q err=%v", string(b), err)
	}

	// 2b. 验证 node join --socks5 --start 会落盘 socks5_proxy_url 并透传 --socks5 给 nervd node
	socksDir := t.TempDir()
	socksMarker := filepath.Join(socksDir, "started-args.txt")
	fakeNervdSocks := filepath.Join(socksDir, "fake-nervd.sh")
	if err := os.WriteFile(fakeNervdSocks, []byte("#!/bin/sh\necho \"$@\" > \""+socksMarker+"\"\n"), 0o700); err != nil {
		t.Fatalf("写入假 nervd 脚本失败: %v", err)
	}
	code, _, errOut = runCLI("node", "join", "--hub", ts.URL, "--token", "njt_test_secret_token", "--node-id", "gpu-socks", "--socks5", "127.0.0.1:1055", "--data-dir", socksDir, "--start", "--nervd-bin", fakeNervdSocks)
	if code != clitui.ExitOK {
		t.Fatalf("node join --socks5 --start 失败: code=%d err=%s", code, errOut)
	}
	rawSocksJoin, err := os.ReadFile(filepath.Join(socksDir, "node-join.json"))
	if err != nil {
		t.Fatalf("读取 socks5 node-join.json 失败: %v", err)
	}
	var savedSocks map[string]any
	if err := json.Unmarshal(rawSocksJoin, &savedSocks); err != nil {
		t.Fatalf("解析 socks5 node-join.json 失败: %v", err)
	}
	if savedSocks["socks5_proxy_url"] != "127.0.0.1:1055" {
		t.Fatalf("node-join.json 应持久化 socks5_proxy_url=127.0.0.1:1055，实际: %+v", savedSocks)
	}
	dl = time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		if b, err := os.ReadFile(socksMarker); err == nil && strings.Contains(string(b), "--socks5 127.0.0.1:1055") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if b, err := os.ReadFile(socksMarker); err != nil || !strings.Contains(string(b), "--socks5 127.0.0.1:1055") {
		t.Fatalf("--start 未透传 --socks5 给 nervd node: content=%q err=%v", string(b), err)
	}

	// 3. node approve（返回 pending_card_id 时清晰输出卡号、短码与 nervctl device sign 命令）
	code, out, errOut = runCLI("--endpoint", ts.URL, "node", "approve", "gpu-01")
	if code != clitui.ExitOK {
		t.Fatalf("node approve 失败: code=%d err=%s", code, errOut)
	}
	for _, want := range []string{"card_node_9988", "AB12-CD34", "nervctl device sign", "--card card_node_9988"} {
		if !strings.Contains(out, want) {
			t.Fatalf("node approve 输出缺少 %q，实际:\n%s", want, out)
		}
	}

	// 4. node quarantine 与 node revoke
	code, out, errOut = runCLI("--endpoint", ts.URL, "node", "quarantine", "gpu-01")
	if code != clitui.ExitOK || stub.lastUpdateReq.GetTargetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED {
		t.Fatalf("node quarantine 失败: code=%d state=%v err=%s out=%s", code, stub.lastUpdateReq.GetTargetState(), errOut, out)
	}

	code, out, errOut = runCLI("--endpoint", ts.URL, "node", "revoke", "gpu-01")
	if code != clitui.ExitOK || stub.lastUpdateReq.GetTargetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_REVOKED {
		t.Fatalf("node revoke 失败: code=%d state=%v err=%s out=%s", code, stub.lastUpdateReq.GetTargetState(), errOut, out)
	}
}
