package app

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func withIdentity[T any](req *connect.Request[T], issuer, subject, owner string) *connect.Request[T] {
	req.Header().Set(gateway.HeaderPrincipalIssuer, issuer)
	req.Header().Set(gateway.HeaderPrincipalSubject, subject)
	req.Header().Set(gateway.HeaderPrincipalOwner, owner)
	return req
}

// TestWave2GlobalForumBrowseSearchPostAndPromote 验证 Wave 2 GlobalForumService 全链路：
// 发帖 -> 浏览 -> CJK FTS5 检索 -> blind_round 会议室毕业至 forum://<auth>/global/1，
// 并验证论坛永久禁止 blind_commit（INTENT_KIND_ROUND_ENTRY）。
func TestWave2GlobalForumBrowseSearchPostAndPromote(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-forum",
		AuthorityName:        "Forum Hub",
		NodeID:               "hub-forum-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	gfCli := nervv1alpha1connect.NewGlobalForumServiceClient(http.DefaultClient, hub.ListenURL)
	collabCli := nervv1connect.NewCollabServiceClient(http.DefaultClient, hub.ListenURL)

	// 1. 直接发帖到公共广场论坛
	postResp, err := gfCli.PostGlobalForum(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.PostGlobalForumRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      "hub-forum",
			SubjectId:   "human:alice",
			TargetScope: "hub-forum/forum_global/global",
			OpId:        "op-gf-post-1",
		},
		Title: "跨项目工程规范",
		Body:  "公共广场支持中文三元组全文检索与因果引用",
	}), "hub-forum", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("PostGlobalForum 失败: %v", err)
	}
	if postResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("PostGlobalForum 未被接受: %+v", postResp.Msg.GetResult())
	}

	// 2. 浏览与 CJK FTS5 检索
	browseResp, err := gfCli.BrowseGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.BrowseGlobalForumRequest{
		MinEventRef: postResp.Msg.GetResult().GetReceipt().GetEventRef(),
		Limit:       10,
	}))
	if err != nil || len(browseResp.Msg.GetPosts()) != 1 {
		t.Fatalf("BrowseGlobalForum 应返回 1 条帖子，实际 len=%d err=%v", len(browseResp.Msg.GetPosts()), err)
	}

	searchResp, err := gfCli.SearchGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.SearchGlobalForumRequest{
		Query:       "全文检索",
		MinEventRef: postResp.Msg.GetResult().GetReceipt().GetEventRef(),
		Limit:       10,
	}))
	if err != nil || len(searchResp.Msg.GetMatches()) != 1 {
		t.Fatalf("SearchGlobalForum CJK 检索失败: matches=%d err=%v", len(searchResp.Msg.GetMatches()), err)
	}

	// 3. 严禁在公共广场论坛提交 blind_commit（INTENT_KIND_ROUND_ENTRY）
	blindAttempt, err := collabCli.PostMessage(ctx, withIdentity(connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      "hub-forum",
			SubjectId:   "human:alice",
			TargetScope: "hub-forum/forum_global/global",
			OpId:        "op-gf-blind-forbid",
		},
		ScopeRef: "forum://hub-forum/global/1",
		Intent:   nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
		Body:     "尝试论坛盲评",
		Round:    1,
	}), "hub-forum", "human:alice", "owner_alice"))
	if err == nil && blindAttempt.Msg.GetResult().GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("公共广场论坛必须硬拒绝 blind_commit / INTENT_KIND_ROUND_ENTRY")
	}

	// 4. 创建 blind_round Room 并经 promote_to_forum 毕业到 forum://hub-forum/global/1
	roomResp, err := collabCli.CreateRoom(ctx, withIdentity(connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      "hub-forum",
			SubjectId:   "human:alice",
			TargetScope: "hub-forum/room/blind-review-1",
			OpId:        "op-room-create-1",
		},
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "blind-review-1",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "human:alice", Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "human:bob", Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}), "hub-forum", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("CreateRoom 失败: %v", err)
	}

	promResp, err := collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      "hub-forum",
			SubjectId:   "human:alice",
			TargetScope: "hub-forum/room/blind-review-1",
			OpId:        "op-room-promote-1",
		},
		RoomScopeRef:   roomResp.Msg.GetRoomScopeRef(),
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: "forum://hub-forum/global/1",
		SummaryTitle:   "盲评毕业结论",
		SummaryBody:    "双人独立盲评一致通过架构方案",
	}), "hub-forum", "human:alice", "owner_alice"))
	if err != nil || promResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("promote_to_forum 失败: resp=%+v err=%v", promResp, err)
	}

	gradSearch, err := gfCli.SearchGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.SearchGlobalForumRequest{
		Query: "独立盲评",
		Limit: 10,
	}))
	if err != nil || len(gradSearch.Msg.GetMatches()) != 1 {
		t.Fatalf("毕业回帖应可经 GlobalForumService 检索命中: matches=%d err=%v", len(gradSearch.Msg.GetMatches()), err)
	}
}

// TestWave2SurfaceDetailCrossOwnerIsolationAndMonotonicRev 验证 Wave 2 L2 SurfaceDetailService：
// 1. 同 Owner（Alice）可订阅自己的 Agent 详细流、单调推进 interest_rev 并接收 PTY/Token Chunk；
// 2. 非单调 interest_rev（相同或回退）被硬拒绝；
// 3. 跨 Owner（Bob）尝试订阅 Alice 的 Agent / Swarm 或修改 Alice 的订阅一律被硬拒绝（PermissionDenied）且零数据泄露！
func TestWave2SurfaceDetailCrossOwnerIsolationAndMonotonicRev(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-surface",
		NodeID:               "hub-surface-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	// 在权威 KV 中登记归属 owner_alice 的 Agent 与 Swarm
	aliceAgent := &nervv1.Agent{
		AgentId: "ag-alice-1",
		SwarmId: "sw-alice-1",
		OwnerId: "owner_alice",
		NodeId:  "node-alice",
		Name:    "alice-worker",
	}
	if err := hub.backend.putProtoKV(ctx, kvBucketAgents, aliceAgent.GetAgentId(), aliceAgent); err != nil {
		t.Fatalf("写入 Alice Agent 失败: %v", err)
	}
	hub.backend.appendKVIndex(ctx, kvBucketAgents, aliceAgent.GetAgentId())

	sdCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(http.DefaultClient, hub.ListenURL)

	// 1. Bob 跨 Owner 订阅 Alice 的 Agent -> 必须 PermissionDenied
	bobWatchAgent, err := sdCli.WatchSurfaceDetail(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-bob-1",
		InterestRev:    1,
		AgentIds:       []string{"ag-alice-1"},
	}), "hub-surface", "human:bob", "owner_bob"))
	if err == nil {
		if bobWatchAgent.Receive() {
			t.Fatalf("Bob 跨 Owner 订阅 Alice Agent 必须被拒绝，却收到了帧: %+v", bobWatchAgent.Msg())
		}
		err = bobWatchAgent.Err()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Bob 跨 Owner 订阅 Alice Agent 应返回 PermissionDenied，实际: %v", err)
	}

	// 2. Bob 跨 Owner 订阅 Alice 的 Swarm -> 必须 PermissionDenied
	bobWatchSwarm, err := sdCli.WatchSurfaceDetail(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-bob-2",
		InterestRev:    1,
		ScopeRefs:      []string{"board://hub-surface/sw-alice-1/1"},
	}), "hub-surface", "human:bob", "owner_bob"))
	if err == nil {
		if bobWatchSwarm.Receive() {
			t.Fatalf("Bob 跨 Owner 订阅 Alice Swarm 必须被拒绝")
		}
		err = bobWatchSwarm.Err()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Bob 跨 Owner 订阅 Alice Swarm 应返回 PermissionDenied，实际: %v", err)
	}

	// 3. Alice 正常建立 L2 订阅（interest_rev=1）
	aliceWatchCtx, aliceCancel := context.WithCancel(ctx)
	defer aliceCancel()
	aliceStream, err := sdCli.WatchSurfaceDetail(aliceWatchCtx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    1,
		AgentIds:       []string{"ag-alice-1"},
	}), "hub-surface", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("Alice WatchSurfaceDetail 失败: %v", err)
	}
	if !aliceStream.Receive() || aliceStream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("Alice 首帧应为 initial_barriers，实际 err=%v", aliceStream.Err())
	}

	// 4. Bob 尝试篡改 Alice 的 subscription_id -> PermissionDenied
	if _, err := sdCli.UpdateSurfaceInterest(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    2,
	}), "hub-surface", "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Bob 跨 Owner 修改 Alice 订阅应返回 PermissionDenied，实际: %v", err)
	}

	// 5. Alice 单调更新 interest_rev: 1 -> 2 成功；重复 rev=2 或回退 rev=1 均被拒
	updResp, err := sdCli.UpdateSurfaceInterest(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    2,
		AgentIds:       []string{"ag-alice-1"},
	}), "hub-surface", "human:alice", "owner_alice"))
	if err != nil || updResp.Msg.GetAcceptedInterestRev() != 2 {
		t.Fatalf("Alice 单调更新 interest_rev=2 失败: resp=%+v err=%v", updResp, err)
	}
	if _, err := sdCli.UpdateSurfaceInterest(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    2,
		AgentIds:       []string{"ag-alice-1"},
	}), "hub-surface", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("重复 interest_rev=2 应返回 FailedPrecondition，实际: %v", err)
	}
	if _, err := sdCli.UpdateSurfaceInterest(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    1,
		AgentIds:       []string{"ag-alice-1"},
	}), "hub-surface", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("回退 interest_rev=1 应返回 FailedPrecondition，实际: %v", err)
	}

	// 6. 推送一条归属 Bob 的 chunk（Alice 不得收到）与一条归属 Alice 的 PTY chunk（Alice 必须收到）
	hub.EmitSurfaceDetailChunk("owner_bob", &nervv1alpha1.SurfaceDetailChunk{
		AgentId:   "ag-alice-1",
		ChunkKind: "pty_viewport",
		Payload:   []byte("BOB_SECRET_SHOULD_NOT_LEAK"),
	})
	hub.EmitSurfaceDetailChunk("owner_alice", &nervv1alpha1.SurfaceDetailChunk{
		AgentId:   "ag-alice-1",
		ChunkKind: "pty_viewport",
		Payload:   []byte("ALICE_PTY_FRAME_OK"),
	})

	if !aliceStream.Receive() {
		t.Fatalf("Alice 未收到自己的 PTY chunk: err=%v", aliceStream.Err())
	}
	got := aliceStream.Msg().GetChunk()
	if got == nil || string(got.GetPayload()) != "ALICE_PTY_FRAME_OK" || aliceStream.Msg().GetInterestRev() != 2 {
		t.Fatalf("Alice 收到异常帧: %+v", aliceStream.Msg())
	}
}

// TestWave2OperatorMCPEndpointSwitch 验证 --enable-operator-mcp 显式开关：
// 默认 false 时 /mcp/v1/operator 关闭（404）保持 Wave 1 Golden 4 端点纯净；显式 true 时对外提供工具列表（200）。
func TestWave2OperatorMCPEndpointSwitch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	mcpPost := func(baseURL, path string) (int, string) {
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
		resp, err := http.Post(baseURL+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("请求 %s%s 失败: %v", baseURL, path, err)
		}
		defer resp.Body.Close()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		return resp.StatusCode, buf.String()
	}

	// 1. 默认关闭（EnableOperatorMCP: false）
	nodeOff, err := StartStandalone(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    "solo-off",
		NodeID:         "solo-off-1",
		OwnerID:        "owner_alice",
		LocalTrustOnly: true,
	}, nil)
	if err != nil {
		t.Fatalf("启动 Standalone(off) 失败: %v", err)
	}
	defer nodeOff.Close(context.Background())

	if code, _ := mcpPost(nodeOff.MCPURL, "/mcp/v1/worker"); code != http.StatusOK {
		t.Fatalf("Wave 1 /mcp/v1/worker 应返回 200，实际 %d", code)
	}
	if code, _ := mcpPost(nodeOff.MCPURL, "/mcp/v1/operator"); code != http.StatusNotFound {
		t.Fatalf("默认关闭时 /mcp/v1/operator 应返回 404，实际 %d", code)
	}

	// 2. 显式开启（EnableOperatorMCP: true）
	nodeOn, err := StartStandalone(ctx, CommonFlags{
		DataDir:           t.TempDir(),
		ListenAddr:        "127.0.0.1:0",
		MCPListenAddr:     "127.0.0.1:0",
		NATSAddr:          "127.0.0.1:0",
		AuthorityID:       "solo-on",
		NodeID:            "solo-on-1",
		OwnerID:           "owner_alice",
		LocalTrustOnly:    true,
		EnableOperatorMCP: true,
	}, nil)
	if err != nil {
		t.Fatalf("启动 Standalone(on) 失败: %v", err)
	}
	defer nodeOn.Close(context.Background())

	code, body := mcpPost(nodeOn.MCPURL, "/mcp/v1/operator")
	if code != http.StatusOK {
		t.Fatalf("显式开启后 /mcp/v1/operator 应返回 200，实际 %d body=%s", code, body)
	}
	var rpcResp map[string]any
	if err := json.Unmarshal([]byte(body), &rpcResp); err != nil || rpcResp["result"] == nil {
		t.Fatalf("/mcp/v1/operator 应返回合法 JSON-RPC tools/list 结果，实际: %s", body)
	}
}

// ---------------- Wave 3 独立 CA 与双 Operator mTLS + T10 撤权提交线 E2E ----------------

type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newTestCA(t *testing.T, cn string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成 CA 密钥失败: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn, Organization: []string{cn}},
		NotBefore:             time.Now().Add(-1 * time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("签发 CA 证书失败: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("解析 CA 证书失败: %v", err)
	}
	return &testCA{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (ca *testCA) issueCert(t *testing.T, cn string, isServer bool, notBefore, notAfter time.Time) (certPEM, keyPEM []byte, tlsCert tls.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成叶子密钥失败: %v", err)
	}
	extUsage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if isServer {
		extUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn, Organization: []string{ca.cert.Subject.CommonName}},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  extUsage,
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost", cn},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("签发叶子证书失败: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("编码叶子私钥失败: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err = tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("构造 tls.Certificate 失败: %v", err)
	}
	return certPEM, keyPEM, tlsCert
}

func writePEMFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatalf("写入 PEM 文件 %s 失败: %v", p, err)
	}
	return p
}

func newMTLSHTTPClient(serverCA []byte, clientCert tls.Certificate) *http.Client {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(serverCA)
	return &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS12,
				RootCAs:      pool,
				Certificates: []tls.Certificate{clientCert},
			},
		},
	}
}

func buildTestSignedIntent(t *testing.T, targetAuthority, ownerID, subjectID, opID, body string) *nervv1.SignedIntent {
	t.Helper()
	sk := &nervv1.StreamKey{
		AuthorityId: targetAuthority,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL,
		ScopeId:     "global",
		HomeEpoch:   1,
	}
	opKey := &nervv1.OpKey{
		Issuer:      ownerID,
		SubjectId:   subjectID,
		TargetScope: fmt.Sprintf("%s/forum_global/global", targetAuthority),
		OpId:        opID,
	}
	payload, err := proto.Marshal(&nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Title:  "跨联邦协作帖",
		Body:   body,
	})
	if err != nil {
		t.Fatalf("序列化消息载荷失败: %v", err)
	}
	principal := &nervv1.Principal{
		Issuer:    ownerID,
		SubjectId: subjectID,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE,
		OwnerId:   ownerID,
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: gateway.DefaultProtocolVersion,
		TargetStream:    sk,
		OpId:            opID,
		OpKey:           opKey,
		Principal:       principal,
		AuthorityId:     targetAuthority,
		AuthEpoch:       1,
		SubjectSubpath:  "board.post",
		From:            subjectID,
		PayloadType:     collab.PayloadMessagePosted,
		Payload:         payload,
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		t.Fatalf("计算意图摘要失败: %v", err)
	}
	env.IntentDigest = digest
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		t.Fatalf("序列化信封失败: %v", err)
	}
	return &nervv1.SignedIntent{
		ProtocolVersion:   gateway.DefaultProtocolVersion,
		OpKey:             opKey,
		IntentDigest:      digest,
		RawEnvelopeBytes:  rawEnv,
		Signer:            principal,
		TargetAuthorityId: targetAuthority,
		SignedAt:          timestamppb.Now(),
	}
}

// TestWave3DualOperatorMTLSAndT10Revocation 验证 Wave 3 跨 Operator 真实双向 mTLS 与 T10 撤权提交线：
// 1. 两个独立 Operator Hub（op-a / op-b），各自拥有独立 Root CA 与 mTLS 端口；
// 2. 非可信 CA 客户端证书与过期客户端证书在 TLS 握手层即被硬拒；
// 3. 合法 mTLS 客户端证书（op-b）跨联邦提交 v1 SignedIntent 返回 ACCEPTED + 权威 Receipt，且可经 SyncAuthorizedStream 拉回；
// 4. mTLS 证书主体冒充其他 OwnerId（op-c）被硬拒；
// 5. op-a 对 op-b 执行 FederationService.RevokePeer（ACTIVE(1) -> DENIED(2)）后，
//    op-b 后续 SubmitSignedIntent 与 SyncAuthorizedStream 立即被硬拒（CodePermissionDenied）！
func TestWave3DualOperatorMTLSAndT10Revocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	certDir := t.TempDir()
	now := time.Now()
	caA := newTestCA(t, "ca-op-a")
	caB := newTestCA(t, "ca-op-b")
	caRogue := newTestCA(t, "ca-rogue")

	srvACertPEM, srvAKeyPEM, _ := caA.issueCert(t, "op-a", true, now.Add(-time.Hour), now.Add(24*time.Hour))
	srvBCertPEM, srvBKeyPEM, _ := caB.issueCert(t, "op-b", true, now.Add(-time.Hour), now.Add(24*time.Hour))
	_, _, cliBValid := caB.issueCert(t, "op-b", false, now.Add(-time.Hour), now.Add(24*time.Hour))
	_, _, cliBExpired := caB.issueCert(t, "op-b", false, now.Add(-48*time.Hour), now.Add(-24*time.Hour))
	_, _, cliRogue := caRogue.issueCert(t, "op-b", false, now.Add(-time.Hour), now.Add(24*time.Hour))

	hubA, err := StartHub(ctx, CommonFlags{
		DataDir:                    t.TempDir(),
		ListenAddr:                 "127.0.0.1:0",
		NATSAddr:                   "127.0.0.1:0",
		LeafListenAddr:             "127.0.0.1:0",
		AuthorityID:                "op-a",
		AuthorityName:              "Operator A",
		NodeID:                     "hub-op-a",
		OwnerID:                    "op-a",
		LocalTrustOnly:             true,
		TrustIdentityHeaders:       true,
		FederationMTLSListenAddr:   "127.0.0.1:0",
		FederationMTLSCertFile:     writePEMFile(t, certDir, "a-srv.crt", srvACertPEM),
		FederationMTLSKeyFile:      writePEMFile(t, certDir, "a-srv.key", srvAKeyPEM),
		FederationMTLSClientCAFile: writePEMFile(t, certDir, "b-ca.crt", caB.certPEM),
	})
	if err != nil {
		t.Fatalf("启动 Operator A Hub 失败: %v", err)
	}
	defer hubA.Close(context.Background())

	hubB, err := StartHub(ctx, CommonFlags{
		DataDir:                    t.TempDir(),
		ListenAddr:                 "127.0.0.1:0",
		NATSAddr:                   "127.0.0.1:0",
		LeafListenAddr:             "127.0.0.1:0",
		AuthorityID:                "op-b",
		AuthorityName:              "Operator B",
		NodeID:                     "hub-op-b",
		OwnerID:                    "op-b",
		LocalTrustOnly:             true,
		TrustIdentityHeaders:       true,
		FederationMTLSListenAddr:   "127.0.0.1:0",
		FederationMTLSCertFile:     writePEMFile(t, certDir, "b-srv.crt", srvBCertPEM),
		FederationMTLSKeyFile:      writePEMFile(t, certDir, "b-srv.key", srvBKeyPEM),
		FederationMTLSClientCAFile: writePEMFile(t, certDir, "a-ca.crt", caA.certPEM),
	})
	if err != nil {
		t.Fatalf("启动 Operator B Hub 失败: %v", err)
	}
	defer hubB.Close(context.Background())

	if hubA.FederationMTLSURL == "" || hubB.FederationMTLSURL == "" {
		t.Fatalf("双 Operator Hub 必须暴露独立 mTLS 地址: A=%q B=%q", hubA.FederationMTLSURL, hubB.FederationMTLSURL)
	}

	// 1. 非可信 Rogue CA 证书 -> TLS 握手层硬拒
	rogueCli := nervv1alpha1connect.NewFederationMtlsServiceClient(newMTLSHTTPClient(caA.certPEM, cliRogue), hubA.FederationMTLSURL)
	if _, err := rogueCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: buildTestSignedIntent(t, "op-a", "op-b", "operator:op-b", "op-rogue-1", "rogue"),
	})); err == nil {
		t.Fatalf("非可信 CA 客户端证书必须在 TLS 握手层被拒")
	}

	// 2. 过期客户端证书 -> TLS 握手层硬拒
	expiredCli := nervv1alpha1connect.NewFederationMtlsServiceClient(newMTLSHTTPClient(caA.certPEM, cliBExpired), hubA.FederationMTLSURL)
	if _, err := expiredCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: buildTestSignedIntent(t, "op-a", "op-b", "operator:op-b", "op-expired-1", "expired"),
	})); err == nil {
		t.Fatalf("过期客户端证书必须在 TLS 握手层被拒")
	}

	// 3. 合法 mTLS 客户端证书（op-b）跨联邦提交 SignedIntent（ACTIVE epoch=1）-> ACCEPTED + Receipt
	validCli := nervv1alpha1connect.NewFederationMtlsServiceClient(newMTLSHTTPClient(caA.certPEM, cliBValid), hubA.FederationMTLSURL)
	submitResp, err := validCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: buildTestSignedIntent(t, "op-a", "op-b", "operator:op-b", "op-mtls-ok-1", "来自 Operator B 的跨联邦消息"),
	}))
	if err != nil {
		t.Fatalf("合法 mTLS SubmitSignedIntent 失败: %v", err)
	}
	if submitResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		submitResp.Msg.GetResult().GetReceipt().GetEventRef().GetSeq() == 0 {
		t.Fatalf("期望 ACCEPTED + 权威 Receipt，实际: %+v", submitResp.Msg.GetResult())
	}

	// 4. 冒充其他 Owner（op-c）-> PermissionDenied
	if _, err := validCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: buildTestSignedIntent(t, "op-a", "op-c", "operator:op-c", "op-mtls-spoof-1", "冒充"),
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("冒充其他 Owner 应返回 PermissionDenied，实际: %v", err)
	}

	// 5. SyncAuthorizedStream（ACTIVE epoch=1）成功同步回刚才写入的权威事件与 Receipt
	syncStream, err := validCli.SyncAuthorizedStream(ctx, connect.NewRequest(&nervv1alpha1.SyncAuthorizedStreamRequest{
		StreamKey: &nervv1.StreamKey{
			AuthorityId: "op-a",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL,
			ScopeId:     "global",
			HomeEpoch:   1,
		},
		AuthEpoch: 1,
	}))
	if err != nil {
		t.Fatalf("ACTIVE 状态 SyncAuthorizedStream 失败: %v", err)
	}
	var synced int
	for syncStream.Receive() {
		if syncStream.Msg().GetReceipt().GetEventRef().GetSeq() > 0 {
			synced++
		}
	}
	if syncStream.Err() != nil || synced == 0 {
		t.Fatalf("SyncAuthorizedStream 应至少同步 1 条带 Receipt 的事件: synced=%d err=%v", synced, syncStream.Err())
	}

	// 6. T10 跨 Operator 撤权提交线：op-a 调用 FederationService.RevokePeer("op-b", ExpectedAuthEpoch=1) -> ACTIVE(1) -> DENIED(2)
	fedAdmin := nervv1connect.NewFederationServiceClient(http.DefaultClient, hubA.ListenURL)
	revResp, err := fedAdmin.RevokePeer(ctx, withIdentity(connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      "op-a",
			SubjectId:   "human:admin-a",
			TargetScope: "op-a/federation/op-b",
			OpId:        "op-revoke-b-1",
		},
		PeerOwnerId:       "op-b",
		ExpectedAuthEpoch: 1,
		Reason:            "T10 跨联邦撤权演练",
	}), "op-a", "human:admin-a", "op-a"))
	if err != nil {
		t.Fatalf("RevokePeer 失败: %v", err)
	}
	if revResp.Msg.GetStatus().GetAuthEpoch() != 2 || !revResp.Msg.GetStatus().GetAccessClosed() {
		t.Fatalf("RevokePeer 应推进至 auth_epoch=2 且 AccessClosed=true，实际: %+v", revResp.Msg.GetStatus())
	}

	// 7. 撤权提交线生效后，op-b 即使持有效 mTLS 证书再次 SubmitSignedIntent / SyncAuthorizedStream 一律 DENIED！
	if _, err := validCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: buildTestSignedIntent(t, "op-a", "op-b", "operator:op-b", "op-mtls-after-revoke", "撤权后写入应被硬拒"),
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("撤权后 SubmitSignedIntent 应返回 PermissionDenied，实际: %v", err)
	}

	deniedSync, err := validCli.SyncAuthorizedStream(ctx, connect.NewRequest(&nervv1alpha1.SyncAuthorizedStreamRequest{
		StreamKey: &nervv1.StreamKey{
			AuthorityId: "op-a",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL,
			ScopeId:     "global",
			HomeEpoch:   1,
		},
		AuthEpoch: 1,
	}))
	if err == nil {
		if deniedSync.Receive() {
			t.Fatalf("撤权后 SyncAuthorizedStream 绝不可返回任何事件")
		}
		err = deniedSync.Err()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("撤权后 SyncAuthorizedStream(epoch=1) 应返回 PermissionDenied，实际: %v", err)
	}
}
