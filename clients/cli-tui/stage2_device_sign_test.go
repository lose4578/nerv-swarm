package clitui

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

type stubDeviceSignInboxServer struct {
	card        *nervv1.PendingConfirmationCard
	lastDecided *nervv1.DecideCardRequest
	nervv1connect.UnimplementedInboxServiceHandler
}

func (s *stubDeviceSignInboxServer) GetCard(_ context.Context, _ *connect.Request[nervv1.GetCardRequest]) (*connect.Response[nervv1.GetCardResponse], error) {
	return connect.NewResponse(&nervv1.GetCardResponse{Card: s.card}), nil
}

func (s *stubDeviceSignInboxServer) DecideCard(_ context.Context, req *connect.Request[nervv1.DecideCardRequest]) (*connect.Response[nervv1.DecideCardResponse], error) {
	s.lastDecided = req.Msg
	return connect.NewResponse(&nervv1.DecideCardResponse{
		Result:     &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		CardState:  nervv1.CardState_CARD_STATE_APPLIED,
		NewCardRev: s.card.GetCardRev() + 1,
	}), nil
}

// TestStage2S2P103_DeviceSignAuthorityAndCardFlags 验证 S2-P1-03：
// `nervctl device sign --authority <权威名> --card <card_id>` 与 Web TCB 生成的命令行 100% 对齐，
// 且错误权威名 fail-closed 拒签（零 RPC 提交）。
func TestStage2S2P103_DeviceSignAuthorityAndCardFlags(t *testing.T) {
	stub := &stubDeviceSignInboxServer{
		card: &nervv1.PendingConfirmationCard{
			CardId:        "card_prop_chg1_0",
			CardRev:       1,
			State:         nervv1.CardState_CARD_STATE_OPEN,
			AuthorityId:   "hub-stage2",
			AuthorityName: "Nerv Stage2 Authority",
			ActionDigest:  bytes.Repeat([]byte{0xab}, 32),
			Nonce:         bytes.Repeat([]byte{0xcd}, 16),
		},
	}
	mux := http.NewServeMux()
	mux.Handle(nervv1connect.NewInboxServiceHandler(stub))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	homeDir := t.TempDir()
	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		app := NewApp(IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
		app.HTTPClient = ts.Client()
		full := append([]string{"--endpoint", ts.URL, "--issuer", "hub-stage2", "--subject", "human:alice", "--owner", "owner_alice"}, args...)
		code := app.Run(context.Background(), full)
		return code, out.String(), errBuf.String()
	}

	// 1. 先初始化本机 Ed25519 设备密钥
	if code, _, errOut := run("device", "init", "--home", homeDir); code != ExitOK {
		t.Fatalf("device init 失败: code=%d err=%s", code, errOut)
	}

	// 2. 错误 --authority 必须 fail-closed 拒签且不调用 DecideCard
	code, _, errOut := run("device", "sign", "--authority", "Fake Phishing Hub", "--card", "card_prop_chg1_0", "--home", homeDir)
	if code != ExitPolicyDenied {
		t.Fatalf("S2-P1-03 权威名不匹配期望 ExitPolicyDenied(%d)，实际 code=%d err=%s", ExitPolicyDenied, code, errOut)
	}
	if stub.lastDecided != nil {
		t.Fatalf("S2-P1-03 权威名不匹配严禁调用 DecideCard，实际已调用: %+v", stub.lastDecided)
	}

	// 3. 正确 --authority + --card 必须成功生成 DEVICE_BOUND Ed25519 签字并提交 DecideCard
	code, out, errOut := run("device", "sign", "--authority", "Nerv Stage2 Authority", "--card", "card_prop_chg1_0", "--home", homeDir, "--json")
	if code != ExitOK {
		t.Fatalf("S2-P1-03 nervctl device sign --authority --card 失败: code=%d err=%s out=%s", code, errOut, out)
	}
	if stub.lastDecided == nil ||
		stub.lastDecided.GetCardId() != "card_prop_chg1_0" ||
		stub.lastDecided.GetPresenceProof().GetTier() != nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND ||
		len(stub.lastDecided.GetPresenceProof().GetDeviceSignature()) != 64 {
		t.Fatalf("S2-P1-03 DecideCard 请求签名不完整: %+v", stub.lastDecided)
	}
}
