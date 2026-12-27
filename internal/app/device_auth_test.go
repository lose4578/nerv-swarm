package app

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/internal/policy/presence"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testAuthHeader(token string) func(http.Header) {
	return func(h http.Header) {
		h.Set("Authorization", "Bearer "+token)
	}
}

func makeOpKey(issuer, subject, scope, id string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      issuer,
		SubjectId:   subject,
		TargetScope: scope,
		OpId:        id,
	}
}

func TestE2EBootstrapAuthDeviceEnrollSignRevokeAndRestart(t *testing.T) {
	ctx := context.Background()
	hubDir := t.TempDir()

	staticPub, staticPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dynPub, dynPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	baseCfg := CommonFlags{
		DataDir:              hubDir,
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-e2e-auth",
		AuthorityName:        "E2E Auth Hub",
		OwnerID:              "owner_alice",
		NodeID:               "hub-node-1",
		LocalTrustOnly:       false,
		TrustIdentityHeaders: false,
		EnrolledDevices: map[string]policy.EnrolledDevice{
			"dev-static-1": {
				DeviceID:  "dev-static-1",
				OwnerID:   "owner_alice",
				PublicKey: staticPub,
			},
		},
	}

	hub, err := StartHub(ctx, baseCfg)
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}

	// 1. 验证首次启动自动生成 256-bit nbt_ 引导令牌并以 0600 落盘
	tokenPath := filepath.Join(hubDir, "bootstrap-token")
	rawBoot, err := os.ReadFile(tokenPath)
	if err != nil {
		_ = hub.Close(ctx)
		t.Fatalf("缺少 bootstrap-token 文件: %v", err)
	}
	bootToken := strings.TrimSpace(string(rawBoot))
	if !strings.HasPrefix(bootToken, "nbt_") || bootToken != hub.BootstrapToken {
		_ = hub.Close(ctx)
		t.Fatalf("引导令牌不符预期: file=%q inst=%q", bootToken, hub.BootstrapToken)
	}
	if info, sErr := os.Stat(tokenPath); sErr != nil || info.Mode().Perm() != 0o600 {
		_ = hub.Close(ctx)
		t.Fatalf("bootstrap-token 权限必须为 0600，实际 %v err=%v", info.Mode().Perm(), sErr)
	}

	httpClient := &http.Client{Timeout: 10 * time.Second}
	devClient := nervv1alpha1connect.NewDeviceAuthServiceClient(httpClient, hub.ListenURL)
	inboxClient := nervv1connect.NewInboxServiceClient(httpClient, hub.ListenURL)

	// 2. 匿名与伪造 Bearer 访问必须失败
	if _, err := devClient.ListDevices(ctx, connect.NewRequest(&nervv1alpha1.ListDevicesRequest{})); err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		_ = hub.Close(ctx)
		t.Fatalf("匿名 ListDevices 必须返回 PermissionDenied，实际 %v", err)
	}
	badReq := connect.NewRequest(&nervv1alpha1.ListDevicesRequest{})
	badReq.Header().Set("Authorization", "Bearer npt_bogus")
	if _, err := devClient.ListDevices(ctx, badReq); err == nil {
		_ = hub.Close(ctx)
		t.Fatal("无效 Bearer 令牌必须被硬拒绝")
	}

	// 3. POST /auth/login 换发 HttpOnly Cookie，且 Bearer 与 Cookie 均可通过 /auth/me 与 ConnectRPC 鉴权
	loginPayload, _ := json.Marshal(map[string]any{"token": bootToken})
	loginResp, err := httpClient.Post(hub.ListenURL+"/auth/login", "application/json", bytes.NewReader(loginPayload))
	if err != nil || loginResp.StatusCode != http.StatusOK {
		_ = hub.Close(ctx)
		t.Fatalf("POST /auth/login 失败: resp=%v err=%v", loginResp, err)
	}
	var sessionCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == gateway.SessionCookieName {
			sessionCookie = c
		}
	}
	_ = loginResp.Body.Close()
	if sessionCookie == nil || !sessionCookie.HttpOnly || sessionCookie.SameSite != http.SameSiteStrictMode {
		_ = hub.Close(ctx)
		t.Fatalf("登录 Cookie 属性不符预期: %+v", sessionCookie)
	}

	meReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, hub.ListenURL+"/auth/me", nil)
	meReq.AddCookie(sessionCookie)
	meResp, err := httpClient.Do(meReq)
	if err != nil || meResp.StatusCode != http.StatusOK {
		_ = hub.Close(ctx)
		t.Fatalf("携带 Cookie 请求 /auth/me 失败: resp=%v err=%v", meResp, err)
	}
	_ = meResp.Body.Close()

	// 4. 在线热登记动态设备 dev-online-1 并验证立即生效（无需重启即可签字确认卡）
	enrollReq := connect.NewRequest(&nervv1alpha1.EnrollDeviceRequest{
		OpKey:     makeOpKey("hub-e2e-auth", "owner_alice", "device:dev-online-1", "op-enroll-1"),
		DeviceId:  "dev-online-1",
		PublicKey: dynPub,
		Label:     "YubiKey-CLI",
	})
	enrollReq.Header().Set("Authorization", "Bearer "+bootToken)
	enrollResp, err := devClient.EnrollDevice(ctx, enrollReq)
	if err != nil || enrollResp.Msg.GetDevice().GetDeviceId() != "dev-online-1" {
		_ = hub.Close(ctx)
		t.Fatalf("EnrollDevice 失败: resp=%+v err=%v", enrollResp, err)
	}

	// 用 Cookie 调 ListDevices，应同时看到静态与动态两台设备
	listReq := connect.NewRequest(&nervv1alpha1.ListDevicesRequest{})
	listReq.Header().Set("Cookie", sessionCookie.Name+"="+sessionCookie.Value)
	listResp, err := devClient.ListDevices(ctx, listReq)
	if err != nil || len(listResp.Msg.GetDevices()) != 2 {
		_ = hub.Close(ctx)
		t.Fatalf("ListDevices 应返回 2 台设备，实际 resp=%+v err=%v", listResp, err)
	}

	// 发起一张真实待签字卡片，用刚热登记的 dev-online-1 签字 DecideCard
	prepReq := connect.NewRequest(&nervv1.PrepareSignRequestRequest{
		OpKey:            makeOpKey("hub-e2e-auth", "owner_alice", "sign:test", "op-prep-1"),
		ActionType:       "approve_node",
		TypedParamsBytes: []byte(`{"node_id":"worker-x"}`),
	})
	prepReq.Header().Set("Authorization", "Bearer "+bootToken)
	prepResp, err := inboxClient.PrepareSignRequest(ctx, prepReq)
	if err != nil {
		_ = hub.Close(ctx)
		t.Fatalf("PrepareSignRequest 失败: %v", err)
	}
	getCardReq := connect.NewRequest(&nervv1.GetCardRequest{ShortCode: prepResp.Msg.GetShortCode()})
	getCardReq.Header().Set("Authorization", "Bearer "+bootToken)
	cardResp, err := inboxClient.GetCard(ctx, getCardReq)
	if err != nil {
		_ = hub.Close(ctx)
		t.Fatalf("GetCard 失败: %v", err)
	}
	card := cardResp.Msg.GetCard()
	sig := ed25519.Sign(dynPriv, presence.PresenceSignPayload(card.GetActionDigest(), card.GetNonce()))
	decideReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            makeOpKey("hub-e2e-auth", "owner_alice", "card:"+card.GetCardId(), "op-decide-1"),
		CardId:           card.GetCardId(),
		ExpectedCardRev:  card.GetCardRev(),
		ActionDigest:     card.GetActionDigest(),
		DecisionOptionId: "approve",
		PresenceProof: &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  card.GetNonce(),
			ActionDigest:    card.GetActionDigest(),
			DeviceId:        "dev-online-1",
			DeviceSignature: sig,
			SignedAt:        timestamppb.Now(),
		},
	})
	decideReq.Header().Set("Authorization", "Bearer "+bootToken)
	decideResp, err := inboxClient.DecideCard(ctx, decideReq)
	if err != nil || decideResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		_ = hub.Close(ctx)
		t.Fatalf("使用在线热登记设备签字 DecideCard 必须成功: resp=%+v err=%v", decideResp, err)
	}

	// 5. 吊销动态设备 dev-online-1 与静态设备 dev-static-1，立刻 fail-closed 失效
	for _, devID := range []string{"dev-online-1", "dev-static-1"} {
		revReq := connect.NewRequest(&nervv1alpha1.RevokeDeviceRequest{
			OpKey:    makeOpKey("hub-e2e-auth", "owner_alice", "device:"+devID, "op-rev-"+devID),
			DeviceId: devID,
			Reason:   "decommissioned",
		})
		revReq.Header().Set("Authorization", "Bearer "+bootToken)
		if _, err := devClient.RevokeDevice(ctx, revReq); err != nil {
			_ = hub.Close(ctx)
			t.Fatalf("RevokeDevice(%s) 失败: %v", devID, err)
		}
	}

	now := time.Now().UTC()
	checkCard := &nervv1.PendingConfirmationCard{
		CardId:           "card-check-rev",
		OwnerId:          "owner_alice",
		RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		ActionDigest:     bytes.Repeat([]byte{0x11}, 32),
		Nonce:            bytes.Repeat([]byte{0x22}, 16),
		CreatedAt:        timestamppb.New(now.Add(-time.Minute)),
		ExpiresAt:        timestamppb.New(now.Add(5 * time.Minute)),
	}
	verifyDevice := func(pe *policy.Engine, devID string, priv ed25519.PrivateKey) error {
		return pe.VerifyPresence(checkCard, &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  checkCard.GetNonce(),
			ActionDigest:    checkCard.GetActionDigest(),
			DeviceId:        devID,
			DeviceSignature: ed25519.Sign(priv, presence.PresenceSignPayload(checkCard.GetActionDigest(), checkCard.GetNonce())),
			SignedAt:        timestamppb.New(now),
		}, now)
	}
	if err := verifyDevice(hub.Policy, "dev-online-1", dynPriv); err == nil {
		_ = hub.Close(ctx)
		t.Fatal("已吊销动态设备必须无法通过 VerifyPresence")
	}
	if err := verifyDevice(hub.Policy, "dev-static-1", staticPriv); err == nil {
		_ = hub.Close(ctx)
		t.Fatal("动态吊销静态设备必须 fail-closed 覆盖静态配置")
	}

	// 6. 重启 Hub 验证 KV 持久化恢复（既有吊销态继续生效且不再覆盖生成新引导令牌）
	_ = hub.Close(ctx)
	hub2, err := StartHub(ctx, baseCfg)
	if err != nil {
		t.Fatalf("重启 Hub 失败: %v", err)
	}
	defer func() { _ = hub2.Close(context.Background()) }()

	if hub2.BootstrapToken != "" {
		t.Fatalf("已有令牌时重启 Hub 不应重新生成引导令牌，实际 %q", hub2.BootstrapToken)
	}
	if err := verifyDevice(hub2.Policy, "dev-static-1", staticPriv); err == nil {
		t.Fatal("重启 Hub 后从 KV 恢复的静态设备动态吊销必须继续生效")
	}
}

func TestE2EWebAuthnSPKIRegistrationOverTCBAndVerifyPresence(t *testing.T) {
	ctx := context.Background()
	const trustedOrigin = "https://tcb.nerv.example"
	const rpID = "tcb.nerv.example"

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:                t.TempDir(),
		ListenAddr:             "127.0.0.1:0",
		TCBListenAddr:          "127.0.0.1:0",
		NATSAddr:               "127.0.0.1:0",
		LeafListenAddr:         "127.0.0.1:0",
		AuthorityID:            "hub-webauthn",
		AuthorityName:          "WebAuthn Hub",
		OwnerID:                "owner_bob",
		NodeID:                 "hub-webauthn-1",
		AllowedWebAuthnOrigins: []string{trustedOrigin},
		WebAuthnRPID:           rpID,
		BootstrapToken:         "nbt_custom_webauthn_bootstrap",
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer func() { _ = hub.Close(context.Background()) }()

	httpClient := &http.Client{Timeout: 10 * time.Second}
	tcbDevClient := nervv1alpha1connect.NewDeviceAuthServiceClient(httpClient, hub.TCBListenURL)
	mainDevClient := nervv1alpha1connect.NewDeviceAuthServiceClient(httpClient, hub.ListenURL)
	authHdr := testAuthHeader("nbt_custom_webauthn_bootstrap")

	// 1. tcbMux 必须阻断管理/查询 RPC（ListDevices / ListWebAuthnCredentials）与 /auth/*
	listOnTCB := connect.NewRequest(&nervv1alpha1.ListWebAuthnCredentialsRequest{})
	authHdr(listOnTCB.Header())
	if _, err := tcbDevClient.ListWebAuthnCredentials(ctx, listOnTCB); err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("tcbMux 必须拒绝 ListWebAuthnCredentials，实际 %v", err)
	}

	// 2. 通过 tcbMux 发起 ECDSA P-256 WebAuthn 注册（Begin -> Finish）
	beginReq := connect.NewRequest(&nervv1alpha1.BeginWebAuthnRegisterRequest{
		Origin: trustedOrigin,
		Label:  "TouchID-P256",
	})
	authHdr(beginReq.Header())
	beginResp, err := tcbDevClient.BeginWebAuthnRegister(ctx, beginReq)
	if err != nil {
		t.Fatalf("tcbMux BeginWebAuthnRegister 失败: %v", err)
	}
	if len(beginResp.Msg.GetChallenge()) != 32 || beginResp.Msg.GetRpId() != rpID {
		t.Fatalf("BeginWebAuthnRegister 响应异常: %+v", beginResp.Msg)
	}

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ecSPKI, err := x509.MarshalPKIXPublicKey(&ecKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	clientDataJSON, _ := json.Marshal(map[string]string{
		"type":      "webauthn.create",
		"challenge": base64.RawURLEncoding.EncodeToString(beginResp.Msg.GetChallenge()),
		"origin":    trustedOrigin,
	})

	finishReq := connect.NewRequest(&nervv1alpha1.FinishWebAuthnRegisterRequest{
		OpKey:            makeOpKey("hub-webauthn", "owner_bob", "webauthn:cred-ec-1", "op-wa-1"),
		ChallengeId:      beginResp.Msg.GetChallengeId(),
		CredentialId:     "cred-ec-1",
		PublicKeySpkiDer: ecSPKI,
		ClientDataJson:   clientDataJSON,
		Label:            "TouchID-P256",
		Origin:           trustedOrigin,
	})
	authHdr(finishReq.Header())
	finishResp, err := tcbDevClient.FinishWebAuthnRegister(ctx, finishReq)
	if err != nil || finishResp.Msg.GetCredential().GetAlgorithm() != "ES256" {
		t.Fatalf("FinishWebAuthnRegister(ES256) 失败: resp=%+v err=%v", finishResp, err)
	}

	// 3. 同一 challenge_id 二次重放必须被拒（一次性消费）
	replayReq := connect.NewRequest(&nervv1alpha1.FinishWebAuthnRegisterRequest{
		OpKey:            makeOpKey("hub-webauthn", "owner_bob", "webauthn:cred-ec-2", "op-wa-replay"),
		ChallengeId:      beginResp.Msg.GetChallengeId(),
		CredentialId:     "cred-ec-2",
		PublicKeySpkiDer: ecSPKI,
		ClientDataJson:   clientDataJSON,
	})
	authHdr(replayReq.Header())
	if _, err := tcbDevClient.FinishWebAuthnRegister(ctx, replayReq); err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("重放已消费 challenge_id 必须返回 PermissionDenied，实际 %v", err)
	}

	// 4. 验证 clientData.type 非 webauthn.create 或 origin 不在白名单均被硬拒
	badOriginBegin := connect.NewRequest(&nervv1alpha1.BeginWebAuthnRegisterRequest{Origin: "http://localhost:7420"})
	authHdr(badOriginBegin.Header())
	if _, err := tcbDevClient.BeginWebAuthnRegister(ctx, badOriginBegin); err == nil {
		t.Fatal("非 HTTPS/非白名单 origin 必须被 BeginWebAuthnRegister 拒绝")
	}

	beginBadType := connect.NewRequest(&nervv1alpha1.BeginWebAuthnRegisterRequest{Origin: trustedOrigin})
	authHdr(beginBadType.Header())
	badTypeResp, err := tcbDevClient.BeginWebAuthnRegister(ctx, beginBadType)
	if err != nil {
		t.Fatal(err)
	}
	badClientData, _ := json.Marshal(map[string]string{
		"type":      "webauthn.get",
		"challenge": base64.RawURLEncoding.EncodeToString(badTypeResp.Msg.GetChallenge()),
		"origin":    trustedOrigin,
	})
	badTypeFinish := connect.NewRequest(&nervv1alpha1.FinishWebAuthnRegisterRequest{
		OpKey:            makeOpKey("hub-webauthn", "owner_bob", "webauthn:cred-bad", "op-wa-bad"),
		ChallengeId:      badTypeResp.Msg.GetChallengeId(),
		CredentialId:     "cred-bad",
		PublicKeySpkiDer: ecSPKI,
		ClientDataJson:   badClientData,
	})
	authHdr(badTypeFinish.Header())
	if _, err := tcbDevClient.FinishWebAuthnRegister(ctx, badTypeFinish); err == nil {
		t.Fatal("clientData.type != webauthn.create 必须被 FinishWebAuthnRegister 拒绝")
	}

	// 5. 刚登记的 ECDSA P-256 认证器应立即通过 VERIFIED 物理在场验签
	now := time.Now().UTC()
	card := &nervv1.PendingConfirmationCard{
		CardId:           "card-wa-1",
		OwnerId:          "owner_bob",
		RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
		ActionDigest:     bytes.Repeat([]byte{0x44}, 32),
		Nonce:            bytes.Repeat([]byte{0x55}, 16),
		CreatedAt:        timestamppb.New(now.Add(-time.Minute)),
		ExpiresAt:        timestamppb.New(now.Add(5 * time.Minute)),
	}
	assertCD, _ := json.Marshal(map[string]string{
		"type":      "webauthn.get",
		"challenge": base64.RawURLEncoding.EncodeToString(presence.PresenceSignPayload(card.GetActionDigest(), card.GetNonce())),
		"origin":    trustedOrigin,
	})
	rpHash := sha256.Sum256([]byte(rpID))
	authData := make([]byte, 37)
	copy(authData[:32], rpHash[:])
	authData[32] = 0x05 // UP + UV
	cdHash := sha256.Sum256(assertCD)
	signedData := append(append([]byte(nil), authData...), cdHash[:]...)
	signedDigest := sha256.Sum256(signedData)
	ecSig, err := ecdsa.SignASN1(rand.Reader, ecKey, signedDigest[:])
	if err != nil {
		t.Fatal(err)
	}
	ecProof := &nervv1.PresenceProof{
		Tier:                      nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
		ChallengeNonce:            card.GetNonce(),
		ActionDigest:              card.GetActionDigest(),
		WebauthnOrigin:            trustedOrigin,
		WebauthnClientDataJson:    assertCD,
		WebauthnAuthenticatorData: authData,
		WebauthnSignature:         ecSig,
		SignedAt:                  timestamppb.New(now),
	}
	if err := hub.Policy.VerifyPresence(card, ecProof, now); err != nil {
		t.Fatalf("在线登记的 ECDSA P-256 WebAuthn 凭证应立即通过 VERIFIED 验签: %v", err)
	}

	// 6. 再注册一条 Ed25519 SPKI 凭证并吊销 ECDSA 凭证，验证主网关列举与吊销生效
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edSPKI, err := x509.MarshalPKIXPublicKey(edPub)
	if err != nil {
		t.Fatal(err)
	}
	beginEd := connect.NewRequest(&nervv1alpha1.BeginWebAuthnRegisterRequest{Origin: trustedOrigin})
	authHdr(beginEd.Header())
	edBeginResp, err := tcbDevClient.BeginWebAuthnRegister(ctx, beginEd)
	if err != nil {
		t.Fatal(err)
	}
	edCD, _ := json.Marshal(map[string]string{
		"type":      "webauthn.create",
		"challenge": base64.RawURLEncoding.EncodeToString(edBeginResp.Msg.GetChallenge()),
		"origin":    trustedOrigin,
	})
	finishEd := connect.NewRequest(&nervv1alpha1.FinishWebAuthnRegisterRequest{
		OpKey:            makeOpKey("hub-webauthn", "owner_bob", "webauthn:cred-ed-1", "op-wa-ed"),
		ChallengeId:      edBeginResp.Msg.GetChallengeId(),
		CredentialId:     "cred-ed-1",
		PublicKeySpkiDer: edSPKI,
		ClientDataJson:   edCD,
	})
	authHdr(finishEd.Header())
	finishEdResp, err := tcbDevClient.FinishWebAuthnRegister(ctx, finishEd)
	if err != nil || finishEdResp.Msg.GetCredential().GetAlgorithm() != "EdDSA" {
		t.Fatalf("FinishWebAuthnRegister(EdDSA) 失败: resp=%+v err=%v", finishEdResp, err)
	}

	edProof := &nervv1.PresenceProof{
		Tier:                      nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
		ChallengeNonce:            card.GetNonce(),
		ActionDigest:              card.GetActionDigest(),
		WebauthnOrigin:            trustedOrigin,
		WebauthnClientDataJson:    assertCD,
		WebauthnAuthenticatorData: authData,
		WebauthnSignature:         ed25519.Sign(edPriv, signedData),
		SignedAt:                  timestamppb.New(now),
	}
	if err := hub.Policy.VerifyPresence(card, edProof, now); err != nil {
		t.Fatalf("在线登记的 Ed25519 WebAuthn 凭证应通过 VERIFIED 验签: %v", err)
	}

	revEC := connect.NewRequest(&nervv1alpha1.RevokeWebAuthnCredentialRequest{
		OpKey:        makeOpKey("hub-webauthn", "owner_bob", "webauthn:cred-ec-1", "op-rev-ec"),
		CredentialId: "cred-ec-1",
	})
	authHdr(revEC.Header())
	if _, err := mainDevClient.RevokeWebAuthnCredential(ctx, revEC); err != nil {
		t.Fatalf("RevokeWebAuthnCredential 失败: %v", err)
	}
	if err := hub.Policy.VerifyPresence(card, ecProof, now); err == nil {
		t.Fatal("已吊销的 ECDSA WebAuthn 凭证必须被拒")
	}
}

func TestE2EHubNodeNATSLeafNodeTLS(t *testing.T) {
	ctx := context.Background()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-tls-e2e",
		AuthorityName:  "TLS E2E Hub",
		OwnerID:        "owner_tls",
		NodeID:         "hub-tls-node",
		LocalTrustOnly: true,
		NATSTLS:        true,
	})
	if err != nil {
		t.Fatalf("启动加密 Hub 失败: %v", err)
	}
	defer func() { _ = hub.Close(context.Background()) }()

	caPEM := hub.Transport.TLSCAPEM()
	if len(caPEM) == 0 {
		t.Fatal("Hub 启用 NATSTLS 后必须暴露非空 TLSCAPEM()")
	}
	caPath := filepath.Join(t.TempDir(), "hub-nats-ca.pem")
	if err := os.WriteFile(caPath, caPEM, 0o644); err != nil {
		t.Fatal(err)
	}

	node, err := StartNode(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		AuthorityID:    "hub-tls-e2e",
		OwnerID:        "owner_tls",
		NodeID:         "worker-tls-1",
		HubNATSURL:     hub.LeafURL,
		HubNATSCAFile:  caPath,
		LocalTrustOnly: true,
	}, nil)
	if err != nil {
		t.Fatalf("Node 经 --hub-nats-ca 连接加密 Hub LeafNode 失败: %v", err)
	}
	defer func() { _ = node.Close(context.Background()) }()

	// 验证 Hub 与 Node 经加密 LeafNode 共享 KV 桶互通
	if _, err := hub.Transport.KVStore().Put(ctx, "e2e_tls_check", "ping", []byte("pong")); err != nil {
		t.Fatalf("Hub 写 KV 失败: %v", err)
	}
	ent, err := node.Transport.KVStore().Get(ctx, "e2e_tls_check", "ping")
	if err != nil || string(ent.Value) != "pong" {
		t.Fatalf("Node 经加密 LeafNode 读 Hub KV 失败: ent=%+v err=%v", ent, err)
	}
}
