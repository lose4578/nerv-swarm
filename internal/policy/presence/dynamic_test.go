package presence

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"sync"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testConfirmationCard(ownerID string, tier nervv1.PresenceTier, now time.Time) *nervv1.PendingConfirmationCard {
	digest := sha256.Sum256([]byte("action-digest-test"))
	return &nervv1.PendingConfirmationCard{
		CardId:           "card-dyn-1",
		OwnerId:          ownerID,
		RequiredPresence: tier,
		ActionDigest:     digest[:],
		Nonce:            []byte("0123456789abcdef"),
		CreatedAt:        timestamppb.New(now.Add(-time.Minute)),
		ExpiresAt:        timestamppb.New(now.Add(5 * time.Minute)),
	}
}

func TestDynamicRegistryDeviceHotEnrollAndRevokeOverridesStatic(t *testing.T) {
	now := time.Now().UTC()
	staticPub, staticPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dynPub, dynPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	dyn := NewDynamicRegistry()
	v := NewVerifier(Config{
		EnrolledDevices: map[string]EnrolledDevice{
			"dev-static": {
				DeviceID:  "dev-static",
				OwnerID:   "owner-a",
				PublicKey: staticPub,
			},
		},
		Dynamic: dyn,
	})

	card := testConfirmationCard("owner-a", nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND, now)
	signWith := func(deviceID string, priv ed25519.PrivateKey) *nervv1.PresenceProof {
		sig := ed25519.Sign(priv, PresenceSignPayload(card.GetActionDigest(), card.GetNonce()))
		return &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  card.GetNonce(),
			ActionDigest:    card.GetActionDigest(),
			DeviceId:        deviceID,
			DeviceSignature: sig,
			SignedAt:        timestamppb.New(now),
		}
	}

	// 1. 静态设备可正常验签；未登记动态设备失败
	if err := v.VerifyPresence(card, signWith("dev-static", staticPriv), now); err != nil {
		t.Fatalf("静态设备应通过验签: %v", err)
	}
	if err := v.VerifyPresence(card, signWith("dev-dyn", dynPriv), now); err == nil {
		t.Fatal("未登记动态设备必须被拒")
	}

	// 2. 热登记动态设备后立即通过验签
	dyn.UpsertDevice(EnrolledDevice{
		DeviceID:  "dev-dyn",
		OwnerID:   "owner-a",
		PublicKey: dynPub,
	})
	if err := v.VerifyPresence(card, signWith("dev-dyn", dynPriv), now); err != nil {
		t.Fatalf("热登记动态设备应立即通过验签: %v", err)
	}

	// 3. 动态吊销静态设备，必须 fail-closed 覆盖静态配置
	dyn.RevokeDevice("dev-static")
	if err := v.VerifyPresence(card, signWith("dev-static", staticPriv), now); err == nil {
		t.Fatal("动态吊销静态设备后必须 fail-closed 拒绝签字")
	}
	// 动态设备仍有效，HasDeviceCarrier 仍为 true
	if !v.HasDeviceCarrier("owner-a") {
		t.Fatal("仍有有效动态设备时 HasDeviceCarrier 应为 true")
	}

	// 4. 动态设备也被吊销后，HasDeviceCarrier 必须降为 false
	dyn.RevokeDevice("dev-dyn")
	if v.HasDeviceCarrier("owner-a") {
		t.Fatal("全部设备吊销后 HasDeviceCarrier 必须为 false")
	}
	if err := v.VerifyPresence(card, signWith("dev-dyn", dynPriv), now); err == nil {
		t.Fatal("已吊销动态设备必须拒绝签字")
	}
}

func TestDynamicRegistryWebAuthnHotEnrollRevokeAndConcurrency(t *testing.T) {
	now := time.Now().UTC()
	const origin = "https://tcb.nerv.example"
	const rpID = "tcb.nerv.example"

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	staticPub, staticPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	dyn := NewDynamicRegistry()
	v := NewVerifier(Config{
		AllowedWebAuthnOrigins: []string{origin},
		ExpectedRPID:           rpID,
		WebAuthnCredentials: map[string][]WebAuthnCredential{
			"owner-w": {
				{
					CredentialID: "cred-static",
					OwnerID:      "owner-w",
					RPID:         rpID,
					PublicKey:    staticPub,
				},
			},
		},
		Dynamic: dyn,
	})

	card := testConfirmationCard("owner-w", nervv1.PresenceTier_PRESENCE_TIER_VERIFIED, now)
	buildAssertion := func(signFn func(signedData []byte) []byte) *nervv1.PresenceProof {
		cdBytes, _ := json.Marshal(map[string]string{
			"type":      "webauthn.get",
			"challenge": base64.RawURLEncoding.EncodeToString(PresenceSignPayload(card.GetActionDigest(), card.GetNonce())),
			"origin":    origin,
		})
		rpHash := sha256.Sum256([]byte(rpID))
		authData := make([]byte, 37)
		copy(authData[:32], rpHash[:])
		authData[32] = 0x05 // UP + UV
		cdHash := sha256.Sum256(cdBytes)
		signedData := append(append([]byte(nil), authData...), cdHash[:]...)
		return &nervv1.PresenceProof{
			Tier:                      nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
			ChallengeNonce:            card.GetNonce(),
			ActionDigest:              card.GetActionDigest(),
			WebauthnOrigin:            origin,
			WebauthnClientDataJson:    cdBytes,
			WebauthnAuthenticatorData: authData,
			WebauthnSignature:         signFn(signedData),
			SignedAt:                  timestamppb.New(now),
		}
	}

	ecProof := buildAssertion(func(signedData []byte) []byte {
		digest := sha256.Sum256(signedData)
		sig, sErr := ecdsa.SignASN1(rand.Reader, ecKey, digest[:])
		if sErr != nil {
			t.Fatal(sErr)
		}
		return sig
	})
	edProof := buildAssertion(func(signedData []byte) []byte {
		return ed25519.Sign(staticPriv, signedData)
	})

	// 1. 热登记前 ECDSA P-256 凭证验签失败，静态 Ed25519 凭证成功
	if err := v.VerifyPresence(card, ecProof, now); err == nil {
		t.Fatal("未登记动态 WebAuthn 凭证必须被拒")
	}
	if err := v.VerifyPresence(card, edProof, now); err != nil {
		t.Fatalf("静态 WebAuthn 凭证应通过验签: %v", err)
	}

	// 2. 热登记动态 ECDSA P-256 凭证后立即可验签
	dyn.UpsertWebAuthnCredential(WebAuthnCredential{
		CredentialID: "cred-dyn-ec",
		OwnerID:      "owner-w",
		RPID:         rpID,
		PublicKey:    &ecKey.PublicKey,
	})
	if err := v.VerifyPresence(card, ecProof, now); err != nil {
		t.Fatalf("热登记 ECDSA P-256 WebAuthn 凭证应通过验签: %v", err)
	}

	// 3. 动态吊销静态凭证必须覆盖生效
	dyn.RevokeWebAuthnCredential("cred-static")
	if err := v.VerifyPresence(card, edProof, now); err == nil {
		t.Fatal("动态吊销静态 WebAuthn 凭证后必须拒绝验签")
	}
	if !v.HasWebAuthnCarrier("owner-w") {
		t.Fatal("仍有有效动态 WebAuthn 凭证时 HasWebAuthnCarrier 应为 true")
	}

	// 4. 并发读写竞态检验（配合 -race）
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = v.HasWebAuthnCarrier("owner-w")
				_ = v.VerifyPresence(card, ecProof, now)
				dyn.UpsertWebAuthnCredential(WebAuthnCredential{
					CredentialID: "cred-dyn-ec",
					OwnerID:      "owner-w",
					RPID:         rpID,
					PublicKey:    &ecKey.PublicKey,
				})
			}
		}()
	}
	wg.Wait()

	// 5. 全部吊销后 HasWebAuthnCarrier 为 false
	dyn.RevokeWebAuthnCredential("cred-dyn-ec")
	if v.HasWebAuthnCarrier("owner-w") {
		t.Fatal("全部 WebAuthn 凭证吊销后 HasWebAuthnCarrier 必须为 false")
	}
}
