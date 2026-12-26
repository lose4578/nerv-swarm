package presence

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

func genEd25519(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("生成 Ed25519 密钥失败: %v", err)
	}
	return pub, priv
}

// forgeSignedChild 模拟绕过客户端 AttenuateCap 限制、直接持有上一跳私钥对恶意放宽块签名的攻击者。
func forgeSignedChild(t *testing.T, parent *AttenuatedCapToken, holderPriv ed25519.PrivateKey, child CapBlock, tailPriv ed25519.PrivateKey, env *nervv1.CanonicalEnvelope) []byte {
	t.Helper()
	prevDigest, err := chainTailDigest(parent.Blocks)
	if err != nil {
		t.Fatalf("计算父链摘要失败: %v", err)
	}
	child.Signature = ed25519.Sign(holderPriv, attenBlockSignMessage(prevDigest, child))
	tok := &AttenuatedCapToken{
		ProofKind: ProofKindAttenuatedCapV1,
		Blocks:    append(append([]CapBlock(nil), parent.Blocks...), child),
	}
	tailDigest, err := chainTailDigest(tok.Blocks)
	if err != nil {
		t.Fatalf("计算伪造链尾摘要失败: %v", err)
	}
	intentDigest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		t.Fatalf("计算 intent_digest 失败: %v", err)
	}
	tok.OperationBindingSig = ed25519.Sign(tailPriv, opBindSignMessage(tailDigest, intentDigest, env.GetOpId()))
	raw, err := json.Marshal(tok)
	if err != nil {
		t.Fatalf("序列化伪造令牌失败: %v", err)
	}
	return raw
}

// TestAttenuatedCapVerifierRejectsForgedScopeWidening 验证即使攻击者持有合法上一跳私钥并手工签出语法完整的衰减块，
// 服务端校验器依然会在全部作用域维度上严格拦截任何放宽、延期、降代或篡改。
func TestAttenuatedCapVerifierRejectsForgedScopeWidening(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	rootPub, rootPriv := genEd25519(t)
	hop1Pub, hop1Priv := genEd25519(t)
	hop2Pub, hop2Priv := genEd25519(t)
	hop3Pub, hop3Priv := genEd25519(t)

	verifier := NewAttenuatedCapVerifier(map[string]RootCapKey{
		"root-k1": {KeyID: "root-k1", AuthorityID: "hub-alice", PublicKey: rootPub},
	})

	snap := &spi.PolicyStateSnapshot{
		AuthorityID:    "hub-alice",
		PeerAuthEpochs: map[string]uint64{"owner-alice": 2},
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream: &nervv1.StreamKey{
			AuthorityId: "hub-alice",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-1",
			HomeEpoch:   1,
		},
		OpId: "op-pin-1",
		Principal: &nervv1.Principal{
			Issuer:    "hub-alice",
			SubjectId: "agent-1",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:   "owner-alice",
		},
		AuthorityId: "hub-alice",
		AuthEpoch:   2,
		PayloadType: "nerv.v1.MessagePostedEvent",
		Payload:     []byte("hello"),
	}

	rootScope := CapScope{
		AuthorityID:         "hub-alice",
		OwnerID:             "owner-alice",
		MinAuthEpoch:        2,
		AllowedStreams:      []string{"swarm:sw-1"},
		AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
		AllowedSubjects:     []string{"agent-1"},
		AllowedOpID:         "op-pin-1",
		ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
	}
	rootTok, err := IssueAttenuatedCap("root-k1", rootPriv, rootScope, hop1Pub)
	if err != nil {
		t.Fatalf("签发根令牌失败: %v", err)
	}
	// 先验证同级合法衰减放行作为正例基线
	validChild, err := AttenuateCap(rootTok, hop1Priv, rootScope, hop2Pub)
	if err != nil {
		t.Fatalf("合法衰减失败: %v", err)
	}
	validBytes, err := BindAttenuatedCapToEnvelope(validChild, hop2Priv, env)
	if err != nil {
		t.Fatalf("绑定合法令牌失败: %v", err)
	}
	if err := verifier.VerifyProof(ProofVerifyRequest{Snapshot: snap, Envelope: env, ProofKind: ProofKindAttenuatedCapV1, ProofBytes: validBytes, Now: now}); err != nil {
		t.Fatalf("合法衰减链基线校验应通过，实际失败: %v", err)
	}

	cases := []struct {
		name  string
		child CapBlock
	}{
		{
			name: "放宽AllowedStreams至通配符",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:*"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "放宽AllowedStreams至全局星号",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"*"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "新增未授权流swarm:sw-2",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:sw-1", "swarm:sw-2"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "放宽AllowedPayloadTypes至星号",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:sw-1"},
					AllowedPayloadTypes: []string{"*"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "延长过期时间ExpiresAtUnixNs",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:sw-1"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(30 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "降低撤权配对代MinAuthEpoch",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        1,
					AllowedStreams:      []string{"swarm:sw-1"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "篡改OwnerID",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-bob",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:sw-1"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "移除已限定的AllowedSubjects",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:sw-1"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     nil,
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "引入父块未授权主体agent-evil",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:sw-1"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1", "agent-evil"},
					AllowedOpID:         "op-pin-1",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "解绑父块钉扎的AllowedOpID",
			child: CapBlock{
				HopIndex: 1,
				Scope: CapScope{
					AuthorityID:         "hub-alice",
					OwnerID:             "owner-alice",
					MinAuthEpoch:        2,
					AllowedStreams:      []string{"swarm:sw-1"},
					AllowedPayloadTypes: []string{"nerv.v1.MessagePostedEvent"},
					AllowedSubjects:     []string{"agent-1"},
					AllowedOpID:         "",
					ExpiresAtUnixNs:     now.Add(15 * time.Minute).UnixNano(),
				},
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "非根衰减块声明IssuerKeyID",
			child: CapBlock{
				HopIndex:      1,
				IssuerKeyID:   "root-k1",
				Scope:         rootScope,
				NextPublicKey: hop3Pub,
			},
		},
		{
			name: "跳跃非法HopIndex",
			child: CapBlock{
				HopIndex:      2,
				Scope:         rootScope,
				NextPublicKey: hop3Pub,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			forged := forgeSignedChild(t, rootTok, hop1Priv, tc.child, hop3Priv, env)
			err := verifier.VerifyProof(ProofVerifyRequest{
				Snapshot:   snap,
				Envelope:   env,
				ProofKind:  ProofKindAttenuatedCapV1,
				ProofBytes: forged,
				Now:        now,
			})
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
				t.Fatalf("恶意放宽/篡改场景 [%s] 必须返回 AUTH_DENIED，实际 err=%v", tc.name, err)
			}
		})
	}
}
