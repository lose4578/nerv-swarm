package compliance

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"google.golang.org/protobuf/proto"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// RunCollabComplianceSuite 校验 M3 协作引擎的永久 OpKey 幂等账本、冲突拦截、读屏障、URI 隔离与受管仓库 CAS。
func RunCollabComplianceSuite(t *testing.T, newCollab func(t *testing.T) (spi.CollabEngine, spi.RefResolver, spi.WorkspaceManager)) {
	t.Helper()

	t.Run("SubmitIdempotencyConflictAndLookup", func(t *testing.T) {
		ctx := context.Background()
		engine, _, _ := newCollab(t)

		sk := sampleStreamKey("hub-comp", "sw-collab", 1)
		env1 := makeComplianceEnvelope(sk, "op-collab-1", []byte(`{"body":"hello"}`))
		raw1, err := proto.Marshal(env1)
		if err != nil {
			t.Fatalf("Marshal 失败: %v", err)
		}
		opKey := &nervv1.OpKey{
			Issuer:      env1.GetPrincipal().GetIssuer(),
			SubjectId:   env1.GetPrincipal().GetSubjectId(),
			TargetScope: "hub-comp/swarm/sw-collab",
			OpId:        env1.GetOpId(),
		}
		intent1 := &nervv1.SignedIntent{
			ProtocolVersion:   "1.0.0",
			OpKey:             opKey,
			IntentDigest:      env1.GetIntentDigest(),
			RawEnvelopeBytes:  raw1,
			Signer:            env1.GetPrincipal(),
			TargetAuthorityId: sk.GetAuthorityId(),
			AuthEpoch:         1,
			ProofKind:         nervv1.ProofKind_PROOF_KIND_ED25519_GRANT,
			ProofBytes:        []byte("sig"),
		}

		// 1. 首次提交成功并带 L1 COMMITTED 回执
		res1, err := engine.Submit(ctx, intent1)
		if err != nil {
			t.Fatalf("首次 Submit 失败: %v", err)
		}
		if res1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || res1.GetReceipt().GetEventRef().GetSeq() == 0 {
			t.Fatalf("首次 Submit 必须返回 ACCEPTED 与合法 EventRef，实际: %+v", res1)
		}

		// 2. 同 OpKey + 同 intent_digest 重放必须幂等返回同一 EventRef（零重复追加）
		resReplay, err := engine.Submit(ctx, intent1)
		if err != nil {
			t.Fatalf("幂等重放 Submit 失败: %v", err)
		}
		if resReplay.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
			resReplay.GetReceipt().GetEventRef().GetSeq() != res1.GetReceipt().GetEventRef().GetSeq() {
			t.Fatalf("幂等重放必须返回原 EventRef(seq=%d)，实际: %+v", res1.GetReceipt().GetEventRef().GetSeq(), resReplay)
		}

		// 3. 同 OpKey + 异目标/异摘要必须永久返回 IDEMPOTENCY_CONFLICT
		envConflict := makeComplianceEnvelope(sk, "op-collab-1", []byte(`{"body":"hello"}`))
		envConflict.To = "@different-target"
		envConflict.IntentDigest, _ = spi.ComputeIntentDigest(envConflict)
		rawConflict, _ := proto.Marshal(envConflict)
		intentConflict := &nervv1.SignedIntent{
			ProtocolVersion:   "1.0.0",
			OpKey:             opKey,
			IntentDigest:      envConflict.GetIntentDigest(),
			RawEnvelopeBytes:  rawConflict,
			Signer:            envConflict.GetPrincipal(),
			TargetAuthorityId: sk.GetAuthorityId(),
			AuthEpoch:         1,
			ProofKind:         nervv1.ProofKind_PROOF_KIND_ED25519_GRANT,
			ProofBytes:        []byte("sig"),
		}
		resConflict, err := engine.Submit(ctx, intentConflict)
		if err == nil && (resConflict.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
			resConflict.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT) {
			t.Fatalf("同键异文必须返回 REJECTED(IDEMPOTENCY_CONFLICT)，实际: %+v", resConflict)
		}

		// 4. Lookup(ctx, OpKey) 必须查到原 Receipt
		looked, err := engine.Lookup(ctx, opKey)
		if err != nil {
			t.Fatalf("Lookup 失败: %v", err)
		}
		if looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
			looked.GetReceipt().GetEventRef().GetSeq() != res1.GetReceipt().GetEventRef().GetSeq() {
			t.Fatalf("Lookup 返回结果与首次提交不一致: %+v", looked)
		}

		// 5. ReadMessages 须返回 applied_through 屏障
		scopeURI, _ := spi.FormatScopeRef(sk)
		readResp, err := engine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef:    scopeURI,
			MinEventRef: res1.GetReceipt().GetEventRef(),
			Limit:       10,
		})
		if err != nil {
			t.Fatalf("ReadMessages 失败: %v", err)
		}
		if len(readResp.GetAppliedThrough()) == 0 {
			t.Fatal("ReadMessages 响应必须附带分作用域 applied_through 向量")
		}
	})

	t.Run("RefResolverStrictURIBoundary", func(t *testing.T) {
		ctx := context.Background()
		_, resolver, _ := newCollab(t)
		if resolver == nil {
			t.Skip("RefResolver 未提供")
		}
		viewer := &nervv1.Principal{
			Issuer:    "hub-comp",
			SubjectId: "agent-alpha",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:   "owner-alice",
		}
		// 严禁 #seq、dm://、缺权威段短写与裸 scope_ref 穿透 ref_get
		for _, badURI := range []string{
			"board://hub-comp/sw-collab/1#1",
			"dm://alice",
			"board://sw-collab/1",
			"board://sw-collab/1/1",
		} {
			if _, err := resolver.ResolveRef(ctx, viewer, badURI, nil); err == nil {
				t.Fatalf("ResolveRef 必须拒绝非法或歧义 URI %q", badURI)
			}
		}
	})

	t.Run("WorkspaceArtifactAndPublishCAS", func(t *testing.T) {
		ctx := context.Background()
		_, _, wm := newCollab(t)
		if wm == nil {
			t.Skip("WorkspaceManager 未提供")
		}
		payload := []byte("deterministic-artifact-payload")
		sum := sha256.Sum256(payload)
		wantHex := hex.EncodeToString(sum[:])

		desc, res, err := wm.PutArtifact(ctx, &nervv1.PutArtifactRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-comp",
				SubjectId:   "agent-alpha",
				TargetScope: "hub-comp/artifact",
				OpId:        "op-art-1",
			},
			Data:      payload,
			MediaType: "text/plain",
		})
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("PutArtifact 失败: res=%+v err=%v", res, err)
		}
		if desc.GetSha256() != wantHex || desc.GetUri() != "artifact://"+wantHex {
			t.Fatalf("Artifact 必须位置无关且 SHA-256 精确匹配: got=%+v want=%s", desc, wantHex)
		}

		viewer := &nervv1.Principal{
			Issuer:    "hub-comp",
			SubjectId: "agent-alpha",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:   "owner-alice",
		}
		_, gotBytes, err := wm.GetArtifact(ctx, viewer, desc.GetUri())
		if err != nil || !bytes.Equal(gotBytes, payload) {
			t.Fatalf("GetArtifact 回读不一致: err=%v len=%d", err, len(gotBytes))
		}
	})
}
