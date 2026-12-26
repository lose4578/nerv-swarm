package app

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/handlers"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ---------------- Wave 3 FederationMtlsBackend（跨 Operator mTLS 应用网关） ----------------

// checkFederationRevocation 核验对端 Operator 在本权威域是否已被撤权或 auth_epoch 过期（T10 撤权提交线 ACTIVE(1) -> DENIED(2)）。
func (b *appBackend) checkFederationRevocation(ctx context.Context, peer, signer *nervv1.Principal, claimedAuthEpoch uint64) error {
	if b.transport == nil || b.transport.KVStore() == nil {
		return nil
	}
	candidates := make([]string, 0, 3)
	addCandidate := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		for _, c := range candidates {
			if c == id {
				return
			}
		}
		candidates = append(candidates, id)
	}
	if peer != nil {
		addCandidate(peer.GetOwnerId())
		addCandidate(peer.GetSubjectId())
	}
	if signer != nil {
		addCandidate(signer.GetOwnerId())
		addCandidate(signer.GetSubjectId())
	}

	for _, id := range candidates {
		st, _, err := b.loadRevocationRecord(ctx, id)
		if err != nil || st == nil {
			continue
		}
		revoked := st.GetAccessClosed() ||
			st.GetPhase() == nervv1.RevocationPhase_REVOCATION_PHASE_DENIED ||
			st.GetPhase() == nervv1.RevocationPhase_REVOCATION_PHASE_LOCAL_CLEANUP_VERIFIED
		if revoked {
			if claimedAuthEpoch > 0 && claimedAuthEpoch < st.GetAuthEpoch() {
				return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
					"对端 Operator %q 授权代次已过旧且被撤权 (claimed=%d < revoked_epoch=%d)", id, claimedAuthEpoch, st.GetAuthEpoch())
			}
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"对端 Operator %q 已被撤权，拒绝跨联邦访问 (phase=%s, auth_epoch=%d)", id, st.GetPhase(), st.GetAuthEpoch())
		}
		if claimedAuthEpoch > 0 && st.GetAuthEpoch() > 0 && claimedAuthEpoch < st.GetAuthEpoch() {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
				"对端 Operator %q 授权代次过期 (claimed=%d < current=%d)", id, claimedAuthEpoch, st.GetAuthEpoch())
		}
	}
	return nil
}

// SubmitSignedIntent 受理来自对端 Operator 的 mTLS 签名意图，零重写复用 nerv.v1 SignedIntent、
// M2 策略状态机与 M3 JetStream 单写定序器，返回真实权威 Receipt。
func (b *appBackend) SubmitSignedIntent(
	ctx context.Context,
	peer *nervv1.Principal,
	req *nervv1alpha1.SubmitSignedIntentRequest,
) (*nervv1alpha1.SubmitSignedIntentResponse, error) {
	if !b.ready.Load() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Hub 权威流恢复尚未完成，拒绝跨联邦写入")
	}
	intent := req.GetIntent()
	if intent == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SignedIntent 不能为空")
	}
	if err := spi.CheckRequiredFeatures(intent.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
		return nil, err
	}
	if targetAuth := strings.TrimSpace(intent.GetTargetAuthorityId()); targetAuth != "" && targetAuth != b.cfg.AuthorityID {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"目标权威域不匹配 (got=%q, local=%q)", targetAuth, b.cfg.AuthorityID)
	}

	// 严格核验 mTLS 证书主体与 SignedIntent.Signer 一致，杜绝跨 Operator 冒充签发人。
	if intent.GetSigner() != nil && intent.GetSigner().GetOwnerId() != "" && intent.GetSigner().GetOwnerId() != peer.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"mTLS 证书主体 %q 与 SignedIntent.Signer.OwnerId %q 不一致", peer.GetOwnerId(), intent.GetSigner().GetOwnerId())
	}

	var env nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(intent.GetRawEnvelopeBytes(), &env); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CanonicalEnvelope 失败: %v", err)
	}
	if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
		return nil, err
	}
	if env.GetTargetStream() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CanonicalEnvelope 缺少 target_stream")
	}
	if env.GetTargetStream().GetAuthorityId() != b.cfg.AuthorityID {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"target_stream.authority_id %q 与本权威域 %q 不匹配", env.GetTargetStream().GetAuthorityId(), b.cfg.AuthorityID)
	}
	if env.GetPrincipal() != nil && env.GetPrincipal().GetOwnerId() != "" && env.GetPrincipal().GetOwnerId() != peer.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"mTLS 证书主体 %q 与信封 Principal.OwnerId %q 不一致", peer.GetOwnerId(), env.GetPrincipal().GetOwnerId())
	}

	// 强制执行跨 Operator T10 撤权提交线校验（同时核验 env.AuthEpoch 与撤权记录代次）。
	if err := b.checkFederationRevocation(ctx, peer, intent.GetSigner(), env.GetAuthEpoch()); err != nil {
		return nil, err
	}

	if err := b.ensureAuthorityStream(ctx, env.GetTargetStream()); err != nil {
		return nil, err
	}
	res, err := b.collabEngine.Submit(ctx, intent)
	if err != nil {
		return nil, err
	}
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && res.GetReceipt().GetEventRef() != nil {
		b.broadcastCommittedAfterSeq(ctx, env.GetTargetStream(), res.GetReceipt().GetEventRef().GetSeq())
	}
	return &nervv1alpha1.SubmitSignedIntentResponse{Result: res}, nil
}

// SyncAuthorizedStream 向经 mTLS 鉴权且未被撤权的对端 Operator 同步指定权威流的可见已提交事件与 Receipt。
// 严禁同步未揭晓盲评密文、托管正文或群内私信。
func (b *appBackend) SyncAuthorizedStream(
	ctx context.Context,
	peer *nervv1.Principal,
	req *nervv1alpha1.SyncAuthorizedStreamRequest,
) (<-chan *nervv1alpha1.SyncAuthorizedStreamResponse, error) {
	if err := b.checkFederationRevocation(ctx, peer, nil, req.GetAuthEpoch()); err != nil {
		return nil, err
	}
	sk := req.GetStreamKey()
	if sk == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "stream_key 不能为空")
	}
	if sk.GetAuthorityId() != b.cfg.AuthorityID {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"stream_key.authority_id %q 与本权威域 %q 不匹配", sk.GetAuthorityId(), b.cfg.AuthorityID)
	}
	var afterSeq uint64
	if req.GetAfterRef() != nil {
		afterSeq = req.GetAfterRef().GetSeq()
	}

	evs, err := b.transport.AuthorityLog().Read(ctx, sk, afterSeq, 200)
	if err != nil {
		return nil, err
	}

	ch := make(chan *nervv1alpha1.SyncAuthorizedStreamResponse, len(evs)+1)
	go func() {
		defer close(ch)
		for _, ev := range evs {
			if ev == nil {
				continue
			}
			// 严禁跨联邦泄露盲评未揭晓承诺/托管正文或私信载荷。
			switch ev.GetPayloadType() {
			case collab.PayloadRoomCommit, collab.PayloadRoomRevealBody, collab.PayloadDirectMessage:
				continue
			}
			frame := &nervv1alpha1.SyncAuthorizedStreamResponse{
				Envelope: proto.Clone(ev).(*nervv1.CanonicalEnvelope),
				Receipt: &nervv1.Receipt{
					OpKey:         proto.Clone(ev.GetOpKey()).(*nervv1.OpKey),
					EventRef:      proto.Clone(ev.GetRef()).(*nervv1.EventRef),
					EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
					AuthorityId:   b.cfg.AuthorityID,
					IssuedAt:      timestamppb.Now(),
				},
			}
			select {
			case <-ctx.Done():
				return
			case ch <- frame:
			}
		}
	}()
	return ch, nil
}

// buildFederationServerTLS 从配置构造强制双向证书校验（RequireAndVerifyClientCert）的 mTLS 配置。
func buildFederationServerTLS(cfg CommonFlags) (*tls.Config, error) {
	if cfg.FederationMTLSServerTLS != nil {
		tc := cfg.FederationMTLSServerTLS.Clone()
		if tc.MinVersion < tls.VersionTLS12 {
			tc.MinVersion = tls.VersionTLS12
		}
		tc.ClientAuth = tls.RequireAndVerifyClientCert
		if len(tc.NextProtos) == 0 {
			tc.NextProtos = []string{"h2", "http/1.1"}
		}
		return tc, nil
	}
	if cfg.FederationMTLSCertFile == "" || cfg.FederationMTLSKeyFile == "" || cfg.FederationMTLSClientCAFile == "" {
		return nil, fmt.Errorf("启用 --federation-mtls-listen 时必须同时提供 --federation-mtls-cert、--federation-mtls-key 与 --federation-mtls-client-ca")
	}
	cert, err := tls.LoadX509KeyPair(cfg.FederationMTLSCertFile, cfg.FederationMTLSKeyFile)
	if err != nil {
		return nil, fmt.Errorf("加载 mTLS 服务端证书/私钥失败: %w", err)
	}
	caPEM, err := os.ReadFile(cfg.FederationMTLSClientCAFile)
	if err != nil {
		return nil, fmt.Errorf("读取 mTLS 对端 Root CA 失败: %w", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("解析 mTLS 对端 Root CA PEM 失败")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
		NextProtos:   []string{"h2", "http/1.1"},
	}, nil
}

// peerPrincipalFromTLS 严格从 TLS 握手验证通过的客户端叶子证书提取跨 Operator 主体身份，绝不轻信 HTTP 请求头。
func peerPrincipalFromTLS(state *tls.ConnectionState) (*nervv1.Principal, error) {
	if state == nil || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少经 mTLS 链校验通过的客户端证书")
	}
	leaf := state.VerifiedChains[0][0]
	ownerID := strings.TrimSpace(leaf.Subject.CommonName)
	if ownerID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "mTLS 客户端证书 Subject.CommonName 为空")
	}
	issuer := strings.TrimSpace(leaf.Issuer.CommonName)
	if len(leaf.Subject.Organization) > 0 && strings.TrimSpace(leaf.Subject.Organization[0]) != "" {
		issuer = strings.TrimSpace(leaf.Subject.Organization[0])
	}
	if issuer == "" {
		issuer = ownerID
	}
	return &nervv1.Principal{
		Issuer:    issuer,
		SubjectId: "operator:" + ownerID,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE,
		OwnerId:   ownerID,
	}, nil
}

// startFederationMTLSServer 在独立端口启动强制双向 mTLS 的 FederationMtlsService 服务器。
func startFederationMTLSServer(ctx context.Context, cfg CommonFlags, backend *appBackend) (string, *http.Server, error) {
	tlsCfg, err := buildFederationServerTLS(cfg)
	if err != nil {
		return "", nil, err
	}
	listenAddr := strings.TrimSpace(cfg.FederationMTLSListenAddr)
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	ln, err := tls.Listen("tcp", listenAddr, tlsCfg)
	if err != nil {
		return "", nil, fmt.Errorf("监听跨 Operator mTLS 地址 %s 失败: %w", listenAddr, err)
	}

	mux := http.NewServeMux()
	path, h := nervv1alpha1connect.NewFederationMtlsServiceHandler(handlers.NewFederationMtlsHandler(backend))
	mux.Handle(path, h)

	supported := defaultSupportedFeatureSet()
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, pErr := peerPrincipalFromTLS(r.TLS)
		if pErr != nil {
			http.Error(w, pErr.Error(), http.StatusForbidden)
			return
		}
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && len(r.TLS.VerifiedChains[0]) > 0 {
			leaf := r.TLS.VerifiedChains[0][0]
			fp := sha256.Sum256(leaf.Raw)
			backend.recordMTLSPeerHandshake(peer.GetOwnerId(), peer.GetIssuer(), hex.EncodeToString(fp[:]), leaf.NotAfter)
		}
		var reqFeats []string
		if raw := strings.TrimSpace(r.Header.Get(gateway.HeaderRequiredFeatures)); raw != "" {
			reqFeats = spi.MergeRequiredFeatures(nil, strings.Split(raw, ","))
			if err := spi.CheckRequiredFeatures(reqFeats, supported); err != nil {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotImplemented)
				_, _ = fmt.Fprintf(w, `{"code":"%s","message":%q}`, connect.CodeUnimplemented.String(), err.Error())
				return
			}
		}
		ac := gateway.AuthContext{
			Principal:        peer,
			RequiredFeatures: reqFeats,
		}
		reqCtx := gateway.WithAuthContext(r.Context(), ac)
		if len(reqFeats) > 0 {
			reqCtx = spi.WithRequiredFeatures(reqCtx, reqFeats)
		}
		mux.ServeHTTP(w, r.WithContext(reqCtx))
	})

	srv := &http.Server{
		Handler:           wrapped,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 15 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			_ = err
		}
	}()
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	return "https://" + ln.Addr().String(), srv, nil
}
