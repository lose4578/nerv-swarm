package app

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	kvBucketJoinTokens    = "nerv_join_tokens"
	joinTokenPrefix       = "njt_"
	defaultJoinTokenTTL   = 15 * time.Minute
	nodeJoinCredsFileName = "node-join.json"
	hubNATSCAPEMFileName  = "hub-nats-ca.pem"
)

// tlsCAPEMProvider 为 Epic 4 NATS TLS 预留零耦合可选接口：
// 当 Hub 的 MeshTransport 实现 TLSCAPEM() []byte 时，ExchangeJoinToken 自动随响应透传 Root CA PEM。
type tlsCAPEMProvider interface {
	TLSCAPEM() []byte
}

type storedJoinToken struct {
	TokenHash string `json:"token_hash"`
	RecordPB  []byte `json:"record_pb"`
}

// nodeJoinCredentials 是 Node 侧 <data-dir>/node-join.json 的持久化结构（权限 0600，与 CLI 共享同一格式）。
type nodeJoinCredentials struct {
	HubHTTPURL         string   `json:"hub_http_url"`
	AuthorityID        string   `json:"authority_id"`
	AuthorityName      string   `json:"authority_name,omitempty"`
	OwnerID            string   `json:"owner_id"`
	NodeID             string   `json:"node_id"`
	HubNATSURL         string   `json:"hub_nats_url"`
	HubJSDomain        string   `json:"hub_js_domain"`
	NATSUser           string   `json:"nats_user,omitempty"`
	NATSPass           string   `json:"nats_pass,omitempty"`
	NATSCAPEMFile      string   `json:"nats_ca_file,omitempty"`
	Socks5ProxyURL     string   `json:"socks5_proxy_url,omitempty"`
	HubVerifyPubKeyHex string   `json:"hub_verify_pub_key_hex,omitempty"`
	Track              string   `json:"track,omitempty"`
	AllowedSwarms      []string `json:"allowed_swarms,omitempty"`
	JoinedAt           string   `json:"joined_at"`
}

func (b *appBackend) setHubJoinMeta(pub ed25519.PublicKey, leafHost, natsUser, natsPass, listenURL string) {
	b.mu.Lock()
	b.hubVerifyPubKey = bytes.Clone(pub)
	b.hubLeafHost = strings.TrimSpace(leafHost)
	b.hubNATSUser = natsUser
	b.hubNATSPass = natsPass
	b.hubListenURL = strings.TrimRight(strings.TrimSpace(listenURL), "/")
	b.mu.Unlock()
}

func (b *appBackend) hubTLSCAPEM() []byte {
	b.mu.RLock()
	custom := b.tlsCAProvider
	b.mu.RUnlock()
	if custom != nil {
		return bytes.Clone(custom.TLSCAPEM())
	}
	if tp, ok := any(b.transport).(tlsCAPEMProvider); ok && tp != nil {
		return bytes.Clone(tp.TLSCAPEM())
	}
	return nil
}

func joinTokenHashKey(hashHex string) string { return "tok." + hashHex }
func joinTokenIDKey(tokenID string) string   { return "id." + tokenID }

func sha256HexString(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) requireAuthenticatedHuman(ctx context.Context, key *nervv1.OpKey) (*nervv1.Principal, error) {
	if ac, ok := gateway.AuthFromContext(ctx); ok {
		p := ac.Principal
		if p == nil ||
			p.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN ||
			strings.TrimSpace(p.GetOwnerId()) == "" ||
			strings.TrimSpace(p.GetSubjectId()) == "" ||
			strings.EqualFold(strings.TrimSpace(p.GetSubjectId()), "unauthenticated") {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "管理 Join Token 需要已认证人类主体")
		}
		out := proto.Clone(p).(*nervv1.Principal)
		if out.GetIssuer() == "" {
			out.Issuer = b.cfg.AuthorityID
		}
		return out, nil
	}
	return b.principalFor(ctx, key), nil
}

func (b *appBackend) resolveHubEndpointHint(reqHint string) string {
	if h := strings.TrimRight(strings.TrimSpace(reqHint), "/"); h != "" {
		return h
	}
	if co := strings.TrimRight(strings.TrimSpace(b.cfg.ConsoleOrigin), "/"); co != "" {
		return co
	}
	b.mu.RLock()
	lu := b.hubListenURL
	b.mu.RUnlock()
	if lu != "" {
		return lu
	}
	return "http://" + strings.TrimSpace(b.cfg.ListenAddr)
}

func (b *appBackend) resolveHubNATSURL(hubEndpointHint string) (string, error) {
	if b.transport == nil {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "Hub MeshTransport 未就绪")
	}
	port := b.transport.LeafNodePort()
	if port <= 0 {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "Hub 未开启 LeafNode 监听端口")
	}
	b.mu.RLock()
	host := b.hubLeafHost
	b.mu.RUnlock()
	if host == "" || host == "0.0.0.0" || host == "::" {
		for _, candidate := range []string{hubEndpointHint, b.cfg.ConsoleOrigin} {
			if u, err := url.Parse(strings.TrimSpace(candidate)); err == nil && u.Hostname() != "" {
				host = u.Hostname()
				break
			}
		}
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "nats-leaf://" + net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func encodeStoredJoinToken(hashHex string, rec *nervv1alpha1.JoinTokenRecord) ([]byte, error) {
	pb, err := proto.Marshal(rec)
	if err != nil {
		return nil, err
	}
	return json.Marshal(storedJoinToken{TokenHash: hashHex, RecordPB: pb})
}

func decodeStoredJoinToken(raw []byte) (string, *nervv1alpha1.JoinTokenRecord, error) {
	var st storedJoinToken
	if err := json.Unmarshal(raw, &st); err != nil {
		return "", nil, err
	}
	rec := &nervv1alpha1.JoinTokenRecord{}
	if err := proto.Unmarshal(st.RecordPB, rec); err != nil {
		return "", nil, err
	}
	return st.TokenHash, rec, nil
}

// CreateJoinToken 签发一次性 256-bit 入网令牌（KV 仅存 SHA-256 与元数据，绝不存明文）。
func (b *appBackend) CreateJoinToken(ctx context.Context, req *nervv1alpha1.CreateJoinTokenRequest) (*nervv1alpha1.CreateJoinTokenResponse, error) {
	caller, err := b.requireAuthenticatedHuman(ctx, req.GetOpKey())
	if err != nil {
		return nil, err
	}
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}

	ownerID := strings.TrimSpace(req.GetOwnerId())
	if ownerID == "" {
		ownerID = caller.GetOwnerId()
	}
	if ownerID != caller.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 签发入网令牌")
	}

	ttl := defaultJoinTokenTTL
	if req.GetTtlSeconds() > 0 {
		ttl = time.Duration(req.GetTtlSeconds()) * time.Second
	}

	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return nil, fmt.Errorf("生成 Join Token 随机数失败: %w", err)
	}
	joinToken := joinTokenPrefix + base64.RawURLEncoding.EncodeToString(secret)
	tokenHash := sha256HexString(joinToken)
	tokenID := "jt_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]

	track := req.GetSuggestedTrack()
	if track == nervv1.NodeTrack_NODE_TRACK_UNSPECIFIED {
		track = nervv1.NodeTrack_NODE_TRACK_USER_OWNED
	}
	hubHint := b.resolveHubEndpointHint(req.GetHubEndpointHint())
	now := time.Now().UTC()
	expiresAt := now.Add(ttl)

	rec := &nervv1alpha1.JoinTokenRecord{
		TokenId:         tokenID,
		OwnerId:         ownerID,
		SuggestedNodeId: strings.TrimSpace(req.GetSuggestedNodeId()),
		SuggestedTrack:  track,
		AllowedSwarms:   slices.Clone(req.GetAllowedSwarms()),
		HubEndpointHint: hubHint,
		State:           nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_ACTIVE,
		CreatedBy:       caller.GetSubjectId(),
		CreatedAt:       timestamppb.New(now),
		ExpiresAt:       timestamppb.New(expiresAt),
	}

	raw, err := encodeStoredJoinToken(tokenHash, rec)
	if err != nil {
		return nil, err
	}
	hashKey := joinTokenHashKey(tokenHash)
	if _, err := kv.Create(ctx, kvBucketJoinTokens, hashKey, raw); err != nil {
		return nil, err
	}
	if _, err := kv.Create(ctx, kvBucketJoinTokens, joinTokenIDKey(tokenID), []byte(tokenHash)); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketJoinTokens, hashKey)

	joinCmd := fmt.Sprintf("nervctl node join --hub %s --token %s", hubHint, joinToken)
	return &nervv1alpha1.CreateJoinTokenResponse{
		Result:      b.recordAcceptedOp(req.GetOpKey()),
		TokenId:     tokenID,
		JoinToken:   joinToken,
		ExpiresAt:   rec.GetExpiresAt(),
		JoinCommand: joinCmd,
		Token:       rec,
	}, nil
}

// ListJoinTokens 返回当前主权者名下的令牌只读元数据列表（绝不含明文令牌）。
func (b *appBackend) ListJoinTokens(ctx context.Context, req *nervv1alpha1.ListJoinTokensRequest) (*nervv1alpha1.ListJoinTokensResponse, error) {
	caller, err := b.requireAuthenticatedHuman(ctx, nil)
	if err != nil {
		return nil, err
	}
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}

	ownerID := strings.TrimSpace(req.GetOwnerId())
	if ownerID == "" {
		ownerID = caller.GetOwnerId()
	}
	if ownerID != caller.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查询入网令牌")
	}

	now := time.Now().UTC()
	var tokens []*nervv1alpha1.JoinTokenRecord
	for _, k := range b.listBucketKeys(ctx, kvBucketJoinTokens) {
		if !strings.HasPrefix(k, "tok.") {
			continue
		}
		entry, gErr := kv.Get(ctx, kvBucketJoinTokens, k)
		if gErr != nil {
			continue
		}
		_, rec, dErr := decodeStoredJoinToken(entry.Value)
		if dErr != nil || rec.GetOwnerId() != ownerID {
			continue
		}
		if rec.GetState() == nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_ACTIVE &&
			rec.GetExpiresAt() != nil && !now.Before(rec.GetExpiresAt().AsTime()) {
			rec.State = nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_EXPIRED
		}
		if !req.GetIncludeInactive() && rec.GetState() != nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_ACTIVE {
			continue
		}
		tokens = append(tokens, rec)
	}
	slices.SortFunc(tokens, func(a, b *nervv1alpha1.JoinTokenRecord) int {
		at, bt := a.GetCreatedAt().AsTime(), b.GetCreatedAt().AsTime()
		if !at.Equal(bt) {
			if at.After(bt) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.GetTokenId(), b.GetTokenId())
	})
	return &nervv1alpha1.ListJoinTokensResponse{Tokens: tokens}, nil
}

// RevokeJoinToken 通过 KV CAS 将未使用令牌置为 REVOKED 态。
func (b *appBackend) RevokeJoinToken(ctx context.Context, req *nervv1alpha1.RevokeJoinTokenRequest) (*nervv1alpha1.RevokeJoinTokenResponse, error) {
	caller, err := b.requireAuthenticatedHuman(ctx, req.GetOpKey())
	if err != nil {
		return nil, err
	}
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}

	tokenID := strings.TrimSpace(req.GetTokenId())
	idEntry, err := kv.Get(ctx, kvBucketJoinTokens, joinTokenIDKey(tokenID))
	if err != nil {
		return nil, err
	}
	tokenHash := strings.TrimSpace(string(idEntry.Value))
	hashKey := joinTokenHashKey(tokenHash)

	for attempt := 0; attempt < 16; attempt++ {
		entry, gErr := kv.Get(ctx, kvBucketJoinTokens, hashKey)
		if gErr != nil {
			return nil, gErr
		}
		_, rec, dErr := decodeStoredJoinToken(entry.Value)
		if dErr != nil {
			return nil, dErr
		}
		if rec.GetOwnerId() != caller.GetOwnerId() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 吊销入网令牌")
		}
		if rec.GetState() == nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_REVOKED {
			return &nervv1alpha1.RevokeJoinTokenResponse{
				Result: b.recordAcceptedOp(req.GetOpKey()),
				Token:  rec,
			}, nil
		}
		if rec.GetState() == nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_USED {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "令牌 %s 已被消费，无法吊销", tokenID)
		}
		rec.State = nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_REVOKED
		rec.RevokedAt = timestamppb.Now()
		raw, mErr := encodeStoredJoinToken(tokenHash, rec)
		if mErr != nil {
			return nil, mErr
		}
		if _, uErr := kv.Update(ctx, kvBucketJoinTokens, hashKey, raw, entry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		return &nervv1alpha1.RevokeJoinTokenResponse{
			Result: b.recordAcceptedOp(req.GetOpKey()),
			Token:  rec,
		}, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "吊销令牌 %s CAS 冲突超限", tokenID)
}

// ExchangeJoinToken 公开引导接口：在 KV 内通过 CAS 原子消费一次性令牌防并发双花，
// 同步在 nerv_nodes 创建 PENDING 占位（不覆写既有节点状态），并返回完整 LeafNode 连接参数与可选 TLS CA。
func (b *appBackend) ExchangeJoinToken(ctx context.Context, req *nervv1alpha1.ExchangeJoinTokenRequest) (*nervv1alpha1.ExchangeJoinTokenResponse, error) {
	rawTok := strings.TrimSpace(req.GetJoinToken())
	if rawTok == "" || !strings.HasPrefix(rawTok, joinTokenPrefix) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "入网令牌无效")
	}
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}

	tokenHash := sha256HexString(rawTok)
	hashKey := joinTokenHashKey(tokenHash)

	var consumed *nervv1alpha1.JoinTokenRecord
	var resolvedNodeID string
	for attempt := 0; attempt < 16; attempt++ {
		entry, gErr := kv.Get(ctx, kvBucketJoinTokens, hashKey)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "入网令牌不存在或无效")
			}
			return nil, gErr
		}
		_, rec, dErr := decodeStoredJoinToken(entry.Value)
		if dErr != nil {
			return nil, dErr
		}
		if rec.GetState() != nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_ACTIVE {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "入网令牌已使用或已吊销")
		}
		if rec.GetExpiresAt() != nil && !time.Now().UTC().Before(rec.GetExpiresAt().AsTime()) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "入网令牌已过期")
		}

		nodeID := resolveJoinedNodeID(req.GetNodeId(), rec.GetSuggestedNodeId(), req.GetHostname())
		rec.State = nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_USED
		rec.ConsumedByNodeId = nodeID
		rec.ConsumedAt = timestamppb.Now()

		updatedRaw, mErr := encodeStoredJoinToken(tokenHash, rec)
		if mErr != nil {
			return nil, mErr
		}
		// 严格 CAS 原子消费：并发竞态时仅唯一胜出者成功，其余立即重读看到 USED 并硬拒 AUTH_DENIED。
		if _, uErr := kv.Update(ctx, kvBucketJoinTokens, hashKey, updatedRaw, entry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		consumed = rec
		resolvedNodeID = nodeID
		break
	}
	if consumed == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "入网令牌并发竞争消费失败")
	}

	// 同步在 kvBucketNodes 写入 PENDING 占位（Create 原子创建，绝不覆盖既有节点状态与代次）。
	track := consumed.GetSuggestedTrack()
	if track == nervv1.NodeTrack_NODE_TRACK_UNSPECIFIED {
		track = nervv1.NodeTrack_NODE_TRACK_USER_OWNED
	}
	allowedSwarms := slices.Clone(consumed.GetAllowedSwarms())
	nodeState := nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING

	placeholder := &nervv1.Node{
		NodeId:         resolvedNodeID,
		OwnerId:        consumed.GetOwnerId(),
		Track:          track,
		State:          nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING,
		NodeStateEpoch: 1,
		AllowedSwarms:  allowedSwarms,
		LocalTrustOnly: b.cfg.LocalTrustOnly,
		Online:         false,
		Beacon: &nervv1.NodeBeacon{
			NodeId:          resolvedNodeID,
			Hostname:        strings.TrimSpace(req.GetHostname()),
			Os:              strings.TrimSpace(req.GetOs()),
			Arch:            strings.TrimSpace(req.GetArch()),
			NodePubkey:      bytes.Clone(req.GetNodePubkey()),
			ProtocolVersion: gateway.DefaultProtocolVersion,
		},
		UpdatedAt: timestamppb.Now(),
	}
	rawNode, err := proto.Marshal(placeholder)
	if err != nil {
		return nil, err
	}
	if _, cErr := kv.Create(ctx, kvBucketNodes, resolvedNodeID, rawNode); cErr != nil {
		if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			return nil, cErr
		}
		var existing nervv1.Node
		if gErr := b.getProtoKV(ctx, kvBucketNodes, resolvedNodeID, &existing); gErr == nil {
			nodeState = existing.GetState()
			if existing.GetTrack() != nervv1.NodeTrack_NODE_TRACK_UNSPECIFIED {
				track = existing.GetTrack()
			}
			if len(existing.GetAllowedSwarms()) > 0 {
				allowedSwarms = slices.Clone(existing.GetAllowedSwarms())
			}
		}
	} else {
		b.appendKVIndex(ctx, kvBucketNodes, resolvedNodeID)
	}
	b.mu.Lock()
	b.nodeKeys[resolvedNodeID] = struct{}{}
	natsUser := b.hubNATSUser
	natsPass := b.hubNATSPass
	verifyPub := bytes.Clone(b.hubVerifyPubKey)
	b.mu.Unlock()

	hubNATSURL, err := b.resolveHubNATSURL(consumed.GetHubEndpointHint())
	if err != nil {
		return nil, err
	}

	return &nervv1alpha1.ExchangeJoinTokenResponse{
		AuthorityId:     b.cfg.AuthorityID,
		AuthorityName:   b.cfg.AuthorityName,
		OwnerId:         consumed.GetOwnerId(),
		NodeId:          resolvedNodeID,
		HubNatsUrl:      hubNATSURL,
		HubJsDomain:     "hub_" + sanitizeNATSDomain(b.cfg.AuthorityID),
		NatsUser:        natsUser,
		NatsPass:        natsPass,
		NatsCaPem:       b.hubTLSCAPEM(),
		HubVerifyPubKey: verifyPub,
		NodeState:       nodeState,
		Track:           track,
		AllowedSwarms:   allowedSwarms,
	}, nil
}

func resolveJoinedNodeID(reqNodeID, suggestedNodeID, hostname string) string {
	for _, cand := range []string{reqNodeID, suggestedNodeID} {
		if s := strings.TrimSpace(cand); s != "" {
			return sanitizeSegment(s)
		}
	}
	if h := strings.TrimSpace(hostname); h != "" {
		return sanitizeSegment(h)
	}
	return "node-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
}

// buildLeafRemoteURL 将分离的 nats_user/nats_pass 注入无用户信息的 nats-leaf:// URL（保留已有 userinfo 不覆盖）。
func buildLeafRemoteURL(rawURL, user, pass string) string {
	s := strings.TrimSpace(rawURL)
	if s == "" || strings.TrimSpace(user) == "" {
		return s
	}
	u, err := url.Parse(s)
	if err != nil || u.User != nil {
		return s
	}
	u.User = url.UserPassword(user, pass)
	return u.String()
}

// loadOrExchangeNodeJoinCreds 在 Node 启动前完成一次性 Join Token 兑换并落盘 node-join.json（0600），
// 或在无参重启（nervd node --data-dir <dir>）时自动从 node-join.json 恢复 Hub 连接参数与节点身份。
func loadOrExchangeNodeJoinCreds(ctx context.Context, cfg *CommonFlags) error {
	if cfg == nil {
		return nil
	}
	if tok := strings.TrimSpace(cfg.JoinToken); tok != "" {
		hubHTTP := strings.TrimRight(strings.TrimSpace(cfg.HubHTTPURL), "/")
		if hubHTTP == "" {
			return fmt.Errorf("使用 --join-token 时必须同时指定 --hub <http-url>")
		}
		hostname, _ := os.Hostname()
		httpCli, err := buildNodeJoinHTTPClient(cfg.Socks5ProxyURL, 15*time.Second)
		if err != nil {
			return fmt.Errorf("初始化 Join Token HTTP 客户端失败: %w", err)
		}
		joinCli := nervv1alpha1connect.NewNodeJoinServiceClient(httpCli, hubHTTP)
		resp, err := joinCli.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
			JoinToken: tok,
			NodeId:    strings.TrimSpace(cfg.NodeID),
			Hostname:  hostname,
			Os:        runtime.GOOS,
			Arch:      runtime.GOARCH,
		}))
		if err != nil {
			return fmt.Errorf("兑换 Join Token 失败: %w", err)
		}
		creds, err := persistNodeJoinCredentials(cfg.DataDir, hubHTTP, cfg.Socks5ProxyURL, resp.Msg)
		if err != nil {
			return err
		}
		applyNodeJoinCredentials(cfg, creds)
		cfg.JoinToken = ""
		return nil
	}

	if strings.TrimSpace(cfg.HubNATSURL) != "" || strings.TrimSpace(cfg.DataDir) == "" {
		return nil
	}
	credsPath := filepath.Join(cfg.DataDir, nodeJoinCredsFileName)
	raw, err := os.ReadFile(credsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("读取 %s 失败: %w", credsPath, err)
	}
	var creds nodeJoinCredentials
	if err := json.Unmarshal(raw, &creds); err != nil {
		return fmt.Errorf("解析 %s 失败: %w", credsPath, err)
	}
	if strings.TrimSpace(creds.HubNATSURL) == "" {
		return fmt.Errorf("%s 缺少 hub_nats_url", credsPath)
	}
	applyNodeJoinCredentials(cfg, creds)
	return nil
}

func buildNodeJoinHTTPClient(socks5 string, timeout time.Duration) (*http.Client, error) {
	tr := &http.Transport{
		Proxy:       http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{Timeout: timeout}).DialContext,
	}
	if raw := strings.TrimSpace(socks5); raw != "" {
		norm := raw
		if strings.HasPrefix(norm, "socks5h://") {
			norm = "socks5://" + strings.TrimPrefix(norm, "socks5h://")
		} else if !strings.Contains(norm, "://") {
			norm = "socks5://" + norm
		}
		pu, err := url.Parse(norm)
		if err != nil || pu.Host == "" {
			return nil, fmt.Errorf("非法 --socks5 代理地址 %q", socks5)
		}
		tr.Proxy = http.ProxyURL(pu)
	}
	return &http.Client{Timeout: timeout, Transport: tr}, nil
}

func persistNodeJoinCredentials(dataDir, hubHTTP, socks5 string, msg *nervv1alpha1.ExchangeJoinTokenResponse) (nodeJoinCredentials, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nodeJoinCredentials{}, fmt.Errorf("节点 data-dir 不能为空")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nodeJoinCredentials{}, fmt.Errorf("创建节点数据目录失败: %w", err)
	}

	var caFile string
	if pemBytes := msg.GetNatsCaPem(); len(pemBytes) > 0 {
		caFile = filepath.Join(dataDir, hubNATSCAPEMFileName)
		if err := writeFileAtomic0600(caFile, pemBytes); err != nil {
			return nodeJoinCredentials{}, fmt.Errorf("写入 %s 失败: %w", caFile, err)
		}
	}

	creds := nodeJoinCredentials{
		HubHTTPURL:         hubHTTP,
		AuthorityID:        msg.GetAuthorityId(),
		AuthorityName:      msg.GetAuthorityName(),
		OwnerID:            msg.GetOwnerId(),
		NodeID:             msg.GetNodeId(),
		HubNATSURL:         msg.GetHubNatsUrl(),
		HubJSDomain:        msg.GetHubJsDomain(),
		NATSUser:           msg.GetNatsUser(),
		NATSPass:           msg.GetNatsPass(),
		NATSCAPEMFile:      caFile,
		Socks5ProxyURL:     strings.TrimSpace(socks5),
		HubVerifyPubKeyHex: hex.EncodeToString(msg.GetHubVerifyPubKey()),
		Track:              msg.GetTrack().String(),
		AllowedSwarms:      slices.Clone(msg.GetAllowedSwarms()),
		JoinedAt:           time.Now().UTC().Format(time.RFC3339),
	}
	raw, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return nodeJoinCredentials{}, err
	}
	credsPath := filepath.Join(dataDir, nodeJoinCredsFileName)
	if err := writeFileAtomic0600(credsPath, append(raw, '\n')); err != nil {
		return nodeJoinCredentials{}, fmt.Errorf("原子落盘 %s 失败: %w", credsPath, err)
	}
	return creds, nil
}

func applyNodeJoinCredentials(cfg *CommonFlags, creds nodeJoinCredentials) {
	if creds.AuthorityID != "" {
		cfg.AuthorityID = creds.AuthorityID
	}
	if creds.AuthorityName != "" {
		cfg.AuthorityName = creds.AuthorityName
	}
	if creds.OwnerID != "" {
		cfg.OwnerID = creds.OwnerID
	}
	if creds.NodeID != "" {
		cfg.NodeID = creds.NodeID
	}
	if creds.HubHTTPURL != "" && strings.TrimSpace(cfg.HubHTTPURL) == "" {
		cfg.HubHTTPURL = creds.HubHTTPURL
	}
	cfg.NATSUser = creds.NATSUser
	cfg.NATSPass = creds.NATSPass
	cfg.HubNATSURL = buildLeafRemoteURL(creds.HubNATSURL, creds.NATSUser, creds.NATSPass)
	if creds.HubJSDomain != "" {
		cfg.HubJetStreamDomain = creds.HubJSDomain
	}
	// 当入网凭据包含随令牌下发的 Hub NATS CA 文件且未显式指定 --hub-nats-ca 时，自动启用 TLS 校验连接 Hub LeafNode。
	if strings.TrimSpace(cfg.HubNATSCAFile) == "" && len(cfg.HubNATSCAPEM) == 0 && strings.TrimSpace(creds.NATSCAPEMFile) != "" {
		cfg.HubNATSCAFile = strings.TrimSpace(creds.NATSCAPEMFile)
	}
	// 当入网时使用了 SOCKS5 代理且当前未显式覆盖 --socks5 / NERV_SOCKS5_PROXY 时，自动延续该代理连接上游 Hub。
	if strings.TrimSpace(cfg.Socks5ProxyURL) == "" && strings.TrimSpace(creds.Socks5ProxyURL) != "" {
		cfg.Socks5ProxyURL = strings.TrimSpace(creds.Socks5ProxyURL)
	}
	if pub, err := hex.DecodeString(strings.TrimSpace(creds.HubVerifyPubKeyHex)); err == nil && len(pub) == ed25519.PublicKeySize {
		cfg.HubVerifyPubKey = ed25519.PublicKey(pub)
	}
}

func writeFileAtomic0600(path string, data []byte) error {
	tmp := path + ".tmp." + uuid.NewString()[:8]
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}
