// Package prefs 实现 M6 无状态 KVStore 门面，承载每客户端独立 seen 态与 Wave 2 UserPreferenceDoc。
// 严格遵守 Rule G6：严禁使用任何本地数据库，全部读写经 spi.KVStore 完成。
package prefs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// BucketSeen 存储每客户端独立的 Attention Inbox 已读状态（严禁反向触发调度状态机）。
	BucketSeen = "nerv_inbox_seen"
	// BucketSeenOps 存储 MarkSeen 的 OpKey 幂等记录（防重放漂移与同键异参冲突，P2-01）。
	BucketSeenOps = "nerv_inbox_seen_ops"
	// BucketUserPrefs 存储 Wave 2 按 owner_id 隔离的不透明用户偏好文档。
	BucketUserPrefs = "nerv_user_prefs"
)

// SeenStore 封装基于 spi.KVStore 的每客户端独立 seen 读写门面。
type SeenStore struct {
	kv spi.KVStore
}

// NewSeenStore 创建无状态 seen 存储门面。
func NewSeenStore(kv spi.KVStore) *SeenStore {
	return &SeenStore{kv: kv}
}

func encodeKVKey(parts ...string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strings.Join(parts, "\x00")))
}

func seenKey(clientID, itemID string) string {
	return encodeKVKey("seen", clientID, itemID)
}

type seenOpRecord struct {
	ClientID     string `json:"client_id"`
	ItemID       string `json:"item_id"`
	Seen         bool   `json:"seen"`
	PriorSeenRev uint64 `json:"prior_seen_rev,omitempty"`
	Revision     uint64 `json:"revision"`
	Done         bool   `json:"done"`
}

func seenOpKey(k *nervv1.OpKey) string {
	return encodeKVKey("seenop", k.GetIssuer(), k.GetSubjectId(), k.GetTargetScope(), k.GetOpId())
}

// MarkSeen 更新指定客户端对单个 InboxItem 的已读状态。
func (s *SeenStore) MarkSeen(ctx context.Context, clientID, itemID string, seen bool) (uint64, error) {
	return s.MarkSeenIdempotent(ctx, nil, clientID, itemID, seen)
}

// MarkSeenIdempotent 带可选 OpKey 幂等校验更新已读状态（P2-01：使用 KVStore.Create 原子占位，
// 20 路并发同键同参严格仅写 1 次并返回同一修订号；同键异参返 IDEMPOTENCY_CONFLICT）。
func (s *SeenStore) MarkSeenIdempotent(ctx context.Context, opKey *nervv1.OpKey, clientID, itemID string, seen bool) (uint64, error) {
	if s.kv == nil {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未配置")
	}
	if strings.TrimSpace(clientID) == "" || strings.TrimSpace(itemID) == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "client_id 与 item_id 不能为空")
	}
	val := []byte("0")
	if seen {
		val = []byte("1")
	}
	if opKey == nil {
		return s.kv.Put(ctx, BucketSeen, seenKey(clientID, itemID), val)
	}
	if err := spi.ValidateOpKey(opKey); err != nil {
		return 0, err
	}

	opKVKey := seenOpKey(opKey)
	sKey := seenKey(clientID, itemID)
	var priorRev uint64
	if cur, gErr := s.kv.Get(ctx, BucketSeen, sKey); gErr == nil {
		priorRev = cur.Revision
	}
	claimRaw, err := json.Marshal(seenOpRecord{
		ClientID:     clientID,
		ItemID:       itemID,
		Seen:         seen,
		PriorSeenRev: priorRev,
		Done:         false,
	})
	if err != nil {
		return 0, fmt.Errorf("序列化 MarkSeen 占位记录失败: %w", err)
	}

	// 1. 尝试原子 Create 抢占执行权（并发同键严格至多 1 胜）。
	claimRev, createErr := s.kv.Create(ctx, BucketSeenOps, opKVKey, claimRaw)
	if createErr == nil {
		// P2-01：原占位者写业务值同样必须走基于 PriorSeenRev 的条件 CAS，绝不可无条件 Put 覆写接管者或更新操作！
		var rev uint64
		var writeErr error
		if priorRev == 0 {
			rev, writeErr = s.kv.Create(ctx, BucketSeen, sKey, val)
		} else {
			rev, writeErr = s.kv.Update(ctx, BucketSeen, sKey, val, priorRev)
		}
		if writeErr != nil {
			if spi.ErrorCodeOf(writeErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				// 核验自己是否仍持有该 OpKey 占位权（若已被超时接管则严禁再碰业务值！）
				curOp, gErr := s.kv.Get(ctx, BucketSeenOps, opKVKey)
				if gErr == nil {
					var opRec seenOpRecord
					if json.Unmarshal(curOp.Value, &opRec) == nil {
						if curOp.Revision != claimRev || opRec.Done {
							if opRec.Done {
								return opRec.Revision, nil
							}
							return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "MarkSeen 占位所有权已被接管")
						}
					}
				}
				// 仍持有占位权，说明另一独立操作刚好并发改写了 BucketSeen；读取最新基线后先以 CAS 刷新占位再条件写业务值
				latestSeen, sErr := s.kv.Get(ctx, BucketSeen, sKey)
				if sErr != nil {
					_ = s.kv.Delete(ctx, BucketSeenOps, opKVKey, claimRev)
					return 0, sErr
				}
				reclaimRaw, mErr := json.Marshal(seenOpRecord{
					ClientID:     clientID,
					ItemID:       itemID,
					Seen:         seen,
					PriorSeenRev: latestSeen.Revision,
					Done:         false,
				})
				if mErr != nil {
					_ = s.kv.Delete(ctx, BucketSeenOps, opKVKey, claimRev)
					return 0, mErr
				}
				newClaimRev, uClaimErr := s.kv.Update(ctx, BucketSeenOps, opKVKey, reclaimRaw, claimRev)
				if uClaimErr != nil {
					// 失去所有权：读已完成结果返回，绝不写业务值
					if latestOp, lErr := s.kv.Get(ctx, BucketSeenOps, opKVKey); lErr == nil {
						var lrec seenOpRecord
						if json.Unmarshal(latestOp.Value, &lrec) == nil && lrec.Done {
							return lrec.Revision, nil
						}
					}
					return 0, uClaimErr
				}
				claimRev = newClaimRev
				priorRev = latestSeen.Revision
				rev, writeErr = s.kv.Update(ctx, BucketSeen, sKey, val, priorRev)
			}
			if writeErr != nil {
				_ = s.kv.Delete(ctx, BucketSeenOps, opKVKey, claimRev)
				return 0, writeErr
			}
		}
		doneRaw, err := json.Marshal(seenOpRecord{
			ClientID:     clientID,
			ItemID:       itemID,
			Seen:         seen,
			PriorSeenRev: priorRev,
			Revision:     rev,
			Done:         true,
		})
		if err != nil {
			return 0, fmt.Errorf("序列化 MarkSeen 完成记录失败: %w", err)
		}
		if _, err := s.kv.Update(ctx, BucketSeenOps, opKVKey, doneRaw, claimRev); err != nil {
			return 0, fmt.Errorf("提交 MarkSeen 幂等完成记录失败: %w", err)
		}
		return rev, nil
	}

	// 2. 已有同键占位或完成记录：等待胜出者完成并校验参数一致，返回同一 Revision；异参立即返 IDEMPOTENCY_CONFLICT。
	deadline := time.Now().Add(2 * time.Second)
	for {
		prev, gErr := s.kv.Get(ctx, BucketSeenOps, opKVKey)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				if time.Now().Before(deadline) {
					return s.MarkSeenIdempotent(ctx, opKey, clientID, itemID, seen)
				}
			}
			return 0, gErr
		}
		var rec seenOpRecord
		if uErr := json.Unmarshal(prev.Value, &rec); uErr != nil {
			return 0, fmt.Errorf("解析 MarkSeen 幂等记录失败: %w", uErr)
		}
		if rec.ClientID != clientID || rec.ItemID != itemID || rec.Seen != seen {
			return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "MarkSeen 同 OpKey 但载荷冲突")
		}
		if rec.Done {
			return rec.Revision, nil
		}
		if !time.Now().Before(deadline) {
			// P2-01 故障接管保护：先通过 CAS 递增 BucketSeenOps 修订号夺取独占所有权（fencing token），
			// 使原滞后占位者醒来后必定观测到 curOp.Revision != claimRev 而拒绝写入 BucketSeen；
			// 随后再检查 BucketSeen 修订号，若已高于占位前基线 PriorSeenRev 则绝不覆写！
			takeoverRaw, err := json.Marshal(seenOpRecord{
				ClientID:     clientID,
				ItemID:       itemID,
				Seen:         seen,
				PriorSeenRev: rec.PriorSeenRev,
				Done:         false,
			})
			if err != nil {
				return 0, err
			}
			takeoverRev, tErr := s.kv.Update(ctx, BucketSeenOps, opKVKey, takeoverRaw, prev.Revision)
			if tErr != nil {
				if latest, lErr := s.kv.Get(ctx, BucketSeenOps, opKVKey); lErr == nil {
					var lrec seenOpRecord
					if json.Unmarshal(latest.Value, &lrec) == nil && lrec.Done {
						return lrec.Revision, nil
					}
				}
				return 0, tErr
			}

			var resolvedRev uint64
			curSeen, curErr := s.kv.Get(ctx, BucketSeen, sKey)
			if curErr == nil && curSeen.Revision > rec.PriorSeenRev {
				resolvedRev = curSeen.Revision
			} else if rec.PriorSeenRev == 0 {
				if cRev, cErr := s.kv.Create(ctx, BucketSeen, sKey, val); cErr == nil {
					resolvedRev = cRev
				} else if latestSeen, lErr := s.kv.Get(ctx, BucketSeen, sKey); lErr == nil {
					resolvedRev = latestSeen.Revision
				} else {
					return 0, cErr
				}
			} else {
				if uRev, uErr := s.kv.Update(ctx, BucketSeen, sKey, val, rec.PriorSeenRev); uErr == nil {
					resolvedRev = uRev
				} else if latestSeen, lErr := s.kv.Get(ctx, BucketSeen, sKey); lErr == nil {
					resolvedRev = latestSeen.Revision
				} else {
					return 0, uErr
				}
			}

			doneRaw, err := json.Marshal(seenOpRecord{
				ClientID:     clientID,
				ItemID:       itemID,
				Seen:         seen,
				PriorSeenRev: rec.PriorSeenRev,
				Revision:     resolvedRev,
				Done:         true,
			})
			if err != nil {
				return 0, err
			}
			if _, err := s.kv.Update(ctx, BucketSeenOps, opKVKey, doneRaw, takeoverRev); err == nil {
				return resolvedRev, nil
			}
			if latest, lErr := s.kv.Get(ctx, BucketSeenOps, opKVKey); lErr == nil {
				var lrec seenOpRecord
				if json.Unmarshal(latest.Value, &lrec) == nil && lrec.Done {
					return lrec.Revision, nil
				}
			}
			return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "等待 MarkSeen 幂等结果超时")
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// IsSeen 查询指定客户端对单个 InboxItem 的已读状态（未记录时返回 false）。
func (s *SeenStore) IsSeen(ctx context.Context, clientID, itemID string) (bool, error) {
	if s.kv == nil || strings.TrimSpace(clientID) == "" || strings.TrimSpace(itemID) == "" {
		return false, nil
	}
	entry, err := s.kv.Get(ctx, BucketSeen, seenKey(clientID, itemID))
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return false, nil
		}
		return false, err
	}
	return string(entry.Value) == "1", nil
}

type storedPrefDoc struct {
	OwnerID     string `json:"owner_id"`
	Namespace   string `json:"namespace"`
	ContentType string `json:"content_type"`
	Payload     []byte `json:"payload"`
	UpdatedAt   int64  `json:"updated_at_unix_ns"`
}

// PreferenceHandler 实现 nerv.v1alpha1.PreferenceService（M6 零存储，经 spi.KVStore CAS 实现）。
type PreferenceHandler struct {
	kv spi.KVStore
}

var _ nervv1alpha1connect.PreferenceServiceHandler = (*PreferenceHandler)(nil)

// NewPreferenceHandler 创建 PreferenceService 处理器。
func NewPreferenceHandler(kv spi.KVStore) *PreferenceHandler {
	return &PreferenceHandler{kv: kv}
}

func prefKey(ownerID, namespace string) string {
	return encodeKVKey("pref", ownerID, namespace)
}

func rejectIfTCBRoute(ctx context.Context) error {
	ac, ok := gateway.AuthFromContext(ctx)
	if !ok {
		return nil
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(ac.ClientRoute)), "/tcb") {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "TCB 可信确认路由严禁读取或写入 UserPreferenceDoc")
	}
	return nil
}

func ownerFromContext(ctx context.Context) (string, error) {
	ac, ok := gateway.AuthFromContext(ctx)
	if !ok || ac.Principal == nil || strings.TrimSpace(ac.Principal.GetOwnerId()) == "" {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少已认证的 owner_id")
	}
	return ac.Principal.GetOwnerId(), nil
}

// GetUserPreferenceDoc 按当前认证 owner_id 读取指定命名空间的偏好文档。
func (h *PreferenceHandler) GetUserPreferenceDoc(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.GetUserPreferenceDocRequest],
) (*connect.Response[nervv1alpha1.GetUserPreferenceDocResponse], error) {
	if err := rejectIfTCBRoute(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.kv == nil {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未配置"))
	}
	ownerID, err := ownerFromContext(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	ns := strings.TrimSpace(req.Msg.GetNamespace())
	if ns == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "namespace 不能为空"))
	}

	entry, err := h.kv.Get(ctx, BucketUserPrefs, prefKey(ownerID, ns))
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	var doc storedPrefDoc
	if err := json.Unmarshal(entry.Value, &doc); err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("解析偏好文档失败: %w", err))
	}
	return connect.NewResponse(&nervv1alpha1.GetUserPreferenceDocResponse{
		Doc: &nervv1alpha1.UserPreferenceDoc{
			OwnerId:     ownerID,
			Namespace:   ns,
			KvRevision:  entry.Revision,
			ContentType: doc.ContentType,
			Payload:     doc.Payload,
			UpdatedAt:   timestamppb.New(time.Unix(0, doc.UpdatedAt).UTC()),
		},
	}), nil
}

// PutUserPreferenceDoc 基于 spi.KVStore 修订号执行乐观 CAS 写入（expected_kv_revision == 0 表示新建）。
func (h *PreferenceHandler) PutUserPreferenceDoc(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.PutUserPreferenceDocRequest],
) (*connect.Response[nervv1alpha1.PutUserPreferenceDocResponse], error) {
	if err := rejectIfTCBRoute(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.kv == nil {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未配置"))
	}
	ownerID, err := ownerFromContext(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	ns := strings.TrimSpace(req.Msg.GetNamespace())
	if ns == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "namespace 不能为空"))
	}

	now := time.Now().UTC()
	raw, err := json.Marshal(storedPrefDoc{
		OwnerID:     ownerID,
		Namespace:   ns,
		ContentType: req.Msg.GetContentType(),
		Payload:     req.Msg.GetPayload(),
		UpdatedAt:   now.UnixNano(),
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("编码偏好文档失败: %w", err))
	}

	key := prefKey(ownerID, ns)
	var newRev uint64
	if req.Msg.GetExpectedKvRevision() == 0 {
		newRev, err = h.kv.Create(ctx, BucketUserPrefs, key, raw)
	} else {
		newRev, err = h.kv.Update(ctx, BucketUserPrefs, key, raw, req.Msg.GetExpectedKvRevision())
	}
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}

	return connect.NewResponse(&nervv1alpha1.PutUserPreferenceDocResponse{
		Doc: &nervv1alpha1.UserPreferenceDoc{
			OwnerId:     ownerID,
			Namespace:   ns,
			KvRevision:  newRev,
			ContentType: req.Msg.GetContentType(),
			Payload:     req.Msg.GetPayload(),
			UpdatedAt:   timestamppb.New(now),
		},
	}), nil
}
