package localstore

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// KVEntry 表示通用 KV 存储中的一条带修订号记录（可对接 spi.KVStore）。
type KVEntry struct {
	Key       string
	Value     []byte
	Revision  uint64
	UpdatedAt time.Time
}

// KVEvent 表示 KV 变更通知事件。
type KVEvent struct {
	Op       string // "PUT" 或 "DELETE"
	Key      string
	Value    []byte
	Revision uint64
}

// KVBucket 提供按桶隔离的带 CAS 修订号与 Watch 的通用 KV 原语。
type KVBucket struct {
	store  *LocalStateDB
	bucket string
}

// KV 返回指定桶名的通用 KV 操作句柄。
func (s *LocalStateDB) KV(bucket string) *KVBucket {
	return &KVBucket{store: s, bucket: bucket}
}

func (b *KVBucket) Get(ctx context.Context, key string) (KVEntry, error) {
	var e KVEntry
	var ts int64
	err := b.store.db.QueryRowContext(ctx,
		"SELECT key, value, rev, updated_at FROM _localstore_kv WHERE bucket = ? AND key = ?",
		b.bucket, key,
	).Scan(&e.Key, &e.Value, &e.Revision, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return KVEntry{}, ErrNotFound
	}
	if err != nil {
		return KVEntry{}, err
	}
	e.UpdatedAt = time.Unix(0, ts)
	return e, nil
}

func (b *KVBucket) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if b.store.AdmissionClosed() {
		return 0, ErrAdmissionClosed
	}
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()

	now := time.Now().UnixNano()
	res, err := b.store.db.ExecContext(ctx,
		"INSERT OR IGNORE INTO _localstore_kv (bucket, key, value, rev, updated_at) VALUES (?, ?, ?, 1, ?)",
		b.bucket, key, value, now,
	)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, ErrKeyExists
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "PUT", Key: key, Value: bytes.Clone(value), Revision: 1})
	return 1, nil
}

func (b *KVBucket) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if b.store.AdmissionClosed() {
		return 0, ErrAdmissionClosed
	}
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()

	tx, err := b.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	var curRev uint64
	err = tx.QueryRowContext(ctx,
		"SELECT rev FROM _localstore_kv WHERE bucket = ? AND key = ?",
		b.bucket, key,
	).Scan(&curRev)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		return 0, err
	}
	nextRev := curRev + 1
	now := time.Now().UnixNano()
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx,
			"INSERT INTO _localstore_kv (bucket, key, value, rev, updated_at) VALUES (?, ?, ?, ?, ?)",
			b.bucket, key, value, nextRev, now,
		)
	} else {
		_, err = tx.ExecContext(ctx,
			"UPDATE _localstore_kv SET value = ?, rev = ?, updated_at = ? WHERE bucket = ? AND key = ?",
			value, nextRev, now, b.bucket, key,
		)
	}
	if err != nil {
		_ = tx.Rollback()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "PUT", Key: key, Value: bytes.Clone(value), Revision: nextRev})
	return nextRev, nil
}

func (b *KVBucket) Update(ctx context.Context, key string, value []byte, expectedRev uint64) (uint64, error) {
	if b.store.AdmissionClosed() {
		return 0, ErrAdmissionClosed
	}
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()

	nextRev := expectedRev + 1
	res, err := b.store.db.ExecContext(ctx,
		"UPDATE _localstore_kv SET value = ?, rev = ?, updated_at = ? WHERE bucket = ? AND key = ? AND rev = ?",
		value, nextRev, time.Now().UnixNano(), b.bucket, key, expectedRev,
	)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if n == 0 {
		var exists int
		if err := b.store.db.QueryRowContext(ctx,
			"SELECT 1 FROM _localstore_kv WHERE bucket = ? AND key = ?",
			b.bucket, key,
		).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, ErrRevisionConflict
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "PUT", Key: key, Value: bytes.Clone(value), Revision: nextRev})
	return nextRev, nil
}

func (b *KVBucket) Delete(ctx context.Context, key string, expectedRev uint64) error {
	if b.store.AdmissionClosed() {
		return ErrAdmissionClosed
	}
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()

	var res sql.Result
	var err error
	if expectedRev == 0 {
		res, err = b.store.db.ExecContext(ctx,
			"DELETE FROM _localstore_kv WHERE bucket = ? AND key = ?",
			b.bucket, key,
		)
	} else {
		res, err = b.store.db.ExecContext(ctx,
			"DELETE FROM _localstore_kv WHERE bucket = ? AND key = ? AND rev = ?",
			b.bucket, key, expectedRev,
		)
	}
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if expectedRev > 0 {
			var exists int
			if err := b.store.db.QueryRowContext(ctx,
				"SELECT 1 FROM _localstore_kv WHERE bucket = ? AND key = ?",
				b.bucket, key,
			).Scan(&exists); err == nil {
				return ErrRevisionConflict
			}
		}
		return ErrNotFound
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "DELETE", Key: key, Revision: expectedRev})
	return nil
}

func escapeLikePrefix(prefix string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(prefix) + "%"
}

func (b *KVBucket) List(ctx context.Context, prefix string) ([]KVEntry, error) {
	rows, err := b.store.db.QueryContext(ctx,
		`SELECT key, value, rev, updated_at FROM _localstore_kv WHERE bucket = ? AND key LIKE ? ESCAPE '\' ORDER BY key ASC`,
		b.bucket, escapeLikePrefix(prefix),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []KVEntry
	for rows.Next() {
		var e KVEntry
		var ts int64
		if err := rows.Scan(&e.Key, &e.Value, &e.Revision, &ts); err != nil {
			return nil, err
		}
		e.UpdatedAt = time.Unix(0, ts)
		out = append(out, e)
	}
	return out, rows.Err()
}

// Watch 监听指定前缀键的已提交变更；ctx 取消或 DB 关闭时自动退订并关闭通道。
func (b *KVBucket) Watch(ctx context.Context, prefix string) <-chan KVEvent {
	ch := make(chan KVEvent, 64)
	b.store.watchMu.Lock()
	if b.store.closed {
		b.store.watchMu.Unlock()
		close(ch)
		return ch
	}
	b.store.nextWatchID++
	id := b.store.nextWatchID
	if b.store.watchers[b.bucket] == nil {
		b.store.watchers[b.bucket] = make(map[uint64]*kvWatcher)
	}
	b.store.watchers[b.bucket][id] = &kvWatcher{prefix: prefix, ch: ch}
	b.store.watchMu.Unlock()

	go func() {
		<-ctx.Done()
		b.store.watchMu.Lock()
		if subs := b.store.watchers[b.bucket]; subs != nil {
			if w, ok := subs[id]; ok {
				delete(subs, id)
				close(w.ch)
			}
		}
		b.store.watchMu.Unlock()
	}()
	return ch
}

func (s *LocalStateDB) notifyKV(bucket string, ev KVEvent) {
	s.watchMu.RLock()
	defer s.watchMu.RUnlock()
	for _, w := range s.watchers[bucket] {
		if strings.HasPrefix(ev.Key, w.prefix) {
			select {
			case w.ch <- ev:
			default:
			}
		}
	}
}

// ---- 节点侧 STOP 与 DISPATCHING 持久锁 ----

// StopState 记录节点本地持久化停止锁（同事务推进 stop_epoch 并压住 desired_state）。
type StopState struct {
	ScopeKey     string
	StopEpoch    uint64
	DesiredState string // "stopped" 或 "running"
	Reason       string
	UpdatedAt    time.Time
}

// TriggerStop 原子递增 stop_epoch、置 desired_state="stopped" 并同步推进外锚。
// 急停只能收紧权力，即使准入关闭也必须允许落盘。
func (s *LocalStateDB) TriggerStop(ctx context.Context, scopeKey, reason string) (StopState, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return StopState{}, err
	}
	var curEpoch uint64
	err = tx.QueryRowContext(ctx,
		"SELECT stop_epoch FROM _localstore_stop_locks WHERE scope_key = ?",
		scopeKey,
	).Scan(&curEpoch)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		return StopState{}, err
	}
	nextEpoch := curEpoch + 1
	now := time.Now()
	if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_stop_locks (scope_key, stop_epoch, desired_state, reason, updated_at)
VALUES (?, ?, 'stopped', ?, ?)
ON CONFLICT(scope_key) DO UPDATE SET
	stop_epoch = excluded.stop_epoch,
	desired_state = 'stopped',
	reason = excluded.reason,
	updated_at = excluded.updated_at`,
		scopeKey, nextEpoch, reason, now.UnixNano(),
	); err != nil {
		_ = tx.Rollback()
		return StopState{}, err
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, nextEpoch, 0)
	if err != nil {
		_ = tx.Rollback()
		return StopState{}, err
	}
	if err := tx.Commit(); err != nil {
		return StopState{}, err
	}
	if s.anchor != nil {
		if err := s.anchor.Save(ctx, anchorSt); err != nil {
			return StopState{}, err
		}
	}
	return StopState{
		ScopeKey:     scopeKey,
		StopEpoch:    nextEpoch,
		DesiredState: "stopped",
		Reason:       reason,
		UpdatedAt:    now,
	}, nil
}

// GetStopState 查询指定作用域的本地停止锁状态。
func (s *LocalStateDB) GetStopState(ctx context.Context, scopeKey string) (StopState, bool, error) {
	var st StopState
	var ts int64
	err := s.db.QueryRowContext(ctx,
		"SELECT scope_key, stop_epoch, desired_state, reason, updated_at FROM _localstore_stop_locks WHERE scope_key = ?",
		scopeKey,
	).Scan(&st.ScopeKey, &st.StopEpoch, &st.DesiredState, &st.Reason, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return StopState{}, false, nil
	}
	if err != nil {
		return StopState{}, false, err
	}
	st.UpdatedAt = time.Unix(0, ts)
	return st, true, nil
}

// ClearStop 在人工显式授权恢复时按 expectedStopEpoch CAS 解除停止态（绝不回退 stop_epoch）。
func (s *LocalStateDB) ClearStop(ctx context.Context, scopeKey string, expectedStopEpoch uint64) error {
	if s.AdmissionClosed() {
		return ErrAdmissionClosed
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx,
		"UPDATE _localstore_stop_locks SET desired_state = 'running', reason = '', updated_at = ? WHERE scope_key = ? AND stop_epoch = ?",
		time.Now().UnixNano(), scopeKey, expectedStopEpoch,
	)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	if n == 0 {
		_ = tx.Rollback()
		return ErrRevisionConflict
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, expectedStopEpoch, 0)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if s.anchor != nil {
		return s.anchor.Save(ctx, anchorSt)
	}
	return nil
}

// DispatchOutcome 表示节点侧权限卡回送执行态与终态。
type DispatchOutcome string

const (
	DispatchPending DispatchOutcome = "DISPATCHING"
	DispatchApplied DispatchOutcome = "APPLIED"
	DispatchStale   DispatchOutcome = "STALE"
	DispatchExpired DispatchOutcome = "EXPIRED"
	DispatchUnknown DispatchOutcome = "UNKNOWN"
)

// DispatchRecord 为节点本地持久化的权限卡回送事实（Doc 03 §2.4）。
type DispatchRecord struct {
	CardID            string
	CardRev           uint64
	OpKey             string
	ScopeKey          string
	ExpectedStopEpoch uint64
	RequestKeyJSON    []byte
	Outcome           DispatchOutcome
	UpdatedAt         time.Time
}

// BeginDispatch 在单事务内校验本地准入、STOP 锁与 stop_epoch 后落盘 DISPATCHING 事实，防止并发重复回送。
func (s *LocalStateDB) BeginDispatch(ctx context.Context, rec DispatchRecord) error {
	if s.AdmissionClosed() {
		return ErrAdmissionClosed
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	var stopEpoch uint64
	var desiredState string
	err = tx.QueryRowContext(ctx,
		"SELECT stop_epoch, desired_state FROM _localstore_stop_locks WHERE scope_key = ?",
		rec.ScopeKey,
	).Scan(&stopEpoch, &desiredState)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		return err
	}
	if err == nil {
		if desiredState == "stopped" {
			_ = tx.Rollback()
			return fmt.Errorf("%w: scope=%s stop_epoch=%d", ErrStopped, rec.ScopeKey, stopEpoch)
		}
		if stopEpoch != rec.ExpectedStopEpoch {
			_ = tx.Rollback()
			return fmt.Errorf("%w: scope=%s stop_epoch=%d expected=%d", ErrRevisionConflict, rec.ScopeKey, stopEpoch, rec.ExpectedStopEpoch)
		}
	} else if rec.ExpectedStopEpoch != 0 {
		_ = tx.Rollback()
		return ErrRevisionConflict
	}

	res, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO _localstore_dispatch_locks
	(card_id, card_rev, op_key, scope_key, expected_stop_epoch, request_key_json, outcome, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.CardID, rec.CardRev, rec.OpKey, rec.ScopeKey, rec.ExpectedStopEpoch,
		rec.RequestKeyJSON, string(DispatchPending), time.Now().UnixNano(),
	)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	if n == 0 {
		_ = tx.Rollback()
		return ErrKeyExists
	}
	return tx.Commit()
}

// CompleteDispatch 将本机 DISPATCHING 记录推进为终态（APPLIED/STALE/EXPIRED/UNKNOWN）。
func (s *LocalStateDB) CompleteDispatch(ctx context.Context, cardID string, cardRev uint64, outcome DispatchOutcome) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.db.ExecContext(ctx,
		"UPDATE _localstore_dispatch_locks SET outcome = ?, updated_at = ? WHERE card_id = ? AND card_rev = ?",
		string(outcome), time.Now().UnixNano(), cardID, cardRev,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ListPendingDispatches 列出崩溃重启后仍停留在 DISPATCHING 态的记录，供对账转 UNKNOWN 或查账。
func (s *LocalStateDB) ListPendingDispatches(ctx context.Context) ([]DispatchRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT card_id, card_rev, op_key, scope_key, expected_stop_epoch, request_key_json, outcome, updated_at
FROM _localstore_dispatch_locks WHERE outcome = ? ORDER BY updated_at ASC`,
		string(DispatchPending),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DispatchRecord
	for rows.Next() {
		var r DispatchRecord
		var outcome string
		var ts int64
		if err := rows.Scan(&r.CardID, &r.CardRev, &r.OpKey, &r.ScopeKey, &r.ExpectedStopEpoch, &r.RequestKeyJSON, &outcome, &ts); err != nil {
			return nil, err
		}
		r.Outcome = DispatchOutcome(outcome)
		r.UpdatedAt = time.Unix(0, ts)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ---- 按 (author_agent, target_scope) 隔离的严格 FIFO Outbox 原语 ----

type OutboxStatus string

const (
	OutboxPending  OutboxStatus = "PENDING"
	OutboxAccepted OutboxStatus = "ACCEPTED"
	OutboxRejected OutboxStatus = "REJECTED"
	OutboxUnknown  OutboxStatus = "UNKNOWN"
)

type OutboxEntry struct {
	Seq          int64
	AuthorAgent  string
	TargetScope  string
	OpID         string
	IntentDigest []byte
	Payload      []byte
	Status       OutboxStatus
	Reason       string
	ReceiptRef   string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// EnqueueOutbox 按 (author_agent, target_scope) 追加 Outbox 项，内置同 op_id 幂等与同键异摘要冲突拦截。
func (s *LocalStateDB) EnqueueOutbox(ctx context.Context, authorAgent, targetScope, opID string, intentDigest, payload []byte) (OutboxEntry, error) {
	if s.AdmissionClosed() {
		return OutboxEntry{}, ErrAdmissionClosed
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return OutboxEntry{}, err
	}

	var existing OutboxEntry
	var status string
	var createdTS, updatedTS int64
	err = tx.QueryRowContext(ctx, `
SELECT seq, author_agent, target_scope, op_id, intent_digest, payload, status, reason, receipt_ref, created_at, updated_at
FROM _localstore_outbox WHERE author_agent = ? AND target_scope = ? AND op_id = ?`,
		authorAgent, targetScope, opID,
	).Scan(&existing.Seq, &existing.AuthorAgent, &existing.TargetScope, &existing.OpID,
		&existing.IntentDigest, &existing.Payload, &status, &existing.Reason, &existing.ReceiptRef, &createdTS, &updatedTS)
	if err == nil {
		_ = tx.Rollback()
		if !bytes.Equal(existing.IntentDigest, intentDigest) {
			return OutboxEntry{}, ErrIdempotencyConflict
		}
		existing.Status = OutboxStatus(status)
		existing.CreatedAt = time.Unix(0, createdTS)
		existing.UpdatedAt = time.Unix(0, updatedTS)
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		return OutboxEntry{}, err
	}

	now := time.Now()
	res, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_outbox
	(author_agent, target_scope, op_id, intent_digest, payload, status, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		authorAgent, targetScope, opID, intentDigest, payload, string(OutboxPending), now.UnixNano(), now.UnixNano(),
	)
	if err != nil {
		_ = tx.Rollback()
		return OutboxEntry{}, err
	}
	seq, err := res.LastInsertId()
	if err != nil {
		_ = tx.Rollback()
		return OutboxEntry{}, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxEntry{}, err
	}
	return OutboxEntry{
		Seq:          seq,
		AuthorAgent:  authorAgent,
		TargetScope:  targetScope,
		OpID:         opID,
		IntentDigest: bytes.Clone(intentDigest),
		Payload:      bytes.Clone(payload),
		Status:       OutboxPending,
		CreatedAt:    now,
		UpdatedAt:    now,
	}, nil
}

// PeekOutboxHead 获取指定 (author_agent, target_scope) 队列的下一条待发项。
// 规则（Doc 01 §3.3）：REJECTED 为终态不阻塞后续独立项；存在 UNKNOWN 项则暂停本队列返回 ErrOutboxBlocked。
func (s *LocalStateDB) PeekOutboxHead(ctx context.Context, authorAgent, targetScope string) (OutboxEntry, error) {
	var e OutboxEntry
	var status string
	var createdTS, updatedTS int64
	err := s.db.QueryRowContext(ctx, `
SELECT seq, author_agent, target_scope, op_id, intent_digest, payload, status, reason, receipt_ref, created_at, updated_at
FROM _localstore_outbox
WHERE author_agent = ? AND target_scope = ? AND status IN ('PENDING', 'UNKNOWN')
ORDER BY seq ASC LIMIT 1`,
		authorAgent, targetScope,
	).Scan(&e.Seq, &e.AuthorAgent, &e.TargetScope, &e.OpID,
		&e.IntentDigest, &e.Payload, &status, &e.Reason, &e.ReceiptRef, &createdTS, &updatedTS)
	if errors.Is(err, sql.ErrNoRows) {
		return OutboxEntry{}, ErrNotFound
	}
	if err != nil {
		return OutboxEntry{}, err
	}
	e.Status = OutboxStatus(status)
	e.CreatedAt = time.Unix(0, createdTS)
	e.UpdatedAt = time.Unix(0, updatedTS)
	if e.Status == OutboxUnknown {
		return e, ErrOutboxBlocked
	}
	return e, nil
}

func (s *LocalStateDB) MarkOutboxAccepted(ctx context.Context, seq int64, receiptRef string) error {
	return s.updateOutboxStatus(ctx, seq, OutboxAccepted, "", receiptRef)
}

func (s *LocalStateDB) MarkOutboxRejected(ctx context.Context, seq int64, reason string) error {
	return s.updateOutboxStatus(ctx, seq, OutboxRejected, reason, "")
}

func (s *LocalStateDB) MarkOutboxUnknown(ctx context.Context, seq int64, reason string) error {
	return s.updateOutboxStatus(ctx, seq, OutboxUnknown, reason, "")
}

// ListOutbox 列出指定 (author_agent, target_scope) 队列中的全部记录（按 seq 升序）。
func (s *LocalStateDB) ListOutbox(ctx context.Context, authorAgent, targetScope string) ([]OutboxEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT seq, author_agent, target_scope, op_id, intent_digest, payload, status, reason, receipt_ref, created_at, updated_at
FROM _localstore_outbox WHERE author_agent = ? AND target_scope = ? ORDER BY seq ASC`,
		authorAgent, targetScope,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []OutboxEntry
	for rows.Next() {
		var e OutboxEntry
		var status string
		var createdTS, updatedTS int64
		if err := rows.Scan(&e.Seq, &e.AuthorAgent, &e.TargetScope, &e.OpID,
			&e.IntentDigest, &e.Payload, &status, &e.Reason, &e.ReceiptRef, &createdTS, &updatedTS); err != nil {
			return nil, err
		}
		e.Status = OutboxStatus(status)
		e.CreatedAt = time.Unix(0, createdTS)
		e.UpdatedAt = time.Unix(0, updatedTS)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *LocalStateDB) updateOutboxStatus(ctx context.Context, seq int64, status OutboxStatus, reason, receiptRef string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.db.ExecContext(ctx,
		"UPDATE _localstore_outbox SET status = ?, reason = ?, receipt_ref = ?, updated_at = ? WHERE seq = ?",
		string(status), reason, receiptRef, time.Now().UnixNano(), seq,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ---- 单调运行态持久化（wait_generation / acknowledged_coverage / trigger_checkpoint） ----

// NextMonotonic 原子递增并返回指定命名空间键的单调计数。
func (s *LocalStateDB) NextMonotonic(ctx context.Context, namespace, key string) (uint64, error) {
	if s.AdmissionClosed() {
		return 0, ErrAdmissionClosed
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	var cur uint64
	err = tx.QueryRowContext(ctx,
		"SELECT value FROM _localstore_monotonic WHERE namespace = ? AND key = ?",
		namespace, key,
	).Scan(&cur)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		return 0, err
	}
	next := cur + 1
	if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_monotonic (namespace, key, value, updated_at) VALUES (?, ?, ?, ?)
ON CONFLICT(namespace, key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		namespace, key, next, time.Now().UnixNano(),
	); err != nil {
		_ = tx.Rollback()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return next, nil
}

// AdvanceMonotonic 严格推进单调值；若 target <= 当前值则拒绝并返回 ErrMonotonicRegression。
func (s *LocalStateDB) AdvanceMonotonic(ctx context.Context, namespace, key string, target uint64, payload []byte) error {
	if s.AdmissionClosed() {
		return ErrAdmissionClosed
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	var cur uint64
	err = tx.QueryRowContext(ctx,
		"SELECT value FROM _localstore_monotonic WHERE namespace = ? AND key = ?",
		namespace, key,
	).Scan(&cur)
	if err == nil && target <= cur {
		_ = tx.Rollback()
		return fmt.Errorf("%w: %s/%s current=%d target=%d", ErrMonotonicRegression, namespace, key, cur, target)
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_monotonic (namespace, key, value, payload, updated_at) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(namespace, key) DO UPDATE SET value = excluded.value, payload = excluded.payload, updated_at = excluded.updated_at`,
		namespace, key, target, payload, time.Now().UnixNano(),
	); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// GetMonotonic 读取当前单调运行态计数与附加载荷。
func (s *LocalStateDB) GetMonotonic(ctx context.Context, namespace, key string) (uint64, []byte, error) {
	var val uint64
	var payload []byte
	err := s.db.QueryRowContext(ctx,
		"SELECT value, payload FROM _localstore_monotonic WHERE namespace = ? AND key = ?",
		namespace, key,
	).Scan(&val, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, ErrNotFound
	}
	return val, payload, err
}
