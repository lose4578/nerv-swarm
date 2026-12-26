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

const defaultOutboxLeaseTTL = 30 * time.Second

// KVEntry 表示通用 KV 存储中的一条带全局单调修订号的记录（消除删除重建 ABA）。
type KVEntry struct {
	Key       string
	Value     []byte
	Revision  uint64
	UpdatedAt time.Time
}

// KVEvent 表示 KV 变更或缓冲溢出通知事件。
type KVEvent struct {
	Op       string // "PUT"、"DELETE" 或 "OVERFLOW"
	Key      string
	Value    []byte
	Revision uint64
}

// KVBucket 提供按桶隔离的带全局单调 CAS 修订号与 Watch 的通用 KV 原语。
type KVBucket struct {
	store  *LocalStateDB
	bucket string
}

// KV 返回指定桶名的通用 KV 操作句柄。
func (s *LocalStateDB) KV(bucket string) *KVBucket {
	return &KVBucket{store: s, bucket: bucket}
}

func nextKVRevInTx(ctx context.Context, tx *sql.Tx) (uint64, error) {
	var cur uint64
	if err := tx.QueryRowContext(ctx, "SELECT kv_rev FROM _localstore_meta WHERE id = 1").Scan(&cur); err != nil {
		return 0, err
	}
	next := cur + 1
	if _, err := tx.ExecContext(ctx, "UPDATE _localstore_meta SET kv_rev = ? WHERE id = 1", next); err != nil {
		return 0, err
	}
	return next, nil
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
	capturedGen := b.store.controlGen.Load()
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()
	if err := b.store.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return 0, err
	}

	tx, err := b.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := b.store.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return 0, err
	}

	var exists int
	if err := tx.QueryRowContext(ctx,
		"SELECT 1 FROM _localstore_kv WHERE bucket = ? AND key = ?", b.bucket, key,
	).Scan(&exists); err == nil {
		return 0, ErrKeyExists
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}

	nextRev, err := nextKVRevInTx(ctx, tx)
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO _localstore_kv (bucket, key, value, rev, updated_at) VALUES (?, ?, ?, ?, ?)",
		b.bucket, key, value, nextRev, time.Now().UnixNano(),
	); err != nil {
		return 0, err
	}
	anchorSt, err := b.store.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := b.store.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false); err != nil {
		return 0, err
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "PUT", Key: key, Value: value, Revision: nextRev})
	return nextRev, nil
}

func (b *KVBucket) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	capturedGen := b.store.controlGen.Load()
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()
	if err := b.store.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return 0, err
	}

	tx, err := b.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := b.store.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return 0, err
	}

	nextRev, err := nextKVRevInTx(ctx, tx)
	if err != nil {
		return 0, err
	}
	now := time.Now().UnixNano()
	if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_kv (bucket, key, value, rev, updated_at) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(bucket, key) DO UPDATE SET value = excluded.value, rev = excluded.rev, updated_at = excluded.updated_at`,
		b.bucket, key, value, nextRev, now,
	); err != nil {
		return 0, err
	}
	anchorSt, err := b.store.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := b.store.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false); err != nil {
		return 0, err
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "PUT", Key: key, Value: value, Revision: nextRev})
	return nextRev, nil
}

func (b *KVBucket) Update(ctx context.Context, key string, value []byte, expectedRev uint64) (uint64, error) {
	capturedGen := b.store.controlGen.Load()
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()
	if err := b.store.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return 0, err
	}

	tx, err := b.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := b.store.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return 0, err
	}

	var curRev uint64
	if err := tx.QueryRowContext(ctx,
		"SELECT rev FROM _localstore_kv WHERE bucket = ? AND key = ?", b.bucket, key,
	).Scan(&curRev); errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	} else if err != nil {
		return 0, err
	}
	if curRev != expectedRev {
		return 0, ErrRevisionConflict
	}

	nextRev, err := nextKVRevInTx(ctx, tx)
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE _localstore_kv SET value = ?, rev = ?, updated_at = ? WHERE bucket = ? AND key = ? AND rev = ?",
		value, nextRev, time.Now().UnixNano(), b.bucket, key, expectedRev,
	); err != nil {
		return 0, err
	}
	anchorSt, err := b.store.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := b.store.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false); err != nil {
		return 0, err
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "PUT", Key: key, Value: value, Revision: nextRev})
	return nextRev, nil
}

func (b *KVBucket) Delete(ctx context.Context, key string, expectedRev uint64) error {
	capturedGen := b.store.controlGen.Load()
	b.store.writeMu.Lock()
	defer b.store.writeMu.Unlock()
	if err := b.store.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return err
	}

	tx, err := b.store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := b.store.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return err
	}

	var curRev uint64
	if err := tx.QueryRowContext(ctx,
		"SELECT rev FROM _localstore_kv WHERE bucket = ? AND key = ?", b.bucket, key,
	).Scan(&curRev); errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	if expectedRev > 0 && curRev != expectedRev {
		return ErrRevisionConflict
	}

	delRev, err := nextKVRevInTx(ctx, tx)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"DELETE FROM _localstore_kv WHERE bucket = ? AND key = ?", b.bucket, key,
	); err != nil {
		return err
	}
	anchorSt, err := b.store.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return err
	}
	if err := b.store.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false); err != nil {
		return err
	}
	b.store.notifyKV(b.bucket, KVEvent{Op: "DELETE", Key: key, Revision: delRev})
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

// Watch 监听本地桶指定精确键、斜杠前缀（"owner/"）或 NATS 通配（* 单段 / > 多段）的已提交变更。
func (b *KVBucket) Watch(ctx context.Context, pattern string) <-chan KVEvent {
	return b.watchInternal(ctx, pattern, false, false)
}

// WatchPrefix 显式按前缀监听本地桶变更（与严格 SPI 精确键语义解耦，P1-11）。
func (b *KVBucket) WatchPrefix(ctx context.Context, prefix string) <-chan KVEvent {
	return b.watchInternal(ctx, prefix, false, true)
}

// watchSPI 专供 SPIKVAdapter 使用：严格对齐 JetStream 精确键 + NATS 通配语义，绝不将尾斜杠自动扩展为前缀（P1-11）。
func (b *KVBucket) watchSPI(ctx context.Context, pattern string) <-chan KVEvent {
	return b.watchInternal(ctx, pattern, true, false)
}

func (b *KVBucket) watchInternal(ctx context.Context, pattern string, strictSPI bool, prefix bool) <-chan KVEvent {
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
	b.store.watchers[b.bucket][id] = &kvWatcher{pattern: pattern, strictSPI: strictSPI, prefix: prefix, ch: ch}
	closeCh := b.store.closeCh
	b.store.watchMu.Unlock()

	go func() {
		select {
		case <-ctx.Done():
		case <-closeCh:
			return
		}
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

// ValidateWatchPattern 严格校验 Watch 模式合法性，拒绝非法非末尾 '>'、局部 '*'、空段或混合斜杠通配（P1-11）。
func ValidateWatchPattern(pattern string) error {
	return validateWatchPatternMode(pattern, false)
}

// ValidateSPIWatchPattern 校验公共 spi.KVStore.Watch 模式（与 JetStream 一致，不支持尾斜杠前缀扩展，P1-11）。
func ValidateSPIWatchPattern(pattern string) error {
	return validateWatchPatternMode(pattern, true)
}

func validateWatchPatternMode(pattern string, strictSPI bool) error {
	if pattern == "" || pattern == ">" {
		return nil
	}
	if !strictSPI && strings.HasSuffix(pattern, "/") {
		if strings.ContainsAny(pattern, "*>") {
			return fmt.Errorf("invalid watch pattern %q: slash prefix cannot mix wildcards", pattern)
		}
		return nil
	}
	if strings.HasPrefix(pattern, ".") || strings.HasSuffix(pattern, ".") || strings.Contains(pattern, "..") {
		return fmt.Errorf("invalid watch pattern %q: empty dot token", pattern)
	}
	if strings.ContainsAny(pattern, "*>") {
		toks := strings.Split(pattern, ".")
		for i, tk := range toks {
			if tk == "" {
				return fmt.Errorf("invalid watch pattern %q: empty token", pattern)
			}
			if tk == ">" {
				if i != len(toks)-1 {
					return fmt.Errorf("invalid watch pattern %q: '>' must only appear as final token", pattern)
				}
				continue
			}
			if tk == "*" {
				continue
			}
			if strings.ContainsAny(tk, "*>") {
				return fmt.Errorf("invalid watch pattern %q: wildcard token %q must stand alone", pattern, tk)
			}
		}
	}
	return nil
}

// matchWatchPattern 用于本地 KVBucket.Watch（保留斜杠前缀兼容）；非法通配模式一律 fail-closed 返回 false。
func matchWatchPattern(pattern, key string) bool {
	return matchWatchPatternMode(pattern, key, false)
}

// matchSPIWatchPattern 严格对齐 JetStream 精确键 + NATS 点分通配语义，绝不把 "owner/" 扩展为前缀匹配（P1-11）。
func matchSPIWatchPattern(pattern, key string) bool {
	return matchWatchPatternMode(pattern, key, true)
}

func matchWatchPatternMode(pattern, key string, strictSPI bool) bool {
	if validateWatchPatternMode(pattern, strictSPI) != nil {
		return false
	}
	if pattern == "" || pattern == ">" {
		return true
	}
	if !strictSPI && strings.HasSuffix(pattern, "/") {
		return strings.HasPrefix(key, pattern)
	}
	if strings.ContainsAny(pattern, "*>") {
		pToks := strings.Split(pattern, ".")
		kToks := strings.Split(key, ".")
		for i, pt := range pToks {
			if pt == ">" {
				return i < len(kToks)
			}
			if i >= len(kToks) {
				return false
			}
			if pt == "*" {
				continue
			}
			if pt != kToks[i] {
				return false
			}
		}
		return len(pToks) == len(kToks)
	}
	return key == pattern
}

func (s *LocalStateDB) notifyKV(bucket string, ev KVEvent) {
	s.watchMu.RLock()
	defer s.watchMu.RUnlock()
	for _, w := range s.watchers[bucket] {
		matched := false
		if w.prefix {
			matched = strings.HasPrefix(ev.Key, w.pattern)
		} else if w.strictSPI {
			matched = matchSPIWatchPattern(w.pattern, ev.Key)
		} else {
			matched = matchWatchPattern(w.pattern, ev.Key)
		}
		if !matched {
			continue
		}
		cloned := KVEvent{
			Op:       ev.Op,
			Key:      ev.Key,
			Value:    bytes.Clone(ev.Value),
			Revision: ev.Revision,
		}
		select {
		case w.ch <- cloned:
		default:
			select {
			case <-w.ch:
			default:
			}
			select {
			case w.ch <- KVEvent{Op: "OVERFLOW", Key: ev.Key, Revision: ev.Revision}:
			default:
			}
		}
	}
}

// ---- 节点侧多级 STOP 与 DISPATCHING 持久锁 ----

// StopState 记录节点本地持久化停止锁（同事务推进 stop_epoch 并压住 desired_state）。
type StopState struct {
	ScopeKey     string
	StopEpoch    uint64
	DesiredState string // "stopped" 或 "running"
	Reason       string
	UpdatedAt    time.Time
}

// ScopeStopCheck 表示一次出站派发前必须在同一事务内核验的单级作用域停止约束（Node / Swarm / Agent）。
type ScopeStopCheck struct {
	ScopeKey          string
	ExpectedStopEpoch uint64
}

// TriggerStop 原子递增 stop_epoch、置 desired_state="stopped" 并单调推进外锚（恢复期必推高外锚水位且保关闸，P0-01）。
func (s *LocalStateDB) TriggerStop(ctx context.Context, scopeKey, reason string) (StopState, error) {
	st, _, err := s.TriggerStopAtEpochAtomic(ctx, scopeKey, reason, 0, "", nil)
	return st, err
}

// TriggerStopAtomic 将 STOP 持久锁与业务模块控制回调放进同一个原子 SQLite 事务提交（P0-05）。
func (s *LocalStateDB) TriggerStopAtomic(ctx context.Context, scopeKey, reason, moduleScope string, onStopTx func(tx *ScopedTx, stopState StopState) error) (StopState, error) {
	st, _, err := s.TriggerStopAtEpochAtomic(ctx, scopeKey, reason, 0, moduleScope, onStopTx)
	return st, err
}

// TriggerStopAtEpochAtomic 将 STOP 持久锁与业务模块控制回调放进同一个原子 SQLite 事务提交（P0-05 + S1-P1-02）：
//   - 当 incomingEpoch > 0 且 incomingEpoch <= 当前作用域已知代次（恢复期同时取外锚 ScopeStopFloors 上限）时，
//     判定为晚到或已被更新代次覆盖的旧 STOP，直接幂等忽略并返回 applied=false（绝不落锁、绝不升代、绝不触发 onStopTx）；
//   - 当 incomingEpoch > 当前作用域代次时，按 incomingEpoch（恢复期不低于外锚全局水位+1）单调推进并落锁，返回 applied=true；
//   - 当 incomingEpoch == 0（本机无代次急停）时，按 current+1（恢复期按外锚全局水位+1）单调推进并落锁，返回 applied=true。
func (s *LocalStateDB) TriggerStopAtEpochAtomic(ctx context.Context, scopeKey, reason string, incomingEpoch uint64, moduleScope string, onStopTx func(tx *ScopedTx, stopState StopState) error) (StopState, bool, error) {
	if onStopTx != nil && (moduleScope == "" || strings.HasPrefix(moduleScope, "_")) {
		return StopState{}, false, fmt.Errorf("%w: invalid module scope %q for TriggerStopAtomic", ErrScopeViolation, moduleScope)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return StopState{}, false, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var curEpoch uint64
	var curDesiredState, curReason string
	var curUpdatedAtNS int64
	err = tx.QueryRowContext(ctx,
		"SELECT stop_epoch, desired_state, reason, updated_at FROM _localstore_stop_locks WHERE scope_key = ?",
		scopeKey,
	).Scan(&curEpoch, &curDesiredState, &curReason, &curUpdatedAtNS)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return StopState{}, false, err
	}

	scopeFloor := curEpoch
	recoveryLocked := 0
	var globalFloor uint64
	// P0-01 根治：恢复期触发的紧急 STOP 绝不可仅按旧库局部 curEpoch 递增产生低代次；
	// 必须基于可信外锚水位（max(curEpoch, meta.max_stop_epoch, anchor.MinStopEpoch)+1）分配代次，
	// 并持久化 recovery_locked=1 防止对账时被历史 running 视图覆盖！
	if s.recoveryPending.Load() {
		recoveryLocked = 1
		var metaStop uint64
		if err := tx.QueryRowContext(ctx, "SELECT max_stop_epoch FROM _localstore_meta WHERE id = 1").Scan(&metaStop); err != nil {
			return StopState{}, false, err
		}
		globalFloor = curEpoch
		if metaStop > globalFloor {
			globalFloor = metaStop
		}
		if s.anchor != nil {
			if anchored, ok, aerr := s.anchor.Load(ctx); aerr != nil {
				return StopState{}, false, aerr
			} else if ok {
				if anchored.MinStopEpoch > globalFloor {
					globalFloor = anchored.MinStopEpoch
				}
				if sf := anchored.ScopeStopFloors[scopeKey]; sf > scopeFloor {
					scopeFloor = sf
				}
			}
		}
	}

	// S1-P1-02：晚到旧 STOP（incomingEpoch > 0 && incomingEpoch <= scopeFloor）严禁落锁或抬高代次，
	// 避免漏投的 late@1 延迟到达时将已恢复的 running@2 重新停为 stopped@3 造成永久漂移！
	if incomingEpoch > 0 && incomingEpoch <= scopeFloor {
		curSt := StopState{
			ScopeKey:     scopeKey,
			StopEpoch:    curEpoch,
			DesiredState: curDesiredState,
			Reason:       curReason,
		}
		if scopeFloor > curSt.StopEpoch {
			curSt.StopEpoch = scopeFloor
		}
		if curUpdatedAtNS > 0 {
			curSt.UpdatedAt = time.Unix(0, curUpdatedAtNS)
		}
		return curSt, false, nil
	}

	var nextEpoch uint64
	if recoveryLocked == 1 {
		nextEpoch = globalFloor + 1
		if incomingEpoch > nextEpoch {
			nextEpoch = incomingEpoch
		}
	} else if incomingEpoch > 0 {
		nextEpoch = incomingEpoch
	} else {
		nextEpoch = curEpoch + 1
	}

	now := time.Now()
	if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_stop_locks (scope_key, stop_epoch, desired_state, reason, reconciled_ctrl_gen, recovery_locked, restore_frozen, updated_at)
VALUES (?, ?, 'stopped', ?, 0, ?, 0, ?)
ON CONFLICT(scope_key) DO UPDATE SET
	stop_epoch = excluded.stop_epoch,
	desired_state = 'stopped',
	reason = excluded.reason,
	recovery_locked = MAX(_localstore_stop_locks.recovery_locked, excluded.recovery_locked),
	restore_frozen = 0,
	updated_at = excluded.updated_at`,
		scopeKey, nextEpoch, reason, recoveryLocked, now.UnixNano(),
	); err != nil {
		return StopState{}, false, err
	}

	stopSt := StopState{
		ScopeKey:     scopeKey,
		StopEpoch:    nextEpoch,
		DesiredState: "stopped",
		Reason:       reason,
		UpdatedAt:    now,
	}

	if onStopTx != nil {
		stx := &ScopedTx{
			tx:          tx,
			scope:       strings.ToLower(moduleScope),
			tableOwners: s.tableOwners,
		}
		if err := onStopTx(stx, stopSt); err != nil {
			return StopState{}, false, err
		}
	}

	anchorSt, err := s.bumpMetaInTx(ctx, tx, true, nextEpoch, 0)
	if err != nil {
		return StopState{}, false, err
	}
	// P0-02：将逐作用域停止下限与有效停锁状态持久写入外锚，消除旧锚缺表与同代不同备份对账分歧！
	anchorSt.ScopeStopFloors = map[string]uint64{scopeKey: nextEpoch}
	anchorSt.ScopeStopStates = map[string]AnchorScopeStopState{
		scopeKey: {StopEpoch: nextEpoch, DesiredState: "stopped", UpdatedCommitSeq: anchorSt.CommitSeq},
	}
	// P0-01：恢复期触发的紧急 STOP 同步写入外锚逐作用域 RecoveryStops，即使恢复中断重铺同一旧备也绝不丢失！
	if s.recoveryPending.Load() {
		anchorSt.RecoveryStops = map[string]RecoveryStopRecord{
			scopeKey: {StopEpoch: nextEpoch, Reason: reason},
		}
	}
	// P0-01 + P1-02：先落盘单调外锚再提交 DB，且恢复期强制推进新水位并维持 RecoveryPending=true。
	if err := s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, true, false); err != nil {
		return StopState{}, false, err
	}
	return stopSt, true, nil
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
	capturedGen := s.controlGen.Load()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := s.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return err
	}

	var recCtrlGen uint64
	if err := tx.QueryRowContext(ctx, "SELECT reconciled_ctrl_gen FROM _localstore_meta WHERE id = 1").Scan(&recCtrlGen); err != nil {
		return err
	}

	res, err := tx.ExecContext(ctx,
		"UPDATE _localstore_stop_locks SET desired_state = 'running', reason = '', recovery_locked = 0, restore_frozen = 0, reconciled_ctrl_gen = ?, updated_at = ? WHERE scope_key = ? AND stop_epoch = ?",
		recCtrlGen, time.Now().UnixNano(), scopeKey, expectedStopEpoch,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrRevisionConflict
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, true, expectedStopEpoch, 0)
	if err != nil {
		return err
	}
	anchorSt.ScopeStopFloors = map[string]uint64{scopeKey: expectedStopEpoch}
	anchorSt.ScopeStopStates = map[string]AnchorScopeStopState{
		scopeKey: {StopEpoch: expectedStopEpoch, DesiredState: "running", UpdatedCommitSeq: anchorSt.CommitSeq},
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false)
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
	// ExpectedControlGen 可选显式绑定排队前的准入控制代次（P0-04）；未填时自动在入队前采样并复验。
	ExpectedControlGen uint64
	// AdditionalScopes 允许在同一事务内同时核验 Node / Swarm / Agent 多级停止锁（P0-05）。
	AdditionalScopes []ScopeStopCheck
	RequestKeyJSON   []byte
	Outcome          DispatchOutcome
	ResultReported   bool
	ResultErrorCode  int32
	ResultDetail     string
	UpdatedAt        time.Time
}

func checkScopeStopInTx(ctx context.Context, tx *sql.Tx, scopeKey string, expectedEpoch uint64, reconciledFloor, currentReconciledCtrlGen uint64) error {
	var stopEpoch uint64
	var desiredState string
	var rowReconciledCtrlGen uint64
	err := tx.QueryRowContext(ctx,
		"SELECT stop_epoch, desired_state, reconciled_ctrl_gen FROM _localstore_stop_locks WHERE scope_key = ?",
		scopeKey,
	).Scan(&stopEpoch, &desiredState, &rowReconciledCtrlGen)
	if err == nil {
		if desiredState == "stopped" {
			return fmt.Errorf("%w: scope=%s stop_epoch=%d", ErrStopped, scopeKey, stopEpoch)
		}
		// P0-02：若本机经历过恢复对账（currentReconciledCtrlGen > 0），历史未核验 running 记录（rowReconciledCtrlGen < currentReconciledCtrlGen）必须失败关闭！
		if currentReconciledCtrlGen > 0 && rowReconciledCtrlGen < currentReconciledCtrlGen {
			return fmt.Errorf("%w: scope=%s stale running record unverified in latest reconcile (row_gen=%d < current_gen=%d)",
				ErrStopped, scopeKey, rowReconciledCtrlGen, currentReconciledCtrlGen)
		}
		if stopEpoch != expectedEpoch {
			return fmt.Errorf("%w: scope=%s stop_epoch=%d expected=%d", ErrRevisionConflict, scopeKey, stopEpoch, expectedEpoch)
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// P0-02 根治：凡本库经历过恢复对账（currentReconciledCtrlGen > 0），
	// 即使 reconciled_stop_floor == 0，任何缺失本轮明确核验记录的作用域一律失败关闭！
	if currentReconciledCtrlGen > 0 {
		return fmt.Errorf("%w: scope=%s has no verified record in latest reconcile (reconciled_ctrl_gen=%d)",
			ErrStopped, scopeKey, currentReconciledCtrlGen)
	}
	if reconciledFloor > 0 && expectedEpoch < reconciledFloor {
		return fmt.Errorf("%w: scope=%s unverified after restore (reconciled_stop_floor=%d, expected=%d)",
			ErrStopped, scopeKey, reconciledFloor, expectedEpoch)
	}
	if expectedEpoch != 0 {
		return ErrRevisionConflict
	}
	return nil
}

// BeginDispatch 在单写锁与单事务内校验持久化控制代次（P0-04）、准入开放及全部多级 STOP 锁（P0-02/P0-05）后落盘 DISPATCHING。
func (s *LocalStateDB) BeginDispatch(ctx context.Context, rec DispatchRecord) error {
	expectedCtrlGen := rec.ExpectedControlGen
	if expectedCtrlGen == 0 {
		expectedCtrlGen = s.controlGen.Load()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkAdmissionAndControlGenLocked(expectedCtrlGen); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := s.checkAdmissionAndControlGenInTx(ctx, tx, expectedCtrlGen); err != nil {
		return err
	}

	var reconciledFloor, currentReconciledCtrlGen uint64
	if err := tx.QueryRowContext(ctx,
		"SELECT reconciled_stop_floor, reconciled_ctrl_gen FROM _localstore_meta WHERE id = 1",
	).Scan(&reconciledFloor, &currentReconciledCtrlGen); err != nil {
		return err
	}

	if err := checkScopeStopInTx(ctx, tx, rec.ScopeKey, rec.ExpectedStopEpoch, reconciledFloor, currentReconciledCtrlGen); err != nil {
		return err
	}
	for _, extra := range rec.AdditionalScopes {
		if extra.ScopeKey == "" || extra.ScopeKey == rec.ScopeKey {
			continue
		}
		if err := checkScopeStopInTx(ctx, tx, extra.ScopeKey, extra.ExpectedStopEpoch, reconciledFloor, currentReconciledCtrlGen); err != nil {
			return err
		}
	}

	res, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO _localstore_dispatch_locks
	(card_id, card_rev, op_key, scope_key, expected_stop_epoch, request_key_json, outcome, result_reported, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)`,
		rec.CardID, rec.CardRev, rec.OpKey, rec.ScopeKey, rec.ExpectedStopEpoch,
		rec.RequestKeyJSON, string(DispatchPending), time.Now().UnixNano(),
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrKeyExists
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return err
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false)
}

// AuthorizeOutboundAction 为驱动起发（SubmitTurn/Steer/Spawn 等）提供与 STOP/CloseAdmission 共享串行边界的最终出站栅栏（P0-04 + P0-05）。
func (s *LocalStateDB) AuthorizeOutboundAction(ctx context.Context, expectedControlGen uint64, scopes []ScopeStopCheck, moduleScope string, onAuthorized func(tx *ScopedTx) error) error {
	if expectedControlGen == 0 {
		expectedControlGen = s.controlGen.Load()
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkAdmissionAndControlGenLocked(expectedControlGen); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := s.checkAdmissionAndControlGenInTx(ctx, tx, expectedControlGen); err != nil {
		return err
	}

	var reconciledFloor, currentReconciledCtrlGen uint64
	if err := tx.QueryRowContext(ctx,
		"SELECT reconciled_stop_floor, reconciled_ctrl_gen FROM _localstore_meta WHERE id = 1",
	).Scan(&reconciledFloor, &currentReconciledCtrlGen); err != nil {
		return err
	}
	for _, sc := range scopes {
		if sc.ScopeKey == "" {
			continue
		}
		if err := checkScopeStopInTx(ctx, tx, sc.ScopeKey, sc.ExpectedStopEpoch, reconciledFloor, currentReconciledCtrlGen); err != nil {
			return err
		}
	}

	if onAuthorized != nil {
		stx := &ScopedTx{
			tx:          tx,
			scope:       strings.ToLower(moduleScope),
			tableOwners: s.tableOwners,
		}
		if err := onAuthorized(stx); err != nil {
			return err
		}
	}
	// P0-03 根治：无论 onAuthorized 是否为 nil，出站授权栅栏均强制经外锚连续性 CAS 推进水位，
	// 确保滞后/分叉副本在拉起任何真实外部驱动副作用之前即被硬拦截！
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return err
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false)
}

// CompleteDispatch 将本机 DISPATCHING 记录按状态机 CAS 推进为终态（APPLIED/STALE/EXPIRED/UNKNOWN）。
func (s *LocalStateDB) CompleteDispatch(ctx context.Context, cardID string, cardRev uint64, outcome DispatchOutcome) error {
	return s.CompleteDispatchWithDetail(ctx, cardID, cardRev, outcome, 0, "")
}

// CompleteDispatchWithDetail 同事务记录终态、错误码与待回报标记（P1-07）。
func (s *LocalStateDB) CompleteDispatchWithDetail(ctx context.Context, cardID string, cardRev uint64, outcome DispatchOutcome, errCode int32, detail string) error {
	if outcome == DispatchPending || outcome == "" {
		return fmt.Errorf("%w: invalid terminal dispatch outcome %q", ErrRevisionConflict, outcome)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var curOutcome string
	if err := tx.QueryRowContext(ctx,
		"SELECT outcome FROM _localstore_dispatch_locks WHERE card_id = ? AND card_rev = ?",
		cardID, cardRev,
	).Scan(&curOutcome); errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	if DispatchOutcome(curOutcome) != DispatchPending {
		return fmt.Errorf("%w: dispatch (%s, rev=%d) already terminal=%s", ErrRevisionConflict, cardID, cardRev, curOutcome)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE _localstore_dispatch_locks
SET outcome = ?, result_reported = 0, result_error_code = ?, result_detail = ?, updated_at = ?
WHERE card_id = ? AND card_rev = ? AND outcome = ?`,
		string(outcome), errCode, detail, time.Now().UnixNano(), cardID, cardRev, string(DispatchPending),
	); err != nil {
		return err
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return err
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, true, false)
}

// MarkDispatchResultReported 在 card.result 经 ControlBus 确认送出后标记该终态已回报。
func (s *LocalStateDB) MarkDispatchResultReported(ctx context.Context, cardID string, cardRev uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	res, err := tx.ExecContext(ctx,
		"UPDATE _localstore_dispatch_locks SET result_reported = 1, updated_at = ? WHERE card_id = ? AND card_rev = ? AND outcome != ?",
		time.Now().UnixNano(), cardID, cardRev, string(DispatchPending),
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
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return err
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, true, false)
}

// ListPendingDispatches 列出崩溃重启后仍停留在 DISPATCHING 态的记录。
func (s *LocalStateDB) ListPendingDispatches(ctx context.Context) ([]DispatchRecord, error) {
	return s.queryDispatches(ctx, "WHERE outcome = ?", string(DispatchPending))
}

// ListUnreportedDispatches 列出已完成终态但尚未确认发布 card.result 的记录。
func (s *LocalStateDB) ListUnreportedDispatches(ctx context.Context) ([]DispatchRecord, error) {
	return s.queryDispatches(ctx, "WHERE outcome != ? AND result_reported = 0", string(DispatchPending))
}

func (s *LocalStateDB) queryDispatches(ctx context.Context, where string, args ...any) ([]DispatchRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT card_id, card_rev, op_key, scope_key, expected_stop_epoch, request_key_json,
       outcome, result_reported, result_error_code, result_detail, updated_at
FROM _localstore_dispatch_locks `+where+` ORDER BY updated_at ASC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DispatchRecord
	for rows.Next() {
		var r DispatchRecord
		var outcome string
		var reported int
		var ts int64
		if err := rows.Scan(&r.CardID, &r.CardRev, &r.OpKey, &r.ScopeKey, &r.ExpectedStopEpoch,
			&r.RequestKeyJSON, &outcome, &reported, &r.ResultErrorCode, &r.ResultDetail, &ts); err != nil {
			return nil, err
		}
		r.Outcome = DispatchOutcome(outcome)
		r.ResultReported = reported != 0
		r.UpdatedAt = time.Unix(0, ts)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ---- 按 (author_agent, target_scope) 隔离的严格 FIFO Outbox 原语（P1-08 排他租约 + 终态保护） ----

type OutboxStatus string

const (
	OutboxPending  OutboxStatus = "PENDING"
	OutboxAccepted OutboxStatus = "ACCEPTED"
	OutboxRejected OutboxStatus = "REJECTED"
	OutboxUnknown  OutboxStatus = "UNKNOWN"
)

type OutboxEntry struct {
	Seq                 int64
	AuthorAgent         string
	TargetScope         string
	OpID                string
	IntentDigest        []byte
	Payload             []byte
	Status              OutboxStatus
	AttemptGen          uint64
	ClaimedStateGen     uint64
	ClaimedRestoreEpoch uint64
	LeaseUntil          time.Time
	Reason              string
	ReceiptRef          string
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// OutboxClaimToken 将 Outbox 租约身份与恢复代（StateGeneration + RestoreEpoch）、完整操作身份和尝试代强绑定（P1-08），
// 彻底防止备份恢复后既有租约或复用的 seq/attempt_gen 被历史迟到 ACK 污染。
type OutboxClaimToken struct {
	Seq             int64
	StateGeneration uint64
	RestoreEpoch    uint64
	AuthorAgent     string
	TargetScope     string
	OpID            string
	IntentDigest    []byte
	AttemptGen      uint64
}

// EnqueueOutbox 按 (author_agent, target_scope) 追加 Outbox 项，在持锁后核验控制代与准入并推进 commit_seq 外锚。
func (s *LocalStateDB) EnqueueOutbox(ctx context.Context, authorAgent, targetScope, opID string, intentDigest, payload []byte) (OutboxEntry, error) {
	capturedGen := s.controlGen.Load()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return OutboxEntry{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return OutboxEntry{}, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := s.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return OutboxEntry{}, err
	}

	var existing OutboxEntry
	var status string
	var createdTS, updatedTS, leaseTS int64
	err = tx.QueryRowContext(ctx, `
SELECT seq, author_agent, target_scope, op_id, intent_digest, payload, status, attempt_gen, lease_until, reason, receipt_ref, created_at, updated_at
FROM _localstore_outbox WHERE author_agent = ? AND target_scope = ? AND op_id = ?`,
		authorAgent, targetScope, opID,
	).Scan(&existing.Seq, &existing.AuthorAgent, &existing.TargetScope, &existing.OpID,
		&existing.IntentDigest, &existing.Payload, &status, &existing.AttemptGen, &leaseTS, &existing.Reason, &existing.ReceiptRef, &createdTS, &updatedTS)
	if err == nil {
		if !bytes.Equal(existing.IntentDigest, intentDigest) {
			return OutboxEntry{}, ErrIdempotencyConflict
		}
		existing.Status = OutboxStatus(status)
		existing.LeaseUntil = time.Unix(0, leaseTS)
		existing.CreatedAt = time.Unix(0, createdTS)
		existing.UpdatedAt = time.Unix(0, updatedTS)
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return OutboxEntry{}, err
	}

	now := time.Now()
	res, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_outbox
	(author_agent, target_scope, op_id, intent_digest, payload, status, attempt_gen, claimed_at, lease_until, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?)`,
		authorAgent, targetScope, opID, intentDigest, payload, string(OutboxPending), now.UnixNano(), now.UnixNano(),
	)
	if err != nil {
		return OutboxEntry{}, err
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return OutboxEntry{}, err
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return OutboxEntry{}, err
	}
	if err := s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false); err != nil {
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
func (s *LocalStateDB) PeekOutboxHead(ctx context.Context, authorAgent, targetScope string) (OutboxEntry, error) {
	var e OutboxEntry
	var status string
	var createdTS, updatedTS, leaseTS int64
	err := s.db.QueryRowContext(ctx, `
SELECT seq, author_agent, target_scope, op_id, intent_digest, payload, status, attempt_gen, lease_until, reason, receipt_ref, created_at, updated_at
FROM _localstore_outbox
WHERE author_agent = ? AND target_scope = ? AND status IN ('PENDING', 'UNKNOWN')
ORDER BY seq ASC LIMIT 1`,
		authorAgent, targetScope,
	).Scan(&e.Seq, &e.AuthorAgent, &e.TargetScope, &e.OpID,
		&e.IntentDigest, &e.Payload, &status, &e.AttemptGen, &leaseTS, &e.Reason, &e.ReceiptRef, &createdTS, &updatedTS)
	if errors.Is(err, sql.ErrNoRows) {
		return OutboxEntry{}, ErrNotFound
	}
	if err != nil {
		return OutboxEntry{}, err
	}
	e.Status = OutboxStatus(status)
	e.LeaseUntil = time.Unix(0, leaseTS)
	e.CreatedAt = time.Unix(0, createdTS)
	e.UpdatedAt = time.Unix(0, updatedTS)
	if e.Status == OutboxUnknown {
		return e, ErrOutboxBlocked
	}
	return e, nil
}

// ClaimOutboxHead 使用默认 30s 排他租约原子领取队头 PENDING 条目（P1-08：租约未过期前禁止双领互踩）。
func (s *LocalStateDB) ClaimOutboxHead(ctx context.Context, authorAgent, targetScope string) (OutboxEntry, uint64, error) {
	return s.ClaimOutboxHeadWithLease(ctx, authorAgent, targetScope, defaultOutboxLeaseTTL)
}

// ClaimOutboxHeadWithLease 带显式租约时长原子领取队头 PENDING 条目；已有活跃租约时返 ErrRevisionConflict。
func (s *LocalStateDB) ClaimOutboxHeadWithLease(ctx context.Context, authorAgent, targetScope string, leaseTTL time.Duration) (OutboxEntry, uint64, error) {
	if leaseTTL <= 0 {
		leaseTTL = defaultOutboxLeaseTTL
	}
	capturedGen := s.controlGen.Load()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return OutboxEntry{}, 0, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return OutboxEntry{}, 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := s.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return OutboxEntry{}, 0, err
	}

	var e OutboxEntry
	var status string
	var createdTS, updatedTS, leaseTS int64
	err = tx.QueryRowContext(ctx, `
SELECT seq, author_agent, target_scope, op_id, intent_digest, payload, status, attempt_gen, lease_until, reason, receipt_ref, created_at, updated_at
FROM _localstore_outbox
WHERE author_agent = ? AND target_scope = ? AND status IN ('PENDING', 'UNKNOWN')
ORDER BY seq ASC LIMIT 1`,
		authorAgent, targetScope,
	).Scan(&e.Seq, &e.AuthorAgent, &e.TargetScope, &e.OpID,
		&e.IntentDigest, &e.Payload, &status, &e.AttemptGen, &leaseTS, &e.Reason, &e.ReceiptRef, &createdTS, &updatedTS)
	if errors.Is(err, sql.ErrNoRows) {
		return OutboxEntry{}, 0, ErrNotFound
	}
	if err != nil {
		return OutboxEntry{}, 0, err
	}
	e.Status = OutboxStatus(status)
	e.LeaseUntil = time.Unix(0, leaseTS)
	e.CreatedAt = time.Unix(0, createdTS)
	e.UpdatedAt = time.Unix(0, updatedTS)
	if e.Status == OutboxUnknown {
		return e, e.AttemptGen, ErrOutboxBlocked
	}

	now := time.Now()
	// P1-08：若当前队头已被其他发送者领取且排他租约尚未到期，严格拒绝二次领取防止双领互踩！
	if leaseTS > now.UnixNano() {
		return OutboxEntry{}, 0, fmt.Errorf("%w: outbox seq=%d already claimed until %s", ErrRevisionConflict, e.Seq, e.LeaseUntil.Format(time.RFC3339Nano))
	}

	var curStateGen, minOutboxGen, curRestoreEpoch uint64
	if err := tx.QueryRowContext(ctx,
		"SELECT state_generation, min_outbox_gen, restore_epoch FROM _localstore_meta WHERE id = 1",
	).Scan(&curStateGen, &minOutboxGen, &curRestoreEpoch); err != nil {
		return OutboxEntry{}, 0, err
	}

	nextGen := e.AttemptGen
	if minOutboxGen > nextGen {
		nextGen = minOutboxGen
	}
	nextGen++
	newLease := now.Add(leaseTTL)
	if _, err := tx.ExecContext(ctx,
		"UPDATE _localstore_outbox SET attempt_gen = ?, claimed_state_gen = ?, claimed_restore_epoch = ?, claimed_at = ?, lease_until = ?, updated_at = ? WHERE seq = ? AND status = 'PENDING'",
		nextGen, curStateGen, curRestoreEpoch, now.UnixNano(), newLease.UnixNano(), now.UnixNano(), e.Seq,
	); err != nil {
		return OutboxEntry{}, 0, err
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE _localstore_meta SET min_outbox_gen = MAX(min_outbox_gen, ?) WHERE id = 1", nextGen,
	); err != nil {
		return OutboxEntry{}, 0, err
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return OutboxEntry{}, 0, err
	}
	if err := s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false); err != nil {
		return OutboxEntry{}, 0, err
	}
	e.AttemptGen = nextGen
	e.ClaimedStateGen = curStateGen
	e.ClaimedRestoreEpoch = curRestoreEpoch
	e.LeaseUntil = newLease
	return e, nextGen, nil
}

// ClaimOutboxHeadToken 原子领取队头 PENDING 条目并返回绑定完整操作身份与恢复代的 OutboxClaimToken（P1-08）。
func (s *LocalStateDB) ClaimOutboxHeadToken(ctx context.Context, authorAgent, targetScope string, leaseTTL time.Duration) (OutboxEntry, OutboxClaimToken, error) {
	e, gen, err := s.ClaimOutboxHeadWithLease(ctx, authorAgent, targetScope, leaseTTL)
	if err != nil {
		return OutboxEntry{}, OutboxClaimToken{}, err
	}
	tok := OutboxClaimToken{
		Seq:             e.Seq,
		StateGeneration: e.ClaimedStateGen,
		RestoreEpoch:    e.ClaimedRestoreEpoch,
		AuthorAgent:     e.AuthorAgent,
		TargetScope:     e.TargetScope,
		OpID:            e.OpID,
		IntentDigest:    bytes.Clone(e.IntentDigest),
		AttemptGen:      gen,
	}
	return e, tok, nil
}

func (s *LocalStateDB) MarkOutboxAccepted(ctx context.Context, seq int64, receiptRef string) error {
	return s.updateOutboxStatus(ctx, seq, 0, false, nil, OutboxAccepted, "", receiptRef)
}

func (s *LocalStateDB) MarkOutboxRejected(ctx context.Context, seq int64, reason string) error {
	return s.updateOutboxStatus(ctx, seq, 0, false, nil, OutboxRejected, reason, "")
}

func (s *LocalStateDB) MarkOutboxUnknown(ctx context.Context, seq int64, reason string) error {
	return s.updateOutboxStatus(ctx, seq, 0, false, nil, OutboxUnknown, reason, "")
}

func (s *LocalStateDB) MarkOutboxAcceptedGen(ctx context.Context, seq int64, expectedGen uint64, receiptRef string) error {
	return s.updateOutboxStatus(ctx, seq, expectedGen, true, nil, OutboxAccepted, "", receiptRef)
}

func (s *LocalStateDB) MarkOutboxRejectedGen(ctx context.Context, seq int64, expectedGen uint64, reason string) error {
	return s.updateOutboxStatus(ctx, seq, expectedGen, true, nil, OutboxRejected, reason, "")
}

func (s *LocalStateDB) MarkOutboxUnknownGen(ctx context.Context, seq int64, expectedGen uint64, reason string) error {
	return s.updateOutboxStatus(ctx, seq, expectedGen, true, nil, OutboxUnknown, reason, "")
}

func (s *LocalStateDB) MarkOutboxAcceptedToken(ctx context.Context, tok OutboxClaimToken, receiptRef string) error {
	return s.updateOutboxStatus(ctx, tok.Seq, tok.AttemptGen, true, &tok, OutboxAccepted, "", receiptRef)
}

func (s *LocalStateDB) MarkOutboxRejectedToken(ctx context.Context, tok OutboxClaimToken, reason string) error {
	return s.updateOutboxStatus(ctx, tok.Seq, tok.AttemptGen, true, &tok, OutboxRejected, reason, "")
}

func (s *LocalStateDB) MarkOutboxUnknownToken(ctx context.Context, tok OutboxClaimToken, reason string) error {
	return s.updateOutboxStatus(ctx, tok.Seq, tok.AttemptGen, true, &tok, OutboxUnknown, reason, "")
}

func (s *LocalStateDB) ListOutbox(ctx context.Context, authorAgent, targetScope string) ([]OutboxEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT seq, author_agent, target_scope, op_id, intent_digest, payload, status, attempt_gen, lease_until, reason, receipt_ref, created_at, updated_at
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
		var createdTS, updatedTS, leaseTS int64
		if err := rows.Scan(&e.Seq, &e.AuthorAgent, &e.TargetScope, &e.OpID,
			&e.IntentDigest, &e.Payload, &status, &e.AttemptGen, &leaseTS, &e.Reason, &e.ReceiptRef, &createdTS, &updatedTS); err != nil {
			return nil, err
		}
		e.Status = OutboxStatus(status)
		e.LeaseUntil = time.Unix(0, leaseTS)
		e.CreatedAt = time.Unix(0, createdTS)
		e.UpdatedAt = time.Unix(0, updatedTS)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *LocalStateDB) updateOutboxStatus(ctx context.Context, seq int64, expectedGen uint64, checkGen bool, tok *OutboxClaimToken, next OutboxStatus, reason, receiptRef string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var curStatus, curAuthor, curScope, curOpID string
	var curDigest []byte
	var curGen, curClaimedStateGen, curClaimedRestoreEpoch uint64
	if err := tx.QueryRowContext(ctx,
		"SELECT status, author_agent, target_scope, op_id, intent_digest, attempt_gen, claimed_state_gen, claimed_restore_epoch FROM _localstore_outbox WHERE seq = ?", seq,
	).Scan(&curStatus, &curAuthor, &curScope, &curOpID, &curDigest, &curGen, &curClaimedStateGen, &curClaimedRestoreEpoch); errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}

	var curMetaRestoreEpoch uint64
	var curRecPending int
	if err := tx.QueryRowContext(ctx, "SELECT restore_epoch, recovery_pending FROM _localstore_meta WHERE id = 1").Scan(&curMetaRestoreEpoch, &curRecPending); err != nil {
		return err
	}
	// P1-08 根治：恢复待对账期间（recovery_pending=true）严禁任何旧 token 或旧 attempt_gen 将备份中历史 Outbox 推进为 ACCEPTED/REJECTED！
	if s.recoveryPending.Load() || curRecPending != 0 {
		return fmt.Errorf("%w: cannot mutate outbox seq=%d while recovery_pending=true", ErrAdmissionClosed, seq)
	}

	cur := OutboxStatus(curStatus)
	if cur == OutboxAccepted || cur == OutboxRejected {
		return fmt.Errorf("%w: outbox seq=%d already terminal=%s, cannot transition to %s", ErrRevisionConflict, seq, cur, next)
	}
	if cur == OutboxUnknown && next == OutboxUnknown {
		return nil
	}
	// P1-08 根治：凡已领取过（attempt_gen > 0）的条目，禁止旧无代次确认接口绕过租约代次抢占终态！
	if !checkGen && curGen > 0 {
		return fmt.Errorf("%w: outbox seq=%d has active attempt_gen=%d; must use *Gen/*Token method with matching attempt_gen", ErrRevisionConflict, seq, curGen)
	}
	if checkGen && curGen != expectedGen {
		return fmt.Errorf("%w: outbox seq=%d attempt_gen=%d expected=%d", ErrRevisionConflict, seq, curGen, expectedGen)
	}
	if tok != nil {
		// P1-08：恢复对账后 restore_epoch 已递增并废弃旧租约，历史旧 Token 绝不可污染恢复后的 UNKNOWN/PENDING！
		if curClaimedRestoreEpoch != curMetaRestoreEpoch || tok.RestoreEpoch != curMetaRestoreEpoch {
			return fmt.Errorf("%w: outbox claim token restore_epoch stale (tok=%d row=%d db=%d)", ErrRevisionConflict, tok.RestoreEpoch, curClaimedRestoreEpoch, curMetaRestoreEpoch)
		}
		if tok.AuthorAgent != curAuthor ||
			tok.TargetScope != curScope ||
			tok.OpID != curOpID ||
			!bytes.Equal(tok.IntentDigest, curDigest) ||
			(curClaimedStateGen > 0 && tok.StateGeneration != curClaimedStateGen) {
			return fmt.Errorf("%w: outbox claim token identity mismatch for seq=%d", ErrRevisionConflict, seq)
		}
	}

	if _, err := tx.ExecContext(ctx,
		"UPDATE _localstore_outbox SET status = ?, lease_until = 0, reason = ?, receipt_ref = ?, updated_at = ? WHERE seq = ?",
		string(next), reason, receiptRef, time.Now().UnixNano(), seq,
	); err != nil {
		return err
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return err
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, true, false)
}

// ---- 单调运行态持久化 ----

func (s *LocalStateDB) NextMonotonic(ctx context.Context, namespace, key string) (uint64, error) {
	capturedGen := s.controlGen.Load()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return 0, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := s.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return 0, err
	}

	var cur uint64
	err = tx.QueryRowContext(ctx,
		"SELECT value FROM _localstore_monotonic WHERE namespace = ? AND key = ?",
		namespace, key,
	).Scan(&cur)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	next := cur + 1
	if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_monotonic (namespace, key, value, updated_at) VALUES (?, ?, ?, ?)
ON CONFLICT(namespace, key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		namespace, key, next, time.Now().UnixNano(),
	); err != nil {
		return 0, err
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false); err != nil {
		return 0, err
	}
	return next, nil
}

func (s *LocalStateDB) AdvanceMonotonic(ctx context.Context, namespace, key string, target uint64, payload []byte) error {
	capturedGen := s.controlGen.Load()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkAdmissionAndControlGenLocked(capturedGen); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := s.checkAdmissionAndControlGenInTx(ctx, tx, capturedGen); err != nil {
		return err
	}

	var cur uint64
	err = tx.QueryRowContext(ctx,
		"SELECT value FROM _localstore_monotonic WHERE namespace = ? AND key = ?",
		namespace, key,
	).Scan(&cur)
	if err == nil && target <= cur {
		return fmt.Errorf("%w: %s/%s current=%d target=%d", ErrMonotonicRegression, namespace, key, cur, target)
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_monotonic (namespace, key, value, payload, updated_at) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(namespace, key) DO UPDATE SET value = excluded.value, payload = excluded.payload, updated_at = excluded.updated_at`,
		namespace, key, target, payload, time.Now().UnixNano(),
	); err != nil {
		return err
	}
	anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
	if err != nil {
		return err
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, false, false)
}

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
