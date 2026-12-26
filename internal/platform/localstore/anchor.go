package localstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// currentScopeCoverageVersion 标识具备“可信连续活库认证（防旧版局部恢复误置完整位）”的外锚版本（P0-02）。
// 任何低于此版本的历史外锚（v5/v6/v7/v8/v9 均为 0）即使带有旧版 ScopeCoverageComplete=true，仍须核验恢复痕迹。
const currentScopeCoverageVersion uint32 = 2

// RecoveryStopRecord 记录恢复期间触发的逐作用域紧急 STOP（持久化于外锚，防恢复中断重铺旧备丢失，P0-01）。
type RecoveryStopRecord struct {
	StopEpoch uint64 `json:"stop_epoch"`
	Reason    string `json:"reason,omitempty"`
}

// AnchorScopeStopState 记录外锚中逐作用域的有效停锁与解停状态（按单调 CommitSeq 定序，消除同代不同备份对账分歧，P0-02）。
type AnchorScopeStopState struct {
	StopEpoch        uint64 `json:"stop_epoch"`
	DesiredState     string `json:"desired_state"` // "stopped" 或 "running"
	UpdatedCommitSeq uint64 `json:"updated_commit_seq,omitempty"`
}

// AnchorState 为外部锚定的多维单调状态水位，用于捕获旧备份回滚、同代旧快照复活、双副本分叉与未完成恢复态。
type AnchorState struct {
	DBInstanceID          string                        `json:"db_instance_id,omitempty"`
	ParentCommitSeq       uint64                        `json:"parent_commit_seq,omitempty"`
	StateGeneration       uint64                        `json:"state_generation"`
	CommitSeq             uint64                        `json:"commit_seq"`
	MinStopEpoch          uint64                        `json:"min_stop_epoch"`
	RecoveryBaseStopEpoch uint64                        `json:"recovery_base_stop_epoch,omitempty"`
	MinAuthEpoch          uint64                        `json:"min_auth_epoch"`
	MinControlGrantRev    uint64                        `json:"min_control_grant_rev"`
	MinKVRev              uint64                        `json:"min_kv_rev,omitempty"`
	MinOutboxAttemptGen   uint64                        `json:"min_outbox_attempt_gen,omitempty"`
	AdmissionClosed       bool                          `json:"admission_closed,omitempty"`
	RecoveryPending       bool                          `json:"recovery_pending"`
	RecoveryStops         map[string]RecoveryStopRecord `json:"recovery_stops,omitempty"`
	// ScopeStopFloors 持久化逐作用域可信停止下限（所有正常与恢复期 STOP 单调落盘，根治 P0-02）。
	ScopeStopFloors map[string]uint64 `json:"scope_stop_floors,omitempty"`
	// ScopeStopStates 持久化逐作用域有效停锁与显式 ClearStop 解停版本，消除同代不同备份对账分歧（P0-02）。
	ScopeStopStates map[string]AnchorScopeStopState `json:"scope_stop_states,omitempty"`
	// ScopeCoverageComplete 显式标识 ScopeStopFloors 已完整覆盖全部历史作用域（仅新库初始化或可信活库全量迁移置 true；
	// 对旧版外锚追加无关 STOP 或单域对账绝不翻 true，P0-02）。
	ScopeCoverageComplete bool `json:"scope_coverage_complete,omitempty"`
	// ScopeStatesComplete 显式标识 ScopeStopStates 已完整覆盖全部历史作用域有效停锁/解停态（仅新库初始化或可信活库全量迁移置 true，P0-02）。
	ScopeStatesComplete bool `json:"scope_states_complete,omitempty"`
	// ScopeCoverageVersion 为显式版本化完整迁移背书（当前可信认证版为 2；v5–v9 旧锚均为 0，防止链式升级误继承旧版虚假完整位，P0-02）。
	ScopeCoverageVersion uint32 `json:"scope_coverage_version,omitempty"`
	// LegacyMigrationIncomplete 标识该外锚曾以未完成逐域覆盖/状态迁移的旧版格式进入备份恢复链路（P0-02）；
	// 一旦置 true，普通重开、局部对账与无关 STOP 均严禁清除该标记或将 ScopeCoverageComplete/ScopeStatesComplete 翻真！
	LegacyMigrationIncomplete bool `json:"legacy_migration_incomplete,omitempty"`
}

// Clone 深拷贝 AnchorState（包含 RecoveryStops、ScopeStopFloors 与 ScopeStopStates 映射）。
func (a AnchorState) Clone() AnchorState {
	out := a
	if len(a.RecoveryStops) > 0 {
		out.RecoveryStops = make(map[string]RecoveryStopRecord, len(a.RecoveryStops))
		for k, v := range a.RecoveryStops {
			out.RecoveryStops[k] = v
		}
	}
	if len(a.ScopeStopFloors) > 0 {
		out.ScopeStopFloors = make(map[string]uint64, len(a.ScopeStopFloors))
		for k, v := range a.ScopeStopFloors {
			out.ScopeStopFloors[k] = v
		}
	}
	if len(a.ScopeStopStates) > 0 {
		out.ScopeStopStates = make(map[string]AnchorScopeStopState, len(a.ScopeStopStates))
		for k, v := range a.ScopeStopStates {
			out.ScopeStopStates[k] = v
		}
	}
	return out
}

func mergeAnchorScopeStopState(prev, next AnchorScopeStopState) AnchorScopeStopState {
	if next.StopEpoch > prev.StopEpoch {
		return next
	}
	if next.StopEpoch < prev.StopEpoch {
		return prev
	}
	// 同 StopEpoch：按单调 UpdatedCommitSeq 取最新权威提交状态；若同序冲突则默认失败关闭（stopped）。
	if next.UpdatedCommitSeq > prev.UpdatedCommitSeq {
		return next
	}
	if next.UpdatedCommitSeq < prev.UpdatedCommitSeq {
		return prev
	}
	out := prev
	if prev.DesiredState == "stopped" || next.DesiredState == "stopped" {
		out.DesiredState = "stopped"
	}
	return out
}

// MergeMax 按各数值维度、逐作用域停止下限/状态表与恢复期 STOP 表取最大值，默认保留恢复标志。
func (a AnchorState) MergeMax(other AnchorState) AnchorState {
	out := a.Clone()
	if out.DBInstanceID == "" && other.DBInstanceID != "" {
		out.DBInstanceID = other.DBInstanceID
	}
	if other.StateGeneration > out.StateGeneration {
		out.StateGeneration = other.StateGeneration
	}
	if other.CommitSeq > out.CommitSeq {
		out.CommitSeq = other.CommitSeq
	}
	if other.MinStopEpoch > out.MinStopEpoch {
		out.MinStopEpoch = other.MinStopEpoch
	}
	if other.RecoveryBaseStopEpoch > out.RecoveryBaseStopEpoch {
		out.RecoveryBaseStopEpoch = other.RecoveryBaseStopEpoch
	}
	if other.MinAuthEpoch > out.MinAuthEpoch {
		out.MinAuthEpoch = other.MinAuthEpoch
	}
	if other.MinControlGrantRev > out.MinControlGrantRev {
		out.MinControlGrantRev = other.MinControlGrantRev
	}
	if other.MinKVRev > out.MinKVRev {
		out.MinKVRev = other.MinKVRev
	}
	if other.MinOutboxAttemptGen > out.MinOutboxAttemptGen {
		out.MinOutboxAttemptGen = other.MinOutboxAttemptGen
	}
	out.AdmissionClosed = a.AdmissionClosed || other.AdmissionClosed
	out.RecoveryPending = a.RecoveryPending || other.RecoveryPending
	out.LegacyMigrationIncomplete = a.LegacyMigrationIncomplete || other.LegacyMigrationIncomplete
	if out.LegacyMigrationIncomplete {
		out.ScopeCoverageComplete = false
		out.ScopeStatesComplete = false
		out.ScopeCoverageVersion = 0
	} else {
		out.ScopeCoverageComplete = a.ScopeCoverageComplete || other.ScopeCoverageComplete
		out.ScopeStatesComplete = a.ScopeStatesComplete || other.ScopeStatesComplete
		if other.ScopeCoverageVersion > out.ScopeCoverageVersion {
			out.ScopeCoverageVersion = other.ScopeCoverageVersion
		}
	}
	if len(other.RecoveryStops) > 0 {
		if out.RecoveryStops == nil {
			out.RecoveryStops = make(map[string]RecoveryStopRecord, len(other.RecoveryStops))
		}
		for scope, rec := range other.RecoveryStops {
			prev, ok := out.RecoveryStops[scope]
			if !ok || rec.StopEpoch >= prev.StopEpoch {
				out.RecoveryStops[scope] = rec
			}
		}
	}
	if len(other.ScopeStopFloors) > 0 {
		if out.ScopeStopFloors == nil {
			out.ScopeStopFloors = make(map[string]uint64, len(other.ScopeStopFloors))
		}
		for scope, ep := range other.ScopeStopFloors {
			if ep > out.ScopeStopFloors[scope] {
				out.ScopeStopFloors[scope] = ep
			}
		}
	}
	if len(other.ScopeStopStates) > 0 {
		if out.ScopeStopStates == nil {
			out.ScopeStopStates = make(map[string]AnchorScopeStopState, len(other.ScopeStopStates))
		}
		for scope, st := range other.ScopeStopStates {
			prev, ok := out.ScopeStopStates[scope]
			if !ok {
				out.ScopeStopStates[scope] = st
			} else {
				out.ScopeStopStates[scope] = mergeAnchorScopeStopState(prev, st)
			}
			if st.StopEpoch > out.ScopeStopFloors[scope] {
				if out.ScopeStopFloors == nil {
					out.ScopeStopFloors = make(map[string]uint64)
				}
				out.ScopeStopFloors[scope] = st.StopEpoch
			}
		}
	}
	return out
}

// RegressesFrom 检查 a 是否在任一数值维度或逐作用域停止下限上低于 cur。
func (a AnchorState) RegressesFrom(cur AnchorState) bool {
	if a.StateGeneration < cur.StateGeneration ||
		a.CommitSeq < cur.CommitSeq ||
		a.MinStopEpoch < cur.MinStopEpoch ||
		a.MinAuthEpoch < cur.MinAuthEpoch ||
		a.MinControlGrantRev < cur.MinControlGrantRev ||
		a.MinKVRev < cur.MinKVRev ||
		a.MinOutboxAttemptGen < cur.MinOutboxAttemptGen {
		return true
	}
	for scope, ep := range cur.ScopeStopFloors {
		if a.ScopeStopFloors[scope] < ep {
			return true
		}
	}
	return false
}

// EqualWatermarks 比较除 ParentCommitSeq 以外的持久化水位字段是否一致。
func (a AnchorState) EqualWatermarks(b AnchorState) bool {
	if a.DBInstanceID != b.DBInstanceID ||
		a.StateGeneration != b.StateGeneration ||
		a.CommitSeq != b.CommitSeq ||
		a.MinStopEpoch != b.MinStopEpoch ||
		a.RecoveryBaseStopEpoch != b.RecoveryBaseStopEpoch ||
		a.MinAuthEpoch != b.MinAuthEpoch ||
		a.MinControlGrantRev != b.MinControlGrantRev ||
		a.MinKVRev != b.MinKVRev ||
		a.MinOutboxAttemptGen != b.MinOutboxAttemptGen ||
		a.AdmissionClosed != b.AdmissionClosed ||
		a.RecoveryPending != b.RecoveryPending ||
		a.ScopeCoverageComplete != b.ScopeCoverageComplete ||
		a.ScopeStatesComplete != b.ScopeStatesComplete ||
		a.ScopeCoverageVersion != b.ScopeCoverageVersion ||
		a.LegacyMigrationIncomplete != b.LegacyMigrationIncomplete ||
		len(a.RecoveryStops) != len(b.RecoveryStops) ||
		len(a.ScopeStopFloors) != len(b.ScopeStopFloors) ||
		len(a.ScopeStopStates) != len(b.ScopeStopStates) {
		return false
	}
	for k, v := range a.RecoveryStops {
		if b.RecoveryStops[k] != v {
			return false
		}
	}
	for k, v := range a.ScopeStopFloors {
		if b.ScopeStopFloors[k] != v {
			return false
		}
	}
	for k, v := range a.ScopeStopStates {
		if b.ScopeStopStates[k] != v {
			return false
		}
	}
	return true
}

// GenerationAnchor 抽象外部外锚存储（宿主机外锚文件或 Hub 侧登记记录）。
type GenerationAnchor interface {
	Load(ctx context.Context) (AnchorState, bool, error)
	Save(ctx context.Context, state AnchorState) error
}

// ExclusiveOwnerAnchor 是可选的单一活跃写者独占锁扩展（FileAnchor 默认实现），
// 在 OpenLocalState 期间获取并持有至 Close()，从根源阻断同外锚双副本或双 Standalone 并发执行（P0-03/P0-05）。
type ExclusiveOwnerAnchor interface {
	AcquireOwner() (release func() error, err error)
}

// 全局按规范物理路径索引的进程内锁表（数据读写锁 + 活跃写者独占占用表）。
var (
	anchorPathLocksMu sync.Mutex
	anchorPathLocks   = make(map[string]*sync.Mutex)
	anchorActiveOwner = make(map[string]bool)
)

func getAnchorPathLock(cleanPath string) *sync.Mutex {
	anchorPathLocksMu.Lock()
	defer anchorPathLocksMu.Unlock()
	m, ok := anchorPathLocks[cleanPath]
	if !ok {
		m = &sync.Mutex{}
		anchorPathLocks[cleanPath] = m
	}
	return m
}

// FileAnchor 基于独立外锚文件的跨句柄/跨进程原子单调持久实现（OS 文件锁 + 单一写者独占锁 + 禁软链别名 + temp + fsync + rename + dir fsync）。
type FileAnchor struct {
	path string
}

// NewFileAnchor 创建独立路径的外锚存储，严禁与 local-state.db 共用同一文件。
func NewFileAnchor(path string) *FileAnchor {
	abs, err := filepath.Abs(path)
	if err == nil {
		path = abs
	}
	return &FileAnchor{path: filepath.Clean(path)}
}

// resolveCanonicalPath 规范化父目录真实物理路径并严格拒绝末级外锚文件及锁文件为符号链接（根治 P0-03 软链接别名绕过）！
func (a *FileAnchor) resolveCanonicalPath(createParent bool) (string, error) {
	abs, err := filepath.Abs(a.path)
	if err != nil {
		return "", err
	}
	clean := filepath.Clean(abs)
	dir := filepath.Dir(clean)
	base := filepath.Base(clean)

	if createParent {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", err
		}
	}
	realDir := dir
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		realDir = resolved
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	canonical := filepath.Join(realDir, base)
	// P0-03 根治：严禁末级外锚文件、.lock 或 .owner.lock 为符号链接、非普通文件或存在硬链接别名（Nlink > 1）！
	for _, p := range []string{canonical, canonical + ".lock", canonical + ".owner.lock"} {
		if _, err := verifyAnchorPathSingleLink(p); err != nil {
			return "", err
		}
	}
	return canonical, nil
}

// AcquireOwner 获取同进程+跨进程双重独占活跃写者锁（<canonical>.owner.lock），持有至 LocalStateDB.Close()（P0-03/P0-05）。
func (a *FileAnchor) AcquireOwner() (func() error, error) {
	canonical, err := a.resolveCanonicalPath(true)
	if err != nil {
		return nil, err
	}

	anchorPathLocksMu.Lock()
	if anchorActiveOwner[canonical] {
		anchorPathLocksMu.Unlock()
		return nil, fmt.Errorf("%w: anchor %s is already owned by another active writer in this process", ErrRecoveryRequired, canonical)
	}
	anchorActiveOwner[canonical] = true
	anchorPathLocksMu.Unlock()

	releaseInProc := func() {
		anchorPathLocksMu.Lock()
		delete(anchorActiveOwner, canonical)
		anchorPathLocksMu.Unlock()
	}

	f, err := os.OpenFile(canonical+".owner.lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		releaseInProc()
		return nil, err
	}
	if err := tryLockAnchorOwnerFile(f); err != nil {
		_ = f.Close()
		releaseInProc()
		return nil, fmt.Errorf("%w: anchor %s is already owned by another active process: %v", ErrRecoveryRequired, canonical, err)
	}
	// 持锁后再次核验锁文件身份及末级外锚文件单链接完整性（防软/硬链接别名与换文件竞态）。
	if err := verifyOpenFileMatchesPath(f, canonical+".owner.lock"); err != nil {
		_ = unlockAnchorOwnerFile(f)
		_ = f.Close()
		releaseInProc()
		return nil, err
	}
	if _, verr := a.resolveCanonicalPath(false); verr != nil {
		_ = unlockAnchorOwnerFile(f)
		_ = f.Close()
		releaseInProc()
		return nil, verr
	}

	var once sync.Once
	return func() error {
		var closeErr error
		once.Do(func() {
			_ = unlockAnchorOwnerFile(f)
			closeErr = f.Close()
			releaseInProc()
		})
		return closeErr
	}, nil
}

func (a *FileAnchor) withFileLock(fn func(canonical string) error) error {
	canonical, err := a.resolveCanonicalPath(true)
	if err != nil {
		return err
	}
	pathMu := getAnchorPathLock(canonical)
	pathMu.Lock()
	defer pathMu.Unlock()

	lockFile, err := os.OpenFile(canonical+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lockFile.Close()

	if err := lockAnchorFile(lockFile); err != nil {
		return err
	}
	defer func() { _ = unlockAnchorFile(lockFile) }()

	// 持锁后再次确认锁文件身份及末级路径无软/硬链接别名。
	if err := verifyOpenFileMatchesPath(lockFile, canonical+".lock"); err != nil {
		return err
	}
	if _, verr := a.resolveCanonicalPath(false); verr != nil {
		return verr
	}
	return fn(canonical)
}

func (a *FileAnchor) Load(_ context.Context) (AnchorState, bool, error) {
	var st AnchorState
	var ok bool
	err := a.withFileLock(func(canonical string) error {
		var lerr error
		st, ok, lerr = loadUnlockedAt(canonical)
		return lerr
	})
	return st, ok, err
}

func loadUnlockedAt(canonical string) (AnchorState, bool, error) {
	data, err := os.ReadFile(canonical)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return AnchorState{}, false, nil
		}
		return AnchorState{}, false, err
	}
	var st AnchorState
	if err := json.Unmarshal(data, &st); err != nil {
		return AnchorState{}, false, err
	}
	return st, true, nil
}

// Save 在跨句柄/跨进程排他锁内严格校验单调不回退、DBInstanceID + ParentCommitSeq 连续性（防双副本分叉，P0-03）
// 及受版本保护的恢复态清除条件（R3-P1-01），随后执行 temp + fsync + rename + dir fsync。
func (a *FileAnchor) Save(_ context.Context, state AnchorState) error {
	return a.withFileLock(func(canonical string) error {
		preID, err := verifyAnchorPathSingleLink(canonical)
		if err != nil {
			return err
		}
		toSave := state.Clone()
		if cur, ok, err := loadUnlockedAt(canonical); err != nil {
			return err
		} else if ok {
			// 自动单调保留既有完整性与旧锚未完成迁移标记（绝不静默丢弃，也绝不替经旧备恢复的链路伪造 true，P0-02）。
			if cur.LegacyMigrationIncomplete {
				toSave.LegacyMigrationIncomplete = true
			}
			if toSave.LegacyMigrationIncomplete {
				toSave.ScopeCoverageComplete = false
				toSave.ScopeStatesComplete = false
				toSave.ScopeCoverageVersion = 0
			} else {
				if cur.ScopeCoverageComplete {
					toSave.ScopeCoverageComplete = true
				}
				if cur.ScopeStatesComplete {
					toSave.ScopeStatesComplete = true
				}
				if cur.ScopeCoverageVersion > toSave.ScopeCoverageVersion {
					toSave.ScopeCoverageVersion = cur.ScopeCoverageVersion
				}
			}
			// 自动保留并单调合并外锚已有的 ScopeStopFloors 与 ScopeStopStates（绝不静默丢失逐作用域状态，P0-02）。
			if len(cur.ScopeStopFloors) > 0 {
				if toSave.ScopeStopFloors == nil {
					toSave.ScopeStopFloors = make(map[string]uint64, len(cur.ScopeStopFloors))
				}
				for scope, ep := range cur.ScopeStopFloors {
					if ep > toSave.ScopeStopFloors[scope] {
						toSave.ScopeStopFloors[scope] = ep
					}
				}
			}
			if len(cur.ScopeStopStates) > 0 {
				if toSave.ScopeStopStates == nil {
					toSave.ScopeStopStates = make(map[string]AnchorScopeStopState, len(cur.ScopeStopStates))
				}
				for scope, st := range cur.ScopeStopStates {
					if existing, exists := toSave.ScopeStopStates[scope]; !exists {
						toSave.ScopeStopStates[scope] = st
					} else {
						toSave.ScopeStopStates[scope] = mergeAnchorScopeStopState(st, existing)
					}
				}
			}
			if toSave.RegressesFrom(cur) {
				return fmt.Errorf("%w: anchor regression rejected cur=%+v next=%+v", ErrMonotonicRegression, cur, toSave)
			}
			if toSave.ParentCommitSeq > 0 {
				if cur.CommitSeq != toSave.ParentCommitSeq {
					return fmt.Errorf("%w: anchor fork detected cur_commit=%d != expected_parent=%d",
						ErrRecoveryRequired, cur.CommitSeq, toSave.ParentCommitSeq)
				}
				if cur.DBInstanceID != "" && toSave.DBInstanceID != "" && cur.DBInstanceID != toSave.DBInstanceID {
					return fmt.Errorf("%w: anchor db_instance_id mismatch cur=%s next=%s",
						ErrRecoveryRequired, cur.DBInstanceID, toSave.DBInstanceID)
				}
			}
			if cur.RecoveryPending && !toSave.RecoveryPending {
				if toSave.StateGeneration <= cur.StateGeneration ||
					toSave.CommitSeq <= cur.CommitSeq ||
					toSave.MinControlGrantRev <= cur.MinControlGrantRev {
					return fmt.Errorf("%w: cannot clear anchor recovery_pending without strictly advancing state_generation, commit_seq, and min_control_grant_rev (cur=%+v next=%+v)",
						ErrRecoveryRequired, cur, toSave)
				}
			}
			if toSave.RecoveryPending && len(cur.RecoveryStops) > 0 {
				if toSave.RecoveryStops == nil {
					toSave.RecoveryStops = make(map[string]RecoveryStopRecord, len(cur.RecoveryStops))
				}
				for scope, rec := range cur.RecoveryStops {
					if prev, exists := toSave.RecoveryStops[scope]; !exists || rec.StopEpoch > prev.StopEpoch {
						toSave.RecoveryStops[scope] = rec
					}
				}
			}
		}
		toSave.ParentCommitSeq = 0

		dir := filepath.Dir(canonical)
		data, err := json.Marshal(toSave)
		if err != nil {
			return err
		}

		f, err := os.CreateTemp(dir, filepath.Base(canonical)+".tmp.*")
		if err != nil {
			return err
		}
		tmpPath := f.Name()
		if err := f.Chmod(0o600); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		if err := f.Close(); err != nil {
			_ = os.Remove(tmpPath)
			return err
		}
		// P0-03：原子替换前再次强验目标锚文件单链接（Nlink == 1）且 Dev/Ino 未在落盘间隙被外部硬链或掉包！
		postID, verr := verifyAnchorPathSingleLink(canonical)
		if verr != nil {
			_ = os.Remove(tmpPath)
			return verr
		}
		if preID.exists && (!postID.exists || preID.dev != postID.dev || preID.ino != postID.ino) {
			_ = os.Remove(tmpPath)
			return fmt.Errorf("%w: external anchor %q changed identity before atomic rename", ErrRecoveryRequired, canonical)
		}
		if err := os.Rename(tmpPath, canonical); err != nil {
			_ = os.Remove(tmpPath)
			return err
		}
		return syncDir(dir)
	})
}
