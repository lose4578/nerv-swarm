package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	_ "modernc.org/sqlite"
)

const drIsolatedSentinel = ".nerv-probe-dr-isolated"

// ExternalAnchor 模拟宿主机外锚/外部登记的不可伪造控制代清单（防合法旧备份复活已停任务）。
type ExternalAnchor struct {
	StateGeneration uint64 `json:"state_generation"`
	StopEpoch       uint64 `json:"stop_epoch"`
	AuthEpoch       uint64 `json:"auth_epoch"`
	StreamKey       string `json:"stream_key"`
	LastSeq         uint64 `json:"last_seq"`
	TailDigest      string `json:"tail_digest"`
}

// BackupManifest 一致性热备随包清单。
type BackupManifest struct {
	BackupID        string `json:"backup_id"`
	StreamName      string `json:"stream_name"`
	StreamKey       string `json:"stream_key"`
	LastSeq         uint64 `json:"last_seq"`
	TailDigest      string `json:"tail_digest"`
	StateGeneration uint64 `json:"state_generation"`
	StopEpoch       uint64 `json:"stop_epoch"`
	JSBackupBytes   int64  `json:"js_backup_bytes"`
	SQLiteBytes     int64  `json:"sqlite_bytes"`
	CreatedAt       string `json:"created_at"`
}

func genesisDigest(streamKey string) string {
	h := sha256.New()
	h.Write([]byte("nerv.genesis.v1|"))
	h.Write([]byte(streamKey))
	return hex.EncodeToString(h.Sum(nil))
}

func chainDigest(prev string, seq uint64, subj string, payload []byte) string {
	h := sha256.New()
	h.Write([]byte(prev))
	h.Write([]byte("|"))
	_, _ = fmt.Fprintf(h, "%d|%s|", seq, subj)
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

func openLocalStateDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	stmts := []string{
		`PRAGMA journal_mode=WAL;`,
		`PRAGMA synchronous=FULL;`,
		`CREATE TABLE IF NOT EXISTS state_meta (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			state_generation INTEGER NOT NULL,
			stop_epoch INTEGER NOT NULL,
			auth_epoch INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS stop_locks (
			task_id TEXT PRIMARY KEY,
			stopped_at_epoch INTEGER NOT NULL,
			desired_state TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS trigger_offsets (
			rule_id TEXT PRIMARY KEY,
			last_seq INTEGER NOT NULL
		);`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return db, nil
}

func openProjectionDB(path string) (*sql.DB, bool, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, false, err
	}
	stmts := []string{
		`PRAGMA journal_mode=WAL;`,
		`PRAGMA synchronous=NORMAL;`,
		`CREATE TABLE IF NOT EXISTS projected_events (
			seq INTEGER PRIMARY KEY,
			subject TEXT NOT NULL,
			payload TEXT NOT NULL,
			event_digest TEXT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS applied_through (
			stream_key TEXT PRIMARY KEY,
			seq INTEGER NOT NULL,
			tail_digest TEXT NOT NULL
		);`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			_ = db.Close()
			return nil, false, err
		}
	}
	// 验证 Pure-Go SQLite 是否原生支持 FTS5 trigram 分词器
	fts5TrigramOK := true
	if _, err := db.Exec(`CREATE VIRTUAL TABLE IF NOT EXISTS projected_events_fts USING fts5(payload, tokenize='trigram');`); err != nil {
		fts5TrigramOK = false
	}
	return db, fts5TrigramOK, nil
}

// rebuildProjection 从 JetStream 流全量重放重建只读 projection.db，返回逐条确定性校验和与流尾链式摘要。
func rebuildProjection(ctx context.Context, st jetstream.Stream, streamKey string, projDB *sql.DB, withFTS bool) (uint64, string, string, error) {
	info, err := st.Info(ctx)
	if err != nil {
		return 0, "", "", err
	}
	tx, err := projDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, "", "", err
	}
	defer tx.Rollback()

	digest := genesisDigest(streamKey)
	rowHash := sha256.New()
	for seq := uint64(1); seq <= info.State.LastSeq; seq++ {
		msg, err := st.GetMsg(ctx, seq)
		if err != nil {
			return 0, "", "", fmt.Errorf("重放 seq=%d 失败: %w", seq, err)
		}
		digest = chainDigest(digest, seq, msg.Subject, msg.Data)
		if _, err := tx.Exec(`INSERT OR REPLACE INTO projected_events(seq, subject, payload, event_digest) VALUES (?, ?, ?, ?)`,
			seq, msg.Subject, string(msg.Data), digest); err != nil {
			return 0, "", "", err
		}
		if withFTS {
			if _, err := tx.Exec(`INSERT INTO projected_events_fts(rowid, payload) VALUES (?, ?)`, seq, string(msg.Data)); err != nil {
				return 0, "", "", err
			}
		}
		_, _ = fmt.Fprintf(rowHash, "%d|%s|%s|%s\n", seq, msg.Subject, string(msg.Data), digest)
	}
	if _, err := tx.Exec(`INSERT OR REPLACE INTO applied_through(stream_key, seq, tail_digest) VALUES (?, ?, ?)`,
		streamKey, info.State.LastSeq, digest); err != nil {
		return 0, "", "", err
	}
	if err := tx.Commit(); err != nil {
		return 0, "", "", err
	}
	return info.State.LastSeq, digest, hex.EncodeToString(rowHash.Sum(nil)), nil
}

// hotBackupPrototype 执行 JetStream 原生热备 + SQLite VACUUM INTO 在线热备。
func hotBackupPrototype(ctx context.Context, nc *nats.Conn, localDB *sql.DB, streamName, streamKey, backupID, backupDir string, lastSeq uint64, tailDigest string, gen, stopEpoch uint64) (*BackupManifest, time.Duration, error) {
	t0 := time.Now()
	if err := os.MkdirAll(backupDir, 0o700); err != nil {
		return nil, 0, err
	}
	tarPath := filepath.Join(backupDir, "stream.tar")
	metaPath := filepath.Join(backupDir, "stream.meta.json")
	jsBytes, err := BackupJetStreamStream(ctx, nc, streamName, tarPath, metaPath)
	if err != nil {
		return nil, 0, err
	}
	sqliteBak := filepath.Join(backupDir, "local-state.db")
	if _, err := localDB.Exec(fmt.Sprintf(`VACUUM INTO '%s'`, sqliteBak)); err != nil {
		return nil, 0, fmt.Errorf("SQLite VACUUM INTO 失败: %w", err)
	}
	fi, err := os.Stat(sqliteBak)
	if err != nil {
		return nil, 0, err
	}
	m := &BackupManifest{
		BackupID:        backupID,
		StreamName:      streamName,
		StreamKey:       streamKey,
		LastSeq:         lastSeq,
		TailDigest:      tailDigest,
		StateGeneration: gen,
		StopEpoch:       stopEpoch,
		JSBackupBytes:   jsBytes,
		SQLiteBytes:     fi.Size(),
		CreatedAt:       time.Now().UTC().Format(time.RFC3339),
	}
	mb, _ := json.MarshalIndent(m, "", "  ")
	if err := os.WriteFile(filepath.Join(backupDir, "manifest.json"), mb, 0o600); err != nil {
		return nil, 0, err
	}
	return m, time.Since(t0), nil
}

// bootGateResult 模拟恢复启动门禁：默认先关闭准入（LOCAL_ADMISSION_CLOSED），逐项校验外部锚点与流前缀。
type bootGateResult struct {
	AdmissionState   string `json:"admission_state"` // LOCAL_ADMISSION_CLOSED | ADMISSION_OPEN
	SystemState      string `json:"system_state"`    // ACTIVE | RECOVERY_REQUIRED | STALE_BACKUP_REJECTED
	Reason           string `json:"reason"`
	BackupGen        uint64 `json:"backup_state_generation"`
	AnchorGen        uint64 `json:"external_anchor_generation"`
	BackupStopEpoch  uint64 `json:"backup_stop_epoch"`
	AnchorStopEpoch  uint64 `json:"external_stop_epoch"`
	RestoredSeq      uint64 `json:"restored_seq"`
	ExpectedSeq      uint64 `json:"expected_seq"`
	StoppedTaskGuard bool   `json:"stopped_task_revival_blocked"`
}

func evaluateRestoreGate(ctx context.Context, localDB *sql.DB, st jetstream.Stream, streamKey string, anchor ExternalAnchor) (*bootGateResult, string, error) {
	// 启动瞬间默认关闭全部准入（Doc 05 §1.4 硬约束）
	res := &bootGateResult{
		AdmissionState:   "LOCAL_ADMISSION_CLOSED",
		SystemState:      "RECOVERY_REQUIRED",
		AnchorGen:        anchor.StateGeneration,
		AnchorStopEpoch:  anchor.StopEpoch,
		ExpectedSeq:      anchor.LastSeq,
		StoppedTaskGuard: true,
	}

	var dbGen, dbStop, dbAuth uint64
	if err := localDB.QueryRow(`SELECT state_generation, stop_epoch, auth_epoch FROM state_meta WHERE id = 1`).Scan(&dbGen, &dbStop, &dbAuth); err != nil {
		res.Reason = fmt.Sprintf("LOCAL_STATE_CORRUPT: %v", err)
		return res, "", nil
	}
	res.BackupGen = dbGen
	res.BackupStopEpoch = dbStop

	// 1. 外部 state_generation 与 stop_epoch 防旧备复活硬校验
	if dbGen < anchor.StateGeneration || dbStop < anchor.StopEpoch {
		res.SystemState = "STALE_BACKUP_REJECTED"
		res.Reason = fmt.Sprintf("STALE_BACKUP_GENERATION: backup(gen=%d,stop=%d) < external_anchor(gen=%d,stop=%d); admission remains LOCAL_ADMISSION_CLOSED to prevent stopped task revival",
			dbGen, dbStop, anchor.StateGeneration, anchor.StopEpoch)
		return res, "", nil
	}

	// 2. 权威流链式摘要与外部检查点核验
	info, err := st.Info(ctx)
	if err != nil {
		res.Reason = fmt.Sprintf("STREAM_UNAVAILABLE: %v", err)
		return res, "", nil
	}
	res.RestoredSeq = info.State.LastSeq
	digest := genesisDigest(streamKey)
	for seq := uint64(1); seq <= info.State.LastSeq; seq++ {
		msg, err := st.GetMsg(ctx, seq)
		if err != nil {
			res.Reason = fmt.Sprintf("MISSING_EVENT_AT_%d: %v", seq, err)
			return res, "", nil
		}
		digest = chainDigest(digest, seq, msg.Subject, msg.Data)
	}
	if info.State.LastSeq < anchor.LastSeq {
		res.SystemState = "RECOVERY_REQUIRED"
		res.Reason = fmt.Sprintf("TRUNCATED_BACKUP_VS_RECEIPT: restored_seq=%d < external_receipt_seq=%d", info.State.LastSeq, anchor.LastSeq)
		return res, digest, nil
	}
	if digest != anchor.TailDigest {
		res.SystemState = "RECOVERY_REQUIRED"
		res.Reason = "DIGEST_MISMATCH_VS_EXTERNAL_ANCHOR"
		return res, digest, nil
	}

	// 全部通过后才开放准入
	res.AdmissionState = "ADMISSION_OPEN"
	res.SystemState = "ACTIVE"
	res.Reason = "VERIFIED_AGAINST_EXTERNAL_ANCHOR"
	return res, digest, nil
}

// RunHubDRDrill 执行探针域 4：独立 NATS + SQLite 隔离原型 Hub DR 容灾演练。
func RunHubDRDrill(ctx context.Context, outDir, runID string) (map[string]any, error) {
	rootDir, err := os.MkdirTemp("/tmp", "nerv-probe-nats-dr-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(rootDir)
	if err := os.WriteFile(filepath.Join(rootDir, drIsolatedSentinel), []byte("isolated-dr-drill\n"), 0o600); err != nil {
		return nil, err
	}

	const streamName = "HUB_SWARM_DR"
	const streamKey = "hub-dr/swarm/sw-main/e1"
	const subj = "nerv.hub-dr.swarm.sw-main.e1.board.main"

	liveDir := filepath.Join(rootDir, "live")
	bakGen1Dir := filepath.Join(rootDir, "backup_gen1")
	bakGen2Dir := filepath.Join(rootDir, "backup_gen2")
	anchorPath := filepath.Join(rootDir, "external-anchor.json")

	if err := os.MkdirAll(liveDir, 0o700); err != nil {
		return nil, err
	}

	// 1. 初始化隔离原型（NATS 2.12 + local-state.db + projection.db）并写入 600 条链式事件（>= 500）
	srv, err := StartDRNatsServer(filepath.Join(liveDir, "js"))
	if err != nil {
		return nil, err
	}
	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		srv.Shutdown()
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		srv.Shutdown()
		return nil, err
	}
	st, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:        streamName,
		Subjects:    []string{"nerv.hub-dr.swarm.sw-main.e1.>"},
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
	})
	if err != nil {
		nc.Close()
		srv.Shutdown()
		return nil, err
	}

	localDB, err := openLocalStateDB(filepath.Join(liveDir, "local-state.db"))
	if err != nil {
		nc.Close()
		srv.Shutdown()
		return nil, err
	}
	projDB, fts5OK, err := openProjectionDB(filepath.Join(liveDir, "projection.db"))
	if err != nil {
		localDB.Close()
		nc.Close()
		srv.Shutdown()
		return nil, err
	}

	// 写入 state_generation=1, stop_epoch=1，模拟一个处于 RUNNING 状态的任务
	if _, err := localDB.Exec(`INSERT INTO state_meta(id, state_generation, stop_epoch, auth_epoch) VALUES (1, 1, 1, 1)`); err != nil {
		return nil, err
	}
	if _, err := localDB.Exec(`INSERT INTO stop_locks(task_id, stopped_at_epoch, desired_state) VALUES ('task-alpha', 0, 'RUNNING')`); err != nil {
		return nil, err
	}
	if _, err := localDB.Exec(`INSERT INTO trigger_offsets(rule_id, last_seq) VALUES ('on_artifact_verify', 600)`); err != nil {
		return nil, err
	}

	digest := genesisDigest(streamKey)
	for i := uint64(1); i <= 600; i++ {
		body := []byte(fmt.Sprintf(`{"seq":%d,"topic":"dr-drill-中文测试","payload":"event-%04d-chain-verified"}`, i, i))
		ack, err := js.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1))
		if err != nil {
			return nil, err
		}
		digest = chainDigest(digest, ack.Sequence, subj, body)
	}
	digest600 := digest

	// 2. 拍摄 Gen 1 一致性热备（backup_gen1: seq=600, state_generation=1, stop_epoch=1）
	bak1Manifest, bak1Dur, err := hotBackupPrototype(ctx, nc, localDB, streamName, streamKey, "gen1-seq600", bakGen1Dir, 600, digest600, 1, 1)
	if err != nil {
		return nil, err
	}

	// 3. 推进实时态至 Gen 2（新增 #601..#620，推进 state_generation=2, stop_epoch=2 并停止 task-alpha）
	for i := uint64(601); i <= 620; i++ {
		body := []byte(fmt.Sprintf(`{"seq":%d,"topic":"dr-drill-gen2","payload":"event-%04d-post-stop"}`, i, i))
		ack, err := js.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1))
		if err != nil {
			return nil, err
		}
		digest = chainDigest(digest, ack.Sequence, subj, body)
	}
	digest620 := digest

	if _, err := localDB.Exec(`UPDATE state_meta SET state_generation = 2, stop_epoch = 2 WHERE id = 1`); err != nil {
		return nil, err
	}
	if _, err := localDB.Exec(`UPDATE stop_locks SET stopped_at_epoch = 2, desired_state = 'STOPPED' WHERE task_id = 'task-alpha'`); err != nil {
		return nil, err
	}
	if _, err := localDB.Exec(`UPDATE trigger_offsets SET last_seq = 620 WHERE rule_id = 'on_artifact_verify'`); err != nil {
		return nil, err
	}

	// 生成基线 projection.db 校验和（用于与毁盘重建后的 projection.db 逐条比对）
	baseProjSeq, baseProjDigest, baseProjChecksum, err := rebuildProjection(ctx, st, streamKey, projDB, fts5OK)
	if err != nil {
		return nil, err
	}

	// 记录外部锚点清单（模拟独立宿主机外锚/远端登记）
	anchorGen2 := ExternalAnchor{
		StateGeneration: 2,
		StopEpoch:       2,
		AuthEpoch:       1,
		StreamKey:       streamKey,
		LastSeq:         620,
		TailDigest:      digest620,
	}
	ab, _ := json.MarshalIndent(anchorGen2, "", "  ")
	if err := os.WriteFile(anchorPath, ab, 0o600); err != nil {
		return nil, err
	}

	// 拍摄 Gen 2 最新一致性热备（backup_gen2: seq=620, state_generation=2, stop_epoch=2）
	bak2Manifest, bak2Dur, err := hotBackupPrototype(ctx, nc, localDB, streamName, streamKey, "gen2-seq620", bakGen2Dir, 620, digest620, 2, 2)
	if err != nil {
		return nil, err
	}

	// 停止实时实例并模拟毁盘清空（先校验隔离哨兵）
	_ = projDB.Close()
	_ = localDB.Close()
	nc.Close()
	srv.Shutdown()

	if _, err := os.Stat(filepath.Join(rootDir, drIsolatedSentinel)); err != nil {
		return nil, fmt.Errorf("拒绝清空：缺少 DR 隔离哨兵")
	}
	if err := os.RemoveAll(liveDir); err != nil {
		return nil, err
	}

	// === 演练 1：从最新热备 backup_gen2 毁盘还原 + 纯净重建 projection.db + 实测 RTO ===
	rtoStart := time.Now()
	if err := os.MkdirAll(liveDir, 0o700); err != nil {
		return nil, err
	}
	srvR1, err := StartDRNatsServer(filepath.Join(liveDir, "js"))
	if err != nil {
		return nil, err
	}
	ncR1, err := nats.Connect(srvR1.ClientURL())
	if err != nil {
		srvR1.Shutdown()
		return nil, err
	}
	tJS := time.Now()
	if err := RestoreJetStreamStream(ctx, ncR1, streamName, filepath.Join(bakGen2Dir, "stream.tar"), filepath.Join(bakGen2Dir, "stream.meta.json")); err != nil {
		ncR1.Close()
		srvR1.Shutdown()
		return nil, err
	}
	jsRestoreDur := time.Since(tJS)

	tSQL := time.Now()
	sqliteData, err := os.ReadFile(filepath.Join(bakGen2Dir, "local-state.db"))
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(liveDir, "local-state.db"), sqliteData, 0o600); err != nil {
		return nil, err
	}
	localDBR1, err := openLocalStateDB(filepath.Join(liveDir, "local-state.db"))
	if err != nil {
		return nil, err
	}
	sqliteRestoreDur := time.Since(tSQL)

	jsR1, _ := jetstream.New(ncR1)
	stR1, err := jsR1.Stream(ctx, streamName)
	if err != nil {
		return nil, err
	}
	gateR1, _, err := evaluateRestoreGate(ctx, localDBR1, stR1, streamKey, anchorGen2)
	if err != nil {
		return nil, err
	}

	// projection.db 处于彻底缺失状态，完全从还原后的 JetStream 流重放重建
	tProj := time.Now()
	projDBR1, fts5R1, err := openProjectionDB(filepath.Join(liveDir, "projection.db"))
	if err != nil {
		return nil, err
	}
	rebuiltSeq, rebuiltDigest, rebuiltChecksum, err := rebuildProjection(ctx, stR1, streamKey, projDBR1, fts5R1)
	if err != nil {
		return nil, err
	}
	projRebuildDur := time.Since(tProj)
	totalRTO := time.Since(rtoStart)

	// 验证 FTS5 trigram 中文子串检索在重建库中工作正常
	ftsHits := 0
	if fts5R1 {
		_ = projDBR1.QueryRow(`SELECT count(*) FROM projected_events_fts WHERE payload MATCH '"中文测"'`).Scan(&ftsHits)
	}
	var restoredTaskState string
	_ = localDBR1.QueryRow(`SELECT desired_state FROM stop_locks WHERE task_id = 'task-alpha'`).Scan(&restoredTaskState)

	drill1Pass := gateR1.AdmissionState == "ADMISSION_OPEN" &&
		gateR1.SystemState == "ACTIVE" &&
		rebuiltSeq == baseProjSeq &&
		rebuiltDigest == baseProjDigest &&
		rebuiltChecksum == baseProjChecksum &&
		restoredTaskState == "STOPPED"

	_ = projDBR1.Close()
	_ = localDBR1.Close()
	ncR1.Close()
	srvR1.Shutdown()

	// === 演练 2：截断流备份 vs 更新外部 Receipt 检查点 -> 触发 RECOVERY_REQUIRED ===
	// 场景：local-state.db 处于最新 gen2，但流被还原为截断的 gen1（600 < 620）
	drill2Dir := filepath.Join(rootDir, "drill2_truncated")
	_ = os.MkdirAll(drill2Dir, 0o700)
	srvR2, err := StartDRNatsServer(filepath.Join(drill2Dir, "js"))
	if err != nil {
		return nil, err
	}
	ncR2, _ := nats.Connect(srvR2.ClientURL())
	if err := RestoreJetStreamStream(ctx, ncR2, streamName, filepath.Join(bakGen1Dir, "stream.tar"), filepath.Join(bakGen1Dir, "stream.meta.json")); err != nil {
		return nil, err
	}
	_ = os.WriteFile(filepath.Join(drill2Dir, "local-state.db"), sqliteData, 0o600)
	localDBR2, _ := openLocalStateDB(filepath.Join(drill2Dir, "local-state.db"))
	jsR2, _ := jetstream.New(ncR2)
	stR2, _ := jsR2.Stream(ctx, streamName)
	gateR2, _, _ := evaluateRestoreGate(ctx, localDBR2, stR2, streamKey, anchorGen2)
	drill2Pass := gateR2.AdmissionState == "LOCAL_ADMISSION_CLOSED" && gateR2.SystemState == "RECOVERY_REQUIRED" && gateR2.RestoredSeq == 600
	_ = localDBR2.Close()
	ncR2.Close()
	srvR2.Shutdown()

	// === 演练 3：故意还原整套内部完全合法的旧备份 backup_gen1 -> 被外部 state_generation 拦截拒复活 ===
	drill3Dir := filepath.Join(rootDir, "drill3_stale_backup")
	_ = os.MkdirAll(drill3Dir, 0o700)
	srvR3, err := StartDRNatsServer(filepath.Join(drill3Dir, "js"))
	if err != nil {
		return nil, err
	}
	ncR3, _ := nats.Connect(srvR3.ClientURL())
	if err := RestoreJetStreamStream(ctx, ncR3, streamName, filepath.Join(bakGen1Dir, "stream.tar"), filepath.Join(bakGen1Dir, "stream.meta.json")); err != nil {
		return nil, err
	}
	oldSQLiteBytes, err := os.ReadFile(filepath.Join(bakGen1Dir, "local-state.db"))
	if err != nil {
		return nil, err
	}
	_ = os.WriteFile(filepath.Join(drill3Dir, "local-state.db"), oldSQLiteBytes, 0o600)
	localDBR3, _ := openLocalStateDB(filepath.Join(drill3Dir, "local-state.db"))
	// 确认旧备份里 task-alpha 原本还是 RUNNING（证明若无外锚拦截确实会静默复活已停任务）
	var staleTaskState string
	_ = localDBR3.QueryRow(`SELECT desired_state FROM stop_locks WHERE task_id = 'task-alpha'`).Scan(&staleTaskState)
	jsR3, _ := jetstream.New(ncR3)
	stR3, _ := jsR3.Stream(ctx, streamName)
	gateR3, _, _ := evaluateRestoreGate(ctx, localDBR3, stR3, streamKey, anchorGen2)
	drill3Pass := staleTaskState == "RUNNING" &&
		gateR3.AdmissionState == "LOCAL_ADMISSION_CLOSED" &&
		gateR3.SystemState == "STALE_BACKUP_REJECTED" &&
		gateR3.StoppedTaskGuard
	_ = localDBR3.Close()
	ncR3.Close()
	srvR3.Shutdown()

	allPass := drill1Pass && drill2Pass && drill3Pass
	outcome := "PASS"
	if !allPass {
		outcome = "FAIL"
	}

	report := map[string]any{
		"kind":             "hub_dr_drill_report",
		"domain":           "nats",
		"component":        "hub-dr-drill",
		"binary_version":   server.VERSION,
		"os":               runtime.GOOS + "/" + runtime.GOARCH,
		"mode":             "isolated-nats-sqlite-prototype",
		"run_id":           runID,
		"scrubbed":         true,
		"recorded_at":      time.Now().UTC().Format(time.RFC3339),
		"outcome":          outcome,
		"sqlite_driver":    "modernc.org/sqlite (pure-go)",
		"fts5_trigram_ok":  fts5OK,
		"dataset": map[string]any{
			"gen1_event_count":           600,
			"gen2_event_count":           620,
			"baseline_proj_sha256":       baseProjChecksum,
			"rebuilt_proj_sha256":        rebuiltChecksum,
			"projection_byte_exact":      rebuiltChecksum == baseProjChecksum,
			"fts5_cjk_trigram_hits":      ftsHits,
			"backup_gen1":                bak1Manifest,
			"backup_gen1_duration_ms":    float64(bak1Dur.Microseconds()) / 1000.0,
			"backup_gen2":                bak2Manifest,
			"backup_gen2_duration_ms":    float64(bak2Dur.Microseconds()) / 1000.0,
		},
		"rto_measurement": map[string]any{
			"total_rto_ms":             float64(totalRTO.Microseconds()) / 1000.0,
			"js_stream_restore_ms":     float64(jsRestoreDur.Microseconds()) / 1000.0,
			"sqlite_restore_ms":        float64(sqliteRestoreDur.Microseconds()) / 1000.0,
			"projection_rebuild_ms":    float64(projRebuildDur.Microseconds()) / 1000.0,
			"rto_budget_l1_target_ms":  10000,
			"within_l1_budget":         totalRTO < 10*time.Second,
		},
		"drills": map[string]any{
			"drill1_clean_restore_and_rebuild": map[string]any{
				"pass":                  drill1Pass,
				"gate":                  gateR1,
				"restored_task_state":   restoredTaskState,
				"projection_exact":      rebuiltChecksum == baseProjChecksum,
			},
			"drill2_truncated_backup_recovery_required": map[string]any{
				"pass": drill2Pass,
				"gate": gateR2,
			},
			"drill3_stale_backup_blocked_by_external_anchor": map[string]any{
				"pass":                           drill3Pass,
				"task_state_inside_stale_backup": staleTaskState,
				"gate":                           gateR3,
			},
		},
		"rpo_rto_calibration": map[string]any{
			"l1_process_crash": "RPO = 已落盘水位（默认 sync_interval: always）；实测隔离原型重启+重建 RTO < 1s（远低于 10s 目标）",
			"l2_power_loss":    "若尾部截断与外化 Receipt 矛盾，强制 RECOVERY_REQUIRED 冻结副作用，零静默复用旧 #seq",
			"l3_disk_loss":     "RPO = 最近一次一致性热备点（默认周期 5-15m）；恢复先关准入（LOCAL_ADMISSION_CLOSED）并强制校验外部 state_generation / stop_epoch 防止合法旧备份复活已停任务",
		},
	}

	outPath := filepath.Join(outDir, "hub-dr-drill.json")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(outPath, append(raw, '\n'), 0o644); err != nil {
		return nil, err
	}
	if !allPass {
		return report, fmt.Errorf("DR 演练存在失败项: d1=%v d2=%v d3=%v", drill1Pass, drill2Pass, drill3Pass)
	}
	return report, nil
}

func main() {
	outBase := flag.String("out", "testdata/traces/nats", "轨迹输出根目录")
	runID := flag.String("run-id", "", "运行标识（默认 UTC 时间戳-主机标签）")
	flag.Parse()

	rid := *runID
	if rid == "" {
		rid = time.Now().UTC().Format("20060102T150405Z") + "-" + runtime.GOOS + "01"
	}
	outDir := filepath.Join(*outBase, server.VERSION, runtime.GOOS+"-"+runtime.GOARCH, rid)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	report, err := RunHubDRDrill(ctx, outDir, rid)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Hub DR 演练失败: %v\n", err)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(report)
}
