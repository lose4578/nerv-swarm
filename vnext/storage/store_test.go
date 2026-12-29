package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

func openTestStore(t *testing.T) (*SQLiteStore, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := OpenSQLiteStore(context.Background(), dir)
	if err != nil {
		t.Fatalf("打开 SQLiteStore 失败: %v", err)
	}
	t.Cleanup(func() {
		if cerr := st.Close(); cerr != nil {
			t.Errorf("关闭 SQLiteStore 失败: %v", cerr)
		}
	})
	return st, dir
}

func TestOpenSQLiteStoreValidationAndWAL(t *testing.T) {
	ctx := context.Background()
	if _, err := OpenSQLiteStore(ctx, "   "); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空 dataDir 期望 core.ErrInvalidArgument，实际: %v", err)
	}

	st, dir := openTestStore(t)
	if st.DataDir() != filepath.Clean(dir) {
		t.Fatalf("DataDir() 返回不匹配: got=%q want=%q", st.DataDir(), dir)
	}
	pragmas, err := st.proj.VerifyPragmas(ctx)
	if err != nil {
		t.Fatalf("核验 SQLite WAL 参数失败: %v", err)
	}
	if pragmas.JournalMode != "wal" {
		t.Fatalf("期望 SQLite journal_mode=wal，实际: %q", pragmas.JournalMode)
	}
}

func TestMessagesConcurrentAppendAndFieldPersistence(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// 1. 验证单条全字段精确持久化
	t0 := time.Date(2026, 12, 29, 12, 0, 0, 123456789, time.UTC)
	input := core.Message{
		SwarmID:    "swarm-fields",
		Channel:    "#review",
		SenderName: "storage-dev",
		ActorID:    "agent-storage-1",
		OwnerID:    "owner-alpha",
		Mentions:   []string{"coordinator", "verifier"},
		Text:       "@coordinator @verifier 存储窄桥已完成",
		Summary:    "存储窄桥实现摘要",
		SpilledURI: "artifact://" + strings.Repeat("ab", 32),
		Links:      []string{"msg://swarm-fields/1", "mem://mem-1"},
		Refs:       []string{"vnext/storage/store.go"},
		Done:       true,
		MemoryNote: "复用 localstore.OpenProjection 建 CJK FTS5 索引",
		CreatedAt:  t0,
	}
	appended, err := st.AppendMessage(ctx, input)
	if err != nil {
		t.Fatalf("AppendMessage 失败: %v", err)
	}
	if appended.Seq != 1 {
		t.Fatalf("首条消息期望 seq=1，实际: %d", appended.Seq)
	}
	// 修改调用方切片验证防御性拷贝
	input.Mentions[0] = "mutated"
	input.Links[0] = "mutated"
	input.Refs[0] = "mutated"

	res, err := st.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "swarm-fields"})
	if err != nil {
		t.Fatalf("ReadMessages 失败: %v", err)
	}
	if res.Head != 1 || res.Truncated || len(res.Messages) != 1 {
		t.Fatalf("读取全字段消息结果异常: %+v", res)
	}
	got := res.Messages[0]
	if got.Seq != 1 || got.Channel != "#review" || got.SenderName != "storage-dev" ||
		got.ActorID != "agent-storage-1" || got.OwnerID != "owner-alpha" ||
		!slices.Equal(got.Mentions, []string{"coordinator", "verifier"}) ||
		got.Text != input.Text || got.Summary != input.Summary ||
		got.SpilledURI != input.SpilledURI ||
		!slices.Equal(got.Links, []string{"msg://swarm-fields/1", "mem://mem-1"}) ||
		!slices.Equal(got.Refs, []string{"vnext/storage/store.go"}) ||
		!got.Done || got.MemoryNote != input.MemoryNote || !got.CreatedAt.Equal(t0) {
		t.Fatalf("持久化后消息字段不匹配:\n got = %+v", got)
	}

	// 2. 多 goroutine 并发追加 + 并发读取，验证按 swarm_id 严格单调递增、零竞态、线性一致
	const (
		goroutinesPerSwarm = 8
		msgsPerGoroutine   = 25
		expectedTotal      = goroutinesPerSwarm * msgsPerGoroutine
	)
	swarms := []string{"swarm-race-a", "swarm-race-b"}
	var (
		mu       sync.Mutex
		assigned = map[string][]int64{
			"swarm-race-a": make([]int64, 0, expectedTotal),
			"swarm-race-b": make([]int64, 0, expectedTotal),
		}
		wg sync.WaitGroup
	)

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for _, sw := range swarms {
		readerWG.Add(1)
		go func(swarmID string) {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					r, rerr := st.ReadMessages(ctx, core.ReadMessagesQuery{
						SwarmID: swarmID,
						Tail:    5,
					})
					if rerr != nil {
						t.Errorf("并发 ReadMessages 失败 (%s): %v", swarmID, rerr)
						return
					}
					for i, m := range r.Messages {
						if m.Seq > r.Head {
							t.Errorf("快照不一致：消息 seq=%d 超过权威 head=%d", m.Seq, r.Head)
						}
						if i > 0 && r.Messages[i-1].Seq >= m.Seq {
							t.Errorf("并发读取消息序号非严格递增: prev=%d cur=%d", r.Messages[i-1].Seq, m.Seq)
						}
					}
				}
			}
		}(sw)
	}

	for _, sw := range swarms {
		for g := 0; g < goroutinesPerSwarm; g++ {
			wg.Add(1)
			go func(swarmID string, workerIdx int) {
				defer wg.Done()
				localSeqs := make([]int64, 0, msgsPerGoroutine)
				for i := 0; i < msgsPerGoroutine; i++ {
					m, aerr := st.AppendMessage(ctx, core.Message{
						SwarmID:    swarmID,
						SenderName: fmt.Sprintf("worker-%d", workerIdx),
						ActorID:    fmt.Sprintf("actor-%d", workerIdx),
						OwnerID:    core.DefaultOwnerID,
						Text:       fmt.Sprintf("消息 %d-%d", workerIdx, i),
					})
					if aerr != nil {
						t.Errorf("并发 AppendMessage 失败 (%s): %v", swarmID, aerr)
						return
					}
					localSeqs = append(localSeqs, m.Seq)
				}
				mu.Lock()
				assigned[swarmID] = append(assigned[swarmID], localSeqs...)
				mu.Unlock()
			}(sw, g)
		}
	}

	wg.Wait()
	close(stopReaders)
	readerWG.Wait()

	for _, sw := range swarms {
		head, err := st.HeadSeq(ctx, sw)
		if err != nil {
			t.Fatalf("HeadSeq(%s) 失败: %v", sw, err)
		}
		if head != expectedTotal {
			t.Fatalf("蜂群 %s 期望 HeadSeq=%d，实际: %d", sw, expectedTotal, head)
		}

		seqs := assigned[sw]
		if len(seqs) != expectedTotal {
			t.Fatalf("蜂群 %s 期望分配 %d 条 seq，实际: %d", sw, expectedTotal, len(seqs))
		}
		slices.Sort(seqs)
		for i, seq := range seqs {
			if seq != int64(i+1) {
				t.Fatalf("蜂群 %s 序号不连续或存在重复: idx=%d got=%d want=%d", sw, i, seq, i+1)
			}
		}

		all, err := st.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: sw})
		if err != nil {
			t.Fatalf("ReadMessages(%s) 全量校验失败: %v", sw, err)
		}
		if all.Head != expectedTotal || all.Truncated || len(all.Messages) != expectedTotal {
			t.Fatalf("蜂群 %s 全量读回异常: head=%d truncated=%v len=%d", sw, all.Head, all.Truncated, len(all.Messages))
		}
		for i, m := range all.Messages {
			if m.Seq != int64(i+1) {
				t.Fatalf("蜂群 %s 落盘序号乱序: idx=%d seq=%d", sw, i, m.Seq)
			}
		}
	}
}

func TestReadMessagesFiltersAndTruncationHead(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// 空蜂群返回 Head=0
	emptyRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "empty-swarm"})
	if err != nil || emptyRes.Head != 0 || len(emptyRes.Messages) != 0 || emptyRes.Truncated {
		t.Fatalf("空蜂群 ReadMessages 结果异常: res=%+v err=%v", emptyRes, err)
	}

	channels := []string{"", "#design", "", "#design", "dm:verifier", "", "#design", "", "dm:verifier", ""}
	for i, ch := range channels {
		m, err := st.AppendMessage(ctx, core.Message{
			SwarmID:    "sw-read",
			Channel:    ch,
			SenderName: "coordinator",
			Text:       fmt.Sprintf("msg-%d", i+1),
		})
		if err != nil || m.Seq != int64(i+1) {
			t.Fatalf("构造测试消息失败: seq=%d err=%v", m.Seq, err)
		}
	}

	// 1. since + limit 分页截断：每页必须恒返权威 head=10
	var collected []int64
	var since int64
	pages := 0
	for {
		pages++
		r, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
			SwarmID: "sw-read",
			Since:   since,
			Limit:   3,
		})
		if err != nil {
			t.Fatalf("分页读取失败: %v", err)
		}
		if r.Head != 10 {
			t.Fatalf("第 %d 页期望权威 head=10，实际: %d", pages, r.Head)
		}
		for _, m := range r.Messages {
			collected = append(collected, m.Seq)
			since = m.Seq
		}
		if !r.Truncated {
			break
		}
		if pages > 10 {
			t.Fatal("分页循环超限，游标未推进")
		}
	}
	wantAll := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	if !slices.Equal(collected, wantAll) || pages != 4 {
		t.Fatalf("游标分页遍历结果异常: pages=%d got=%v want=%v", pages, collected, wantAll)
	}

	// 2. tail 截断与升序返回
	tailRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-read", Tail: 3})
	if err != nil {
		t.Fatalf("tail 读取失败: %v", err)
	}
	if tailRes.Head != 10 || !tailRes.Truncated || !slices.Equal(extractSeqs(tailRes.Messages), []int64{8, 9, 10}) {
		t.Fatalf("tail=3 返回异常: head=%d truncated=%v seqs=%v", tailRes.Head, tailRes.Truncated, extractSeqs(tailRes.Messages))
	}

	tailNoTrunc, err := st.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-read", Since: 7, Tail: 3})
	if err != nil {
		t.Fatalf("since+tail 无截断读取失败: %v", err)
	}
	if tailNoTrunc.Head != 10 || tailNoTrunc.Truncated || !slices.Equal(extractSeqs(tailNoTrunc.Messages), []int64{8, 9, 10}) {
		t.Fatalf("since=7,tail=3 返回异常: head=%d truncated=%v seqs=%v", tailNoTrunc.Head, tailNoTrunc.Truncated, extractSeqs(tailNoTrunc.Messages))
	}

	// 3. seqs 定点回溯（含去重、乱序入参、不存在序号与 limit 截断）
	seqsRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID: "sw-read",
		Seqs:    []int64{9, 2, 5, 2, 99},
	})
	if err != nil {
		t.Fatalf("seqs 读取失败: %v", err)
	}
	if seqsRes.Head != 10 || seqsRes.Truncated || !slices.Equal(extractSeqs(seqsRes.Messages), []int64{2, 5, 9}) {
		t.Fatalf("seqs 定点读取结果异常: head=%d truncated=%v seqs=%v", seqsRes.Head, seqsRes.Truncated, extractSeqs(seqsRes.Messages))
	}

	seqsLimitRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID: "sw-read",
		Seqs:    []int64{2, 4, 7, 9},
		Limit:   2,
	})
	if err != nil {
		t.Fatalf("seqs+limit 读取失败: %v", err)
	}
	if seqsLimitRes.Head != 10 || !seqsLimitRes.Truncated || !slices.Equal(extractSeqs(seqsLimitRes.Messages), []int64{2, 4}) {
		t.Fatalf("seqs+limit 结果异常: head=%d truncated=%v seqs=%v", seqsLimitRes.Head, seqsLimitRes.Truncated, extractSeqs(seqsLimitRes.Messages))
	}

	// 4. channel 过滤 + tail（head 仍为整群权威 head=10）
	chRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID: "sw-read",
		Channel: "#design",
		Tail:    2,
	})
	if err != nil {
		t.Fatalf("channel+tail 读取失败: %v", err)
	}
	if chRes.Head != 10 || !chRes.Truncated || !slices.Equal(extractSeqs(chRes.Messages), []int64{4, 7}) {
		t.Fatalf("channel=#design,tail=2 返回异常: head=%d truncated=%v seqs=%v", chRes.Head, chRes.Truncated, extractSeqs(chRes.Messages))
	}

	// 5. 非法参数立即报错
	badQueries := []core.ReadMessagesQuery{
		{SwarmID: ""},
		{SwarmID: "sw-read", Since: -1},
		{SwarmID: "sw-read", Tail: -1},
		{SwarmID: "sw-read", Limit: -1},
		{SwarmID: "sw-read", Seqs: []int64{0}},
		{SwarmID: "sw-read", Seqs: []int64{1, -2}},
	}
	for _, bq := range badQueries {
		if _, err := st.ReadMessages(ctx, bq); !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("非法查询 %+v 期望 core.ErrInvalidArgument，实际: %v", bq, err)
		}
	}
}

func TestArtifactsDedupIntegrityAndCorruption(t *testing.T) {
	ctx := context.Background()
	st, dir := openTestStore(t)

	payload := []byte("第一行：NERV vNext 内容寻址对象柜测试\n第二行：SHA-256 去重落盘\n第三行：完整性强校验\n")
	t1 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	first, err := st.PutArtifact(ctx, core.Artifact{
		SwarmID:     "sw-art",
		OwnerID:     "owner-1",
		ContentType: "text/plain; charset=utf-8",
		Filename:    "trace.log",
		Data:        payload,
		CreatedAt:   t1,
	})
	if err != nil {
		t.Fatalf("首次 PutArtifact 失败: %v", err)
	}
	wantSHA := sha256Hex(payload)
	if first.SHA256 != wantSHA || first.URI != core.ArtifactURI(wantSHA) || first.Size != int64(len(payload)) {
		t.Fatalf("PutArtifact 元数据异常: %+v", first)
	}

	blobPath := filepath.Join(dir, "artifacts", wantSHA[:2], wantSHA)
	if _, err := os.Stat(blobPath); err != nil {
		t.Fatalf("对象文件未落盘到预期分片路径 %s: %v", blobPath, err)
	}

	// 验证 SQLite preview 字段已入库
	var preview string
	if err := st.proj.QueryRow(ctx, "SELECT preview FROM vnext_artifacts WHERE sha256 = ?", wantSHA).Scan(&preview); err != nil {
		t.Fatalf("查询 artifact preview 失败: %v", err)
	}
	if !strings.Contains(preview, "第一行") {
		t.Fatalf("artifact preview 内容异常: %q", preview)
	}

	// 固定历史 mtime 后并发重复 PutArtifact，验证零重复写盘与幂等元数据保留
	fixedTime := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := os.Chtimes(blobPath, fixedTime, fixedTime); err != nil {
		t.Fatalf("设置对象文件 mtime 失败: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			dup, derr := st.PutArtifact(ctx, core.Artifact{
				SwarmID:     "sw-other",
				OwnerID:     fmt.Sprintf("owner-%d", idx),
				ContentType: "application/octet-stream",
				Data:        payload,
			})
			if derr != nil {
				t.Errorf("并发去重 PutArtifact 失败: %v", derr)
				return
			}
			if dup.SHA256 != wantSHA || dup.OwnerID != "owner-1" || !dup.CreatedAt.Equal(t1) || !bytes.Equal(dup.Data, payload) {
				t.Errorf("去重 PutArtifact 返回与原始记录不一致: %+v", dup)
			}
		}(i)
	}
	wg.Wait()

	statAfter, err := os.Stat(blobPath)
	if err != nil {
		t.Fatalf("检查去重后对象文件失败: %v", err)
	}
	if !statAfter.ModTime().Equal(fixedTime) {
		t.Fatalf("去重写入触发了冗余写盘: got mtime=%v want=%v", statAfter.ModTime(), fixedTime)
	}

	// 验证 artifact:// URI 与裸大写 SHA-256 均可读取
	for _, key := range []string{first.URI, strings.ToUpper(wantSHA)} {
		got, err := st.GetArtifact(ctx, key)
		if err != nil {
			t.Fatalf("GetArtifact(%q) 失败: %v", key, err)
		}
		if got.SHA256 != wantSHA || got.Filename != "trace.log" || got.OwnerID != "owner-1" || !bytes.Equal(got.Data, payload) {
			t.Fatalf("GetArtifact(%q) 内容或元数据异常: %+v", key, got)
		}
	}

	// 二进制与 0 字节对象均可正常落盘与读回
	binData := []byte{0xff, 0x00, 0xfe, 0x80, 0x01}
	binArt, err := st.PutArtifact(ctx, core.Artifact{ContentType: "application/octet-stream", Data: binData})
	if err != nil {
		t.Fatalf("写入二进制 artifact 失败: %v", err)
	}
	gotBin, err := st.GetArtifact(ctx, binArt.URI)
	if err != nil || !bytes.Equal(gotBin.Data, binData) {
		t.Fatalf("读取二进制 artifact 失败: err=%v", err)
	}
	emptyArt, err := st.PutArtifact(ctx, core.Artifact{Data: []byte{}})
	if err != nil {
		t.Fatalf("写入空字节 artifact 失败: %v", err)
	}
	gotEmpty, err := st.GetArtifact(ctx, emptyArt.URI)
	if err != nil || len(gotEmpty.Data) != 0 || gotEmpty.Size != 0 {
		t.Fatalf("读取空字节 artifact 失败: got=%+v err=%v", gotEmpty, err)
	}

	// 声明错误摘要/大小直接报错
	if _, err := st.PutArtifact(ctx, core.Artifact{
		SHA256: strings.Repeat("00", 32),
		Data:   payload,
	}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("错误 SHA256 期望 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := st.PutArtifact(ctx, core.Artifact{
		Size: 9999,
		Data: payload,
	}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("错误 Size 期望 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := st.GetArtifact(ctx, "artifact://not-valid-hex"); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("非法 URI 期望 ErrInvalidArgument，实际: %v", err)
	}
	if _, err := st.GetArtifact(ctx, strings.Repeat("ff", 32)); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在的 artifact 期望 ErrNotFound，实际: %v", err)
	}

	// 1) 同长度字节篡改：GetArtifact 与重复 PutArtifact 均必须报 ErrArtifactCorrupted
	corrupted := append([]byte(nil), payload...)
	corrupted[0] ^= 0x01
	if err := os.WriteFile(blobPath, corrupted, 0o600); err != nil {
		t.Fatalf("模拟篡改对象文件失败: %v", err)
	}
	if _, err := st.GetArtifact(ctx, first.URI); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("内容篡改后 GetArtifact 期望 ErrArtifactCorrupted，实际: %v", err)
	}
	if _, err := st.PutArtifact(ctx, core.Artifact{Data: payload}); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("磁盘已有损坏文件时 PutArtifact 期望 ErrArtifactCorrupted，实际: %v", err)
	}

	// 2) 截断损坏：报 ErrArtifactCorrupted
	if err := os.WriteFile(blobPath, payload[:5], 0o600); err != nil {
		t.Fatalf("模拟截断对象文件失败: %v", err)
	}
	if _, err := st.GetArtifact(ctx, first.URI); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("文件截断后 GetArtifact 期望 ErrArtifactCorrupted，实际: %v", err)
	}

	// 3) 删除落盘文件：报 ErrArtifactCorrupted
	if err := os.Remove(blobPath); err != nil {
		t.Fatalf("模拟删除对象文件失败: %v", err)
	}
	if _, err := st.GetArtifact(ctx, first.URI); !errors.Is(err, ErrArtifactCorrupted) {
		t.Fatalf("文件缺失后 GetArtifact 期望 ErrArtifactCorrupted，实际: %v", err)
	}
}

func TestMemoryCJKAndEnglishSearchWithProjectIsolation(t *testing.T) {
	st, _ := openTestStore(t)
	baseCtx := context.Background()
	actorCtx := core.WithActor(baseCtx, core.Actor{
		ID:      "actor-storage-dev",
		Kind:    core.ActorKindAgent,
		OwnerID: "owner-team-a",
		Name:    "storage-dev",
	})

	t1 := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)

	m1, err := st.AddMemory(actorCtx, core.MemoryEntry{
		ID:         "mem-sqlite-lock",
		ProjectID:  "proj-alpha",
		SwarmID:    "sw-1",
		Note:       "修复 SQLite 并发写锁导致的 busy_timeout 竞态，通过 writeMu 事务串行化根治",
		SourceRefs: []string{"msg://sw-1/12", "artifact://deadbeef"},
		CreatedAt:  t1,
	})
	if err != nil {
		t.Fatalf("新增记忆 m1 失败: %v", err)
	}
	if m1.URI != "mem://mem-sqlite-lock" || m1.OwnerID != "owner-team-a" || m1.Author != "storage-dev" {
		t.Fatalf("m1 溯源字段未自动补齐: %+v", m1)
	}

	// 验证底层 actor_id 与 owner_id 均已入库溯源
	var storedActorID, storedOwnerID string
	if err := st.proj.QueryRow(baseCtx, "SELECT actor_id, owner_id FROM vnext_memories WHERE id = ?", m1.ID).Scan(&storedActorID, &storedOwnerID); err != nil {
		t.Fatalf("查询记忆溯源列失败: %v", err)
	}
	if storedActorID != "actor-storage-dev" || storedOwnerID != "owner-team-a" {
		t.Fatalf("记忆溯源列不匹配: actor_id=%q owner_id=%q", storedActorID, storedOwnerID)
	}

	// 重复 ID 直接报 ErrAlreadyExists
	if _, err := st.AddMemory(actorCtx, core.MemoryEntry{
		ID:        "mem-sqlite-lock",
		ProjectID: "proj-alpha",
		Note:      "重复 ID",
	}); !errors.Is(err, core.ErrAlreadyExists) {
		t.Fatalf("重复记忆 ID 期望 ErrAlreadyExists，实际: %v", err)
	}

	m2, err := st.AddMemory(baseCtx, core.MemoryEntry{
		ProjectID:  "proj-alpha",
		SwarmID:    "sw-2",
		OwnerID:    "local",
		Author:     "coordinator",
		Note:       "异构盲评 debate 齐交后原子齐揭，完整立场落盘至 artifact 对象柜，缓存命中率提升",
		SourceRefs: []string{"msg://sw-2/30"},
		CreatedAt:  t2,
	})
	if err != nil || m2.ID == "" || m2.URI != core.MemoryURI(m2.ID) {
		t.Fatalf("自动生成 ID 记忆失败: m2=%+v err=%v", m2, err)
	}

	// 不同项目写入相同关键词，验证强隔离
	_, err = st.AddMemory(baseCtx, core.MemoryEntry{
		ID:         "mem-beta-1",
		ProjectID:  "proj-beta",
		SwarmID:    "sw-beta",
		OwnerID:    "owner-team-b",
		Author:     "beta-worker",
		Note:       "项目 Beta 同样提到 SQLite 并发写锁 与 原子齐揭 和 缓存",
		SourceRefs: []string{"msg://sw-beta/1"},
		CreatedAt:  t3,
	})
	if err != nil {
		t.Fatalf("新增 proj-beta 记忆失败: %v", err)
	}

	// GetMemory 支持裸 ID 与 mem:// URI
	gotByURI, err := st.GetMemory(baseCtx, m1.URI)
	if err != nil {
		t.Fatalf("GetMemory(URI) 失败: %v", err)
	}
	if gotByURI.ID != m1.ID || !slices.Equal(gotByURI.SourceRefs, []string{"msg://sw-1/12", "artifact://deadbeef"}) {
		t.Fatalf("GetMemory 返回异常: %+v", gotByURI)
	}
	if _, err := st.GetMemory(baseCtx, "mem-not-exist"); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在记忆期望 ErrNotFound，实际: %v", err)
	}

	// 1. 纯中文 CJK trigram 检索（且绝不泄漏 proj-beta）
	cjkHits, err := st.SearchMemory(baseCtx, "proj-alpha", "并发写锁", 10)
	if err != nil || len(cjkHits) != 1 || cjkHits[0].ID != m1.ID {
		t.Fatalf("中文 CJK 检索异常: hits=%+v err=%v", cjkHits, err)
	}

	// 2. 纯英文检索（大小写不敏感）
	enHits, err := st.SearchMemory(baseCtx, "proj-alpha", "sqlite", 10)
	if err != nil || len(enHits) != 1 || enHits[0].ID != m1.ID {
		t.Fatalf("英文检索异常: hits=%+v err=%v", enHits, err)
	}

	// 3. 中英文混合多词（乱序）检索
	mixHits, err := st.SearchMemory(baseCtx, "proj-alpha", "writeMu 并发写锁", 10)
	if err != nil || len(mixHits) != 1 || mixHits[0].ID != m1.ID {
		t.Fatalf("中英文混合多词检索异常: hits=%+v err=%v", mixHits, err)
	}

	// 4. 短词（<3 字符）单独检索及与长词组合检索
	shortOnly, err := st.SearchMemory(baseCtx, "proj-alpha", "缓存", 10)
	if err != nil || len(shortOnly) != 1 || shortOnly[0].ID != m2.ID {
		t.Fatalf("2 字中文短词检索异常: hits=%+v err=%v", shortOnly, err)
	}
	mixedShort, err := st.SearchMemory(baseCtx, "proj-alpha", "竞态 SQLite", 10)
	if err != nil || len(mixedShort) != 1 || mixedShort[0].ID != m1.ID {
		t.Fatalf("短词+长词混合检索异常: hits=%+v err=%v", mixedShort, err)
	}

	// 5. 含特殊字符检索（下划线/冒号/引号/FTS5 运算符）不触发 FTS5 语法错
	specialHits, err := st.SearchMemory(baseCtx, "proj-alpha", "busy_timeout", 10)
	if err != nil || len(specialHits) != 1 || specialHits[0].ID != m1.ID {
		t.Fatalf("含下划线关键词检索异常: hits=%+v err=%v", specialHits, err)
	}
	if _, err := st.SearchMemory(baseCtx, "proj-alpha", `foo* OR "bar" :baz`, 10); err != nil {
		t.Fatalf("含 FTS5 特殊符号的查询不应触发语法错误: %v", err)
	}

	// 5b. source_refs 溯源检索与 limit 截断生效
	refHits, err := st.SearchMemory(baseCtx, "proj-alpha", "artifact://deadbeef", 10)
	if err != nil || len(refHits) != 1 || refHits[0].ID != m1.ID {
		t.Fatalf("按 source_refs 检索异常: hits=%+v err=%v", refHits, err)
	}
	limited, err := st.SearchMemory(baseCtx, "proj-alpha", "", 1)
	if err != nil || len(limited) != 1 || limited[0].ID != m2.ID {
		t.Fatalf("SearchMemory limit=1 未生效: hits=%+v err=%v", limited, err)
	}

	// 6. 空查询按时间倒序返回最近记忆（仅限 proj-alpha）
	recent, err := st.SearchMemory(baseCtx, "proj-alpha", "", 10)
	if err != nil || len(recent) != 2 || recent[0].ID != m2.ID || recent[1].ID != m1.ID {
		t.Fatalf("空查询时间倒序结果异常: hits=%+v err=%v", recent, err)
	}

	// 7. 跨项目反向校验：proj-beta 仅返回自身记忆
	betaHits, err := st.SearchMemory(baseCtx, "proj-beta", "并发写锁", 10)
	if err != nil || len(betaHits) != 1 || betaHits[0].ID != "mem-beta-1" {
		t.Fatalf("proj-beta 隔离检索异常: hits=%+v err=%v", betaHits, err)
	}
}

func TestEntitiesAndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	st, err := OpenSQLiteStore(ctx, dir)
	if err != nil {
		t.Fatalf("首次打开 SQLiteStore 失败: %v", err)
	}

	t0 := time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t1.Add(10 * time.Second)

	// 1. Swarm 持久化与更新（更新省略 CreatedAt 时保留原创建时间）
	if err := st.SaveSwarm(ctx, core.SwarmInfo{
		ID:        "sw-1",
		Title:     "初始标题",
		WorkDir:   "/repo/nerv",
		OwnerID:   core.DefaultOwnerID,
		Status:    core.SwarmStatusActive,
		CreatedAt: t0,
		UpdatedAt: t0,
	}); err != nil {
		t.Fatalf("SaveSwarm(sw-1) 失败: %v", err)
	}
	if err := st.SaveSwarm(ctx, core.SwarmInfo{
		ID:        "sw-1",
		Title:     "更新后标题",
		WorkDir:   "/repo/nerv",
		OwnerID:   core.DefaultOwnerID,
		Status:    core.SwarmStatusStopped,
		UpdatedAt: t1,
	}); err != nil {
		t.Fatalf("更新 SaveSwarm(sw-1) 失败: %v", err)
	}
	if err := st.SaveSwarm(ctx, core.SwarmInfo{
		ID:        "sw-2",
		Title:     "第二蜂群",
		WorkDir:   "/repo/other",
		OwnerID:   core.DefaultOwnerID,
		Status:    core.SwarmStatusActive,
		CreatedAt: t2,
		UpdatedAt: t2,
	}); err != nil {
		t.Fatalf("SaveSwarm(sw-2) 失败: %v", err)
	}

	// 2. Agent 持久化（同时验证 unknown nil 指针与已知非 nil 指针）
	zeroCompact := 0
	fill := 0.37
	if err := st.SaveAgent(ctx, core.AgentInfo{
		ID:        "ag-1",
		SwarmID:   "sw-1",
		Name:      "storage-dev",
		Role:      core.AgentRoleWorker,
		State:     core.AgentStateWorking,
		OwnerID:   core.DefaultOwnerID,
		Harness:   "claude",
		Model:     "sonnet",
		Workspace: core.WorkspaceModeWorktree,
		WorkDir:   "/wt/storage-dev",
		ForkMode:  core.ForkModeGroundTruthHandoff,
		Footprint: &core.ContextFootprint{
			OwnedScope:   "vnext/storage",
			TouchedPaths: []string{"vnext/storage/store.go"},
			AgeTurns:     3,
			Badge:        core.HealthBadgeFresh,
		},
		LastSeq:   2,
		CreatedAt: t0,
		UpdatedAt: t0,
	}); err != nil {
		t.Fatalf("SaveAgent(storage-dev) 失败: %v", err)
	}
	if err := st.SaveAgent(ctx, core.AgentInfo{
		ID:        "ag-2",
		SwarmID:   "sw-1",
		Name:      "verifier",
		Role:      core.AgentRoleVerifier,
		State:     core.AgentStateWaiting,
		OwnerID:   core.DefaultOwnerID,
		Harness:   "codex",
		Workspace: core.WorkspaceModeInherit,
		WorkDir:   "/repo/nerv",
		Footprint: &core.ContextFootprint{
			AgeTurns:     12,
			CompactCount: &zeroCompact,
			FillRatio:    &fill,
			Badge:        core.HealthBadgeWarm,
		},
		CreatedAt: t1,
		UpdatedAt: t1,
	}); err != nil {
		t.Fatalf("SaveAgent(verifier) 失败: %v", err)
	}

	// 3. Debate 持久化
	completedAt := t2
	if err := st.SaveDebate(ctx, core.Debate{
		ID:          "deb-1",
		SwarmID:     "sw-1",
		OwnerID:     core.DefaultOwnerID,
		Topic:       "存储层 FTS5 分词器选型",
		Channel:     "#debate-1",
		Blind:       true,
		Rounds:      2,
		ContextRefs: []string{"vnext/storage/memory.go"},
		Participants: []core.DebateParticipant{
			{Name: "claude-rev", Harness: "claude", Round: 1, Position: "采用 trigram", SubmittedAt: &t1},
			{Name: "codex-rev", Harness: "codex", Round: 1, Position: "支持 trigram 辅以短词过滤", SubmittedAt: &t2},
		},
		Status:      core.DebateStatusDone,
		Summary:     "达成一致",
		CreatedAt:   t0,
		UpdatedAt:   t2,
		CompletedAt: &completedAt,
	}); err != nil {
		t.Fatalf("SaveDebate 失败: %v", err)
	}

	// 写入消息、对象与活记忆，准备验证重启恢复
	if _, err := st.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-1",
		SenderName: "coordinator",
		Text:       "重启前第一条消息",
	}); err != nil {
		t.Fatalf("写入重启前消息 1 失败: %v", err)
	}
	if _, err := st.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-1",
		SenderName: "storage-dev",
		Text:       "重启前第二条消息",
	}); err != nil {
		t.Fatalf("写入重启前消息 2 失败: %v", err)
	}
	artData := []byte("跨重启持久化对象载荷")
	art, err := st.PutArtifact(ctx, core.Artifact{
		SwarmID:     "sw-1",
		OwnerID:     core.DefaultOwnerID,
		ContentType: "text/plain",
		Data:        artData,
	})
	if err != nil {
		t.Fatalf("写入重启前 artifact 失败: %v", err)
	}
	mem, err := st.AddMemory(ctx, core.MemoryEntry{
		ID:         "mem-restart",
		ProjectID:  "proj-persist",
		SwarmID:    "sw-1",
		OwnerID:    core.DefaultOwnerID,
		Author:     "storage-dev",
		Note:       "重启后仍可检索到 SQLite WAL 持久化记忆",
		SourceRefs: []string{art.URI},
	})
	if err != nil {
		t.Fatalf("写入重启前记忆失败: %v", err)
	}

	// 幂等 Close，且关闭后操作报错不 panic 且不遗留孤儿对象文件
	if err := st.Close(); err != nil {
		t.Fatalf("首次 Close 失败: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("重复 Close 应幂等返回 nil，实际: %v", err)
	}
	if _, err := st.HeadSeq(ctx, "sw-1"); err == nil {
		t.Fatal("Close 后调用 HeadSeq 必须返回错误")
	}
	closedPayload := []byte("closed-store-should-not-write-blob")
	if _, err := st.PutArtifact(ctx, core.Artifact{Data: closedPayload}); err == nil {
		t.Fatal("Close 后调用 PutArtifact 必须返回错误")
	}
	closedSHA := sha256Hex(closedPayload)
	if _, err := os.Stat(filepath.Join(dir, "artifacts", closedSHA[:2], closedSHA)); !os.IsNotExist(err) {
		t.Fatalf("Close 后 PutArtifact 不应向磁盘写入孤儿对象文件: err=%v", err)
	}

	// 重新打开同一 dataDir 验证全部数据完整恢复
	reopened, err := OpenSQLiteStore(ctx, dir)
	if err != nil {
		t.Fatalf("重开同一 dataDir 失败: %v", err)
	}
	defer func() {
		if cerr := reopened.Close(); cerr != nil {
			t.Errorf("关闭重开实例失败: %v", cerr)
		}
	}()

	// 消息流恢复且新消息续接 seq=3
	head, err := reopened.HeadSeq(ctx, "sw-1")
	if err != nil || head != 2 {
		t.Fatalf("重启后 HeadSeq 期望 2，实际 head=%d err=%v", head, err)
	}
	msg3, err := reopened.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-1",
		SenderName: "verifier",
		Text:       "重启后续写第三条消息",
	})
	if err != nil || msg3.Seq != 3 {
		t.Fatalf("重启后续写消息期望 seq=3，实际 seq=%d err=%v", msg3.Seq, err)
	}

	// 对象柜恢复且完整性校验通过
	gotArt, err := reopened.GetArtifact(ctx, art.URI)
	if err != nil || !bytes.Equal(gotArt.Data, artData) {
		t.Fatalf("重启后读取 artifact 失败: got=%+v err=%v", gotArt, err)
	}

	// 项目活记忆与 FTS5 索引恢复
	gotMem, err := reopened.GetMemory(ctx, mem.ID)
	if err != nil || gotMem.Note != mem.Note || !slices.Equal(gotMem.SourceRefs, []string{art.URI}) {
		t.Fatalf("重启后 GetMemory 异常: got=%+v err=%v", gotMem, err)
	}
	memHits, err := reopened.SearchMemory(ctx, "proj-persist", "持久化记忆 SQLite", 5)
	if err != nil || len(memHits) != 1 || memHits[0].ID != mem.ID {
		t.Fatalf("重启后 SearchMemory 异常: hits=%+v err=%v", memHits, err)
	}

	// Swarm 恢复（保留初始 CreatedAt）
	sw1, err := reopened.GetSwarm(ctx, "sw-1")
	if err != nil {
		t.Fatalf("重启后 GetSwarm 失败: %v", err)
	}
	if sw1.Title != "更新后标题" || sw1.Status != core.SwarmStatusStopped || !sw1.CreatedAt.Equal(t0) || !sw1.UpdatedAt.Equal(t1) {
		t.Fatalf("重启后 SwarmInfo 不匹配: %+v", sw1)
	}
	swarms, err := reopened.ListSwarms(ctx)
	if err != nil || len(swarms) != 2 || swarms[0].ID != "sw-2" || swarms[1].ID != "sw-1" {
		t.Fatalf("重启后 ListSwarms 异常: swarms=%+v err=%v", swarms, err)
	}

	// Agent 恢复（nil 与非 nil Footprint 指针精确还原）
	ag1, err := reopened.GetAgent(ctx, "sw-1", "storage-dev")
	if err != nil {
		t.Fatalf("重启后 GetAgent(storage-dev) 失败: %v", err)
	}
	if ag1.Footprint == nil || ag1.Footprint.CompactCount != nil || ag1.Footprint.FillRatio != nil || ag1.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("重启后 storage-dev Footprint 指针语义漂移: %+v", ag1.Footprint)
	}
	ag2, err := reopened.GetAgent(ctx, "sw-1", "verifier")
	if err != nil {
		t.Fatalf("重启后 GetAgent(verifier) 失败: %v", err)
	}
	if ag2.Footprint == nil || ag2.Footprint.CompactCount == nil || *ag2.Footprint.CompactCount != 0 ||
		ag2.Footprint.FillRatio == nil || *ag2.Footprint.FillRatio != 0.37 {
		t.Fatalf("重启后 verifier Footprint 数值指针丢失: %+v", ag2.Footprint)
	}
	agents, err := reopened.ListAgents(ctx, "sw-1")
	if err != nil || len(agents) != 2 || agents[0].Name != "storage-dev" || agents[1].Name != "verifier" {
		t.Fatalf("重启后 ListAgents 异常: agents=%+v err=%v", agents, err)
	}

	// Debate 恢复
	deb, err := reopened.GetDebate(ctx, "deb-1")
	if err != nil {
		t.Fatalf("重启后 GetDebate 失败: %v", err)
	}
	if deb.Status != core.DebateStatusDone || len(deb.Participants) != 2 || deb.CompletedAt == nil || !deb.CompletedAt.Equal(t2) {
		t.Fatalf("重启后 Debate 异常: %+v", deb)
	}
	debates, err := reopened.ListDebates(ctx, "sw-1")
	if err != nil || len(debates) != 1 || debates[0].ID != "deb-1" {
		t.Fatalf("重启后 ListDebates 异常: debates=%+v err=%v", debates, err)
	}

	// 实体不存在返回 core.ErrNotFound
	if _, err := reopened.GetSwarm(ctx, "missing"); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在 Swarm 期望 ErrNotFound，实际: %v", err)
	}
	if _, err := reopened.GetAgent(ctx, "sw-1", "missing"); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在 Agent 期望 ErrNotFound，实际: %v", err)
	}
	if _, err := reopened.GetDebate(ctx, "missing"); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在 Debate 期望 ErrNotFound，实际: %v", err)
	}
}

func extractSeqs(msgs []core.Message) []int64 {
	out := make([]int64, len(msgs))
	for i, m := range msgs {
		out[i] = m.Seq
	}
	return out
}
