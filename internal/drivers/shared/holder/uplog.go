package holder

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

type upstreamDiskRecord struct {
	OpKeyID          string                      `json:"op_key_id"`
	State            holderv1.UpstreamWriteState `json:"state"`
	UpOffset         uint64                      `json:"up_offset"`
	FrameDigest      []byte                      `json:"frame_digest"`
	RecordedAtUnixNs int64                       `json:"recorded_at_unix_ns"`
	Detail           string                      `json:"detail,omitempty"`
}

// UpstreamLog 实现职责 5：持久化上行写日志（WRITTEN@up_offset 与 PARTIAL_STREAM_ISOLATED）。
// 严格遵守 NEVER_SEEN 举证规则：仅当日志完整且旧 control_rev 写者已失效时才可判定未转发，否则诚实返回 UNKNOWN。
type UpstreamLog struct {
	mu           sync.RWMutex
	path         string
	file         *os.File
	nextUpOffset uint64
	truncated    bool
	entries      map[string]upstreamDiskRecord
}

// OpenUpstreamLog 打开或创建上行写日志文件并重放恢复历史写记录。
func OpenUpstreamLog(path string) (*UpstreamLog, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	ul := &UpstreamLog{
		path:         path,
		nextUpOffset: 1,
		entries:      make(map[string]upstreamDiskRecord),
	}
	if err := ul.load(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("打开上行写日志失败: %w", err)
	}
	ul.file = f
	return ul, nil
}

func (u *UpstreamLog) load() error {
	f, err := os.Open(u.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	for {
		var hdr [4]byte
		_, err := io.ReadFull(f, hdr[:])
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			// 尾部截断：严禁推定 NEVER_SEEN，标记 truncated=true 令缺失查账诚实返回 UNKNOWN
			u.truncated = true
			break
		}
		sz := binary.BigEndian.Uint32(hdr[:])
		raw := make([]byte, sz)
		if _, err := io.ReadFull(f, raw); err != nil {
			u.truncated = true
			break
		}
		var rec upstreamDiskRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			u.truncated = true
			break
		}
		u.entries[rec.OpKeyID] = rec
		if rec.UpOffset >= u.nextUpOffset {
			u.nextUpOffset = rec.UpOffset + 1
		}
	}
	return nil
}

// FindExisting 检查 op_key 是否已在上行写日志中存在记录，以及帧摘要是否一致。
func (u *UpstreamLog) FindExisting(key *nervv1.OpKey, frameDigest []byte) (upstreamDiskRecord, bool, bool) {
	id := shared.OpKeyID(key)
	u.mu.RLock()
	rec, ok := u.entries[id]
	u.mu.RUnlock()
	if !ok {
		return upstreamDiskRecord{}, false, false
	}
	return rec, true, bytes.Equal(rec.FrameDigest, frameDigest)
}

// AppendRecord 持久化并 fsync 一条上行写结果记录（WRITTEN@up_offset 或 PARTIAL_STREAM_ISOLATED）。
func (u *UpstreamLog) AppendRecord(key *nervv1.OpKey, state holderv1.UpstreamWriteState, frameDigest []byte, detail string) (upstreamDiskRecord, error) {
	u.mu.Lock()
	defer u.mu.Unlock()

	rec := upstreamDiskRecord{
		OpKeyID:          shared.OpKeyID(key),
		State:            state,
		UpOffset:         u.nextUpOffset,
		FrameDigest:      append([]byte(nil), frameDigest...),
		RecordedAtUnixNs: time.Now().UnixNano(),
		Detail:           detail,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return upstreamDiskRecord{}, err
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(raw)))
	if err := writeAllBytes(u.file, hdr[:]); err != nil {
		return upstreamDiskRecord{}, err
	}
	if err := writeAllBytes(u.file, raw); err != nil {
		return upstreamDiskRecord{}, err
	}
	if err := u.file.Sync(); err != nil {
		return upstreamDiskRecord{}, err
	}
	u.nextUpOffset++
	u.entries[rec.OpKeyID] = rec
	return rec, nil
}

// Lookup 执行不依赖存活连接的上行写日志核查。
func (u *UpstreamLog) Lookup(key *nervv1.OpKey, oldControlRevInvalidated bool) *holderv1.LookupUpstreamResponse {
	id := shared.OpKeyID(key)
	u.mu.RLock()
	rec, ok := u.entries[id]
	truncated := u.truncated
	u.mu.RUnlock()

	if ok {
		resp := &holderv1.LookupUpstreamResponse{
			State:                    rec.State,
			UpOffset:                 rec.UpOffset,
			FrameDigest:              append([]byte(nil), rec.FrameDigest...),
			OldControlRevInvalidated: oldControlRevInvalidated,
			RecordedAtUnixNs:         rec.RecordedAtUnixNs,
			Detail:                   rec.Detail,
		}
		if rec.State == holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
			resp.OpResult = shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
				EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				DeliveryStage:  "driver_accepted",
				EffectDigest:   append([]byte(nil), rec.FrameDigest...),
				HolderUpOffset: rec.UpOffset,
			})
		} else {
			resp.ErrorCode = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
			resp.OpResult = shared.NewUnknownResult(key, rec.Detail)
		}
		return resp
	}
	// 严格举证规则：缺乏日志完整且旧 control_rev 写者已失效证据时，严禁推定 NEVER_SEEN
	if truncated || !oldControlRevInvalidated {
		reason := "未见写入记录且旧 control_rev 写者尚未证伪，诚实上报 UNKNOWN"
		if truncated {
			reason = "上行写日志存在截断，状态不可证，诚实上报 UNKNOWN"
		}
		return &holderv1.LookupUpstreamResponse{
			State:                    holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_UNKNOWN,
			OldControlRevInvalidated: oldControlRevInvalidated,
			Detail:                   reason,
			ErrorCode:                nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:                 shared.NewUnknownResult(key, reason),
		}
	}
	reason := "上行写日志完整且旧 control_rev 写者已失效，确认从未写入 stdin"
	return &holderv1.LookupUpstreamResponse{
		State:                    holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN,
		OldControlRevInvalidated: true,
		Detail:                   reason,
		ErrorCode:                nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
		OpResult:                 shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, reason),
	}
}

// Close 关闭上行写日志文件。
func (u *UpstreamLog) Close() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.file != nil {
		err := u.file.Close()
		u.file = nil
		return err
	}
	return nil
}
