// Package holder 实现 nerv-holder（nervd holder）的 5 项极窄职责。
// 零业务逻辑、不碰 local-state.db、绝不因下游消费慢停止读取 stdout/stderr。
package holder

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	"google.golang.org/protobuf/proto"
)

const (
	defaultRingCapacityBytes   uint64 = 16 * 1024 * 1024 // 默认 16 MiB 帧对齐下行环
	defaultStderrCapacityBytes uint64 = 2 * 1024 * 1024  // 默认 2 MiB 独立 stderr 滚动日志
	ringSegmentPrefix                 = "ring-"
	ringSegmentSuffix                 = ".seg"
)

type ringRecordMeta struct {
	offset  uint64
	segID   uint64
	filePos int64
	diskLen uint64
}

// RingLog 落盘协议帧对齐环形日志。
// 淘汰严格以完整帧为单位，记录最小可用偏移 firstAvailableOffset 与已确认偏移 ackedOffset，
// 当淘汰覆盖了尚未确认消费的帧或消费端请求已淘汰偏移时，诚实构造 GapNotice。
type RingLog struct {
	mu                   sync.Mutex
	dir                  string
	capacityBytes        uint64
	segmentTargetBytes   uint64
	nextOffset           uint64
	firstAvailableOffset uint64
	ackedOffset          uint64
	gapDetected          bool
	gapReason            string
	totalBytes           uint64

	records     []ringRecordMeta
	activeSegID uint64
	activeFile  *os.File
	activeSize  uint64
	segRefCount map[uint64]int
}

// OpenRingLog 在指定目录打开或新建帧对齐环形日志。
func OpenRingLog(dir string, capacityBytes uint64) (*RingLog, error) {
	if dir == "" {
		return nil, errors.New("ring log 目录不能为空")
	}
	if capacityBytes == 0 {
		capacityBytes = defaultRingCapacityBytes
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 ring log 目录失败: %w", err)
	}
	segTarget := capacityBytes / 4
	if segTarget < 4096 {
		segTarget = 4096
	}
	rl := &RingLog{
		dir:                dir,
		capacityBytes:      capacityBytes,
		segmentTargetBytes: segTarget,
		nextOffset:         1,
		segRefCount:        make(map[uint64]int),
	}
	if err := rl.loadExisting(); err != nil {
		return nil, err
	}
	if err := rl.openNewSegment(); err != nil {
		return nil, err
	}
	return rl, nil
}

func (rl *RingLog) loadExisting() error {
	entries, err := os.ReadDir(rl.dir)
	if err != nil {
		return err
	}
	var segIDs []uint64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, ringSegmentPrefix) || !strings.HasSuffix(name, ringSegmentSuffix) {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, ringSegmentPrefix), ringSegmentSuffix)
		id, convErr := strconv.ParseUint(numStr, 10, 64)
		if convErr != nil {
			continue
		}
		segIDs = append(segIDs, id)
	}
	sort.Slice(segIDs, func(i, j int) bool { return segIDs[i] < segIDs[j] })

	for _, id := range segIDs {
		path := rl.segmentPath(id)
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		var pos int64
		for {
			var hdr [4]byte
			if _, err := io.ReadFull(f, hdr[:]); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					break
				}
				_ = f.Close()
				return err
			}
			sz := binary.BigEndian.Uint32(hdr[:])
			raw := make([]byte, sz)
			if _, err := io.ReadFull(f, raw); err != nil {
				break
			}
			var frame holderv1.DownstreamEventFrame
			if err := proto.Unmarshal(raw, &frame); err != nil {
				break
			}
			diskLen := uint64(4 + sz)
			rl.records = append(rl.records, ringRecordMeta{
				offset:  frame.GetOffset(),
				segID:   id,
				filePos: pos,
				diskLen: diskLen,
			})
			rl.segRefCount[id]++
			rl.totalBytes += diskLen
			if rl.firstAvailableOffset == 0 || frame.GetOffset() < rl.firstAvailableOffset {
				rl.firstAvailableOffset = frame.GetOffset()
			}
			if frame.GetOffset() >= rl.nextOffset {
				rl.nextOffset = frame.GetOffset() + 1
			}
			pos += int64(diskLen)
		}
		_ = f.Close()
		rl.activeSegID = id
	}
	return nil
}

func (rl *RingLog) segmentPath(id uint64) string {
	return filepath.Join(rl.dir, fmt.Sprintf("%s%06d%s", ringSegmentPrefix, id, ringSegmentSuffix))
}

func (rl *RingLog) openNewSegment() error {
	if rl.activeFile != nil {
		_ = rl.activeFile.Close()
		rl.activeFile = nil
	}
	rl.activeSegID++
	f, err := os.OpenFile(rl.segmentPath(rl.activeSegID), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("打开 ring segment 失败: %w", err)
	}
	rl.activeFile = f
	rl.activeSize = 0
	return nil
}

// Append 追加一条完整协议帧至落盘环形日志，按帧边界执行超容淘汰并返回分配的 offset。
func (rl *RingLog) Append(channel holderv1.OutputChannel, mode holderv1.FramingMode, payload []byte, nowUnixNs int64) (*holderv1.DownstreamEventFrame, *holderv1.GapNotice, error) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	offset := rl.nextOffset
	rl.nextOffset++

	frame := &holderv1.DownstreamEventFrame{
		Offset:           offset,
		Channel:          channel,
		FramingMode:      mode,
		Payload:          append([]byte(nil), payload...),
		RecordedAtUnixNs: nowUnixNs,
	}
	raw, err := proto.Marshal(frame)
	if err != nil {
		return nil, nil, err
	}
	diskLen := uint64(4 + len(raw))

	if rl.activeSize > 0 && rl.activeSize+diskLen > rl.segmentTargetBytes {
		if err := rl.openNewSegment(); err != nil {
			return nil, nil, err
		}
	}

	pos := int64(rl.activeSize)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(raw)))
	if err := writeAllBytes(rl.activeFile, hdr[:]); err != nil {
		return nil, nil, err
	}
	if err := writeAllBytes(rl.activeFile, raw); err != nil {
		return nil, nil, err
	}

	rl.activeSize += diskLen
	rl.totalBytes += diskLen
	rl.records = append(rl.records, ringRecordMeta{
		offset:  offset,
		segID:   rl.activeSegID,
		filePos: pos,
		diskLen: diskLen,
	})
	rl.segRefCount[rl.activeSegID]++
	if rl.firstAvailableOffset == 0 {
		rl.firstAvailableOffset = offset
	}

	// 按完整帧边界淘汰最旧记录（至少保留当前最新帧，绝不切碎半条 JSON）
	var evictedGap *holderv1.GapNotice
	for len(rl.records) > 1 && rl.totalBytes > rl.capacityBytes {
		oldest := rl.records[0]
		rl.records = rl.records[1:]
		rl.totalBytes -= oldest.diskLen
		rl.segRefCount[oldest.segID]--
		if rl.segRefCount[oldest.segID] <= 0 {
			delete(rl.segRefCount, oldest.segID)
			if oldest.segID != rl.activeSegID {
				_ = os.Remove(rl.segmentPath(oldest.segID))
			}
		}
		if oldest.offset > rl.ackedOffset {
			rl.gapDetected = true
			rl.gapReason = fmt.Sprintf("环形日志容量 %d 字节已满，淘汰了未确认帧 offset=%d", rl.capacityBytes, oldest.offset)
		}
	}
	if len(rl.records) > 0 {
		rl.firstAvailableOffset = rl.records[0].offset
	}
	if rl.gapDetected && rl.ackedOffset+1 < rl.firstAvailableOffset {
		evictedGap = &holderv1.GapNotice{
			RequestedOffset:      rl.ackedOffset,
			FirstAvailableOffset: rl.firstAvailableOffset,
			Reason:               rl.gapReason,
		}
	}
	return frame, evictedGap, nil
}

// LastOffset 返回环形日志当前已写入的最大帧偏移（空环返回 0）。
func (rl *RingLog) LastOffset() uint64 {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if rl.nextOffset <= 1 {
		return 0
	}
	return rl.nextOffset - 1
}

// Ack 推进消费端在 local-state.db 同事务落完导出事实后确认的偏移。
func (rl *RingLog) Ack(offset uint64) uint64 {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if offset > rl.ackedOffset {
		rl.ackedOffset = offset
	}
	if rl.ackedOffset+1 >= rl.firstAvailableOffset {
		rl.gapDetected = false
		rl.gapReason = ""
	}
	return rl.ackedOffset
}

// RecordFrameError 当下行流遇到 FRAME_TOO_LARGE 等帧边界破坏错误时记录显式缺口。
func (rl *RingLog) RecordFrameError(reason string) *holderv1.GapNotice {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	rl.gapDetected = true
	rl.gapReason = reason
	return &holderv1.GapNotice{
		RequestedOffset:      rl.ackedOffset,
		FirstAvailableOffset: rl.nextOffset,
		Reason:               reason,
	}
}

// ReadAfter 按协议帧边界续读 offset > afterOffset 的全部可用帧。
// 若 afterOffset 之后的帧已被环形日志淘汰，立即返回非空 GapNotice。
func (rl *RingLog) ReadAfter(afterOffset uint64) ([]*holderv1.DownstreamEventFrame, *holderv1.GapNotice, error) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	if len(rl.records) == 0 {
		if rl.gapDetected {
			return nil, &holderv1.GapNotice{
				RequestedOffset:      afterOffset,
				FirstAvailableOffset: rl.nextOffset,
				Reason:               rl.gapReason,
			}, nil
		}
		return nil, nil, nil
	}

	var gap *holderv1.GapNotice
	if afterOffset+1 < rl.firstAvailableOffset {
		reason := rl.gapReason
		if reason == "" {
			reason = fmt.Sprintf("请求续读 offset=%d 之后的帧已被环形日志淘汰，当前最早完整帧 offset=%d", afterOffset, rl.firstAvailableOffset)
		}
		gap = &holderv1.GapNotice{
			RequestedOffset:      afterOffset,
			FirstAvailableOffset: rl.firstAvailableOffset,
			Reason:               reason,
		}
		return nil, gap, nil
	}

	// 二分定位首个 offset > afterOffset 的记录
	idx := sort.Search(len(rl.records), func(i int) bool {
		return rl.records[i].offset > afterOffset
	})
	if idx >= len(rl.records) {
		return nil, nil, nil
	}

	out := make([]*holderv1.DownstreamEventFrame, 0, len(rl.records)-idx)
	openFiles := make(map[uint64]*os.File)
	defer func() {
		for _, f := range openFiles {
			_ = f.Close()
		}
	}()

	for _, meta := range rl.records[idx:] {
		f := openFiles[meta.segID]
		if f == nil {
			var err error
			f, err = os.Open(rl.segmentPath(meta.segID))
			if err != nil {
				return nil, nil, fmt.Errorf("读取 ring segment %d 失败: %w", meta.segID, err)
			}
			openFiles[meta.segID] = f
		}
		if _, err := f.Seek(meta.filePos, io.SeekStart); err != nil {
			return nil, nil, err
		}
		var hdr [4]byte
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			return nil, nil, err
		}
		sz := binary.BigEndian.Uint32(hdr[:])
		raw := make([]byte, sz)
		if _, err := io.ReadFull(f, raw); err != nil {
			return nil, nil, err
		}
		frame := new(holderv1.DownstreamEventFrame)
		if err := proto.Unmarshal(raw, frame); err != nil {
			return nil, nil, err
		}
		out = append(out, frame)
	}
	return out, nil, nil
}

// Close 关闭当前活跃段文件。
func (rl *RingLog) Close() error {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if rl.activeFile != nil {
		err := rl.activeFile.Close()
		rl.activeFile = nil
		return err
	}
	return nil
}

// StderrLog 独立有界滚动 stderr 诊断日志（双路分泵，允许淘汰旧诊断，绝不反压协议 stdout）。
type StderrLog struct {
	mu           sync.Mutex
	path         string
	maxBytes     uint64
	writtenBytes uint64
	totalDrained uint64
	file         *os.File
}

// OpenStderrLog 创建或打开滚动 stderr 诊断日志文件。
func OpenStderrLog(path string, maxBytes uint64) (*StderrLog, error) {
	if maxBytes == 0 {
		maxBytes = defaultStderrCapacityBytes
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	return &StderrLog{
		path:     path,
		maxBytes: maxBytes,
		file:     f,
	}, nil
}

// Write 写入诊断字节；超过单文件限额时自动滚动覆写 .prev，确保永不阻塞与磁盘有界。
func (s *StderrLog) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return len(p), nil
	}
	if s.writtenBytes+uint64(len(p)) > s.maxBytes {
		_ = s.file.Close()
		_ = os.Rename(s.path, s.path+".prev")
		f, err := os.OpenFile(s.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			s.file = nil
			return len(p), nil
		}
		s.file = f
		s.writtenBytes = 0
	}
	n, err := s.file.Write(p)
	s.writtenBytes += uint64(n)
	s.totalDrained += uint64(len(p))
	return len(p), err
}

// TotalDrained 返回已排空的 stderr 总字节数（用于单测验证 4MB+ 排空无死锁）。
func (s *StderrLog) TotalDrained() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalDrained
}

// Close 关闭 stderr 日志文件。
func (s *StderrLog) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil {
		err := s.file.Close()
		s.file = nil
		return err
	}
	return nil
}

func writeAllBytes(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
