// Package shared 提供 M5 各异构驱动共享的基础设施（帧读取、注册表、能力矩阵、幂等账本与 UDS holder 客户端）。
// 本包严禁使用 bufio.Scanner，严禁导入本地存储或跨模块依赖。
package shared

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultMaxFrameBytes 默认单帧最大字节数（4 MiB，轻松覆盖 256KB / 2MB 实测大报文）。
	DefaultMaxFrameBytes uint32 = 4 * 1024 * 1024
	// DefaultHolderFrameMaxBytes 默认 holder UDS 长度前缀控制帧上限（8 MiB）。
	DefaultHolderFrameMaxBytes uint32 = 8 * 1024 * 1024
)

// ErrFrameTooLarge 表示单帧超过 max_frame_bytes 上限，上层必须拒绝截断并转入 Gap 或错误态。
var ErrFrameTooLarge = spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "协议帧超过 max_frame_bytes 上限")

// FrameReader 基于 bufio.Reader 实现有界流式协议帧读取器（严格禁用 bufio.Scanner）。
// 支持 NDJSON、Content-Length 与 RAW 三种传输组帧方式，超限时保证帧边界不发生错位。
type FrameReader struct {
	br       *bufio.Reader
	mode     holderv1.FramingMode
	maxBytes uint32
}

// NewFrameReader 创建指定组帧模式与单帧上限的流式帧读取器。
func NewFrameReader(r io.Reader, mode holderv1.FramingMode, maxBytes uint32) *FrameReader {
	if maxBytes == 0 {
		maxBytes = DefaultMaxFrameBytes
	}
	if mode == holderv1.FramingMode_FRAMING_MODE_UNSPECIFIED {
		mode = holderv1.FramingMode_FRAMING_MODE_NDJSON
	}
	bufSize := 64 * 1024
	if int(maxBytes) < bufSize {
		bufSize = int(maxBytes)
		if bufSize < 4096 {
			bufSize = 4096
		}
	}
	return &FrameReader{
		br:       bufio.NewReaderSize(r, bufSize),
		mode:     mode,
		maxBytes: maxBytes,
	}
}

// NextFrame 读取下一条完整协议帧。若超过 maxBytes 返回包装了 ERROR_CODE_FRAME_TOO_LARGE 的错误，
// 并在 NDJSON / Content-Length 模式下自动排空该超长帧的剩余字节，确保后续读取不从半帧错位开始。
func (fr *FrameReader) NextFrame() ([]byte, error) {
	switch fr.mode {
	case holderv1.FramingMode_FRAMING_MODE_NDJSON:
		return fr.readNDJSON()
	case holderv1.FramingMode_FRAMING_MODE_CONTENT_LENGTH:
		return fr.readContentLength()
	case holderv1.FramingMode_FRAMING_MODE_RAW:
		return fr.readRaw()
	default:
		return nil, fmt.Errorf("不支持的组帧模式: %v", fr.mode)
	}
}

func (fr *FrameReader) readNDJSON() ([]byte, error) {
	var buf bytes.Buffer
	limit := int(fr.maxBytes)
	oversized := false

	for {
		chunk, err := fr.br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !oversized {
				if buf.Len()+len(chunk) > limit {
					oversized = true
					buf.Reset()
				} else {
					buf.Write(chunk)
				}
			}
			continue
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if oversized {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "NDJSON 帧超过上限 %d 字节", fr.maxBytes)
				}
				if buf.Len() == 0 && len(chunk) == 0 {
					return nil, io.EOF
				}
				if buf.Len()+len(chunk) > limit {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "NDJSON 帧超过上限 %d 字节", fr.maxBytes)
				}
				buf.Write(chunk)
				line := trimTrailingCRLF(buf.Bytes())
				if len(line) == 0 {
					return nil, io.EOF
				}
				out := make([]byte, len(line))
				copy(out, line)
				return out, nil
			}
			return nil, err
		}

		// 成功读到 '\n' 结尾，完成本帧边界对齐
		if oversized {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "NDJSON 帧超过上限 %d 字节", fr.maxBytes)
		}
		// 去掉末尾的 \n（及可选 \r）后再校验实际载荷长度
		trimmed := trimTrailingCRLF(chunk)
		if buf.Len() == 0 && len(trimmed) == 0 {
			// 跳过协议流中的空心跳行
			continue
		}
		if buf.Len()+len(trimmed) > limit {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "NDJSON 帧超过上限 %d 字节", fr.maxBytes)
		}
		buf.Write(chunk)
		line := trimTrailingCRLF(buf.Bytes())
		if len(line) == 0 {
			buf.Reset()
			continue
		}
		out := make([]byte, len(line))
		copy(out, line)
		return out, nil
	}
}

func (fr *FrameReader) readContentLength() ([]byte, error) {
	const maxHeaderLineBytes = 8192
	contentLength := -1

	for {
		line, err := readBoundedLine(fr.br, maxHeaderLineBytes)
		if err != nil {
			return nil, err
		}
		if len(line) == 0 {
			if contentLength < 0 {
				continue
			}
			break
		}
		k, v, ok := strings.Cut(string(line), ":")
		if !ok {
			return nil, fmt.Errorf("非法 Content-Length 协议头: %q", string(line))
		}
		if strings.EqualFold(strings.TrimSpace(k), "Content-Length") {
			n, convErr := strconv.Atoi(strings.TrimSpace(v))
			if convErr != nil || n < 0 {
				return nil, fmt.Errorf("非法 Content-Length 数值: %q", strings.TrimSpace(v))
			}
			contentLength = n
		}
	}

	if contentLength > int(fr.maxBytes) {
		// 排空超长帧载荷以保持流边界对齐，同时显式返回 FRAME_TOO_LARGE
		if _, err := io.CopyN(io.Discard, fr.br, int64(contentLength)); err != nil {
			return nil, fmt.Errorf("超长 Content-Length 帧排空失败: %w", err)
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "Content-Length 帧 %d 字节超过上限 %d", contentLength, fr.maxBytes)
	}

	payload := make([]byte, contentLength)
	if _, err := io.ReadFull(fr.br, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func (fr *FrameReader) readRaw() ([]byte, error) {
	chunkSize := int(fr.maxBytes)
	if chunkSize > 64*1024 {
		chunkSize = 64 * 1024
	}
	buf := make([]byte, chunkSize)
	n, err := fr.br.Read(buf)
	if n > 0 {
		return buf[:n], nil
	}
	return nil, err
}

func readBoundedLine(br *bufio.Reader, maxLen int) ([]byte, error) {
	var buf bytes.Buffer
	for {
		chunk, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if buf.Len()+len(chunk) > maxLen {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "协议头行超过上限 %d 字节", maxLen)
			}
			buf.Write(chunk)
			continue
		}
		if err != nil {
			return nil, err
		}
		if buf.Len()+len(chunk) > maxLen {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "协议头行超过上限 %d 字节", maxLen)
		}
		buf.Write(chunk)
		return trimTrailingCRLF(buf.Bytes()), nil
	}
}

func trimTrailingCRLF(b []byte) []byte {
	b = bytes.TrimSuffix(b, []byte("\n"))
	b = bytes.TrimSuffix(b, []byte("\r"))
	return b
}

// WriteHolderFrame 向 UDS 连接写入一条 4 字节大端长度前缀的 HolderFrame。
func WriteHolderFrame(w io.Writer, frame *holderv1.HolderFrame) error {
	if frame == nil {
		return errors.New("holder frame 不能为空")
	}
	raw, err := proto.Marshal(frame)
	if err != nil {
		return fmt.Errorf("序列化 HolderFrame 失败: %w", err)
	}
	if len(raw) > int(DefaultHolderFrameMaxBytes) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "HolderFrame %d 字节超过上限 %d", len(raw), DefaultHolderFrameMaxBytes)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(raw)))
	if err := writeAll(w, hdr[:]); err != nil {
		return err
	}
	return writeAll(w, raw)
}

// ReadHolderFrame 从 UDS 连接读取一条 4 字节大端长度前缀的 HolderFrame。
func ReadHolderFrame(r io.Reader, maxBytes uint32) (*holderv1.HolderFrame, error) {
	if maxBytes == 0 {
		maxBytes = DefaultHolderFrameMaxBytes
	}
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(hdr[:])
	if size == 0 {
		return nil, errors.New("收到空 HolderFrame（length=0）")
	}
	if size > maxBytes {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "HolderFrame 长度 %d 超过上限 %d", size, maxBytes)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	frame := new(holderv1.HolderFrame)
	if err := proto.Unmarshal(buf, frame); err != nil {
		return nil, fmt.Errorf("反序列化 HolderFrame 失败: %w", err)
	}
	return frame, nil
}

func writeAll(w io.Writer, data []byte) error {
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
