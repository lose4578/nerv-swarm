package clitui

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/mattn/go-isatty"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// IOStreams 封装命令行标准输入输出流，便于单测注入与管道探测。
type IOStreams struct {
	In       io.Reader
	Out      io.Writer
	Err      io.Writer
	ForceTTY *bool // 单测可覆写 TTY 探测结果；nil 时按 isatty 自动探测
}

// StdIO 返回绑定进程标准流的配置。
func StdIO() IOStreams {
	return IOStreams{
		In:  os.Stdin,
		Out: os.Stdout,
		Err: os.Stderr,
	}
}

// IsTTY 判断输出流是否为交互终端。
func (s IOStreams) IsTTY() bool {
	if s.ForceTTY != nil {
		return *s.ForceTTY
	}
	f, ok := s.Out.(*os.File)
	if !ok {
		return false
	}
	fd := f.Fd()
	return isatty.IsTerminal(fd) || isatty.IsCygwinTerminal(fd)
}

// OutputFormat 标识最终生效的输出格式（json 或 table）。
type OutputFormat int

const (
	FormatAuto OutputFormat = iota
	FormatJSON
	FormatTable
)

// ResolveFormat 根据显式 flag 与管道自动探测决定输出模式（TTY→table，管道→json）。
func ResolveFormat(g GlobalConfig, streams IOStreams) OutputFormat {
	if g.JSON {
		return FormatJSON
	}
	if g.Table {
		return FormatTable
	}
	if streams.IsTTY() {
		return FormatTable
	}
	return FormatJSON
}

// WriteJSON 将任意 Go 值或 Protobuf 消息序列化为规范 JSON 并写入 w。
func WriteJSON(w io.Writer, v any) error {
	if msg, ok := v.(proto.Message); ok {
		b, err := protojson.MarshalOptions{
			Multiline:       true,
			Indent:          "  ",
			EmitUnpopulated: false,
			UseProtoNames:   true,
		}.Marshal(msg)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, "%s\n", b)
		return err
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

// WriteTable 以对齐的紧凑表格写入标准输出。
func WriteTable(w io.Writer, headers []string, rows [][]string) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if len(headers) > 0 {
		if _, err := fmt.Fprintln(tw, strings.Join(headers, "\t")); err != nil {
			return err
		}
	}
	for _, row := range rows {
		if _, err := fmt.Fprintln(tw, strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// WriteKV 以键值对紧凑表格写入标准输出。
func WriteKV(w io.Writer, pairs [][2]string) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	for _, kv := range pairs {
		if _, err := fmt.Fprintf(tw, "%s:\t%s\n", kv[0], kv[1]); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// WriteError 按当前格式输出确定性错误（JSON 模式严格遵守 {"error":{"kind","message","hint","action_ref"}}）。
func WriteError(streams IOStreams, format OutputFormat, err *CLIError) {
	if format == FormatJSON {
		_ = WriteJSON(streams.Err, errorEnvelope{Error: err})
		return
	}
	fmt.Fprintf(streams.Err, "错误 [%s] (exit=%d): %s\n", err.Kind, err.Code, err.Message)
	if err.ActionRef != "" {
		fmt.Fprintf(streams.Err, "关联引用: %s\n", err.ActionRef)
	}
	if err.Hint != "" {
		fmt.Fprintf(streams.Err, "提示: %s\n", err.Hint)
	}
}
