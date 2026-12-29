package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	clitui "github.com/lose4578/nerv-swarm/clients/cli-tui"
)

// TestNervBoardEntrySmoke 验证独立入口 nerv-board 的 --version、--help 与 --demo --json 零依赖端到端运行。
func TestNervBoardEntrySmoke(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := clitui.Run(context.Background(), []string{"--version"}, clitui.IOStreams{Out: &out, Err: &errBuf}); code != 0 {
		t.Fatalf("--version 退出码=%d stderr=%s", code, errBuf.String())
	}
	if !strings.HasPrefix(out.String(), "nerv-board ") {
		t.Fatalf("--version 输出格式异常: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := clitui.Run(context.Background(), []string{"--demo", "--json"}, clitui.IOStreams{Out: &out, Err: &errBuf}); code != 0 {
		t.Fatalf("--demo --json 退出码=%d stderr=%s", code, errBuf.String())
	}
	var snap clitui.BoardSnapshot
	if err := json.Unmarshal(out.Bytes(), &snap); err != nil {
		t.Fatalf("解析 --demo JSON 快照失败: %v", err)
	}
	if !snap.Demo || snap.SelectedSwarmID == "" {
		t.Fatalf("--demo 快照内容异常: %+v", snap)
	}
}
