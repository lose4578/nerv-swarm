package clitui_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	clitui "github.com/nerv-project/nerv/clients/cli-tui"
)

type recordedCmd struct {
	Name string
	Args []string
}

type mockTermRunner struct {
	mu      sync.Mutex
	calls   []recordedCmd
	handler func(name string, args []string) ([]byte, error)
}

func (m *mockTermRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	m.mu.Lock()
	m.calls = append(m.calls, recordedCmd{Name: name, Args: append([]string(nil), args...)})
	h := m.handler
	m.mu.Unlock()
	if h != nil {
		return h(name, args)
	}
	return nil, nil
}

func (m *mockTermRunner) snapshotCalls() []recordedCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]recordedCmd(nil), m.calls...)
}

func fakeProbe(env map[string]string, bins map[string]string, home string) clitui.TermHostProbe {
	return clitui.TermHostProbe{
		Getenv: func(k string) string { return env[k] },
		LookPath: func(file string) (string, error) {
			if p, ok := bins[file]; ok {
				return p, nil
			}
			return "", errors.New("not found")
		},
		HomeDir: func() (string, error) { return home, nil },
		Stat:    os.Stat,
	}
}

func TestDetectTermHostPriorityAndOverrides(t *testing.T) {
	home := t.TempDir()

	// 1. 全量环境变量共存时，必须严格遵守 herdr > tmux > hc > plain
	allEnv := map[string]string{
		"HERDR_ENV":          "1",
		"HERDR_SOCKET_PATH":  "/tmp/herdr.sock",
		"HERDR_WORKSPACE_ID": "wA",
		"HERDR_TAB_ID":       "wA:t1",
		"HERDR_PANE_ID":      "wA:p2",
		"HC_TERMINAL_ID":     "t1m",
		"HC_TERMINAL_SOCKET": "/tmp/hc.sock",
		"TMUX":               "/tmp/tmux-1000/default,123,0",
	}
	allBins := map[string]string{
		"herdr": "/usr/local/bin/herdr",
		"hc":    "/usr/local/bin/hc",
		"tmux":  "/usr/bin/tmux",
	}
	info, err := clitui.DetectTermHost(clitui.TermHostAuto, fakeProbe(allEnv, allBins, home))
	if err != nil {
		t.Fatalf("探测失败: %v", err)
	}
	if info.Kind != clitui.TermHostHerdr || info.HerdrWorkspaceID != "wA" || info.HerdrTabID != "wA:t1" || info.HerdrPaneID != "wA:p2" || info.HerdrSocketPath != "/tmp/herdr.sock" {
		t.Fatalf("最高优先级应命中 herdr，实际: %+v", info)
	}

	// 2. herdr-app/hc 外层嵌套 tmux 时（无 herdr Gen 1），必须优先识别内层具备布局 API 的 tmux
	hcNestedTmuxEnv := map[string]string{
		"HC_TERMINAL_ID":     "t1m",
		"HC_TERMINAL_SOCKET": "/tmp/hc.sock",
		"TMUX":               "/tmp/tmux-1000/default,123,0",
	}
	info, err = clitui.DetectTermHost(clitui.TermHostAuto, fakeProbe(hcNestedTmuxEnv, allBins, home))
	if err != nil {
		t.Fatalf("探测嵌套 tmux 失败: %v", err)
	}
	if info.Kind != clitui.TermHostTmux || info.TmuxBin != "/usr/bin/tmux" {
		t.Fatalf("hc 内嵌套 tmux 应优先命中 tmux，实际: %+v", info)
	}

	// 3. 无 herdr 且无 tmux（或 tmux 不可执行）时降级到 hc（Gen 2）
	info, err = clitui.DetectTermHost(clitui.TermHostAuto, fakeProbe(hcNestedTmuxEnv, map[string]string{}, home))
	if err != nil {
		t.Fatalf("探测 hc 失败: %v", err)
	}
	if info.Kind != clitui.TermHostHC || info.HCTerminalID != "t1m" || info.HCTerminalSocket != "/tmp/hc.sock" {
		t.Fatalf("次优先级应命中 hc（凭 HC_TERMINAL_SOCKET），实际: %+v", info)
	}

	// 4. 普通终端兜底 plain
	info, err = clitui.DetectTermHost(clitui.TermHostAuto, fakeProbe(map[string]string{}, allBins, home))
	if err != nil || info.Kind != clitui.TermHostPlain {
		t.Fatalf("普通终端应命中 plain，实际: info=%+v err=%v", info, err)
	}

	// 5. 显式 --host 覆写与非法值拦截
	info, err = clitui.DetectTermHost(clitui.TermHostHC, fakeProbe(allEnv, allBins, home))
	if err != nil || info.Kind != clitui.TermHostHC {
		t.Fatalf("--host hc 覆写失败: info=%+v err=%v", info, err)
	}
	info, err = clitui.DetectTermHost(clitui.TermHostTmux, fakeProbe(allEnv, allBins, home))
	if err != nil || info.Kind != clitui.TermHostTmux {
		t.Fatalf("--host tmux 覆写失败: info=%+v err=%v", info, err)
	}
	if _, err := clitui.DetectTermHost("screen", fakeProbe(allEnv, allBins, home)); err == nil {
		t.Fatal("非法 --host 应报错")
	}
}

func TestLaunchBoardInHerdrSplitTabPopupAndHelpers(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	host := clitui.TermHostInfo{
		Kind:             clitui.TermHostHerdr,
		HerdrBin:         "/bin/herdr",
		HerdrSocketPath:  filepath.Join(home, "herdr.sock"),
		HerdrWorkspaceID: "w1",
		HerdrTabID:       "w1:t1",
		HerdrPaneID:      "w1:p1",
	}

	// 1. --split auto 宽屏 (>=140) 选 right，严格按 layout -> split -> rename -> run 四步调用
	runner := &mockTermRunner{
		handler: func(name string, args []string) ([]byte, error) {
			if len(args) >= 2 && args[0] == "pane" && args[1] == "layout" {
				return []byte(`{"ok":true,"result":{"layout":{"focused_pane_id":"w1:p1","panes":[{"pane_id":"w1:p1","focused":true,"rect":{"x":0,"y":0,"width":160,"height":45}}]}}}`), nil
			}
			if len(args) >= 2 && args[0] == "pane" && args[1] == "split" {
				return []byte(`{"ok":true,"result":{"pane":{"pane_id":"w1:p9"}}}`), nil
			}
			return []byte(`{"ok":true}`), nil
		},
	}
	res, err := clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:        host,
		Mode:        clitui.BoardLaunchSplit,
		SplitDir:    "auto",
		Cwd:         "/work/repo",
		NervctlBin:  "/usr/local/bin/nervctl",
		ForwardArgs: []string{"--endpoint", "http://127.0.0.1:7420", "--swarm", "sw-1"},
		HomeDir:     home,
		Runner:      runner,
		Probe:       fakeProbe(nil, nil, home),
	})
	if err != nil {
		t.Fatalf("herdr split auto 失败: %v", err)
	}
	if res.Direction != "right" || res.PaneID != "w1:p9" || res.ActualAction != "herdr_split" {
		t.Fatalf("herdr split 结果不符: %+v", res)
	}
	calls := runner.snapshotCalls()
	if len(calls) != 4 {
		t.Fatalf("herdr split auto 应执行 4 条命令，实际 %d: %+v", len(calls), calls)
	}
	wantSplit := []string{"pane", "split", "--current", "--direction", "right", "--ratio", "0.35", "--cwd", "/work/repo", "--focus"}
	if !reflect.DeepEqual(calls[1].Args, wantSplit) {
		t.Fatalf("pane split 参数不符:\n got=%v\nwant=%v", calls[1].Args, wantSplit)
	}
	wantRename := []string{"pane", "rename", "w1:p9", "nerv"}
	if !reflect.DeepEqual(calls[2].Args, wantRename) {
		t.Fatalf("pane rename 参数不符: got=%v want=%v", calls[2].Args, wantRename)
	}
	if calls[3].Args[0] != "pane" || calls[3].Args[1] != "run" || calls[3].Args[2] != "w1:p9" ||
		!strings.HasPrefix(calls[3].Args[3], "exec /usr/local/bin/nervctl board --endpoint http://127.0.0.1:7420 --swarm sw-1") {
		t.Fatalf("pane run 参数不符: %v", calls[3].Args)
	}

	// 2. --split auto 窄屏 (<140) 选 down
	narrowRunner := &mockTermRunner{
		handler: func(_ string, args []string) ([]byte, error) {
			if len(args) >= 2 && args[0] == "pane" && args[1] == "layout" {
				return []byte(`{"ok":true,"result":{"layout":{"panes":[{"pane_id":"w1:p1","focused":true,"rect":{"width":110,"height":40}}]}}}`), nil
			}
			if len(args) >= 2 && args[0] == "pane" && args[1] == "split" {
				return []byte(`{"ok":true,"result":{"pane":{"pane_id":"w1:p10"}}}`), nil
			}
			return []byte(`{"ok":true}`), nil
		},
	}
	res, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       host,
		Mode:       clitui.BoardLaunchSplit,
		SplitDir:   "auto",
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		Runner:     narrowRunner,
		Probe:      fakeProbe(nil, nil, home),
	})
	if err != nil || res.Direction != "down" {
		t.Fatalf("窄屏应选择 down，实际 res=%+v err=%v", res, err)
	}

	// 3. --tab 走 tab create -> pane run <root_pane_id>
	tabRunner := &mockTermRunner{
		handler: func(_ string, args []string) ([]byte, error) {
			if len(args) >= 2 && args[0] == "tab" && args[1] == "create" {
				return []byte(`{"ok":true,"result":{"tab":{"tab_id":"w1:t5"},"root_pane":{"pane_id":"w1:p20"}}}`), nil
			}
			return []byte(`{"ok":true}`), nil
		},
	}
	res, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       host,
		Mode:       clitui.BoardLaunchTab,
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		Runner:     tabRunner,
		Probe:      fakeProbe(nil, nil, home),
	})
	if err != nil || res.PaneID != "w1:p20" || res.ActualAction != "herdr_tab" {
		t.Fatalf("herdr tab 创建失败: res=%+v err=%v", res, err)
	}
	tabCalls := tabRunner.snapshotCalls()
	wantTabCreate := []string{"tab", "create", "--workspace", "w1", "--label", "nerv", "--cwd", "/work/repo", "--focus"}
	if len(tabCalls) != 2 || !reflect.DeepEqual(tabCalls[0].Args, wantTabCreate) || tabCalls[1].Args[2] != "w1:p20" {
		t.Fatalf("herdr tab 参数不符: %+v", tabCalls)
	}

	// 4. --popup 无插件时经 LaunchResult.Notice 返回单次提示（prefix+alt+n / nervctl install herdr）并干净回落 --split
	res, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       host,
		Mode:       clitui.BoardLaunchPopup,
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		HomeDir:    home,
		Runner:     narrowRunner,
		Probe:      fakeProbe(nil, nil, home),
	})
	if err != nil || res.ActualAction != "herdr_split_fallback" {
		t.Fatalf("无插件时应干净回落 split，实际 res=%+v err=%v", res, err)
	}
	if !strings.Contains(res.Notice, "prefix+alt+n") || !strings.Contains(res.Notice, "nervctl install herdr") {
		t.Fatalf("缺少回落提示文案: %q", res.Notice)
	}

	// 5. --popup 存在用户目录插件清单 + 真实本地 UDS NDJSON 服务端（测真实默认 UDS 通道，并严检禁止传 workspace_id / target_pane_id）
	manifestPath := filepath.Join(home, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml")
	if err := os.MkdirAll(filepath.Dir(manifestPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, []byte("id = \"nerv\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(t.TempDir(), "h.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("监听测试 UDS 失败: %v", err)
	}
	defer ln.Close()
	var gotReq map[string]any
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		conn, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer conn.Close()
		line, _ := bufio.NewReader(conn).ReadBytes('\n')
		_ = json.Unmarshal(line, &gotReq)
		_, _ = conn.Write([]byte(`{"id":"nerv-board-popup","ok":true,"result":{"pane":{"pane_id":"w1:popup1"}}}` + "\n"))
	}()

	hostWithSock := host
	hostWithSock.HerdrSocketPath = sockPath
	res, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       hostWithSock,
		Mode:       clitui.BoardLaunchPopup,
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		ForwardEnv: map[string]string{"NERV_ENDPOINT": "http://127.0.0.1:7420"},
		HomeDir:    home,
		Runner:     narrowRunner,
		Probe:      fakeProbe(nil, nil, home),
	})
	<-srvDone
	if err != nil || res.ActualAction != "herdr_plugin_popup" || res.PaneID != "w1:popup1" {
		t.Fatalf("herdr UDS plugin.pane.open 失败: res=%+v err=%v", res, err)
	}
	if gotReq["method"] != "plugin.pane.open" {
		t.Fatalf("UDS 请求 method 不符: %+v", gotReq)
	}
	params := gotReq["params"].(map[string]any)
	if params["plugin_id"] != "nerv" || params["entrypoint"] != "board" || params["placement"] != "popup" || params["width"] != "85%" || params["height"] != "85%" || params["focus"] != true {
		t.Fatalf("UDS plugin.pane.open 参数不符: %+v", params)
	}
	if _, hasWS := params["workspace_id"]; hasWS {
		t.Fatalf("placement=popup 严禁传 workspace_id: %+v", params)
	}
	if _, hasPane := params["target_pane_id"]; hasPane {
		t.Fatalf("placement=popup 严禁传 target_pane_id: %+v", params)
	}

	// 5b. --popup 收到 RPC 错误时，回落提示必须透出原始 RPC 错误信息
	res, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       hostWithSock,
		Mode:       clitui.BoardLaunchPopup,
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		HomeDir:    home,
		Runner:     narrowRunner,
		HerdrSocketCall: func(_ context.Context, _ string, _ map[string]any) ([]byte, error) {
			return []byte(`{"id":"nerv-board-popup","error":{"code":"plugin_not_found","message":"plugin nerv is not linked"}}`), nil
		},
		Probe: fakeProbe(nil, nil, home),
	})
	if err != nil || res.ActualAction != "herdr_split_fallback" {
		t.Fatalf("RPC 失败时应回落 split，实际 res=%+v err=%v", res, err)
	}
	if !strings.Contains(res.Notice, "plugin_not_found") || !strings.Contains(res.Notice, "plugin nerv is not linked") {
		t.Fatalf("回落提示未透出原始 RPC 错误: %q", res.Notice)
	}

	// 6. 辅助展示方法：ReportHerdrWorkspaceToken（位置参数 <WORKSPACE_ID> 必须在选项前）& NotifyHerdrPendingCards
	auxRunner := &mockTermRunner{}
	if err := clitui.ReportHerdrWorkspaceToken(ctx, auxRunner, host, "sw:2 ag:5 !1"); err != nil {
		t.Fatalf("ReportHerdrWorkspaceToken 失败: %v", err)
	}
	if err := clitui.NotifyHerdrPendingCards(ctx, auxRunner, host, 2, "ABCD-1234"); err != nil {
		t.Fatalf("NotifyHerdrPendingCards 失败: %v", err)
	}
	auxCalls := auxRunner.snapshotCalls()
	wantMeta := []string{"workspace", "report-metadata", "w1", "--source", "nerv", "--token", "nerv=sw:2 ag:5 !1", "--ttl-ms", "30000"}
	wantNotify := []string{"notification", "show", "NERV 待审批", "--body", "2 张待审批卡（ABCD-1234）", "--sound", "request"}
	if len(auxCalls) != 2 || !reflect.DeepEqual(auxCalls[0].Args, wantMeta) || !reflect.DeepEqual(auxCalls[1].Args, wantNotify) {
		t.Fatalf("herdr 辅助展示参数不符:\n got=%+v\nwantMeta=%v", auxCalls, wantMeta)
	}
}

func TestLaunchBoardInHCAndTmuxAndPlain(t *testing.T) {
	ctx := context.Background()

	// 1. hc Gen 2: --bg 精确命令参数；--split/--popup 诚实报错
	hcHost := clitui.TermHostInfo{Kind: clitui.TermHostHC, HCBin: "/bin/hc", HCTerminalID: "t1m"}
	hcRunner := &mockTermRunner{}
	res, err := clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:        hcHost,
		Mode:        clitui.BoardLaunchBg,
		Cwd:         "/work/nerv",
		NervctlBin:  "/usr/local/bin/nervctl",
		ForwardArgs: []string{"--swarm", "sw-9"},
		Runner:      hcRunner,
	})
	if err != nil || res.ActualAction != "hc_bg" {
		t.Fatalf("hc --bg 失败: res=%+v err=%v", res, err)
	}
	wantHC := []string{"run", "--bg", "--outlive-parent", "--rm", "--no-notify", "--name", "nerv-board", "--cwd", "/work/nerv", "--label", "where=nerv / board", "--", "/usr/local/bin/nervctl", "board", "--swarm", "sw-9"}
	if calls := hcRunner.snapshotCalls(); len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, wantHC) {
		t.Fatalf("hc --bg 参数不符:\n got=%v\nwant=%v", calls, wantHC)
	}
	for _, mode := range []clitui.BoardLaunchMode{clitui.BoardLaunchSplit, clitui.BoardLaunchPopup} {
		_, lErr := clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{Host: hcHost, Mode: mode, Runner: hcRunner})
		if lErr == nil || !strings.Contains(lErr.Error(), "herdr-core") {
			t.Fatalf("hc --%s 应诚实报错提示无布局 API，实际: %v", mode, lErr)
		}
	}

	// 2. tmux: --popup / --split (right/down) / --tab
	tmuxHost := clitui.TermHostInfo{Kind: clitui.TermHostTmux, TmuxBin: "/usr/bin/tmux", TmuxEnv: "/tmp/tmux,1,0"}
	tmuxRunner := &mockTermRunner{
		handler: func(_ string, args []string) ([]byte, error) {
			if len(args) > 0 && args[0] == "display-message" {
				return []byte("120\n"), nil
			}
			return nil, nil
		},
	}
	_, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       tmuxHost,
		Mode:       clitui.BoardLaunchPopup,
		NervctlBin: "/usr/local/bin/nervctl",
		Runner:     tmuxRunner,
	})
	if err != nil {
		t.Fatalf("tmux --popup 失败: %v", err)
	}
	_, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       tmuxHost,
		Mode:       clitui.BoardLaunchSplit,
		SplitDir:   "auto",
		NervctlBin: "/usr/local/bin/nervctl",
		Runner:     tmuxRunner,
	})
	if err != nil {
		t.Fatalf("tmux --split auto 失败: %v", err)
	}
	_, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       tmuxHost,
		Mode:       clitui.BoardLaunchTab,
		NervctlBin: "/usr/local/bin/nervctl",
		Runner:     tmuxRunner,
	})
	if err != nil {
		t.Fatalf("tmux --tab 失败: %v", err)
	}
	tCalls := tmuxRunner.snapshotCalls()
	wantPopup := []string{"display-popup", "-E", "-w", "85%", "-h", "85%", "-d", "#{pane_current_path}", "-T", " NERV Board ", "/usr/local/bin/nervctl board"}
	wantSplitV := []string{"split-window", "-v", "-l", "40%", "-c", "#{pane_current_path}", "/usr/local/bin/nervctl board"}
	wantTab := []string{"new-window", "-n", "nerv", "-c", "#{pane_current_path}", "/usr/local/bin/nervctl board"}
	if len(tCalls) != 4 || !reflect.DeepEqual(tCalls[0].Args, wantPopup) || !reflect.DeepEqual(tCalls[2].Args, wantSplitV) || !reflect.DeepEqual(tCalls[3].Args, wantTab) {
		t.Fatalf("tmux 调用序列不符:\n got=%+v", tCalls)
	}

	// 3. plain 不支持布局拉起
	plainHost := clitui.TermHostInfo{Kind: clitui.TermHostPlain}
	if _, err := clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{Host: plainHost, Mode: clitui.BoardLaunchSplit}); err == nil {
		t.Fatal("plain 宿主调用 --split 应明确报错")
	}
}

func TestLaunchBoardOverlayHerdrTmuxHCAndPlain(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()

	// 1. herdr 宿主：通过真实 UDS 调用 plugin.pane.open（placement=overlay，entrypoint=board_overlay，严禁传 workspace_id/target_pane_id）
	sockPath := filepath.Join(t.TempDir(), "herdr-overlay.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("监听测试 UDS 失败: %v", err)
	}
	defer ln.Close()

	var gotReq map[string]any
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		conn, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer conn.Close()
		line, _ := bufio.NewReader(conn).ReadBytes('\n')
		_ = json.Unmarshal(line, &gotReq)
		_, _ = conn.Write([]byte(`{"id":"nerv-board-overlay","result":{"type":"plugin_pane_opened","plugin_pane":{"plugin_id":"nerv","entrypoint":"board_overlay","pane":{"pane_id":"w1:ov9"}}}}` + "\n"))
	}()

	host := clitui.TermHostInfo{
		Kind:             clitui.TermHostHerdr,
		HerdrBin:         "/bin/herdr",
		HerdrSocketPath:  sockPath,
		HerdrWorkspaceID: "w1",
		HerdrPaneID:      "w1:p1",
	}
	res, err := clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       host,
		Mode:       clitui.BoardLaunchOverlay,
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		ForwardEnv: map[string]string{"NERV_ENDPOINT": "http://127.0.0.1:7420"},
		HomeDir:    home,
		Probe:      fakeProbe(nil, nil, home),
	})
	<-srvDone
	if err != nil || res.Mode != "overlay" || res.ActualAction != "herdr_plugin_overlay" || res.PaneID != "w1:ov9" {
		t.Fatalf("herdr overlay 拉起结果不符: res=%+v err=%v", res, err)
	}
	if gotReq["method"] != "plugin.pane.open" {
		t.Fatalf("herdr overlay RPC method 不符: %+v", gotReq)
	}
	params := gotReq["params"].(map[string]any)
	if params["plugin_id"] != "nerv" || params["entrypoint"] != "board_overlay" || params["placement"] != "overlay" || params["focus"] != true || params["cwd"] != "/work/repo" {
		t.Fatalf("herdr overlay 参数不符: %+v", params)
	}
	if _, hasWS := params["workspace_id"]; hasWS {
		t.Fatalf("placement=overlay 严禁传 workspace_id: %+v", params)
	}
	if _, hasPane := params["target_pane_id"]; hasPane {
		t.Fatalf("placement=overlay 严禁传 target_pane_id: %+v", params)
	}

	// 2. herdr overlay 收到服务端 RPC 错误时自动降级到 popup，同时保留原 RPC 错误提示且仍禁传 workspace_id/target_pane_id
	var rpcCalls []map[string]any
	res, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       host,
		Mode:       clitui.BoardLaunchOverlay,
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		HerdrSocketCall: func(_ context.Context, _ string, req map[string]any) ([]byte, error) {
			rpcCalls = append(rpcCalls, req)
			p := req["params"].(map[string]any)
			if _, hasWS := p["workspace_id"]; hasWS {
				t.Errorf("plugin.pane.open 严禁传 workspace_id: %+v", p)
			}
			if _, hasPane := p["target_pane_id"]; hasPane {
				t.Errorf("plugin.pane.open 严禁传 target_pane_id: %+v", p)
			}
			if p["placement"] == "overlay" {
				return []byte(`{"id":"nerv-board-overlay","error":{"code":"entrypoint_not_found","message":"pane board_overlay not declared"}}`), nil
			}
			return []byte(`{"id":"nerv-board-overlay-popup-fallback","result":{"type":"plugin_pane_opened","plugin_pane":{"plugin_id":"nerv","entrypoint":"board","pane":{"pane_id":"w1:pop2"}}}}`), nil
		},
	})
	if err != nil || res.Mode != "overlay" || res.ActualAction != "herdr_plugin_popup_fallback" || res.PaneID != "w1:pop2" {
		t.Fatalf("overlay 降级 popup 失败: res=%+v err=%v", res, err)
	}
	if len(rpcCalls) != 2 || !strings.Contains(res.Notice, "entrypoint_not_found") || !strings.Contains(res.Notice, "board_overlay") {
		t.Fatalf("降级 popup 提示未透出原 RPC 错误: calls=%d notice=%q", len(rpcCalls), res.Notice)
	}

	// 3. herdr overlay 与降级 popup 均返回 RPC 错误时直接报错并透出原始 RPC 错误
	_, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       host,
		Mode:       clitui.BoardLaunchOverlay,
		Cwd:        "/work/repo",
		NervctlBin: "/usr/local/bin/nervctl",
		HerdrSocketCall: func(_ context.Context, _ string, _ map[string]any) ([]byte, error) {
			return []byte(`{"id":"x","error":{"code":"plugin_not_found","message":"plugin nerv is not linked"}}`), nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "plugin_not_found") || !strings.Contains(err.Error(), "plugin nerv is not linked") {
		t.Fatalf("overlay 全部失败应透出原始 RPC 错误，实际: %v", err)
	}

	// 4. tmux 宿主：BoardLaunchOverlay 映射为 85%x85% display-popup
	tmuxHost := clitui.TermHostInfo{Kind: clitui.TermHostTmux, TmuxBin: "/usr/bin/tmux", TmuxEnv: "/tmp/tmux,1,0"}
	tmuxRunner := &mockTermRunner{}
	res, err = clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       tmuxHost,
		Mode:       clitui.BoardLaunchOverlay,
		NervctlBin: "/usr/local/bin/nervctl",
		Runner:     tmuxRunner,
	})
	if err != nil || res.Mode != "overlay" || res.ActualAction != "tmux_popup" {
		t.Fatalf("tmux overlay 映射 display-popup 失败: res=%+v err=%v", res, err)
	}
	wantTmux := []string{"display-popup", "-E", "-w", "85%", "-h", "85%", "-d", "#{pane_current_path}", "-T", " NERV Board ", "/usr/local/bin/nervctl board"}
	if calls := tmuxRunner.snapshotCalls(); len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, wantTmux) {
		t.Fatalf("tmux overlay 参数不符:\n got=%+v\nwant=%v", calls, wantTmux)
	}

	// 5. hc 与 plain 宿主明确报错不支持 overlay
	for _, h := range []clitui.TermHostInfo{
		{Kind: clitui.TermHostHC, HCBin: "/bin/hc", HCTerminalID: "t1m"},
		{Kind: clitui.TermHostPlain},
	} {
		if _, err := clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{Host: h, Mode: clitui.BoardLaunchOverlay}); err == nil || !strings.Contains(err.Error(), "overlay") {
			t.Fatalf("宿主 %s 不支持 overlay 应清晰报错，实际: %v", h.Kind, err)
		}
	}
}

func TestReportHerdrWorkspaceStatusDualTokensAndClear(t *testing.T) {
	ctx := context.Background()
	host := clitui.TermHostInfo{
		Kind:             clitui.TermHostHerdr,
		HerdrBin:         "/bin/herdr",
		HerdrWorkspaceID: "w7",
	}
	runner := &mockTermRunner{}

	// 1. 常规态 + 告警态双 Token 同时上报
	if err := clitui.ReportHerdrWorkspaceStatus(ctx, runner, host, "sw:2 ag:5", "!2"); err != nil {
		t.Fatalf("双 Token 上报失败: %v", err)
	}
	// 2. 无告警时清除 nerv_alert 避免陈旧告警残留
	if err := clitui.ReportHerdrWorkspaceStatus(ctx, runner, host, "sw:2 ag:5", ""); err != nil {
		t.Fatalf("清除告警 Token 失败: %v", err)
	}
	// 3. 均为空时同时清除两个 Token
	if err := clitui.ReportHerdrWorkspaceStatus(ctx, runner, host, "", ""); err != nil {
		t.Fatalf("清空双 Token 失败: %v", err)
	}
	// 4. 非 herdr 宿主或缺少 workspace_id 时静默跳过
	if err := clitui.ReportHerdrWorkspaceStatus(ctx, runner, clitui.TermHostInfo{Kind: clitui.TermHostTmux}, "x", "y"); err != nil {
		t.Fatalf("非 herdr 宿主不应报错: %v", err)
	}

	calls := runner.snapshotCalls()
	if len(calls) != 3 {
		t.Fatalf("预期 3 次 herdr 调用，实际 %d: %+v", len(calls), calls)
	}
	want0 := []string{"workspace", "report-metadata", "w7", "--source", "nerv", "--token", "nerv=sw:2 ag:5", "--token", "nerv_alert=!2", "--ttl-ms", "30000"}
	want1 := []string{"workspace", "report-metadata", "w7", "--source", "nerv", "--token", "nerv=sw:2 ag:5", "--clear-token", "nerv_alert", "--ttl-ms", "30000"}
	want2 := []string{"workspace", "report-metadata", "w7", "--source", "nerv", "--clear-token", "nerv", "--clear-token", "nerv_alert", "--ttl-ms", "30000"}
	if !reflect.DeepEqual(calls[0].Args, want0) {
		t.Fatalf("调用 0 参数不符:\n got=%v\nwant=%v", calls[0].Args, want0)
	}
	if !reflect.DeepEqual(calls[1].Args, want1) {
		t.Fatalf("调用 1 参数不符:\n got=%v\nwant=%v", calls[1].Args, want1)
	}
	if !reflect.DeepEqual(calls[2].Args, want2) {
		t.Fatalf("调用 2 参数不符:\n got=%v\nwant=%v", calls[2].Args, want2)
	}
}

func TestFocusHerdrPaneByWorkDir(t *testing.T) {
	ctx := context.Background()
	realRoot := t.TempDir()
	realRepo := filepath.Join(realRoot, "repo-real")
	if err := os.MkdirAll(realRepo, 0o755); err != nil {
		t.Fatal(err)
	}
	linkRepo := filepath.Join(realRoot, "repo-link")
	if err := os.Symlink(realRepo, linkRepo); err != nil {
		t.Fatal(err)
	}

	host := clitui.TermHostInfo{
		Kind:             clitui.TermHostHerdr,
		HerdrSocketPath:  "/tmp/fake-herdr.sock",
		HerdrWorkspaceID: "w1",
		HerdrPaneID:      "w1:board",
	}

	panesPayload, err := json.Marshal(map[string]any{
		"id": "nerv-pane-list",
		"result": map[string]any{
			"type": "pane_list",
			"panes": []map[string]any{
				{"pane_id": "w1:board", "workspace_id": "w1", "tab_id": "w1:t1", "focused": true, "cwd": "/work/repo", "foreground_cwd": "/work/repo"},
				{"pane_id": "w1:p2", "workspace_id": "w1", "tab_id": "w1:t1", "focused": false, "cwd": "/work/repo2", "foreground_cwd": "/work/repo2"},
				{"pane_id": "w1:p3", "workspace_id": "w1", "tab_id": "w1:t1", "focused": false, "cwd": "/work/repo", "foreground_cwd": "/work/repo"},
				{"pane_id": "w2:p1", "workspace_id": "w2", "tab_id": "w2:t1", "focused": false, "cwd": "/work/other", "foreground_cwd": "/work/other/sub"},
				{"pane_id": "w3:p1", "workspace_id": "w3", "tab_id": "w3:t1", "focused": false, "cwd": realRepo, "foreground_cwd": realRepo},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var focusedIDs []string
	mockSock := func(_ context.Context, _ string, req map[string]any) ([]byte, error) {
		switch req["method"] {
		case "pane.list":
			return panesPayload, nil
		case "pane.focus":
			p := req["params"].(map[string]any)
			pid := p["pane_id"].(string)
			focusedIDs = append(focusedIDs, pid)
			return []byte(`{"id":"nerv-pane-focus","result":{"type":"pane_info","pane":{"pane_id":"` + pid + `"}}}`), nil
		default:
			t.Fatalf("意外 RPC method: %v", req["method"])
			return nil, nil
		}
	}

	// 1. 精确匹配同目录时应跳过看板自身 w1:board，跳到代理终端 w1:p3（且不被 /work/repo2 误匹配）
	pid, err := clitui.FocusHerdrPaneByWorkDir(ctx, mockSock, host, "/work/repo/")
	if err != nil || pid != "w1:p3" {
		t.Fatalf("精确匹配应优先非自身面板 w1:p3，实际 pid=%q err=%v", pid, err)
	}

	// 2. 子目录匹配：目标 /work/other 命中 foreground_cwd=/work/other/sub
	pid, err = clitui.FocusHerdrPaneByWorkDir(ctx, mockSock, host, "/work/other")
	if err != nil || pid != "w2:p1" {
		t.Fatalf("子目录匹配应命中 w2:p1，实际 pid=%q err=%v", pid, err)
	}

	// 3. 符号链接归一化匹配
	pid, err = clitui.FocusHerdrPaneByWorkDir(ctx, mockSock, host, linkRepo)
	if err != nil || pid != "w3:p1" {
		t.Fatalf("符号链接匹配应命中 w3:p1，实际 pid=%q err=%v", pid, err)
	}

	if !reflect.DeepEqual(focusedIDs, []string{"w1:p3", "w2:p1", "w3:p1"}) {
		t.Fatalf("pane.focus 调用序列不符: %v", focusedIDs)
	}

	// 4. 无匹配目录清晰报错且不触发 pane.focus
	if _, err := clitui.FocusHerdrPaneByWorkDir(ctx, mockSock, host, "/work/nonexistent"); err == nil || !strings.Contains(err.Error(), "/work/nonexistent") {
		t.Fatalf("无匹配面板应报错，实际: %v", err)
	}

	// 5. 非 herdr 宿主报错
	if _, err := clitui.FocusHerdrPaneByWorkDir(ctx, mockSock, clitui.TermHostInfo{Kind: clitui.TermHostTmux}, "/work/repo"); err == nil {
		t.Fatal("非 herdr 宿主应报错")
	}
}

func TestWatchHerdrFocusedWorkspaceCwdAndCleanCancel(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "watch.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("监听测试 UDS 失败: %v", err)
	}
	defer ln.Close()

	var subMu sync.Mutex
	var gotSubReq map[string]any
	pushEvents := make(chan string, 16)
	serverClosed := make(chan struct{})
	var srvWG sync.WaitGroup

	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			srvWG.Add(1)
			go func(c net.Conn) {
				defer srvWG.Done()
				defer c.Close()
				line, rErr := bufio.NewReader(c).ReadBytes('\n')
				if rErr != nil {
					return
				}
				var req map[string]any
				if err := json.Unmarshal(line, &req); err != nil {
					return
				}
				switch req["method"] {
				case "events.subscribe":
					subMu.Lock()
					gotSubReq = req
					subMu.Unlock()
					_, _ = c.Write([]byte(`{"id":"nerv-watch-focus","result":{"type":"subscription_started"}}` + "\n"))
					for {
						select {
						case ev, ok := <-pushEvents:
							if !ok {
								return
							}
							if _, wErr := c.Write([]byte(ev + "\n")); wErr != nil {
								return
							}
						case <-serverClosed:
							return
						}
					}
				case "pane.list":
					params, _ := req["params"].(map[string]any)
					if params["workspace_id"] == "w2" {
						_, _ = c.Write([]byte(`{"id":"nerv-ws-panes","result":{"type":"pane_list","panes":[{"pane_id":"w2:p1","workspace_id":"w2","tab_id":"w2:t1","focused":true,"cwd":"/work/repo-b","foreground_cwd":"/work/repo-b"}]}}` + "\n"))
					} else {
						_, _ = c.Write([]byte(`{"id":"nerv-ws-panes","result":{"type":"pane_list","panes":[]}}` + "\n"))
					}
				case "pane.get":
					params, _ := req["params"].(map[string]any)
					switch params["pane_id"] {
					case "w2:p1":
						_, _ = c.Write([]byte(`{"id":"nerv-pane-get","result":{"type":"pane_info","pane":{"pane_id":"w2:p1","workspace_id":"w2","tab_id":"w2:t1","focused":true,"cwd":"/work/repo-b","foreground_cwd":"/work/repo-b"}}}` + "\n"))
					case "w1:p1":
						_, _ = c.Write([]byte(`{"id":"nerv-pane-get","result":{"type":"pane_info","pane":{"pane_id":"w1:p1","workspace_id":"w1","tab_id":"w1:t1","focused":true,"cwd":"/work/repo-a","foreground_cwd":"/work/repo-a"}}}` + "\n"))
					}
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		close(serverClosed)
		_ = ln.Close()
		srvWG.Wait()
	})

	host := clitui.TermHostInfo{
		Kind:            clitui.TermHostHerdr,
		HerdrSocketPath: sockPath,
		HerdrPaneID:     "w1:board",
	}

	baseGoroutines := runtime.NumGoroutine()
	watchCtx, cancel := context.WithCancel(context.Background())
	ch, err := clitui.WatchHerdrFocusedWorkspaceCwd(watchCtx, host)
	if err != nil {
		t.Fatalf("WatchHerdrFocusedWorkspaceCwd 失败: %v", err)
	}

	// 验证精确订阅参数
	subMu.Lock()
	subReqCopy := gotSubReq
	subMu.Unlock()
	if subReqCopy["method"] != "events.subscribe" {
		t.Fatalf("订阅 method 不符: %+v", subReqCopy)
	}
	subParams := subReqCopy["params"].(map[string]any)
	subs := subParams["subscriptions"].([]any)
	if len(subs) != 2 || subs[0].(map[string]any)["type"] != "workspace.focused" || subs[1].(map[string]any)["type"] != "pane.focused" {
		t.Fatalf("events.subscribe 订阅项不符: %+v", subs)
	}

	// 依次推送：workspace_focused(w2) -> 重复 pane_focused(w2:p1) 应去重 -> pane_focused(w1:board) 自身应忽略 -> pane_focused(w1:p1) 应切换
	pushEvents <- `{"event":"workspace_focused","data":{"type":"workspace_focused","workspace_id":"w2"}}`
	pushEvents <- `{"event":"pane_focused","data":{"type":"pane_focused","workspace_id":"w2","pane_id":"w2:p1"}}`
	pushEvents <- `{"event":"pane_focused","data":{"type":"pane_focused","workspace_id":"w1","pane_id":"w1:board"}}`
	pushEvents <- `{"event":"pane_focused","data":{"type":"pane_focused","workspace_id":"w1","pane_id":"w1:p1"}}`

	readNext := func() string {
		t.Helper()
		select {
		case v, ok := <-ch:
			if !ok {
				t.Fatal("焦点 cwd 通道意外提前关闭")
			}
			return v
		case <-time.After(2 * time.Second):
			t.Fatal("等待焦点 cwd 推送超时")
			return ""
		}
	}

	if got1 := readNext(); got1 != "/work/repo-b" {
		t.Fatalf("第 1 次焦点目录不符: got=%q want=/work/repo-b", got1)
	}
	if got2 := readNext(); got2 != "/work/repo-a" {
		t.Fatalf("第 2 次焦点目录不符（应去重 w2:p1 并忽略自身 w1:board）: got=%q want=/work/repo-a", got2)
	}

	// 取消 ctx 后通道应立即关闭且无 goroutine 泄漏
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("cancel 后通道不应继续产出数据")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel 后通道未及时关闭")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if cur := runtime.NumGoroutine(); cur > baseGoroutines+2 {
		t.Fatalf("WatchHerdrFocusedWorkspaceCwd 存在疑似 goroutine 泄漏: base=%d cur=%d", baseGoroutines, cur)
	}
}

// TestRealHerdrServerBridgeEndToEnd 在本机安装了 herdr 时，于完全隔离的临时目录启动真实 headless herdr server，
// 端到端验真 ReportHerdrWorkspaceStatus / FocusHerdrPaneByWorkDir / WatchHerdrFocusedWorkspaceCwd / BoardLaunchOverlay。
func TestRealHerdrServerBridgeEndToEnd(t *testing.T) {
	herdrBin, err := exec.LookPath("herdr")
	if err != nil {
		t.Skip("本机未安装 herdr，跳过真实 herdr server 端到端验证")
	}

	isoHome := t.TempDir()
	cfgDir := filepath.Join(isoHome, ".config", "herdr")
	pluginDir := filepath.Join(isoHome, ".config", "nerv", "herdr-plugin")
	repo1 := filepath.Join(isoHome, "repo-alpha")
	repo2 := filepath.Join(isoHome, "repo-beta")
	for _, d := range []string{cfgDir, pluginDir, repo1, repo2} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cfgPath := filepath.Join(cfgDir, "config.toml")
	sockPath := filepath.Join(isoHome, "herdr.sock")
	if err := os.WriteFile(cfgPath, []byte("onboarding = false\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	manifest := `id = "nerv"
name = "NERV Board"
version = "0.2.0"
min_herdr_version = "0.9.0"
platforms = ["linux", "macos"]

[[panes]]
id = "board"
title = "NERV Board"
command = ["/bin/sh", "-c", "sleep 2"]
placement = "popup"
width = "85%"
height = "85%"

[[panes]]
id = "board_overlay"
title = "NERV Board (Overlay)"
command = ["/bin/sh", "-c", "sleep 2"]
placement = "overlay"
`
	if err := os.WriteFile(filepath.Join(pluginDir, "herdr-plugin.toml"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}

	isoEnv := append(os.Environ(),
		"HOME="+isoHome,
		"XDG_CONFIG_HOME="+filepath.Join(isoHome, ".config"),
		"HERDR_CONFIG_PATH="+cfgPath,
		"HERDR_SOCKET_PATH="+sockPath,
	)
	runHerdr := func(args ...string) []byte {
		t.Helper()
		cmd := exec.Command(herdrBin, args...)
		cmd.Env = isoEnv
		out, rErr := cmd.CombinedOutput()
		if rErr != nil {
			t.Fatalf("herdr %v 失败: %v\n输出: %s", args, rErr, string(out))
		}
		return out
	}

	runHerdr("plugin", "link", pluginDir)

	srvCtx, stopSrv := context.WithCancel(context.Background())
	srvCmd := exec.CommandContext(srvCtx, herdrBin, "server")
	srvCmd.Env = isoEnv
	if err := srvCmd.Start(); err != nil {
		stopSrv()
		t.Fatalf("启动隔离 herdr server 失败: %v", err)
	}
	t.Cleanup(func() {
		stopSrv()
		_ = srvCmd.Wait()
	})

	ready := false
	for i := 0; i < 50; i++ {
		if info, sErr := os.Stat(sockPath); sErr == nil && info.Mode()&os.ModeSocket != 0 {
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("隔离 herdr server 未在预期时间内就绪: %s", sockPath)
	}

	// 创建两个不同工作目录的 workspace
	ws1Raw := runHerdr("workspace", "create", "--cwd", repo1, "--focus")
	var wsCreated struct {
		Result struct {
			Workspace struct {
				WorkspaceID string `json:"workspace_id"`
			} `json:"workspace"`
		} `json:"result"`
	}
	if err := json.Unmarshal(ws1Raw, &wsCreated); err != nil || wsCreated.Result.Workspace.WorkspaceID == "" {
		t.Fatalf("解析 workspace create 失败: %v (%s)", err, string(ws1Raw))
	}
	ws1ID := wsCreated.Result.Workspace.WorkspaceID
	runHerdr("workspace", "create", "--cwd", repo2, "--focus")

	isoRunner := clitui.TermCommandRunnerFunc(func(ctx context.Context, name string, args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, name, args...)
		cmd.Env = isoEnv
		return cmd.CombinedOutput()
	})
	host := clitui.TermHostInfo{
		Kind:             clitui.TermHostHerdr,
		HerdrBin:         herdrBin,
		HerdrSocketPath:  sockPath,
		HerdrWorkspaceID: ws1ID,
	}

	ctx := context.Background()
	// 1. ReportHerdrWorkspaceStatus 上报双 Token 并清除告警 Token
	if err := clitui.ReportHerdrWorkspaceStatus(ctx, isoRunner, host, "sw:1 ag:3", "!1"); err != nil {
		t.Fatalf("真实 herdr 上报双 Token 失败: %v", err)
	}
	if wsList := string(runHerdr("workspace", "list")); !strings.Contains(wsList, `"nerv":"sw:1 ag:3"`) || !strings.Contains(wsList, `"nerv_alert":"!1"`) {
		t.Fatalf("真实 herdr workspace list 未见双 Token: %s", wsList)
	}
	if err := clitui.ReportHerdrWorkspaceStatus(ctx, isoRunner, host, "sw:1 ag:3", ""); err != nil {
		t.Fatalf("真实 herdr 清除告警 Token 失败: %v", err)
	}
	if wsList := string(runHerdr("workspace", "list")); !strings.Contains(wsList, `"nerv":"sw:1 ag:3"`) || strings.Contains(wsList, `"nerv_alert"`) {
		t.Fatalf("真实 herdr 清除 nerv_alert 后仍残留: %s", wsList)
	}

	// 2. WatchHerdrFocusedWorkspaceCwd + FocusHerdrPaneByWorkDir 联动验真
	watchCtx, cancelWatch := context.WithCancel(ctx)
	cwdCh, err := clitui.WatchHerdrFocusedWorkspaceCwd(watchCtx, host)
	if err != nil {
		t.Fatalf("真实 herdr WatchHerdrFocusedWorkspaceCwd 失败: %v", err)
	}
	focusedPane, err := clitui.FocusHerdrPaneByWorkDir(ctx, nil, host, repo1)
	if err != nil || focusedPane == "" {
		cancelWatch()
		t.Fatalf("真实 herdr FocusHerdrPaneByWorkDir(repo1) 失败: pane=%q err=%v", focusedPane, err)
	}
	select {
	case gotCwd := <-cwdCh:
		if gotCwd != repo1 {
			cancelWatch()
			t.Fatalf("真实 herdr 焦点事件目录不符: got=%q want=%q", gotCwd, repo1)
		}
	case <-time.After(3 * time.Second):
		cancelWatch()
		t.Fatal("真实 herdr 等待焦点切换事件超时")
	}
	cancelWatch()
	select {
	case _, ok := <-cwdCh:
		if ok {
			t.Fatal("真实 herdr cancelWatch 后通道应关闭")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("真实 herdr cancelWatch 后通道关闭超时")
	}

	// 3. BoardLaunchOverlay 真实打开 overlay 插件面板并返回 pane_id
	ovRes, err := clitui.LaunchBoardInHost(ctx, clitui.BoardLaunchOptions{
		Host:       host,
		Mode:       clitui.BoardLaunchOverlay,
		Cwd:        repo1,
		NervctlBin: "/usr/local/bin/nervctl",
		HomeDir:    isoHome,
		Probe:      fakeProbe(nil, nil, isoHome),
	})
	if err != nil || ovRes.ActualAction != "herdr_plugin_overlay" || ovRes.PaneID == "" {
		t.Fatalf("真实 herdr BoardLaunchOverlay 失败: res=%+v err=%v", ovRes, err)
	}
}
