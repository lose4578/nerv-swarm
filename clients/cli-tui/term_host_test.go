package clitui_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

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
