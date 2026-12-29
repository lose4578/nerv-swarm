package clitui

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	tea "charm.land/bubbletea/v2"
)

// BoardTUIConfig 汇聚交互式 Superfile 风格 TUI 的依赖、端点、回调与 Wave 2 扩展钩子。
type BoardTUIConfig struct {
	IO           IOStreams
	Host         TermHostInfo
	Clients      *Clients
	Backend      BoardBackend // 可选：非 nil 时优先走抽象后端（如 vNext HTTP/JSON + SSE 观察窗）
	VNextMode    bool         // 可选：纯离线渲染或单测时显式启用 vNext 语义
	Global       GlobalConfig
	InitialSwarm string
	Cwd          string
	Interval     time.Duration
	FetchFn      func(context.Context, string) (BoardSnapshot, error)
	OnSnapshot   func(BoardSnapshot)
	NowFn        func() time.Time
	OpenURLFn    func(string) error

	// Wave 2 宿主事件联动钩子：聚焦选中 Agent 所在宿主面板 / 接收外部宿主推送的焦点 Swarm ID。
	OnFocusAgentPane func(agent BoardAgentItem) error
	ExternalSwarmCh  <-chan string

	// 可选初始窗口尺寸覆盖（非 TTY 测试场景默认 120x32）。
	Width  int
	Height int
}

// RunBoardTUI 启动基于 Bubble Tea v2 的交互式全屏看板，集成实时流订阅与完整闭环操作。
// 在任何退出路径（q / Ctrl-C / ctx 取消）均保证恢复终端并等待后台流协程彻底回收，零泄漏。
func RunBoardTUI(ctx context.Context, cfg BoardTUIConfig) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 2 * time.Second
	}

	if cfg.FetchFn == nil && cfg.Backend != nil {
		backend := cfg.Backend
		cwd := cfg.Cwd
		cfg.FetchFn = func(fCtx context.Context, activeSwarm string) (BoardSnapshot, error) {
			return backend.FetchSnapshot(fCtx, activeSwarm, cwd)
		}
	}

	model := NewBoardTUIModelWithConfig(ctx, cfg)

	// 首次同步拉取快照，确保首帧即包含真实状态并第一时间触发 herdr 侧边栏令牌上报
	if cfg.FetchFn != nil {
		initSnap, initErr := cfg.FetchFn(ctx, model.SelectedSwarm)
		model.ApplySnapshot(initSnap, initErr)
		if initErr == nil && cfg.OnSnapshot != nil {
			cfg.OnSnapshot(initSnap)
		}
	}

	opts := []tea.ProgramOption{
		tea.WithContext(ctx),
	}
	if cfg.IO.In != nil {
		opts = append(opts, tea.WithInput(cfg.IO.In))
	}
	if cfg.IO.Out != nil {
		opts = append(opts, tea.WithOutput(cfg.IO.Out))
	}
	if !isFileTerminal(cfg.IO.Out) {
		w, h := cfg.Width, cfg.Height
		if w <= 0 {
			w = 120
		}
		if h <= 0 {
			h = 32
		}
		opts = append(opts, tea.WithWindowSize(w, h), tea.WithoutSignalHandler())
	}

	prog := tea.NewProgram(model, opts...)

	// 启动实时事件流管理器（优先走抽象 BoardBackend 双路 SSE，否则走旧 ConnectRPC WatchMeshSummary + TailScope）
	if cfg.Backend != nil {
		if stream := cfg.Backend.StartStream(ctx, func(msg any) { prog.Send(msg) }); stream != nil {
			model.onSwarmChanged = func(swarmID, _ string) {
				stream.SwitchTarget(swarmID)
			}
			stream.Start(model.SelectedSwarm)
			defer stream.Close()
		}
	} else if cfg.Clients != nil && cfg.Clients.Stream != nil {
		streamMgr := newTUIStreamManager(ctx, cfg.Clients, cfg.Global.ClientID, func(msg any) {
			prog.Send(msg)
		})
		model.onSwarmChanged = func(_ string, scopeRef string) {
			streamMgr.SwitchScope(scopeRef)
		}
		initScope := ""
		if model.SelectedSwarm != "" {
			initScope = boardScopeForSnapshotSwarm(model.Snapshot, model.SelectedSwarm, cfg.Global.Issuer)
		}
		streamMgr.Start(initScope)
		defer streamMgr.Close()
	}

	// 启动外部宿主 Swarm 变更通道转发（Wave 2 挂接 herdr 事件联动）
	var extWG sync.WaitGroup
	extCtx, extCancel := context.WithCancel(ctx)
	if cfg.ExternalSwarmCh != nil {
		extWG.Add(1)
		go func() {
			defer extWG.Done()
			for {
				select {
				case <-extCtx.Done():
					return
				case sid, ok := <-cfg.ExternalSwarmCh:
					if !ok {
						return
					}
					prog.Send(externalSwarmMsg{swarmID: sid})
				}
			}
		}()
	}
	defer func() {
		extCancel()
		extWG.Wait()
	}()

	_, err := prog.Run()
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, tea.ErrProgramKilled) {
			return nil
		}
		return err
	}
	return nil
}

func isFileTerminal(w any) bool {
	f, ok := w.(*os.File)
	if !ok || f == nil {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}
