package clitui

import (
	"context"
	"errors"
	"os"
	"time"

	tea "charm.land/bubbletea/v2"
)

// BoardTUIConfig 汇聚 3D 分层玻璃观察窗 TUI 的后端、初始视图定位与渲染配置。
type BoardTUIConfig struct {
	IO             IOStreams
	Backend        BoardBackend
	InitialSwarm   string
	InitialProject string
	InitialOverlay string
	Cwd            string
	Interval       time.Duration
	FetchFn        func(context.Context, string) (BoardSnapshot, error)
	OnSnapshot     func(BoardSnapshot)
	NowFn          func() time.Time

	// 可选初始窗口尺寸覆盖（非 TTY 测试场景默认 120x32）。
	Width  int
	Height int
}

// RunBoardTUI 启动基于 Bubble Tea v2 的交互式全屏 3D 分层玻璃观察窗，集成双路 SSE 实时订阅与干净主对话闭环。
// 在任何退出路径（q / Ctrl-C / ctx 取消）均保证恢复终端并等待后台流协程彻底回收，零泄漏。
func RunBoardTUI(ctx context.Context, cfg BoardTUIConfig) error {
	ctx = parentOrBg(ctx)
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

	// 首次同步拉取快照，确保首帧即包含真实状态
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

	// 启动双路 SSE 实时事件流管理器
	if cfg.Backend != nil {
		if stream := cfg.Backend.StartStream(ctx, func(msg any) { prog.Send(msg) }); stream != nil {
			model.onSwarmChanged = func(swarmID string) {
				stream.SwitchTarget(swarmID)
			}
			stream.Start(model.SelectedSwarm)
			defer stream.Close()
		}
	}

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
