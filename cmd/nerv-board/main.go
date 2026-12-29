// Command nerv-board 是 nerv-swarm 的 3D 分层玻璃终端观察窗独立入口。
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	clitui "github.com/lose4578/nerv-swarm/clients/cli-tui"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(clitui.Run(ctx, os.Args[1:], clitui.StdIO()))
}
