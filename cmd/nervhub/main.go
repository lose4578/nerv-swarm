// nervhub 是 nervd hub 的极薄别名入口（<=30 行，直接委托 internal/app.RunHub）。
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/nerv-project/nerv/internal/app"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := app.RunHubArgs(ctx, os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "nervhub 异常退出: %v\n", err)
		os.Exit(1)
	}
}
