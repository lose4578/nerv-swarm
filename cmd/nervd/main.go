// nervd 是 nerv 单二进制多角色入口（hub | node | standalone | holder | connect；holder 最先分流）。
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
	if len(os.Args) > 1 && os.Args[1] == "holder" {
		if err := app.RunHolder(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "nervd holder 异常退出: %v\n", err)
			os.Exit(1)
		}
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if len(os.Args) > 1 && os.Args[1] == "mcp-stdio" {
		if err := app.RunMCPStdioArgs(ctx, os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "nervd mcp-stdio 异常退出: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if err := app.Run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "nervd 异常退出: %v\n", err)
		os.Exit(1)
	}
}
