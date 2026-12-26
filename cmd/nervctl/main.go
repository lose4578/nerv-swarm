// Command nervctl 是 nerv 平台的极薄 Headless 命令行入口。
package main

import (
	"context"
	"os"

	clitui "github.com/nerv-project/nerv/clients/cli-tui"
)

func main() {
	os.Exit(clitui.Run(context.Background(), os.Args[1:], clitui.StdIO()))
}
