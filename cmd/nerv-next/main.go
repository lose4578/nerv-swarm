// nerv-next 是 NERV vNext 单二进制入口（holder | serve | mcp | status | version；holder 位于入口最前分流）。
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/nerv-project/nerv/vnext/app"
	"github.com/nerv-project/nerv/vnext/driverbridge"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "holder" {
		if err := driverbridge.RunHolderCLI(os.Args[2:]); err != nil && !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(os.Stderr, "nerv-next holder 退出异常: %v\n", err)
			os.Exit(1)
		}
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "nerv-next 执行失败: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stdout)
		return nil
	}
	switch args[0] {
	case "serve":
		return runServe(ctx, args[1:], stderr)
	case "mcp":
		return runMCP(ctx, args[1:], stdin, stdout, stderr)
	case "status":
		return runStatus(ctx, args[1:], stdout, stderr)
	case "version", "-v", "--version":
		_, err := fmt.Fprintf(stdout, "nerv-next %s\n", app.Version)
		return err
	case "-h", "--help", "help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("未知子命令 %q", args[0])
	}
}

func runServe(ctx context.Context, args []string, stderr io.Writer) error {
	defaultData, err := app.DefaultDataDir()
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("nerv-next serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "127.0.0.1:7620", "Headless HTTP 监听地址")
	dataDir := fs.String("data-dir", defaultData, "持久化状态与对象柜目录")
	workDir := fs.String("work-dir", ".", "默认项目工作目录")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	rt, err := app.New(ctx, app.Config{
		DataDir:    *dataDir,
		WorkDir:    *workDir,
		ListenAddr: *listen,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(stderr, "nerv-next Headless 服务已启动: %s (data-dir=%s)\n", rt.BaseURL(), *dataDir)

	<-ctx.Done()
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return rt.Close(closeCtx)
}

func runMCP(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	defaultData, err := app.DefaultDataDir()
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("nerv-next mcp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", defaultData, "持久化状态与对象柜目录")
	workDir := fs.String("work-dir", ".", "默认项目工作目录")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	rt, err := app.New(ctx, app.Config{
		DataDir:    *dataDir,
		WorkDir:    *workDir,
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	}()

	return rt.ServeStdio(ctx, stdin, stdout)
}

func runStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("nerv-next status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "http://127.0.0.1:7620", "nerv-next Headless HTTP 服务地址")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	endpoint := strings.TrimRight(strings.TrimSpace(*addr), "/")
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "http://" + endpoint
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint+"/status", nil)
	if err != nil {
		return fmt.Errorf("构造状态查询请求失败: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("请求 %s/status 失败: %w", endpoint, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return fmt.Errorf("读取状态响应失败: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("服务端返回状态码 %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var pretty bytes.Buffer
	if err := json.Indent(&pretty, body, "", "  "); err != nil {
		_, werr := stdout.Write(body)
		return werr
	}
	pretty.WriteByte('\n')
	_, err = stdout.Write(pretty.Bytes())
	return err
}

func printUsage(w io.Writer) {
	fmt.Fprintf(w, `nerv-next (%s) — NERV vNext 纯 Headless 多智能体协作运行时

用法:
  nerv-next serve  [--listen 127.0.0.1:7620] [--data-dir ~/.nerv-next] [--work-dir .]
  nerv-next mcp    [--data-dir ~/.nerv-next] [--work-dir .]
  nerv-next status [--addr http://127.0.0.1:7620]
  nerv-next holder [holder 参数]
  nerv-next version
`, app.Version)
}
