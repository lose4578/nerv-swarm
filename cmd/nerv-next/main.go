// nerv-next 是 NERV vNext 单二进制入口（serve | join | mcp | status | version；holder 位于入口最前分流）。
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
	case "join":
		return runJoin(ctx, args[1:], stderr)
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
	nodeID := fs.String("node-id", "", "节点标识（默认 local）")
	mode := fs.String("mode", "local", "资源池模式: local|hub|leaf（默认 local 零 NATS 开销）")
	leafListen := fs.String("leaf-listen", "", "hub 模式嵌入式 NATS LeafNode 监听地址（如 0.0.0.0:7422）")
	hubURL := fs.String("hub", "", "leaf 模式远端 Hub LeafNode 地址（如 nats-leaf://host:7422）")
	poolToken := fs.String("pool-token", "", "多机资源池可选轻量共享令牌")
	authToken := fs.String("auth-token", "", "HTTP/API/MCP 可选 Bearer 令牌（留空则免认证直通）")
	corsOrigin := fs.String("cors-origin", "", "可选 HTTP API CORS Allow-Origin（如 http://localhost:5173）")
	advertiseHTTP := fs.String("advertise-http", "", "多机模式下本节点对外可达对象拉取 HTTP 地址（留空自动推导）")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	rt, err := app.New(ctx, app.Config{
		DataDir:           *dataDir,
		WorkDir:           *workDir,
		ListenAddr:        *listen,
		NodeID:            *nodeID,
		PoolMode:          *mode,
		LeafListenAddr:    *leafListen,
		HubURL:            *hubURL,
		PoolToken:         *poolToken,
		AuthToken:         *authToken,
		CORSAllowOrigin:   *corsOrigin,
		AdvertiseHTTPAddr: *advertiseHTTP,
	})
	if err != nil {
		return err
	}
	if leafURL := rt.LeafURL(); leafURL != "" {
		fmt.Fprintf(stderr, "nerv-next Headless Hub 已启动: %s (leaf=%s, data-dir=%s)\n", rt.BaseURL(), leafURL, *dataDir)
	} else {
		fmt.Fprintf(stderr, "nerv-next Headless 服务已启动: %s (mode=%s, data-dir=%s)\n", rt.BaseURL(), *mode, *dataDir)
	}

	<-ctx.Done()
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return rt.Close(closeCtx)
}

func runJoin(ctx context.Context, args []string, stderr io.Writer) error {
	defaultData, err := app.DefaultDataDir()
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("nerv-next join", flag.ContinueOnError)
	fs.SetOutput(stderr)
	hubURL := fs.String("hub", "", "远端 Hub LeafNode 地址（必填，如 nats-leaf://host:7422）")
	listen := fs.String("listen", "127.0.0.1:0", "本机 Headless HTTP 与对象传输监听地址")
	nodeID := fs.String("node-id", defaultLeafNodeID(), "本节点唯一标识（默认取主机名）")
	poolToken := fs.String("pool-token", "", "多机资源池可选轻量共享令牌")
	authToken := fs.String("auth-token", "", "本节点 HTTP/API 可选 Bearer 令牌")
	dataDir := fs.String("data-dir", defaultData, "持久化状态与对象柜目录")
	workDir := fs.String("work-dir", ".", "默认项目工作目录")
	advertiseHTTP := fs.String("advertise-http", "", "本节点对外可达对象拉取 HTTP 地址（留空自动推导）")
	corsOrigin := fs.String("cors-origin", "", "可选 HTTP API CORS Allow-Origin")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if strings.TrimSpace(*hubURL) == "" {
		return errors.New("join 必须通过 --hub 指定远端 Hub LeafNode 地址")
	}

	rt, err := app.New(ctx, app.Config{
		DataDir:           *dataDir,
		WorkDir:           *workDir,
		ListenAddr:        *listen,
		NodeID:            sanitizeNodeID(*nodeID),
		PoolMode:          "leaf",
		HubURL:            *hubURL,
		PoolToken:         *poolToken,
		AuthToken:         *authToken,
		CORSAllowOrigin:   *corsOrigin,
		AdvertiseHTTPAddr: *advertiseHTTP,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(stderr, "nerv-next Leaf 节点 %s 已接入 %s (http=%s, data-dir=%s)\n", sanitizeNodeID(*nodeID), *hubURL, rt.BaseURL(), *dataDir)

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
	token := fs.String("token", "", "可选 Bearer 访问令牌")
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

	tok := strings.TrimSpace(*token)
	statusCode, body, err := fetchStatusEndpoint(reqCtx, endpoint+"/v1/status", tok)
	if err != nil {
		return err
	}
	if statusCode == http.StatusNotFound {
		statusCode, body, err = fetchStatusEndpoint(reqCtx, endpoint+"/status", tok)
		if err != nil {
			return err
		}
	}
	if statusCode != http.StatusOK {
		return fmt.Errorf("服务端返回状态码 %d: %s", statusCode, strings.TrimSpace(string(body)))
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

func fetchStatusEndpoint(ctx context.Context, url, token string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("构造状态查询请求失败: %w", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Nerv-Token", token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("请求 %s 失败: %w", url, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return 0, nil, fmt.Errorf("读取状态响应失败: %w", err)
	}
	return resp.StatusCode, body, nil
}

func defaultLeafNodeID() string {
	host, err := os.Hostname()
	if err != nil {
		return "leaf"
	}
	return sanitizeNodeID(host)
}

func sanitizeNodeID(raw string) string {
	var b strings.Builder
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "leaf"
	}
	return out
}

func printUsage(w io.Writer) {
	fmt.Fprintf(w, `nerv-next (%s) — NERV vNext 纯 Headless 多智能体协作运行时

用法:
  nerv-next serve  [--listen 127.0.0.1:7620] [--mode local|hub|leaf] [--leaf-listen ...] [--hub ...] [--pool-token ...] [--auth-token ...] [--cors-origin ...] [--data-dir ~/.nerv-next] [--work-dir .]
  nerv-next join   --hub <nats-leaf-url> [--listen 127.0.0.1:0] [--node-id ...] [--pool-token ...] [--data-dir ~/.nerv-next]
  nerv-next mcp    [--data-dir ~/.nerv-next] [--work-dir .]
  nerv-next status [--addr http://127.0.0.1:7620] [--token ...]
  nerv-next holder [holder 参数]
  nerv-next version
`, app.Version)
}
