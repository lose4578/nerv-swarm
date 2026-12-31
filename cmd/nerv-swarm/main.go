// nerv-swarm 是 NERV Swarm 单二进制入口（serve | join | mcp | status | doctor | setup | version）。
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/launcher"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

const (
	serveAddrFilename        = "serve.addr"
	defaultHarnessesFilename = "harnesses.json"
	defaultLaunchersFilename = "launchers.json"
	healthzProbeTimeout      = 1500 * time.Millisecond
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "nerv-swarm 执行失败: %v\n", err)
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
	case "doctor":
		return runDoctor(ctx, args[1:], stdout, stderr)
	case "setup":
		return runSetup(ctx, args[1:], stdin, stdout, stderr)
	case "version", "-v", "--version":
		_, err := fmt.Fprintf(stdout, "nerv-swarm %s\n", app.Version)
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
	fs := flag.NewFlagSet("nerv-swarm serve", flag.ContinueOnError)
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
	harnessEnvPath := fs.String("harness-env", "", "可选：按 Harness 隔离环境变量的 JSON 配置文件路径（默认自动探测 harnesses.json）")
	launchersPath := fs.String("launchers", "", "可选：自定义 CLI 启动器模板 JSON 配置文件路径（默认自动探测 launchers.json）")
	webDir := fs.String("web-dir", "", "可选：本地静态前端构建目录（留空则保持纯 Headless 模式）")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	resolvedDataDir, err := resolveLocalPath(*dataDir)
	if err != nil {
		return err
	}
	harnessEnv, err := resolveHarnessEnv(*harnessEnvPath, resolvedDataDir, defaultData)
	if err != nil {
		return err
	}
	customLaunchers, err := resolveCustomLaunchers(*launchersPath, resolvedDataDir, defaultData)
	if err != nil {
		return err
	}

	syncStderr := newSyncWriter(stderr)
	rt, err := app.New(ctx, app.Config{
		DataDir:           resolvedDataDir,
		WorkDir:           *workDir,
		ListenAddr:        *listen,
		NodeID:            *nodeID,
		PoolMode:          *mode,
		LeafListenAddr:    *leafListen,
		HubURL:            *hubURL,
		PoolToken:         *poolToken,
		AuthToken:         *authToken,
		CORSAllowOrigin:   *corsOrigin,
		WebDir:            *webDir,
		AdvertiseHTTPAddr: *advertiseHTTP,
		HarnessEnv:        harnessEnv,
		CustomLaunchers:   customLaunchers,
		LogWriter:         syncStderr,
	})
	if err != nil {
		return err
	}

	addrFile := filepath.Join(resolvedDataDir, serveAddrFilename)
	if err := writeServeAddrFile(addrFile, rt.BaseURL()); err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = rt.Close(closeCtx)
		cancel()
		return err
	}
	defer removeServeAddrFileIfMatch(addrFile, rt.BaseURL())

	if leafURL := rt.LeafURL(); leafURL != "" {
		fmt.Fprintf(syncStderr, "nerv-swarm Headless Hub 已启动: %s (leaf=%s, data-dir=%s)\n", rt.BaseURL(), leafURL, resolvedDataDir)
	} else {
		fmt.Fprintf(syncStderr, "nerv-swarm Headless 服务已启动: %s (mode=%s, data-dir=%s)\n", rt.BaseURL(), *mode, resolvedDataDir)
	}
	if servedWebDir := rt.WebDir(); servedWebDir != "" {
		fmt.Fprintf(syncStderr, "静态前端已挂载: %s (web-dir=%s)\n", rt.BaseURL(), servedWebDir)
	}

	<-ctx.Done()
	removeServeAddrFileIfMatch(addrFile, rt.BaseURL())
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return rt.Close(closeCtx)
}

func runJoin(ctx context.Context, args []string, stderr io.Writer) error {
	defaultData, err := app.DefaultDataDir()
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("nerv-swarm join", flag.ContinueOnError)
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
	harnessEnvPath := fs.String("harness-env", "", "可选：按 Harness 隔离环境变量的 JSON 配置文件路径（默认自动探测 harnesses.json）")
	launchersPath := fs.String("launchers", "", "可选：自定义 CLI 启动器模板 JSON 配置文件路径（默认自动探测 launchers.json）")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if strings.TrimSpace(*hubURL) == "" {
		return errors.New("join 必须通过 --hub 指定远端 Hub LeafNode 地址")
	}

	resolvedDataDir, err := resolveLocalPath(*dataDir)
	if err != nil {
		return err
	}
	harnessEnv, err := resolveHarnessEnv(*harnessEnvPath, resolvedDataDir, defaultData)
	if err != nil {
		return err
	}
	customLaunchers, err := resolveCustomLaunchers(*launchersPath, resolvedDataDir, defaultData)
	if err != nil {
		return err
	}

	syncStderr := newSyncWriter(stderr)
	rt, err := app.New(ctx, app.Config{
		DataDir:           resolvedDataDir,
		WorkDir:           *workDir,
		ListenAddr:        *listen,
		NodeID:            sanitizeNodeID(*nodeID),
		PoolMode:          "leaf",
		HubURL:            *hubURL,
		PoolToken:         *poolToken,
		AuthToken:         *authToken,
		CORSAllowOrigin:   *corsOrigin,
		AdvertiseHTTPAddr: *advertiseHTTP,
		HarnessEnv:        harnessEnv,
		CustomLaunchers:   customLaunchers,
		LogWriter:         syncStderr,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(syncStderr, "nerv-swarm Leaf 节点 %s 已接入 %s (http=%s, data-dir=%s)\n", sanitizeNodeID(*nodeID), *hubURL, rt.BaseURL(), resolvedDataDir)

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
	fs := flag.NewFlagSet("nerv-swarm mcp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", defaultData, "持久化状态与对象柜目录（默认读取 NERV_SWARM_DATA_DIR / NERV_DATA_DIR 或 ~/.nerv-swarm）")
	workDir := fs.String("work-dir", ".", "默认项目工作目录")
	addr := fs.String("addr", "", "可选：显式附着运行中的 nerv-swarm serve 基地址（如 http://127.0.0.1:7620）")
	token := fs.String("token", "", "可选：附着运行中 serve 时的 Bearer 访问令牌")
	staticTools := fs.Bool("static-tools", false, "静态暴露全部 9 枚主控 MCP 工具（适配不支持 list_changed 的宿主如 Codex）")
	harnessEnvPath := fs.String("harness-env", "", "可选：按 Harness 隔离环境变量的 JSON 配置文件路径（默认自动探测 harnesses.json）")
	launchersPath := fs.String("launchers", "", "可选：自定义 CLI 启动器模板 JSON 配置文件路径（默认自动探测 launchers.json）")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	resolvedDataDir, err := resolveLocalPath(*dataDir)
	if err != nil {
		return err
	}
	resolvedWorkDir, err := resolveLocalPath(*workDir)
	if err != nil {
		return err
	}

	// 1. 显式指定 --addr 时直接探活并附着，不可达立即报错，绝不静默降级造成双脑割裂。
	if explicitAddr := strings.TrimSpace(*addr); explicitAddr != "" {
		endpoint := normalizeHTTPBaseURL(explicitAddr)
		if err := probeServeHealthz(ctx, endpoint); err != nil {
			return fmt.Errorf("无法附着指定的 nerv-swarm serve 地址 %s: %w", endpoint, err)
		}
		return serveMCPProxy(ctx, stdin, stdout, stderr, endpoint, strings.TrimSpace(*token), resolvedWorkDir, *staticTools)
	}

	// 2. 自动探测 <dataDir>/serve.addr 并绕过本机代理探活 /healthz；命中则共享唯一 serve 控制面。
	if discovered, ok := readServeAddrFile(filepath.Join(resolvedDataDir, serveAddrFilename)); ok {
		endpoint := normalizeHTTPBaseURL(discovered)
		if probeServeHealthz(ctx, endpoint) == nil {
			return serveMCPProxy(ctx, stdin, stdout, stderr, endpoint, strings.TrimSpace(*token), resolvedWorkDir, *staticTools)
		}
	}

	// 3. 本机无存活 serve 时回退启动进程内独立 Runtime。
	harnessEnv, err := resolveHarnessEnv(*harnessEnvPath, resolvedDataDir, defaultData)
	if err != nil {
		return err
	}
	customLaunchers, err := resolveCustomLaunchers(*launchersPath, resolvedDataDir, defaultData)
	if err != nil {
		return err
	}
	rt, err := app.New(ctx, app.Config{
		DataDir:         resolvedDataDir,
		WorkDir:         resolvedWorkDir,
		ListenAddr:      "127.0.0.1:0",
		HarnessEnv:      harnessEnv,
		CustomLaunchers: customLaunchers,
	})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	}()

	onSwarmChanged, cleanupHerdr := attachHerdrBridge(rt.BaseURL(), "", stderr)
	defer cleanupHerdr()

	return mcp.ServeStdio(ctx, stdin, stdout, mcp.StdioOptions{
		Engine:         rt.Engine(),
		DefaultWorkDir: resolvedWorkDir,
		StaticTools:    *staticTools,
		OnSwarmChanged: onSwarmChanged,
	})
}

func serveMCPProxy(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer, baseURL, authToken, workDir string, staticTools bool) error {
	httpClient := newLoopbackSafeHTTPClient(0)
	defer httpClient.CloseIdleConnections()
	onSwarmChanged, cleanupHerdr := attachHerdrBridge(baseURL, authToken, stderr)
	defer cleanupHerdr()
	return mcp.ServeStdioProxy(ctx, stdin, stdout, mcp.StdioProxyConfig{
		BaseURL:        baseURL,
		AuthToken:      authToken,
		WorkDir:        workDir,
		StaticTools:    staticTools,
		HTTPClient:     httpClient,
		OnSwarmChanged: onSwarmChanged,
	})
}

func runStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("nerv-swarm status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "http://127.0.0.1:7620", "nerv-swarm Headless HTTP 服务地址")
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
	client := newLoopbackSafeHTTPClient(5 * time.Second)
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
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

func resolveLocalPath(raw string) (string, error) {
	p := strings.TrimSpace(raw)
	if p == "" {
		var err error
		p, err = os.Getwd()
		if err != nil {
			return "", fmt.Errorf("获取当前工作目录失败: %w", err)
		}
	} else if strings.HasPrefix(p, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("解析用户主目录失败: %w", err)
		}
		p = filepath.Join(home, p[2:])
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("解析本地路径 %s 失败: %w", raw, err)
	}
	return filepath.Clean(abs), nil
}

// resolveHarnessEnv 按「显式 --harness-env > <dataDir>/harnesses.json > ~/.nerv-swarm/harnesses.json」
// 加载按 Harness 隔离环境变量配置；自动探测文件缺失时静默跳过，显式文件缺失或 JSON 非法时直接报错。
func resolveHarnessEnv(explicitPath, resolvedDataDir, defaultDataDir string) (map[string]launcher.HarnessEnvSpec, error) {
	if explicit := strings.TrimSpace(explicitPath); explicit != "" {
		path, err := resolveLocalPath(explicit)
		if err != nil {
			return nil, err
		}
		if _, err := os.Stat(path); err != nil {
			return nil, fmt.Errorf("指定的 Harness 环境配置文件不可用 %s: %w", path, err)
		}
		return launcher.LoadHarnessEnvFile(path)
	}

	candidates := configDiscoveryCandidates(resolvedDataDir, defaultDataDir, defaultHarnessesFilename)
	for _, cand := range candidates {
		_, err := os.Stat(cand)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("检查 Harness 环境配置文件 %s 失败: %w", cand, err)
		}
		return launcher.LoadHarnessEnvFile(cand)
	}
	return nil, nil
}

// resolveCustomLaunchers 按「显式 --launchers > <dataDir>/launchers.json > ~/.nerv-swarm/launchers.json」
// 加载自定义 CLI 启动器模板配置；自动探测文件缺失时静默跳过，显式文件缺失或 JSON 非法时直接报错。
func resolveCustomLaunchers(explicitPath, resolvedDataDir, defaultDataDir string) (map[string]launcher.CustomSpec, error) {
	if explicit := strings.TrimSpace(explicitPath); explicit != "" {
		path, err := resolveLocalPath(explicit)
		if err != nil {
			return nil, err
		}
		if _, err := os.Stat(path); err != nil {
			return nil, fmt.Errorf("指定的自定义启动器配置文件不可用 %s: %w", path, err)
		}
		return launcher.LoadCustomLaunchersFile(path)
	}

	candidates := configDiscoveryCandidates(resolvedDataDir, defaultDataDir, defaultLaunchersFilename)
	for _, cand := range candidates {
		_, err := os.Stat(cand)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("检查自定义启动器配置文件 %s 失败: %w", cand, err)
		}
		return launcher.LoadCustomLaunchersFile(cand)
	}
	return nil, nil
}

func configDiscoveryCandidates(resolvedDataDir, defaultDataDir, filename string) []string {
	candidates := make([]string, 0, 2)
	if strings.TrimSpace(resolvedDataDir) != "" {
		candidates = append(candidates, filepath.Join(resolvedDataDir, filename))
	}
	if strings.TrimSpace(defaultDataDir) != "" {
		if defAbs, err := resolveLocalPath(defaultDataDir); err == nil {
			cand := filepath.Join(defAbs, filename)
			if len(candidates) == 0 || cand != candidates[0] {
				candidates = append(candidates, cand)
			}
		}
	}
	return candidates
}

func writeServeAddrFile(addrFile, baseURL string) error {
	dir := filepath.Dir(addrFile)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("创建 serve.addr 所在目录 %s 失败: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".serve.addr.*")
	if err != nil {
		return fmt.Errorf("创建 serve.addr 临时文件失败: %w", err)
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	content := normalizeHTTPBaseURL(baseURL) + "\n"
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("写入 serve.addr 失败: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("刷盘 serve.addr 失败: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("关闭 serve.addr 临时文件失败: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return fmt.Errorf("设置 serve.addr 权限失败: %w", err)
	}
	if err := os.Rename(tmpPath, addrFile); err != nil {
		return fmt.Errorf("原子替换 serve.addr 失败: %w", err)
	}
	cleanupTmp = false
	return nil
}

func readServeAddrFile(addrFile string) (string, bool) {
	raw, err := os.ReadFile(addrFile)
	if err != nil {
		return "", false
	}
	addr := strings.TrimSpace(string(raw))
	if addr == "" {
		return "", false
	}
	return addr, true
}

func removeServeAddrFileIfMatch(addrFile, expectedBaseURL string) {
	cur, ok := readServeAddrFile(addrFile)
	if !ok {
		return
	}
	if normalizeHTTPBaseURL(cur) == normalizeHTTPBaseURL(expectedBaseURL) {
		_ = os.Remove(addrFile)
	}
}

func normalizeHTTPBaseURL(raw string) string {
	endpoint := strings.TrimRight(strings.TrimSpace(raw), "/")
	if endpoint == "" {
		return ""
	}
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "http://" + endpoint
	}
	return endpoint
}

func probeServeHealthz(ctx context.Context, baseURL string) error {
	probeCtx, cancel := context.WithTimeout(ctx, healthzProbeTimeout)
	defer cancel()

	url := normalizeHTTPBaseURL(baseURL) + "/healthz"
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("构造 /healthz 探活请求失败: %w", err)
	}
	client := newLoopbackSafeHTTPClient(healthzProbeTimeout)
	defer client.CloseIdleConnections()

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("请求 %s 失败: %w", url, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s 返回异常状态码 %d", url, resp.StatusCode)
	}
	return nil
}

func newLoopbackSafeHTTPClient(timeout time.Duration) *http.Client {
	var tr *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = dt.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.Proxy = func(req *http.Request) (*url.URL, error) {
		if isLoopbackHost(req.URL.Hostname()) {
			return nil, nil
		}
		return http.ProxyFromEnvironment(req)
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func newSyncWriter(w io.Writer) *syncWriter {
	if w == nil {
		w = io.Discard
	}
	return &syncWriter{w: w}
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func printUsage(w io.Writer) {
	fmt.Fprintf(w, `nerv-swarm (%s) — NERV Swarm 纯 Headless 多智能体协作运行时

用法:
  nerv-swarm serve  [--listen 127.0.0.1:7620] [--mode local|hub|leaf] [--leaf-listen ...] [--hub ...] [--pool-token ...] [--auth-token ...] [--cors-origin ...] [--harness-env ...] [--launchers ...] [--web-dir ...] [--data-dir ~/.nerv-swarm] [--work-dir .]
  nerv-swarm join   --hub <nats-leaf-url> [--listen 127.0.0.1:0] [--node-id ...] [--pool-token ...] [--harness-env ...] [--launchers ...] [--data-dir ~/.nerv-swarm]
  nerv-swarm mcp    [--addr http://127.0.0.1:7620] [--token ...] [--static-tools] [--harness-env ...] [--launchers ...] [--data-dir ~/.nerv-swarm] [--work-dir .]
  nerv-swarm status [--addr http://127.0.0.1:7620] [--token ...]
  nerv-swarm doctor [--harness-env ...] [--launchers ...] [--data-dir ~/.nerv-swarm] [--json]
  nerv-swarm setup  [--agents claude,codex,...] [--yes] [--all] [--uninstall] [--dry-run] [--json]
  nerv-swarm version

环境变量:
  NERV_SWARM_DATA_DIR / NERV_DATA_DIR  默认状态目录覆盖（默认 ~/.nerv-swarm）
  NERV_SWARM_WAIT_TIMEOUT_SEC          覆写 MCP wait 默认休眠心跳秒数（1..1800，默认 300）
`, app.Version)
}
