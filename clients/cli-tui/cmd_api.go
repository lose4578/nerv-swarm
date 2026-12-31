package clitui

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// 本文件实现 `nerv-board api` 通用回环 HTTP 透传子命令，供本地脚本或远端经 SSH exec 直接调用 nerv-swarm API。
// 严禁导入 vnext/**、internal/**、pkg/**，保持 100% 纯标准库无头客户端边界。

const (
	apiDefaultRequestTimeout = 30 * time.Second
	apiMaxRequestBodyBytes   = 16 * 1024 * 1024
	apiMaxErrorBodyBytes     = 64 * 1024
)

func runAPICLI(ctx context.Context, args []string, ioStreams IOStreams) error {
	if len(args) > 0 {
		switch args[0] {
		case "-h", "--help", "help":
			printAPIUsage(ioStreams.Out)
			return nil
		}
	}

	fs := flag.NewFlagSet("nerv-board api", flag.ContinueOnError)
	fs.SetOutput(ioStreams.Err)
	fs.Usage = func() { printAPIUsage(ioStreams.Err) }

	var (
		addr     string
		token    string
		data     string
		showHelp bool
	)
	fs.StringVar(&addr, "addr", "", "nerv-swarm HTTP 服务地址（默认读取 NERV_SWARM_ADDR → serve.addr → http://127.0.0.1:7620）")
	fs.StringVar(&token, "token", strings.TrimSpace(os.Getenv("NERV_SWARM_TOKEN")), "可选 Bearer 访问令牌（默认读取 NERV_SWARM_TOKEN）")
	fs.StringVar(&data, "data", "", "可选 JSON 请求体（传 @- 从标准输入读取）")
	fs.BoolVar(&showHelp, "help", false, "显示 api 子命令帮助")
	fs.BoolVar(&showHelp, "h", false, "显示 api 子命令帮助")

	// 允许将选项写在 <METHOD> <PATH> 之后（如 `nerv-board api POST /v1/swarms --data '{...}'`）。
	reordered := splitInterspersedFlags(args, map[string]bool{
		"addr":  true,
		"token": true,
		"data":  true,
	})
	if err := fs.Parse(reordered); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if showHelp {
		printAPIUsage(ioStreams.Out)
		return nil
	}

	if fs.NArg() != 2 {
		return fmt.Errorf("api 子命令需要严格两个位置参数 <METHOD> <PATH>（运行 nerv-board api --help 查看用法）")
	}

	method := strings.ToUpper(strings.TrimSpace(fs.Arg(0)))
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodDelete:
	default:
		return fmt.Errorf("不支持的 HTTP 方法 %q（仅支持 GET | POST | PATCH | DELETE）", fs.Arg(0))
	}

	rawPath := strings.TrimSpace(fs.Arg(1))
	if !strings.HasPrefix(rawPath, "/") || strings.HasPrefix(rawPath, "//") {
		return fmt.Errorf("请求路径 PATH 必须以单个 '/' 开头，实际收到 %q", rawPath)
	}
	if strings.ContainsAny(rawPath, " \t\r\n") {
		return fmt.Errorf("请求路径 PATH 包含非法空白或控制字符: %q", rawPath)
	}

	hasDataFlag := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "data" {
			hasDataFlag = true
		}
	})

	var bodyReader io.Reader
	hasBody := false
	if hasDataFlag {
		if data == "@-" {
			raw, err := io.ReadAll(io.LimitReader(ioStreams.In, apiMaxRequestBodyBytes+1))
			if err != nil {
				return fmt.Errorf("从标准输入读取 --data 失败: %w", err)
			}
			if len(raw) > apiMaxRequestBodyBytes {
				return fmt.Errorf("请求体超过上限 %d 字节", apiMaxRequestBodyBytes)
			}
			bodyReader = bytes.NewReader(raw)
			hasBody = true
		} else {
			bodyReader = strings.NewReader(data)
			hasBody = true
		}
	}

	baseURL := ResolveServeAddr(addr, os.Getenv("NERV_SWARM_ADDR"), os.Getenv("NERV_SWARM_DATA_DIR"), "")
	baseParsed, err := url.Parse(baseURL)
	if err != nil || baseParsed.Host == "" {
		return fmt.Errorf("非法服务地址 %q", baseURL)
	}
	fullURL := baseURL + rawPath
	parsedFull, err := url.Parse(fullURL)
	if err != nil || parsedFull.Host != baseParsed.Host {
		return fmt.Errorf("非法请求路径 %q", rawPath)
	}

	sigCtx, stopSig := signal.NotifyContext(parentOrBg(ctx), os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	req, err := http.NewRequestWithContext(sigCtx, method, fullURL, bodyReader)
	if err != nil {
		return fmt.Errorf("构造请求 %s %s 失败: %w", method, rawPath, err)
	}
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	if tok := strings.TrimSpace(token); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("X-Nerv-Token", tok)
	}

	client := &http.Client{
		Transport: newVNextLoopbackSafeTransport(),
		Timeout:   apiDefaultRequestTimeout,
	}
	defer client.CloseIdleConnections()

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("请求 %s %s 失败: %w", method, rawPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		rawErr, readErr := io.ReadAll(io.LimitReader(resp.Body, apiMaxErrorBodyBytes))
		if readErr != nil {
			return fmt.Errorf("HTTP %d（读取错误响应体失败: %v）", resp.StatusCode, readErr)
		}
		return formatVNextHTTPError(resp.StatusCode, rawErr)
	}

	if _, err := io.Copy(ioStreams.Out, resp.Body); err != nil {
		return fmt.Errorf("输出响应体失败: %w", err)
	}
	return nil
}

// splitInterspersedFlags 将位于位置参数之后的命令行选项前移，使标准库 flag.FlagSet 兼容混合参数顺序。
func splitInterspersedFlags(args []string, valueFlags map[string]bool) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && arg != "-" {
			name := strings.TrimLeft(arg, "-")
			if eq := strings.IndexByte(name, '='); eq >= 0 {
				flags = append(flags, arg)
				continue
			}
			flags = append(flags, arg)
			if valueFlags[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, arg)
	}
	return append(flags, pos...)
}

func printAPIUsage(w io.Writer) {
	fmt.Fprint(w, `nerv-board api — nerv-swarm 通用 HTTP API 透传工具

用法:
  nerv-board api <METHOD> <PATH> [选项]

参数:
  <METHOD>            HTTP 方法: GET | POST | PATCH | DELETE
  <PATH>              以 '/' 开头的 API 路径及可选查询串（如 /v1/status、/v1/swarms/sw-1/chat）

选项:
  --addr <url>        nerv-swarm HTTP 服务地址（默认 NERV_SWARM_ADDR → serve.addr → http://127.0.0.1:7620）
  --token <token>     可选 Bearer 访问令牌（默认读取 NERV_SWARM_TOKEN）
  --data <json|@->    JSON 请求体；传 @- 从标准输入读取
  -h, --help          显示本帮助信息
`)
}
