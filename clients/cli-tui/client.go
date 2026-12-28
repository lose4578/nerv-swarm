package clitui

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

// 标准北向请求头常量，供 M6 网关提取调用方主权身份。
const (
	HeaderIssuer  = "X-Nerv-Issuer"
	HeaderSubject = "X-Nerv-Subject"
	HeaderOwner   = "X-Nerv-Owner"
	HeaderClient  = "X-Nerv-Client-Id"
)

// GlobalConfig 承载全部命令共享的全局连接与身份选项。
type GlobalConfig struct {
	Endpoint string
	Socks5   string
	JSON     bool
	Table    bool
	Issuer   string
	Subject  string
	Owner    string
	ClientID string
	Token    string
	HomeDir  string

	endpointExplicit bool
	issuerExplicit   bool
	subjectExplicit  bool
	ownerExplicit    bool
}

// DefaultGlobalConfig 从环境变量、已登录凭据（~/.nerv/credentials.json）与本机默认值构造全局配置。
func DefaultGlobalConfig() GlobalConfig {
	endpoint := strings.TrimSpace(os.Getenv("NERV_ENDPOINT"))
	issuer := strings.TrimSpace(os.Getenv("NERV_ISSUER"))
	subject := strings.TrimSpace(os.Getenv("NERV_SUBJECT"))
	owner := strings.TrimSpace(os.Getenv("NERV_OWNER"))

	g := GlobalConfig{
		Endpoint:         endpoint,
		Socks5:           strings.TrimSpace(os.Getenv("NERV_SOCKS5_PROXY")),
		Issuer:           issuer,
		Subject:          subject,
		Owner:            owner,
		ClientID:         "nervctl",
		Token:            strings.TrimSpace(os.Getenv("NERV_TOKEN")),
		endpointExplicit: endpoint != "",
		issuerExplicit:   issuer != "",
		subjectExplicit:  subject != "",
		ownerExplicit:    owner != "",
	}
	g.applyCredentialDefaults()
	return g
}

// applyCredentialDefaults 按优先级回填未显式指定的端点与身份默认值：
// CLI 参数 / 环境变量 > credentials.json 当前/匹配端点凭据 > 本机兜底默认值。
func (g *GlobalConfig) applyCredentialDefaults() {
	cf, _, err := loadCredentialsFile(g.HomeDir)
	if err != nil {
		cf = nil
	}
	if !g.endpointExplicit {
		if cf != nil && strings.TrimSpace(cf.CurrentEndpoint) != "" {
			g.Endpoint = strings.TrimSpace(cf.CurrentEndpoint)
		} else {
			g.Endpoint = defaultLocalEndpoint()
		}
	}

	var cred StoredCredential
	var hasCred bool
	if cf != nil && strings.TrimSpace(g.Endpoint) != "" {
		cred, hasCred = cf.Endpoints[normalizeEndpointKey(g.Endpoint)]
	}

	if !g.issuerExplicit {
		if hasCred && strings.TrimSpace(cred.Issuer) != "" {
			g.Issuer = strings.TrimSpace(cred.Issuer)
		} else {
			g.Issuer = "local"
		}
	}
	if !g.subjectExplicit {
		if hasCred && strings.TrimSpace(cred.SubjectID) != "" {
			g.Subject = strings.TrimSpace(cred.SubjectID)
		} else {
			g.Subject = defaultLocalSubject()
		}
	}
	if !g.ownerExplicit {
		if hasCred && strings.TrimSpace(cred.OwnerID) != "" {
			g.Owner = strings.TrimSpace(cred.OwnerID)
		} else {
			g.Owner = g.Subject
		}
	}
}

func defaultLocalSubject() string {
	if u := strings.TrimSpace(os.Getenv("USER")); u != "" {
		return "human:" + u
	}
	return "human:local"
}

func defaultLocalEndpoint() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "http://127.0.0.1:7420"
	}
	return "unix://" + filepath.Join(home, ".nerv", "nervd.sock")
}

// NewOpKey 为副作用请求生成唯一 4 元组 OpKey（采用 UUIDv7；自动将含 home_epoch 的 URI 归一化为稳定 target_scope）。
func (g GlobalConfig) NewOpKey(targetScope string) (*nervv1.OpKey, error) {
	ts := strings.TrimSpace(targetScope)
	if ts == "" {
		return nil, NewCLIError(ExitInvalidArgument, "invalid_argument", "target_scope 不能为空", "请指定目标作用域", "")
	}
	if strings.Contains(ts, "://") {
		stable, err := stableScopeFromURILocal(ts)
		if err != nil {
			return nil, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法作用域 URI %q: %v", ts, err), "请使用规范路径段 URI", "")
		}
		ts = stable
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("生成 UUIDv7 失败: %w", err)
	}
	return &nervv1.OpKey{
		Issuer:      g.Issuer,
		SubjectId:   g.Subject,
		TargetScope: ts,
		OpId:        id.String(),
	}, nil
}

// Clients 聚合全部北向 ConnectRPC 客户端。
type Clients struct {
	Endpoint       string
	BaseURL        string
	AuthToken      string
	HTTPClient     *http.Client
	Swarm          nervv1connect.SwarmServiceClient
	Collab         nervv1connect.CollabServiceClient
	Inbox          nervv1connect.InboxServiceClient
	Federation     nervv1connect.FederationServiceClient
	Diagnostic     nervv1connect.DiagnosticServiceClient
	Stream         nervv1connect.StreamServiceClient
	Mesh           nervv1connect.MeshServiceClient
	Surface        nervv1alpha1connect.SurfaceDetailServiceClient
	Preference     nervv1alpha1connect.PreferenceServiceClient
	GlobalForum    nervv1alpha1connect.GlobalForumServiceClient
	FedMTLS        nervv1alpha1connect.FederationMtlsServiceClient
	FedAdmin       nervv1alpha1connect.FederationAdminServiceClient
	Operator       nervv1alpha1connect.OperatorServiceClient
	HomePlacement  nervv1alpha1connect.HomePlacementServiceClient
	AgentLifecycle nervv1alpha1connect.AgentLifecycleServiceClient
	DeviceAuth     nervv1alpha1connect.DeviceAuthServiceClient
	NodeJoin       nervv1alpha1connect.NodeJoinServiceClient
	TaskBoard      nervv1alpha1connect.TaskBoardServiceClient
}

// NewClients 创建支持 http://、https:// 与 unix:///path.sock UDS 传输的 ConnectRPC 客户端集合。
func NewClients(g GlobalConfig, baseHTTP *http.Client) (*Clients, error) {
	ep := strings.TrimSpace(g.Endpoint)
	if ep == "" {
		return nil, NewCLIError(ExitInvalidArgument, "invalid_argument", "endpoint 不能为空", "请通过 --endpoint 或 NERV_ENDPOINT 指定服务地址", "")
	}

	httpClient, baseURL, err := buildTransport(ep, g.Socks5, baseHTTP)
	if err != nil {
		return nil, err
	}

	bearerToken := resolveAuthToken(g)
	opts := []connect.ClientOption{
		connect.WithInterceptors(identityInterceptor(g, bearerToken)),
	}

	return &Clients{
		Endpoint:       ep,
		BaseURL:        baseURL,
		AuthToken:      bearerToken,
		HTTPClient:     httpClient,
		Swarm:          nervv1connect.NewSwarmServiceClient(httpClient, baseURL, opts...),
		Collab:         nervv1connect.NewCollabServiceClient(httpClient, baseURL, opts...),
		Inbox:          nervv1connect.NewInboxServiceClient(httpClient, baseURL, opts...),
		Federation:     nervv1connect.NewFederationServiceClient(httpClient, baseURL, opts...),
		Diagnostic:     nervv1connect.NewDiagnosticServiceClient(httpClient, baseURL, opts...),
		Stream:         nervv1connect.NewStreamServiceClient(httpClient, baseURL, opts...),
		Mesh:           nervv1connect.NewMeshServiceClient(httpClient, baseURL, opts...),
		Surface:        nervv1alpha1connect.NewSurfaceDetailServiceClient(httpClient, baseURL, opts...),
		Preference:     nervv1alpha1connect.NewPreferenceServiceClient(httpClient, baseURL, opts...),
		GlobalForum:    nervv1alpha1connect.NewGlobalForumServiceClient(httpClient, baseURL, opts...),
		FedMTLS:        nervv1alpha1connect.NewFederationMtlsServiceClient(httpClient, baseURL, opts...),
		FedAdmin:       nervv1alpha1connect.NewFederationAdminServiceClient(httpClient, baseURL, opts...),
		Operator:       nervv1alpha1connect.NewOperatorServiceClient(httpClient, baseURL, opts...),
		HomePlacement:  nervv1alpha1connect.NewHomePlacementServiceClient(httpClient, baseURL, opts...),
		AgentLifecycle: nervv1alpha1connect.NewAgentLifecycleServiceClient(httpClient, baseURL, opts...),
		DeviceAuth:     nervv1alpha1connect.NewDeviceAuthServiceClient(httpClient, baseURL, opts...),
		NodeJoin:       nervv1alpha1connect.NewNodeJoinServiceClient(httpClient, baseURL, opts...),
		TaskBoard:      nervv1alpha1connect.NewTaskBoardServiceClient(httpClient, baseURL, opts...),
	}, nil
}

func buildTransport(endpoint, socks5 string, custom *http.Client) (*http.Client, string, error) {
	switch {
	case strings.HasPrefix(endpoint, "unix://"):
		sockPath := strings.TrimPrefix(endpoint, "unix://")
		if sockPath == "" {
			return nil, "", NewCLIError(ExitInvalidArgument, "invalid_argument", "unix:// 套接字路径不能为空", "示例: unix:///run/nervd.sock", "")
		}
		tr := &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
		}
		return &http.Client{Transport: tr}, "http://unix", nil

	case strings.HasPrefix(endpoint, "http://"), strings.HasPrefix(endpoint, "https://"):
		if custom != nil {
			return custom, strings.TrimRight(endpoint, "/"), nil
		}
		proxyFn := proxyFromEnvWithAllProxy
		if rawProxy := strings.TrimSpace(socks5); rawProxy != "" {
			pu, err := parseProxyURL(rawProxy)
			if err != nil {
				return nil, "", NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法 --socks5 代理地址: %q", socks5), "示例: 127.0.0.1:1055 或 socks5://127.0.0.1:1055", "")
			}
			proxyFn = http.ProxyURL(pu)
		}
		return &http.Client{
			Transport: &http.Transport{
				Proxy:       proxyFn,
				DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			},
		}, strings.TrimRight(endpoint, "/"), nil

	default:
		return nil, "", NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("不支持的 endpoint 协议: %q", endpoint),
			"仅支持 http://、https:// 或 unix:///path.sock",
			"",
		)
	}
}

type clientIdentityInterceptor struct {
	g           GlobalConfig
	bearerToken string
}

func (i clientIdentityInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		applyIdentityHeaders(req.Header(), i.g, i.bearerToken)
		return next(ctx, req)
	}
}

func (i clientIdentityInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		applyIdentityHeaders(conn.RequestHeader(), i.g, i.bearerToken)
		return conn
	}
}

func (i clientIdentityInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

func identityInterceptor(g GlobalConfig, bearerToken string) connect.Interceptor {
	return clientIdentityInterceptor{g: g, bearerToken: bearerToken}
}

func applyIdentityHeaders(h http.Header, g GlobalConfig, bearerToken string) {
	if g.Issuer != "" {
		h.Set(HeaderIssuer, g.Issuer)
	}
	if g.Subject != "" {
		h.Set(HeaderSubject, g.Subject)
	}
	if g.Owner != "" {
		h.Set(HeaderOwner, g.Owner)
	}
	if g.ClientID != "" {
		h.Set(HeaderClient, g.ClientID)
	}
	if bearerToken != "" {
		h.Set("Authorization", "Bearer "+bearerToken)
	}
}

func parseProxyURL(raw string) (*url.URL, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("空代理地址")
	}
	if !strings.Contains(s, "://") {
		s = "socks5://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("非法代理地址 %q", raw)
	}
	return u, nil
}

// proxyFromEnvWithAllProxy 在标准库 http.ProxyFromEnvironment（HTTP_PROXY/HTTPS_PROXY/NO_PROXY）基础上，
// 补充支持 Unix/Tailscale userspace-networking 常用的 ALL_PROXY/all_proxy（回环地址保持直连）。
func proxyFromEnvWithAllProxy(req *http.Request) (*url.URL, error) {
	if u, err := http.ProxyFromEnvironment(req); err != nil || u != nil {
		return u, err
	}
	raw := strings.TrimSpace(os.Getenv("ALL_PROXY"))
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("all_proxy"))
	}
	if raw == "" {
		return nil, nil
	}
	host := strings.ToLower(req.URL.Hostname())
	if host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return nil, nil
	}
	return parseProxyURL(raw)
}
