package herdr

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultAPITimeout = 10 * time.Second
	maxAPIErrorBody   = 4096
)

// swarmInfoDTO 对应 GET /v1/swarms/{id} 返回的蜂群元信息子集（零 vnext/** 耦合）。
type swarmInfoDTO struct {
	ID      string `json:"id"`
	Title   string `json:"title,omitempty"`
	WorkDir string `json:"work_dir"`
	Status  string `json:"status"`
}

// agentDTO 对应 GET /v1/swarms/{id} 返回的成员信息子集。
// 同时兼容 parent_agent_id 与既有 parent_name 字段。
type agentDTO struct {
	ID            string    `json:"id"`
	SwarmID       string    `json:"swarm_id"`
	Name          string    `json:"name"`
	Role          string    `json:"role"`
	State         string    `json:"state"`
	ParentAgentID string    `json:"parent_agent_id,omitempty"`
	ParentName    string    `json:"parent_name,omitempty"`
	Depth         int       `json:"depth"`
	Harness       string    `json:"harness"`
	Model         string    `json:"model,omitempty"`
	WorkDir       string    `json:"work_dir"`
	CreatedAt     time.Time `json:"created_at,omitempty"`
}

// swarmDetailDTO 对应 GET /v1/swarms/{id} 响应结构。
type swarmDetailDTO struct {
	Swarm  swarmInfoDTO `json:"swarm"`
	Agents []agentDTO   `json:"agents"`
	Head   int64        `json:"head"`
}

// sseFrame 描述一条解析后的标准 SSE 事件帧。
type sseFrame struct {
	ID    string
	Event string
	Data  string
}

// swarmAPIClient 仅消费 nerv-swarm 公开 HTTP/SSE API，不导入任何 vnext/** 内部包。
type swarmAPIClient struct {
	baseURL   string
	authToken string
	http      *http.Client
}

func newSwarmAPIClient(baseURL, authToken string, hc *http.Client) *swarmAPIClient {
	if hc == nil {
		hc = newLoopbackSafeHTTPClient()
	}
	return &swarmAPIClient{
		baseURL:   normalizeBaseURL(baseURL),
		authToken: strings.TrimSpace(authToken),
		http:      hc,
	}
}

func normalizeBaseURL(raw string) string {
	ep := strings.TrimRight(strings.TrimSpace(raw), "/")
	if ep == "" {
		return ""
	}
	if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		ep = "http://" + ep
	}
	return ep
}

func newLoopbackSafeHTTPClient() *http.Client {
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
	}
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

func (c *swarmAPIClient) applyAuth(req *http.Request) {
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
	}
}

// GetSwarmDetail 请求 GET /v1/swarms/{id} 获取蜂群与成员权威快照。
func (c *swarmAPIClient) GetSwarmDetail(ctx context.Context, swarmID string) (swarmDetailDTO, error) {
	if c.baseURL == "" {
		return swarmDetailDTO{}, errors.New("nerv-swarm API 基地址不能为空")
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultAPITimeout)
		defer cancel()
	}
	endpoint := c.baseURL + "/v1/swarms/" + url.PathEscape(swarmID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return swarmDetailDTO{}, fmt.Errorf("构造蜂群快照请求失败: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	c.applyAuth(req)

	resp, err := c.http.Do(req)
	if err != nil {
		return swarmDetailDTO{}, fmt.Errorf("请求 %s 失败: %w", endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxAPIErrorBody))
		return swarmDetailDTO{}, fmt.Errorf("请求 %s 返回状态码 %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var detail swarmDetailDTO
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		return swarmDetailDTO{}, fmt.Errorf("解码蜂群快照失败: %w", err)
	}
	return detail, nil
}

// StreamSwarmEvents 订阅 GET /v1/swarms/{id}/events 并逐帧回调 onFrame，直至流断开或 ctx 取消。
// onConnect 在收到 HTTP 200 响应头后立即触发，供调用方执行断线重连对账。
func (c *swarmAPIClient) StreamSwarmEvents(ctx context.Context, swarmID, lastEventID string, onConnect func(), onFrame func(sseFrame)) error {
	if c.baseURL == "" {
		return errors.New("nerv-swarm API 基地址不能为空")
	}
	endpoint := c.baseURL + "/v1/swarms/" + url.PathEscape(swarmID) + "/events"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("构造蜂群 SSE 请求失败: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	if strings.TrimSpace(lastEventID) != "" {
		req.Header.Set("Last-Event-ID", strings.TrimSpace(lastEventID))
	}
	c.applyAuth(req)

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("连接 %s 失败: %w", endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxAPIErrorBody))
		return fmt.Errorf("订阅 %s 返回状态码 %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if onConnect != nil {
		onConnect()
	}

	return parseSSEStream(resp.Body, onFrame)
}

// parseSSEStream 使用 bufio.Reader 解析标准 SSE 字节流（无 64KB 单行上限）。
func parseSSEStream(r io.Reader, onFrame func(sseFrame)) error {
	br := bufio.NewReaderSize(r, readBufSize)
	var (
		curID    string
		curEvent string
		dataBuf  []string
	)

	dispatch := func() {
		if len(dataBuf) == 0 && curEvent == "" && curID == "" {
			return
		}
		if onFrame != nil && len(dataBuf) > 0 {
			evName := curEvent
			if evName == "" {
				evName = "message"
			}
			onFrame(sseFrame{
				ID:    curID,
				Event: evName,
				Data:  strings.Join(dataBuf, "\n"),
			})
		}
		curEvent = ""
		dataBuf = dataBuf[:0]
	}

	for {
		lineBytes, err := readLineBytes(br)
		if err != nil {
			if errors.Is(err, io.EOF) {
				dispatch()
				return nil
			}
			return err
		}
		line := strings.TrimRight(string(lineBytes), "\r\n")
		if line == "" {
			dispatch()
			continue
		}
		if strings.HasPrefix(line, ":") {
			// SSE 注释心跳（如 : ping），跳过。
			continue
		}
		field, value, hasColon := strings.Cut(line, ":")
		if !hasColon {
			field = line
			value = ""
		} else if strings.HasPrefix(value, " ") {
			value = value[1:]
		}

		switch field {
		case "id":
			curID = value
		case "event":
			curEvent = value
		case "data":
			dataBuf = append(dataBuf, value)
		}
	}
}
