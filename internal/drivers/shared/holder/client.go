package holder

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

// DownstreamItem 封装由 holder UDS 推送的下行异步通知（事件帧、Gap 缺口或进程退出）。
type DownstreamItem struct {
	Event  *holderv1.DownstreamEventFrame
	Gap    *holderv1.GapNotice
	Exited *holderv1.ProcessExitedNotice
}

// Client 是面向 nerv-holder UDS 长度前缀协议的线程安全客户端。
type Client struct {
	udsPath    string
	conn       net.Conn
	controlRev uint64
	connEpoch  uint64
	selfCheck  *holderv1.StartupSelfCheckReport
	attachGap  *holderv1.GapNotice

	writeMu sync.Mutex
	seqGen  atomic.Uint64

	pendingMu sync.Mutex
	pending   map[uint64]chan *holderv1.HolderFrame

	eventsCh chan DownstreamItem
	doneCh   chan struct{}
	closeErr error
	closeOne sync.Once
}

// DialAndAttach 连接 holder UDS 并执行单附着控制权协商（Attach）。
func DialAndAttach(ctx context.Context, udsPath string, req *holderv1.AttachRequest) (*Client, *holderv1.AttachResponse, error) {
	udsPath = resolveDialUDSPath(udsPath)
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", udsPath)
	if err != nil {
		return nil, nil, fmt.Errorf("连接 holder UDS 失败 (%s): %w", udsPath, err)
	}

	if err := shared.WriteHolderFrame(conn, &holderv1.HolderFrame{
		FrameSeq: 1,
		Body:     &holderv1.HolderFrame_AttachRequest{AttachRequest: req},
	}); err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("发送 AttachRequest 失败: %w", err)
	}

	respFrame, err := shared.ReadHolderFrame(conn, shared.DefaultHolderFrameMaxBytes)
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("读取 AttachResponse 失败: %w", err)
	}
	attachResp := respFrame.GetAttachResponse()
	if attachResp == nil {
		_ = conn.Close()
		return nil, nil, errors.New("期望收到 AttachResponse，实际帧类型不匹配")
	}
	if !attachResp.GetAccepted() {
		_ = conn.Close()
		return nil, attachResp, fmt.Errorf("holder 拒绝 Attach: %s", attachResp.GetRejectReason())
	}

	c := &Client{
		udsPath:    udsPath,
		conn:       conn,
		controlRev: attachResp.GetGrantedControlRev(),
		connEpoch:  attachResp.GetConnEpoch(),
		selfCheck:  attachResp.GetSelfCheck(),
		attachGap:  attachResp.GetGap(),
		pending:    make(map[uint64]chan *holderv1.HolderFrame),
		eventsCh:   make(chan DownstreamItem, 1024),
		doneCh:     make(chan struct{}),
	}
	c.seqGen.Store(1)
	go c.readLoop()
	return c, attachResp, nil
}

// ReattachLive 重连既有的存活 nerv-holder UDS，协商控制代次、从 lastOffset 续读并核验受管根子进程仍存活。
// 若 socket 不可达、Attach 被拒或受管根子进程已退出，必须返回包装 spi.ErrHolderGoneAfterRestart 的真实错误，绝不假成功。
func ReattachLive(ctx context.Context, udsPath, instanceID string, expectedControlRev, lastOffset uint64, callerID string) (*Client, *holderv1.AttachResponse, error) {
	udsPath = strings.TrimSpace(udsPath)
	if udsPath == "" || strings.TrimSpace(instanceID) == "" {
		return nil, nil, fmt.Errorf("%w: 重附着 holder 缺少有效的 udsPath 或 instanceID", spi.ErrHolderGoneAfterRestart)
	}
	req := &holderv1.AttachRequest{
		InstanceId:         instanceID,
		ExpectedControlRev: expectedControlRev,
		LastEventOffset:    lastOffset,
		CallerId:           callerID,
	}
	cli, resp, err := DialAndAttach(ctx, udsPath, req)
	if err != nil && resp != nil && !resp.GetAccepted() && resp.GetGrantedControlRev() > expectedControlRev {
		// 节点多次重启导致持久化 control_rev 落后于 holder 当前代次时，对齐 holder 最新 control_rev 再次接管。
		req.ExpectedControlRev = resp.GetGrantedControlRev()
		cli, resp, err = DialAndAttach(ctx, udsPath, req)
	}
	if err != nil {
		return nil, resp, fmt.Errorf("%w: %w", spi.ErrHolderGoneAfterRestart, err)
	}
	pgResp, pgErr := cli.QueryProcessGroup(ctx)
	if pgErr != nil {
		_ = cli.Close()
		return nil, nil, fmt.Errorf("%w: 重附着后核验受管进程组失败: %w", spi.ErrHolderGoneAfterRestart, pgErr)
	}
	if pgResp.GetObservable() {
		livePIDs := pgResp.GetLiveChildPids()
		rootPID := cli.SelfCheck().GetChildPid()
		rootAlive := len(livePIDs) > 0
		if rootPID > 0 {
			rootAlive = slices.Contains(livePIDs, rootPID)
		}
		if !rootAlive {
			_ = cli.Close()
			return nil, nil, fmt.Errorf("%w: 受管子进程 (pid=%d) 已退出，拒绝重附着", spi.ErrHolderGoneAfterRestart, rootPID)
		}
	}
	return cli, resp, nil
}

// AbandonLiveReattach 在 ReattachLive 已连上存活 holder 但驱动因缺元数据或不兼容放弃接管时，
// 对 SPAWNED 会话先主动终止受管进程树（TerminateOwned）再断开控制连接，绝不遗留后台孤儿进程。
func AbandonLiveReattach(ctx context.Context, cli *Client, ownership nervv1.OwnershipMode) error {
	if cli == nil {
		return nil
	}
	var termErr error
	if ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
		rem, allExited, err := TerminateOwned(ctx, cli)
		if err != nil {
			termErr = err
		} else if !allExited {
			termErr = fmt.Errorf("放弃重附着终止受管进程树后仍有残留进程: %v", rem)
		}
	}
	_ = cli.Close()
	return termErr
}

// AbandonLiveReattachMetaMissing 在 ReattachLive 成功连上存活 holder 但持久化 reattach-meta 缺失或不兼容时，
// 主动回收 SPAWNED 受管进程树并返回包装 spi.ErrReattachMetaMissing 的明确错误。
func AbandonLiveReattachMetaMissing(ctx context.Context, cli *Client, ownership nervv1.OwnershipMode, detail string, loadErr error) error {
	termErr := AbandonLiveReattach(ctx, cli, ownership)
	if loadErr != nil && termErr != nil {
		return fmt.Errorf("%w: %s: %w（回收旧受管进程树异常: %v）", spi.ErrReattachMetaMissing, detail, loadErr, termErr)
	}
	if loadErr != nil {
		return fmt.Errorf("%w: %s: %w", spi.ErrReattachMetaMissing, detail, loadErr)
	}
	if termErr != nil {
		return fmt.Errorf("%w: %s（回收旧受管进程树异常: %v）", spi.ErrReattachMetaMissing, detail, termErr)
	}
	return fmt.Errorf("%w: %s", spi.ErrReattachMetaMissing, detail)
}

// dialAndAttachForCleanup 用于清理残余或孤儿 holder：若 holder 当前 control_rev > 0，自动对齐代次再次附着以接管清理权。
func dialAndAttachForCleanup(ctx context.Context, udsPath string) (*Client, error) {
	req := &holderv1.AttachRequest{
		ExpectedControlRev: 0,
		CallerId:           "nerv-abort-cleanup",
	}
	cli, resp, err := DialAndAttach(ctx, udsPath, req)
	if err != nil && resp != nil && !resp.GetAccepted() && resp.GetGrantedControlRev() > 0 {
		req.ExpectedControlRev = resp.GetGrantedControlRev()
		cli, _, err = DialAndAttach(ctx, udsPath, req)
	}
	return cli, err
}

// LookupUpstreamOnce 通过独立无附着短连接直接核对 holder 上行写日志（不抢占 control_rev，支撑无 Handle Lookup）。
func LookupUpstreamOnce(ctx context.Context, udsPath string, key *nervv1.OpKey) (*holderv1.LookupUpstreamResponse, error) {
	udsPath = resolveDialUDSPath(udsPath)
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", udsPath)
	if err != nil {
		return nil, fmt.Errorf("连接 holder UDS 执行 LookupUpstream 失败 (%s): %w", udsPath, err)
	}
	defer conn.Close()

	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	} else {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	}

	if err := shared.WriteHolderFrame(conn, &holderv1.HolderFrame{
		FrameSeq: 1,
		Body: &holderv1.HolderFrame_LookupUpstreamRequest{
			LookupUpstreamRequest: &holderv1.LookupUpstreamRequest{OpKey: key},
		},
	}); err != nil {
		return nil, err
	}
	respFrame, err := shared.ReadHolderFrame(conn, shared.DefaultHolderFrameMaxBytes)
	if err != nil {
		return nil, err
	}
	resp := respFrame.GetLookupUpstreamResponse()
	if resp == nil {
		return nil, errors.New("未收到 LookupUpstreamResponse")
	}
	return resp, nil
}

// UDSPath 返回当前客户端实际连接的 holder UDS 路径。
func (c *Client) UDSPath() string { return c.udsPath }

// ControlRev 返回本次 Attach 获得的权威控制代次。
func (c *Client) ControlRev() uint64 { return c.controlRev }

// ConnEpoch 返回保持不变的原生协议连接代次。
func (c *Client) ConnEpoch() uint64 { return c.connEpoch }

// SelfCheck 返回 holder 启动保活自检报告。
func (c *Client) SelfCheck() *holderv1.StartupSelfCheckReport { return c.selfCheck }

// AttachGap 返回 Attach 握手期间即刻检出的缺口通知（若无则为 nil）。
func (c *Client) AttachGap() *holderv1.GapNotice { return c.attachGap }

// Events 返回异步下行事件通道（关闭后表示 UDS 断连）。
func (c *Client) Events() <-chan DownstreamItem { return c.eventsCh }

// AckDownstream 确认已消费并落库至指定下行 offset。
func (c *Client) AckDownstream(ctx context.Context, ackedOffset uint64) (*holderv1.AckDownstreamResponse, error) {
	resp, err := c.roundTrip(ctx, &holderv1.HolderFrame{
		ControlRev: c.controlRev,
		Body: &holderv1.HolderFrame_AckDownstreamRequest{
			AckDownstreamRequest: &holderv1.AckDownstreamRequest{
				ControlRev:  c.controlRev,
				AckedOffset: ackedOffset,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return resp.GetAckDownstreamResponse(), nil
}

// WriteUpstream 携带 OpKey 与 SHA-256 摘要发送完整上行帧至 Harness stdin。
func (c *Client) WriteUpstream(ctx context.Context, key *nervv1.OpKey, payload []byte) (*holderv1.UpstreamWriteResponse, error) {
	sum := sha256.Sum256(payload)
	resp, err := c.roundTrip(ctx, &holderv1.HolderFrame{
		ControlRev: c.controlRev,
		Body: &holderv1.HolderFrame_UpstreamWriteRequest{
			UpstreamWriteRequest: &holderv1.UpstreamWriteRequest{
				ControlRev:  c.controlRev,
				OpKey:       key,
				FrameDigest: sum[:],
				Payload:     payload,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return resp.GetUpstreamWriteResponse(), nil
}

// LookupUpstream 经当前连接核对上行写日志。
func (c *Client) LookupUpstream(ctx context.Context, key *nervv1.OpKey) (*holderv1.LookupUpstreamResponse, error) {
	resp, err := c.roundTrip(ctx, &holderv1.HolderFrame{
		ControlRev: c.controlRev,
		Body: &holderv1.HolderFrame_LookupUpstreamRequest{
			LookupUpstreamRequest: &holderv1.LookupUpstreamRequest{OpKey: key},
		},
	})
	if err != nil {
		return nil, err
	}
	return resp.GetLookupUpstreamResponse(), nil
}

// SignalProcessGroup 向受管进程组发送受管清理信号。
func (c *Client) SignalProcessGroup(ctx context.Context, sig holderv1.SignalKind, graceMs uint32) (*holderv1.SignalProcessGroupResponse, error) {
	resp, err := c.roundTrip(ctx, &holderv1.HolderFrame{
		ControlRev: c.controlRev,
		Body: &holderv1.HolderFrame_SignalProcessGroupRequest{
			SignalProcessGroupRequest: &holderv1.SignalProcessGroupRequest{
				ControlRev: c.controlRev,
				Signal:     sig,
				GraceMs:    graceMs,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return resp.GetSignalProcessGroupResponse(), nil
}

// QueryProcessGroup 观测受管进程组及后代存活子进程（驱动 M4 quiescent 谓词）。
func (c *Client) QueryProcessGroup(ctx context.Context) (*holderv1.QueryProcessGroupResponse, error) {
	resp, err := c.roundTrip(ctx, &holderv1.HolderFrame{
		ControlRev: c.controlRev,
		Body: &holderv1.HolderFrame_QueryProcessGroupRequest{
			QueryProcessGroupRequest: &holderv1.QueryProcessGroupRequest{
				ControlRev: c.controlRev,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return resp.GetQueryProcessGroupResponse(), nil
}

// Close 断开客户端 UDS 连接（不影响 holder 与受管子进程继续存活）。
func (c *Client) Close() error {
	c.shutdown(nil)
	return nil
}

// TerminateOwned 严格经当前已附着的 holder 控制连接执行 SIGTERM -> SIGKILL 并核验进程树退出。
// 若控制连接失效或 control_rev 已被新控制端抢占，直接返回错误且绝不伪造退出成功证据。
func TerminateOwned(ctx context.Context, cli *Client) (remaining []int32, allExited bool, err error) {
	if cli == nil {
		return nil, false, fmt.Errorf("holder 控制连接不存在，无法证实受管进程组已终止")
	}
	sigResp, sigErr := cli.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 1500)
	if sigErr != nil {
		return nil, false, fmt.Errorf("发送 SIGTERM 至 holder 失败（控制连接可能失效或被抢占）: %w", sigErr)
	}
	if !sigResp.GetAccepted() {
		return nil, false, fmt.Errorf("holder 拒绝 SIGTERM（控制权可能已被抢占）: %s", sigResp.GetErrorMessage())
	}
	if sigResp.GetAllExited() && len(sigResp.GetRemainingChildPids()) == 0 {
		return nil, true, nil
	}
	killResp, killErr := cli.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1000)
	if killErr != nil {
		return sigResp.GetRemainingChildPids(), false, fmt.Errorf("升级发送 SIGKILL 至 holder 失败: %w", killErr)
	}
	if !killResp.GetAccepted() {
		return sigResp.GetRemainingChildPids(), false, fmt.Errorf("holder 拒绝 SIGKILL（控制权可能已被抢占）: %s", killResp.GetErrorMessage())
	}
	rem := killResp.GetRemainingChildPids()
	return rem, killResp.GetAllExited() && len(rem) == 0, nil
}

func (c *Client) roundTrip(ctx context.Context, req *holderv1.HolderFrame) (*holderv1.HolderFrame, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("写入 holder 首字节前上下文已取消: %w", err)
	}
	seq := c.seqGen.Add(1)
	req.FrameSeq = seq

	ch := make(chan *holderv1.HolderFrame, 1)
	c.pendingMu.Lock()
	select {
	case <-c.doneCh:
		c.pendingMu.Unlock()
		return nil, fmt.Errorf("holder 客户端连接已关闭: %w", c.closeErr)
	default:
	}
	c.pending[seq] = ch
	c.pendingMu.Unlock()

	c.writeMu.Lock()
	if err := ctx.Err(); err != nil {
		c.writeMu.Unlock()
		c.pendingMu.Lock()
		delete(c.pending, seq)
		c.pendingMu.Unlock()
		return nil, fmt.Errorf("写入 holder 首字节前上下文已取消: %w", err)
	}
	err := shared.WriteHolderFrame(c.conn, req)
	c.writeMu.Unlock()
	if err != nil {
		c.pendingMu.Lock()
		delete(c.pending, seq)
		c.pendingMu.Unlock()
		return nil, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return nil, fmt.Errorf("等待 holder 响应期间连接中断: %w", c.closeErr)
		}
		return resp, nil
	case <-ctx.Done():
		c.pendingMu.Lock()
		delete(c.pending, seq)
		c.pendingMu.Unlock()
		return nil, ctx.Err()
	case <-c.doneCh:
		return nil, fmt.Errorf("等待 holder 响应期间连接关闭: %w", c.closeErr)
	}
}

func (c *Client) readLoop() {
	for {
		frame, err := shared.ReadHolderFrame(c.conn, shared.DefaultHolderFrameMaxBytes)
		if err != nil {
			c.shutdown(err)
			return
		}
		switch body := frame.Body.(type) {
		case *holderv1.HolderFrame_DownstreamEvent:
			c.deliverEvent(DownstreamItem{Event: body.DownstreamEvent})
		case *holderv1.HolderFrame_GapNotice:
			c.deliverEvent(DownstreamItem{Gap: body.GapNotice})
		case *holderv1.HolderFrame_ProcessExited:
			c.deliverEvent(DownstreamItem{Exited: body.ProcessExited})
		default:
			c.pendingMu.Lock()
			ch, ok := c.pending[frame.GetFrameSeq()]
			if ok {
				delete(c.pending, frame.GetFrameSeq())
			}
			c.pendingMu.Unlock()
			if ok {
				ch <- frame
				close(ch)
			}
		}
	}
}

func (c *Client) deliverEvent(item DownstreamItem) {
	select {
	case c.eventsCh <- item:
	case <-c.doneCh:
	}
}

func (c *Client) shutdown(err error) {
	c.closeOne.Do(func() {
		c.closeErr = err
		_ = c.conn.Close()
		close(c.doneCh)
		c.pendingMu.Lock()
		for seq, ch := range c.pending {
			close(ch)
			delete(c.pending, seq)
		}
		c.pendingMu.Unlock()
		close(c.eventsCh)
	})
}
