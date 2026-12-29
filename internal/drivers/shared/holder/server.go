package holder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const maxPendingOutboundFrames = 65536

// ServerConfig 描述 nerv-holder UDS 服务启动参数。
type ServerConfig struct {
	UDSPath   string
	StateDir  string
	Spec      *holderv1.HolderSpawnSpec
	SelfCheck *holderv1.StartupSelfCheckReport
	// StdinWriterOverride 仅用于单元测试注入受控短写管道验证 PARTIAL_STREAM_ISOLATED，生产必须为 nil。
	StdinWriterOverride io.WriteCloser
}

// Server 实现 5 项极窄职责的 nerv-holder 守护进程本体。
type Server struct {
	cfg       ServerConfig
	spec      *holderv1.HolderSpawnSpec
	ring      *RingLog
	stderrLog *StderrLog
	upLog     *UpstreamLog
	listener  net.Listener

	cmd       *exec.Cmd
	childPID  int
	childPGID int

	trackedMu   sync.Mutex
	trackedPIDs map[int]struct{}

	stdinMu        sync.Mutex
	stdin          io.WriteCloser
	streamIsolated bool

	ctrlMu                   sync.Mutex
	controlRev               uint64
	oldControlRevInvalidated bool
	activeConn               *attachedSession
	exited                   bool
	exitNotice               *holderv1.ProcessExitedNotice
	orphanTimer              *time.Timer
	selfCheck                *holderv1.StartupSelfCheckReport

	frameSeq      atomic.Uint64
	closed        atomic.Bool
	doneCh        chan struct{}
	childExitedCh chan struct{}
	wg            sync.WaitGroup
}

type attachedSession struct {
	conn             net.Conn
	controlRev       uint64
	lastQueuedOffset uint64
	invalidated      atomic.Bool

	mu     sync.Mutex
	queue  []*holderv1.HolderFrame
	notify chan struct{}
	closed bool
}

func newAttachedSession(conn net.Conn, controlRev uint64) *attachedSession {
	return &attachedSession{
		conn:       conn,
		controlRev: controlRev,
		notify:     make(chan struct{}, 1),
	}
}

func (a *attachedSession) enqueue(f *holderv1.HolderFrame) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.invalidated.Load() {
		return false
	}
	if len(a.queue) >= maxPendingOutboundFrames {
		// 下游消费极端滞后：断开慢连接，绝不反压 stdout 排空协程
		a.closed = true
		_ = a.conn.Close()
		select {
		case a.notify <- struct{}{}:
		default:
		}
		return false
	}
	a.queue = append(a.queue, f)
	select {
	case a.notify <- struct{}{}:
	default:
	}
	return true
}

func (a *attachedSession) close() {
	a.invalidated.Store(true)
	a.mu.Lock()
	if !a.closed {
		a.closed = true
		select {
		case a.notify <- struct{}{}:
		default:
		}
	}
	a.mu.Unlock()
	_ = a.conn.Close()
}

func (a *attachedSession) writeLoop() {
	for {
		a.mu.Lock()
		for len(a.queue) == 0 && !a.closed {
			a.mu.Unlock()
			<-a.notify
			a.mu.Lock()
		}
		if len(a.queue) == 0 && a.closed {
			a.mu.Unlock()
			return
		}
		batch := a.queue
		a.queue = nil
		a.mu.Unlock()

		for _, frame := range batch {
			if err := shared.WriteHolderFrame(a.conn, frame); err != nil {
				a.close()
				return
			}
		}
	}
}

// StartServer 创建并启动 nerv-holder 服务：拉起独立进程组子进程、启动永不停读双路分泵并监听 UDS。
func StartServer(cfg ServerConfig) (*Server, error) {
	if cfg.Spec == nil {
		return nil, errors.New("HolderSpawnSpec 不能为空")
	}
	if cfg.Spec.GetCommand() == "" {
		return nil, errors.New("HolderSpawnSpec.command 不能为空")
	}
	if cfg.StateDir == "" {
		return nil, errors.New("state_dir 不能为空")
	}
	if cfg.UDSPath == "" {
		cfg.UDSPath = HolderUDSPath(cfg.StateDir)
	} else {
		cfg.UDSPath = NormalizeUDSPath(cfg.UDSPath)
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 holder 状态目录失败: %w", err)
	}
	if err := ensureUDSDir(cfg.UDSPath); err != nil {
		return nil, err
	}
	_ = os.Remove(cfg.UDSPath)

	specCopy := proto.Clone(cfg.Spec).(*holderv1.HolderSpawnSpec)
	if specCopy.ConnEpoch == 0 {
		specCopy.ConnEpoch = 1
	}
	if specCopy.FramingMode == holderv1.FramingMode_FRAMING_MODE_UNSPECIFIED {
		specCopy.FramingMode = holderv1.FramingMode_FRAMING_MODE_NDJSON
	}
	if specCopy.MaxFrameBytes == 0 {
		specCopy.MaxFrameBytes = shared.DefaultMaxFrameBytes
	}

	ring, err := OpenRingLog(filepath.Join(cfg.StateDir, "ring"), specCopy.GetRingCapacityBytes())
	if err != nil {
		return nil, err
	}
	stderrLog, err := OpenStderrLog(filepath.Join(cfg.StateDir, "stderr.log"), specCopy.GetStderrCapacityBytes())
	if err != nil {
		_ = ring.Close()
		return nil, err
	}
	upLog, err := OpenUpstreamLog(filepath.Join(cfg.StateDir, "upstream.log"))
	if err != nil {
		_ = stderrLog.Close()
		_ = ring.Close()
		return nil, err
	}

	// 启动目标 Harness 子进程，严格隔离在独立进程组（Setpgid: true，与 holder PGID 分离）
	cmd := exec.Command(specCopy.GetCommand(), specCopy.GetArgs()...)
	if specCopy.GetWorkDir() != "" {
		cmd.Dir = specCopy.GetWorkDir()
	}
	cmd.Env = mergeEnv(os.Environ(), specCopy.GetInjectedEnv())
	configureChildProcAttr(cmd)

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		_ = upLog.Close()
		_ = stderrLog.Close()
		_ = ring.Close()
		return nil, fmt.Errorf("创建子进程 stdin 管道失败: %w", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = upLog.Close()
		_ = stderrLog.Close()
		_ = ring.Close()
		return nil, fmt.Errorf("创建子进程 stdout 管道失败: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		_ = upLog.Close()
		_ = stderrLog.Close()
		_ = ring.Close()
		return nil, fmt.Errorf("创建子进程 stderr 管道失败: %w", err)
	}

	if err := cmd.Start(); err != nil {
		_ = upLog.Close()
		_ = stderrLog.Close()
		_ = ring.Close()
		return nil, fmt.Errorf("启动受管子进程 %q 失败: %w", specCopy.GetCommand(), err)
	}

	childPID := cmd.Process.Pid
	childPGID := resolveChildPGID(childPID)

	lis, err := net.Listen("unix", cfg.UDSPath)
	if err != nil {
		killProcessGroupHard(childPGID)
		_ = cmd.Wait()
		_ = upLog.Close()
		_ = stderrLog.Close()
		_ = ring.Close()
		return nil, fmt.Errorf("监听 holder UDS 失败 (%s): %w", cfg.UDSPath, err)
	}
	_ = os.Chmod(cfg.UDSPath, 0o600)

	selfCheck := cfg.SelfCheck
	if selfCheck == nil {
		selfCheck = &holderv1.StartupSelfCheckReport{
			HolderPid:     int32(os.Getpid()),
			HolderVersion: HolderVersion,
			Current:       true,
		}
	} else {
		selfCheck = proto.Clone(selfCheck).(*holderv1.StartupSelfCheckReport)
	}
	selfCheck.ChildPid = int32(childPID)
	selfCheck.ChildPgid = int32(childPGID)

	stdinWriter := stdinPipe
	if cfg.StdinWriterOverride != nil {
		_ = stdinPipe.Close()
		stdinWriter = cfg.StdinWriterOverride
	}

	srv := &Server{
		cfg:           cfg,
		spec:          specCopy,
		ring:          ring,
		stderrLog:     stderrLog,
		upLog:         upLog,
		listener:      lis,
		cmd:           cmd,
		childPID:      childPID,
		childPGID:     childPGID,
		trackedPIDs:   map[int]struct{}{childPID: {}},
		stdin:         stdinWriter,
		selfCheck:     selfCheck,
		doneCh:        make(chan struct{}),
		childExitedCh: make(chan struct{}),
	}

	// 职责 1：双路分泵，永不停读 stdout 与 stderr
	srv.wg.Add(4)
	go srv.drainStdout(stdoutPipe)
	go srv.drainStderr(stderrPipe)
	go srv.waitChild()
	go srv.acceptLoop()

	return srv, nil
}

// StartOrLaunch 统一按策略启动 nerv-holder：
// 当显式传入 holderBinary，或 useDetached=true 且环境变量 NERV_HOLDER_BINARY 非空时，
// 通过 LaunchDetachedHolder 派生独立 OS 保活进程（nervd holder），返回 (nil, udsPath, nil)；
// 否则在进程内启动 holder.Server（供单元测试/嵌入式场景使用），返回 (srv, srv.UDSPath(), nil)。
func StartOrLaunch(ctx context.Context, cfg ServerConfig, holderBinary string, useDetached bool) (*Server, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	bin := holderBinary
	if bin == "" && useDetached {
		bin = os.Getenv("NERV_HOLDER_BINARY")
	}
	if bin != "" {
		res, err := LaunchDetachedHolder(ctx, LaunchOptions{
			HolderBinary: bin,
			UDSPath:      cfg.UDSPath,
			StateDir:     cfg.StateDir,
			Spec:         cfg.Spec,
		})
		if err != nil {
			return nil, "", err
		}
		return nil, res.UDSPath, nil
	}
	srv, err := StartServer(cfg)
	if err != nil {
		return nil, "", err
	}
	if err := ctx.Err(); err != nil {
		_, _, _ = SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 2*time.Second)
		_ = srv.Close()
		return nil, "", err
	}
	return srv, srv.UDSPath(), nil
}

// ChildExited 返回在受管子进程终止后立即关闭的通道。
func (s *Server) ChildExited() <-chan struct{} { return s.childExitedCh }

// HasActiveController 返回当前是否存在活跃的附着控制连接。
func (s *Server) HasActiveController() bool {
	s.ctrlMu.Lock()
	defer s.ctrlMu.Unlock()
	return s.activeConn != nil
}

// UDSPath 返回 holder 监听的 Unix Socket 路径。
func (s *Server) UDSPath() string { return s.cfg.UDSPath }

// ChildPID 返回受管子进程 PID。
func (s *Server) ChildPID() int { return s.childPID }

// ChildPGID 返回受管子进程独立 PGID。
func (s *Server) ChildPGID() int { return s.childPGID }

// StderrDrainedBytes 返回 stderr 异步排空总字节数。
func (s *Server) StderrDrainedBytes() uint64 { return s.stderrLog.TotalDrained() }

// Wait 等待受管子进程及 holder 全部后台协程退出。
func (s *Server) Wait() {
	<-s.doneCh
	s.wg.Wait()
}

// Close 关闭 UDS 监听与文件资源（不自动强杀受管子进程，须由调用方按 CloseMode 显式发 SignalProcessGroup）。
func (s *Server) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(s.doneCh)

	s.ctrlMu.Lock()
	if s.orphanTimer != nil {
		s.orphanTimer.Stop()
		s.orphanTimer = nil
	}
	if s.activeConn != nil {
		s.activeConn.close()
		s.activeConn = nil
	}
	s.ctrlMu.Unlock()

	_ = s.listener.Close()
	_ = os.Remove(s.cfg.UDSPath)

	s.stdinMu.Lock()
	if s.stdin != nil {
		_ = s.stdin.Close()
		s.stdin = nil
	}
	s.stdinMu.Unlock()

	s.wg.Wait()
	ClearTrackedProcessTree(s.childPID, s.childPGID)
	_ = s.upLog.Close()
	_ = s.stderrLog.Close()
	_ = s.ring.Close()
	return nil
}

func (s *Server) drainStdout(r io.Reader) {
	defer s.wg.Done()
	fr := shared.NewFrameReader(r, s.spec.GetFramingMode(), s.spec.GetMaxFrameBytes())
	for {
		payload, err := fr.NextFrame()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, os.ErrClosed) {
				return
			}
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE {
				gap := s.ring.RecordFrameError(err.Error())
				s.broadcastGap(gap)
				continue
			}
			return
		}
		frame, gap, appErr := s.ring.Append(
			holderv1.OutputChannel_OUTPUT_CHANNEL_STDOUT,
			s.spec.GetFramingMode(),
			payload,
			time.Now().UnixNano(),
		)
		if appErr != nil {
			continue
		}
		if gap != nil {
			s.broadcastGap(gap)
		}
		s.broadcastDownstream(frame)
	}
}

func (s *Server) drainStderr(r io.Reader) {
	defer s.wg.Done()
	buf := make([]byte, 32*1024)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			_, _ = s.stderrLog.Write(buf[:n])
		}
		if err != nil {
			return
		}
	}
}

func (s *Server) waitChild() {
	defer s.wg.Done()
	err := s.cmd.Wait()
	notice := &holderv1.ProcessExitedNotice{
		ExitedAtUnixNs: time.Now().UnixNano(),
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			notice.ExitCode, notice.SignalName = extractExitStatus(exitErr)
		} else {
			notice.ExitCode = -1
		}
	}

	s.ctrlMu.Lock()
	s.exited = true
	s.exitNotice = notice
	sess := s.activeConn
	s.ctrlMu.Unlock()

	if sess != nil {
		sess.enqueue(&holderv1.HolderFrame{
			FrameSeq:   s.frameSeq.Add(1),
			ControlRev: sess.controlRev,
			Body:       &holderv1.HolderFrame_ProcessExited{ProcessExited: notice},
		})
	}
	close(s.childExitedCh)
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		s.wg.Add(1)
		go s.serveConn(conn)
	}
}

func (s *Server) serveConn(conn net.Conn) {
	defer s.wg.Done()
	var sess *attachedSession
	defer func() {
		if sess != nil {
			sess.close()
			s.onSessionDisconnected(sess)
		} else {
			_ = conn.Close()
		}
	}()

	for {
		frame, err := shared.ReadHolderFrame(conn, shared.DefaultHolderFrameMaxBytes)
		if err != nil {
			return
		}

		switch body := frame.Body.(type) {
		case *holderv1.HolderFrame_AttachRequest:
			newSess, resp := s.handleAttach(conn, body.AttachRequest)
			if newSess == nil {
				_ = shared.WriteHolderFrame(conn, &holderv1.HolderFrame{
					FrameSeq: frame.FrameSeq,
					Body:     &holderv1.HolderFrame_AttachResponse{AttachResponse: resp},
				})
				return
			}
			sess = newSess
			// 启动该附着连接的串行写泵（首条即为 AttachResponse + 历史续传帧）
			go sess.writeLoop()

		case *holderv1.HolderFrame_LookupUpstreamRequest:
			// LookupUpstream 不依赖附着状态，支持任意短连接独立查账
			s.ctrlMu.Lock()
			oldInv := s.oldControlRevInvalidated
			s.ctrlMu.Unlock()
			resp := s.upLog.Lookup(body.LookupUpstreamRequest.GetOpKey(), oldInv)
			reply := &holderv1.HolderFrame{
				FrameSeq: frame.FrameSeq,
				Body:     &holderv1.HolderFrame_LookupUpstreamResponse{LookupUpstreamResponse: resp},
			}
			if sess != nil {
				sess.enqueue(reply)
			} else if err := shared.WriteHolderFrame(conn, reply); err != nil {
				return
			}

		case *holderv1.HolderFrame_AckDownstreamRequest:
			resp := s.handleAck(sess, body.AckDownstreamRequest)
			s.sendControlReply(conn, sess, frame.FrameSeq, &holderv1.HolderFrame_AckDownstreamResponse{AckDownstreamResponse: resp})

		case *holderv1.HolderFrame_UpstreamWriteRequest:
			resp := s.handleUpstreamWrite(sess, body.UpstreamWriteRequest)
			s.sendControlReply(conn, sess, frame.FrameSeq, &holderv1.HolderFrame_UpstreamWriteResponse{UpstreamWriteResponse: resp})

		case *holderv1.HolderFrame_SignalProcessGroupRequest:
			resp := s.handleSignalPG(sess, body.SignalProcessGroupRequest)
			s.sendControlReply(conn, sess, frame.FrameSeq, &holderv1.HolderFrame_SignalProcessGroupResponse{SignalProcessGroupResponse: resp})

		case *holderv1.HolderFrame_QueryProcessGroupRequest:
			resp := s.handleQueryPG(sess, body.QueryProcessGroupRequest)
			s.sendControlReply(conn, sess, frame.FrameSeq, &holderv1.HolderFrame_QueryProcessGroupResponse{QueryProcessGroupResponse: resp})

		case *holderv1.HolderFrame_Heartbeat:
			// 回显心跳
			if sess != nil && body.Heartbeat.GetControlRev() == sess.controlRev {
				sess.enqueue(&holderv1.HolderFrame{
					FrameSeq:   frame.FrameSeq,
					ControlRev: sess.controlRev,
					Body: &holderv1.HolderFrame_Heartbeat{Heartbeat: &holderv1.HeartbeatFrame{
						ControlRev:  sess.controlRev,
						SentAtUnixNs: time.Now().UnixNano(),
					}},
				})
			}
		}
	}
}

func (s *Server) sendControlReply(conn net.Conn, sess *attachedSession, seq uint64, body interface{}) {
	out := &holderv1.HolderFrame{FrameSeq: seq}
	if sess != nil {
		out.ControlRev = sess.controlRev
	}
	switch v := body.(type) {
	case *holderv1.HolderFrame_AckDownstreamResponse:
		out.Body = v
	case *holderv1.HolderFrame_UpstreamWriteResponse:
		out.Body = v
	case *holderv1.HolderFrame_SignalProcessGroupResponse:
		out.Body = v
	case *holderv1.HolderFrame_QueryProcessGroupResponse:
		out.Body = v
	}
	if sess != nil {
		sess.enqueue(out)
	} else {
		_ = shared.WriteHolderFrame(conn, out)
	}
}

// handleAttach 实现职责 3：单附着抢占与权威递增 control_rev（绝不递增 conn_epoch）。
func (s *Server) handleAttach(conn net.Conn, req *holderv1.AttachRequest) (*attachedSession, *holderv1.AttachResponse) {
	if req == nil {
		return nil, &holderv1.AttachResponse{Accepted: false, RejectReason: "AttachRequest 不能为空"}
	}
	if req.GetInstanceId() != "" && s.spec.GetInstanceId() != "" && req.GetInstanceId() != s.spec.GetInstanceId() {
		return nil, &holderv1.AttachResponse{
			Accepted:     false,
			RejectReason: fmt.Sprintf("instance_id 不匹配: want=%s got=%s", s.spec.GetInstanceId(), req.GetInstanceId()),
		}
	}

	s.ctrlMu.Lock()
	defer s.ctrlMu.Unlock()

	if req.GetExpectedControlRev() != s.controlRev {
		return nil, &holderv1.AttachResponse{
			Accepted:          false,
			GrantedControlRev: s.controlRev,
			ConnEpoch:         s.spec.GetConnEpoch(),
			RejectReason:      fmt.Sprintf("control_rev 预期不匹配: expected=%d current=%d", req.GetExpectedControlRev(), s.controlRev),
		}
	}

	// 取消孤儿宽限倒计时
	if s.orphanTimer != nil {
		s.orphanTimer.Stop()
		s.orphanTimer = nil
	}

	// 使旧附着连接的写端立即失效，并权威递增 control_rev（conn_epoch 保持不变！）
	if s.activeConn != nil {
		s.activeConn.close()
		s.activeConn = nil
		s.oldControlRevInvalidated = true
	} else if s.controlRev > 0 {
		s.oldControlRevInvalidated = true
	}
	s.controlRev++
	newRev := s.controlRev

	replayFrames, gap, readErr := s.ring.ReadAfter(req.GetLastEventOffset())
	if readErr != nil && gap == nil {
		gap = &holderv1.GapNotice{
			RequestedOffset:      req.GetLastEventOffset(),
			FirstAvailableOffset: req.GetLastEventOffset() + 1,
			Reason:               fmt.Sprintf("读取环形日志失败: %v", readErr),
		}
	}

	resp := &holderv1.AttachResponse{
		Accepted:          true,
		GrantedControlRev: newRev,
		ConnEpoch:         s.spec.GetConnEpoch(),
		SelfCheck:         proto.Clone(s.selfCheck).(*holderv1.StartupSelfCheckReport),
		Gap:               gap,
	}

	sess := newAttachedSession(conn, newRev)
	// lastQueuedOffset 上限不得超过环形日志当前最大写入偏移，防止驱动合成偏移高于环尾导致后续真实帧被误丢弃。
	ringHead := s.ring.LastOffset()
	if req.GetLastEventOffset() < ringHead {
		sess.lastQueuedOffset = req.GetLastEventOffset()
	} else {
		sess.lastQueuedOffset = ringHead
	}
	if len(replayFrames) > 0 {
		sess.lastQueuedOffset = replayFrames[len(replayFrames)-1].GetOffset()
	}

	// 严格按序入队：先 AttachResponse，再 GapNotice（如有）或历史续传帧，再退出通知（如已退出）
	sess.enqueue(&holderv1.HolderFrame{
		FrameSeq:   1,
		ControlRev: newRev,
		Body:       &holderv1.HolderFrame_AttachResponse{AttachResponse: resp},
	})
	if gap != nil {
		sess.enqueue(&holderv1.HolderFrame{
			FrameSeq:   s.frameSeq.Add(1),
			ControlRev: newRev,
			Body:       &holderv1.HolderFrame_GapNotice{GapNotice: gap},
		})
	} else {
		for _, rf := range replayFrames {
			sess.enqueue(&holderv1.HolderFrame{
				FrameSeq:   s.frameSeq.Add(1),
				ControlRev: newRev,
				Body:       &holderv1.HolderFrame_DownstreamEvent{DownstreamEvent: rf},
			})
		}
	}
	if s.exited && s.exitNotice != nil {
		sess.enqueue(&holderv1.HolderFrame{
			FrameSeq:   s.frameSeq.Add(1),
			ControlRev: newRev,
			Body:       &holderv1.HolderFrame_ProcessExited{ProcessExited: s.exitNotice},
		})
	}

	s.activeConn = sess
	return sess, resp
}

func (s *Server) onSessionDisconnected(sess *attachedSession) {
	s.ctrlMu.Lock()
	defer s.ctrlMu.Unlock()
	if s.activeConn != sess {
		return
	}
	s.activeConn = nil
	s.oldControlRevInvalidated = true

	// 职责 4：nervd 失联超过 orphan_grace 时按 Profile 驱动策略处置
	if s.closed.Load() || s.exited {
		return
	}
	policy := s.spec.GetOrphanGracePolicy()
	graceMs := s.spec.GetOrphanGraceMs()
	if graceMs == 0 || policy == holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_UNSPECIFIED || policy == holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_KEEP {
		return
	}
	if s.orphanTimer != nil {
		s.orphanTimer.Stop()
	}
	s.orphanTimer = time.AfterFunc(time.Duration(graceMs)*time.Millisecond, func() {
		s.ctrlMu.Lock()
		stillDetached := s.activeConn == nil && !s.exited && !s.closed.Load()
		s.ctrlMu.Unlock()
		if !stillDetached {
			return
		}
		switch policy {
		case holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_SIGSTOP:
			_, _, _ = SignalTree(s.childPID, s.childPGID, holderv1.SignalKind_SIGNAL_KIND_SIGSTOP, 0)
		case holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_SIGTERM:
			rem, allExited, _ := SignalTree(s.childPID, s.childPGID, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 2*time.Second)
			if !allExited && len(rem) > 0 {
				_, _, _ = SignalTree(s.childPID, s.childPGID, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
			}
		}
	})
}

func (s *Server) isCurrentController(sess *attachedSession, reqRev uint64) bool {
	if sess == nil || sess.invalidated.Load() {
		return false
	}
	s.ctrlMu.Lock()
	defer s.ctrlMu.Unlock()
	return s.activeConn == sess && reqRev == s.controlRev && sess.controlRev == s.controlRev
}

func (s *Server) handleAck(sess *attachedSession, req *holderv1.AckDownstreamRequest) *holderv1.AckDownstreamResponse {
	if !s.isCurrentController(sess, req.GetControlRev()) {
		return &holderv1.AckDownstreamResponse{Accepted: false, RejectReason: "control_rev 已失效或非当前附着控制端"}
	}
	eff := s.ring.Ack(req.GetAckedOffset())
	return &holderv1.AckDownstreamResponse{Accepted: true, EffectiveAckedOffset: eff}
}

// handleUpstreamWrite 实现职责 5：完整帧摘要校验、唯一写者串行写 stdin、WRITTEN@up_offset 落盘与半写隔离。
func (s *Server) handleUpstreamWrite(sess *attachedSession, req *holderv1.UpstreamWriteRequest) *holderv1.UpstreamWriteResponse {
	if req == nil {
		msg := "UpstreamWriteRequest 不能为空"
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_UNKNOWN,
			ErrorMessage: msg,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:     shared.NewUnknownResult(nil, msg),
		}
	}
	key := req.GetOpKey()
	if !s.isCurrentController(sess, req.GetControlRev()) {
		msg := "control_rev 已失效，旧写者被栅栏拒绝"
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN,
			ErrorMessage: msg,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			OpResult:     shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, msg),
		}
	}
	if err := spi.ValidateOpKey(key); err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF
		}
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN,
			ErrorMessage: err.Error(),
			ErrorCode:    code,
			OpResult:     shared.NewRejectedResult(key, code, err.Error()),
		}
	}

	// 核验整帧 SHA-256 摘要，防止半帧或损坏帧写入 stdin
	sum := sha256.Sum256(req.GetPayload())
	if !bytes.Equal(sum[:], req.GetFrameDigest()) {
		msg := "frame_digest 校验失败，拒绝转发损坏或残缺帧"
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN,
			ErrorMessage: msg,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			OpResult:     shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, msg),
		}
	}

	// 幂等检查：同 op_key + 同 frame_digest 直接返回已有 WRITTEN@up_offset，绝不重复写 stdin；
	// 同 op_key 但 frame_digest 冲突时明确返回 ERROR_CODE_IDEMPOTENCY_CONFLICT 与 REJECTED，绝不与 UNKNOWN 混淆。
	if existing, found, sameDigest := s.upLog.FindExisting(key, req.GetFrameDigest()); found {
		if !sameDigest {
			msg := "IDEMPOTENCY_CONFLICT: 同 OpKey 对应不同的 frame_digest"
			return &holderv1.UpstreamWriteResponse{
				State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN,
				ErrorMessage: msg,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT,
				OpResult:     shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, msg),
			}
		}
		return buildUpstreamWriteResp(key, existing.State, existing.UpOffset, existing.FrameDigest, existing.Detail)
	}

	s.stdinMu.Lock()
	defer s.stdinMu.Unlock()

	if s.streamIsolated {
		msg := "stdin 字节流已因先前部分写被隔离，禁止继续拼接新帧"
		return &holderv1.UpstreamWriteResponse{
			State:          holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED,
			StreamIsolated: true,
			ErrorMessage:   msg,
			ErrorCode:      nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:       shared.NewUnknownResult(key, msg),
		}
	}
	if s.stdin == nil {
		msg := "受管子进程 stdin 已关闭"
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_UNKNOWN,
			ErrorMessage: msg,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:     shared.NewUnknownResult(key, msg),
		}
	}

	// 二次确认在抢到 stdinMu 后控制权仍未失效
	if !s.isCurrentController(sess, req.GetControlRev()) {
		msg := "获取写锁期间 control_rev 已被新附着抢占失效"
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN,
			ErrorMessage: msg,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			OpResult:     shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, msg),
		}
	}

	payload := req.GetPayload()
	totalWritten := 0
	var writeErr error
	for totalWritten < len(payload) {
		n, err := s.stdin.Write(payload[totalWritten:])
		totalWritten += n
		if err != nil {
			writeErr = err
			break
		}
		if n == 0 {
			writeErr = io.ErrShortWrite
			break
		}
	}

	if writeErr != nil {
		if totalWritten > 0 {
			// 已有部分字节进入管道但整帧未写完 -> 立即隔离该字节流，严禁后续帧拼接破坏协议边界！
			s.streamIsolated = true
			_ = s.stdin.Close()
			s.stdin = nil
			detail := fmt.Sprintf("向 stdin 部分写入 %d/%d 字节后失败（%v），已立即隔离字节流", totalWritten, len(payload), writeErr)
			rec, _ := s.upLog.AppendRecord(key, holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED, req.GetFrameDigest(), detail)
			return &holderv1.UpstreamWriteResponse{
				State:          holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED,
				UpOffset:       rec.UpOffset,
				StreamIsolated: true,
				ErrorMessage:   detail,
				ErrorCode:      nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				OpResult:       shared.NewUnknownResult(key, detail),
			}
		}
		msg := fmt.Sprintf("写入 stdin 失败: %v", writeErr)
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_UNKNOWN,
			ErrorMessage: msg,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:     shared.NewUnknownResult(key, msg),
		}
	}

	rec, err := s.upLog.AppendRecord(key, holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN, req.GetFrameDigest(), "")
	if err != nil {
		// 字节已写入 stdin 但落盘写日志失败，诚实返回 UNKNOWN
		msg := fmt.Sprintf("已写入 stdin 但持久化 WRITTEN 日志失败: %v", err)
		return &holderv1.UpstreamWriteResponse{
			State:        holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_UNKNOWN,
			ErrorMessage: msg,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:     shared.NewUnknownResult(key, msg),
		}
	}
	return buildUpstreamWriteResp(key, rec.State, rec.UpOffset, rec.FrameDigest, "")
}

func buildUpstreamWriteResp(key *nervv1.OpKey, state holderv1.UpstreamWriteState, upOffset uint64, frameDigest []byte, detail string) *holderv1.UpstreamWriteResponse {
	switch state {
	case holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN:
		// WRITTEN@up_offset 仅证明完整帧已写入本地 stdin 并落盘（L3 DELIVERED，非远端 L4 EFFECT_CONFIRMED）
		return &holderv1.UpstreamWriteResponse{
			State:    state,
			UpOffset: upOffset,
			OpResult: shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
				EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				DeliveryStage:  "driver_accepted",
				EffectDigest:   append([]byte(nil), frameDigest...),
				HolderUpOffset: upOffset,
			}),
		}
	case holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED:
		return &holderv1.UpstreamWriteResponse{
			State:          state,
			UpOffset:       upOffset,
			StreamIsolated: true,
			ErrorMessage:   detail,
			ErrorCode:      nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:       shared.NewUnknownResult(key, detail),
		}
	default:
		return &holderv1.UpstreamWriteResponse{
			State:        state,
			UpOffset:     upOffset,
			ErrorMessage: detail,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			OpResult:     shared.NewUnknownResult(key, detail),
		}
	}
}

func (s *Server) snapshotTrackedPIDs() []int {
	s.trackedMu.Lock()
	defer s.trackedMu.Unlock()
	out := make([]int, 0, len(s.trackedPIDs))
	for pid := range s.trackedPIDs {
		out = append(out, pid)
	}
	return out
}

func (s *Server) mergeTrackedPIDs(pids []int32) {
	if len(pids) == 0 {
		return
	}
	s.trackedMu.Lock()
	for _, pid := range pids {
		if pid > 0 {
			s.trackedPIDs[int(pid)] = struct{}{}
		}
	}
	s.trackedMu.Unlock()
}

func (s *Server) handleSignalPG(sess *attachedSession, req *holderv1.SignalProcessGroupRequest) *holderv1.SignalProcessGroupResponse {
	if !s.isCurrentController(sess, req.GetControlRev()) {
		return &holderv1.SignalProcessGroupResponse{Accepted: false, ErrorMessage: "control_rev 已失效或非当前附着控制端"}
	}
	grace := time.Duration(req.GetGraceMs()) * time.Millisecond
	rem, allExited, err := SignalTreeWithTracked(s.childPID, s.childPGID, s.snapshotTrackedPIDs(), req.GetSignal(), grace)
	s.mergeTrackedPIDs(rem)
	if err != nil {
		return &holderv1.SignalProcessGroupResponse{
			Accepted:           false,
			RemainingChildPids: rem,
			AllExited:          false,
			ErrorMessage:       err.Error(),
		}
	}
	return &holderv1.SignalProcessGroupResponse{
		Accepted:           true,
		RemainingChildPids: rem,
		AllExited:          allExited,
	}
}

func (s *Server) handleQueryPG(sess *attachedSession, req *holderv1.QueryProcessGroupRequest) *holderv1.QueryProcessGroupResponse {
	if !s.isCurrentController(sess, req.GetControlRev()) {
		return &holderv1.QueryProcessGroupResponse{
			Pgid:       int32(s.childPGID),
			Observable: false,
			Reason:     "control_rev 已失效或非当前附着控制端",
		}
	}
	pids, obs, reason := InspectProcessTreeWithTracked(s.childPID, s.childPGID, s.snapshotTrackedPIDs())
	s.mergeTrackedPIDs(pids)
	return &holderv1.QueryProcessGroupResponse{
		Pgid:          int32(s.childPGID),
		LiveChildPids: pids,
		Observable:    obs,
		Reason:        reason,
	}
}

func (s *Server) broadcastDownstream(frame *holderv1.DownstreamEventFrame) {
	s.ctrlMu.Lock()
	sess := s.activeConn
	if sess == nil || frame.GetOffset() <= sess.lastQueuedOffset {
		s.ctrlMu.Unlock()
		return
	}
	sess.lastQueuedOffset = frame.GetOffset()
	rev := sess.controlRev
	s.ctrlMu.Unlock()

	sess.enqueue(&holderv1.HolderFrame{
		FrameSeq:   s.frameSeq.Add(1),
		ControlRev: rev,
		Body:       &holderv1.HolderFrame_DownstreamEvent{DownstreamEvent: frame},
	})
}

func (s *Server) broadcastGap(gap *holderv1.GapNotice) {
	s.ctrlMu.Lock()
	sess := s.activeConn
	s.ctrlMu.Unlock()
	if sess == nil || gap == nil {
		return
	}
	sess.enqueue(&holderv1.HolderFrame{
		FrameSeq:   s.frameSeq.Add(1),
		ControlRev: sess.controlRev,
		Body:       &holderv1.HolderFrame_GapNotice{GapNotice: gap},
	})
}

func mergeEnv(base []string, extra map[string]string) []string {
	if len(extra) == 0 {
		return base
	}
	m := make(map[string]string, len(base)+len(extra))
	order := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		k, v, ok := splitEnv(kv)
		if !ok {
			continue
		}
		if _, exists := m[k]; !exists {
			order = append(order, k)
		}
		m[k] = v
	}
	for k, v := range extra {
		if _, exists := m[k]; !exists {
			order = append(order, k)
		}
		m[k] = v
	}
	out := make([]string, 0, len(order))
	for _, k := range order {
		out = append(out, k+"="+m[k])
	}
	return out
}

func splitEnv(kv string) (string, string, bool) {
	for i := 0; i < len(kv); i++ {
		if kv[i] == '=' {
			return kv[:i], kv[i+1:], true
		}
	}
	return "", "", false
}
