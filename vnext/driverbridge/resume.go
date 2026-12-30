package driverbridge

import (
	"context"
	"errors"
	"fmt"
	"strings"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

func (b *BridgeRunner) reserveAgentSlotForReattach(agentID string) (uint64, func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.sessions[agentID]; exists {
		return 0, nil, fmt.Errorf("%w: 会话 %q 已存在", core.ErrAlreadyExists, agentID)
	}
	if _, busy := b.spawning[agentID]; busy {
		return 0, nil, fmt.Errorf("%w: 会话 %q 正在启动或恢复中", core.ErrAlreadyExists, agentID)
	}
	b.spawning[agentID] = struct{}{}
	runEpoch := b.runEpochs[agentID]
	if runEpoch == 0 {
		runEpoch = 1
	}
	release := func() {
		b.mu.Lock()
		delete(b.spawning, agentID)
		b.mu.Unlock()
	}
	return runEpoch, release, nil
}

// Reattach 实现 core.SessionResumer：仅对真正实现 spi.HolderReattacher 的驱动重附着存活 holder.sock，
// 不支持或 holder 已失联时如实报错，绝不伪造重连成功。
func (b *BridgeRunner) Reattach(ctx context.Context, req core.ReattachRequest) (core.SessionHandle, error) {
	harness := normalizeHarnessName(req.Harness)
	if harness == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: harness 不能为空", core.ErrInvalidArgument)
	}
	udsPath := strings.TrimSpace(req.HolderUDS)
	if udsPath == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: holder_uds 不能为空", core.ErrInvalidArgument)
	}
	agentID := firstNonEmpty(req.AgentID, req.AgentName)
	if agentID == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}
	drv, ok := b.registry.Get(harness)
	if !ok {
		return core.SessionHandle{}, fmt.Errorf("%w: 未注册驱动 %q", core.ErrUnsupported, req.Harness)
	}
	reattacher, ok := drv.(spi.HolderReattacher)
	if !ok {
		return core.SessionHandle{}, fmt.Errorf("%w: 驱动 %q 不支持 holder Reattach", core.ErrUnsupported, harness)
	}

	runEpoch, releaseSlot, err := b.reserveAgentSlotForReattach(agentID)
	if err != nil {
		return core.SessionHandle{}, err
	}
	defer releaseSlot()

	spiHandle := spi.Handle{
		DriverName: harness,
		InstanceID: agentID,
		RunEpoch:   runEpoch,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		HolderUDS:  udsPath,
	}
	if err := reattacher.Reattach(ctx, spiHandle, 0); err != nil {
		if errors.Is(err, spi.ErrHolderGoneAfterRestart) {
			return core.SessionHandle{}, fmt.Errorf("Reattach 失败 (%w): %v", core.ErrNotFound, err)
		}
		return core.SessionHandle{}, wrapDriverError("Reattach", err)
	}
	if insp, ok := drv.(spi.HolderInspector); ok {
		if info, iErr := insp.InspectHolder(ctx, spiHandle); iErr == nil {
			if info.ConnEpoch > 0 {
				spiHandle.ConnEpoch = info.ConnEpoch
			}
			if info.ControlRev > 0 {
				spiHandle.ControlRev = info.ControlRev
			}
		}
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	sess := &managedSession{
		agentID:   agentID,
		harness:   harness,
		driver:    drv,
		spiHandle: spiHandle,
		readOnly:  req.ReadOnly,
		sessionID: strings.TrimSpace(req.SessionID),
		bgCtx:     bgCtx,
		bgCancel:  bgCancel,
		killedCh:  make(chan struct{}),
	}

	b.mu.Lock()
	b.sessions[agentID] = sess
	if b.runEpochs[agentID] < runEpoch {
		b.runEpochs[agentID] = runEpoch
	}
	b.mu.Unlock()

	b.startSessionSupervisor(sess)

	sid := b.syncSessionID(sess)
	if sid == "" {
		sid = agentID
	}
	return core.SessionHandle{
		AgentID:   agentID,
		NodeID:    b.nodeID,
		Harness:   harness,
		SessionID: sid,
		HolderUDS: spiHandle.HolderUDS,
	}, nil
}

// Resume 实现 core.SessionResumer：经底层驱动 LifecycleDriver.Resume 基于原生 SessionID 恢复既有会话（保留 Prompt Cache）。
func (b *BridgeRunner) Resume(ctx context.Context, req core.ResumeRequest) (core.SessionHandle, error) {
	harness := normalizeHarnessName(req.Spawn.Harness)
	if harness == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: harness 不能为空", core.ErrInvalidArgument)
	}
	nativeSID := strings.TrimSpace(req.NativeSessionID)
	if nativeSID == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: native_session_id 不能为空", core.ErrInvalidArgument)
	}
	drv, ok := b.registry.Get(harness)
	if !ok {
		return core.SessionHandle{}, fmt.Errorf("%w: 未注册驱动 %q", core.ErrUnsupported, req.Spawn.Harness)
	}
	agentID := resolveAgentID(req.Spawn)
	if agentID == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}

	runEpoch, releaseSlot, err := b.reserveAgentSlot(agentID)
	if err != nil {
		return core.SessionHandle{}, err
	}
	defer releaseSlot()

	spec := b.buildSpawnSpec(req.Spawn, agentID, runEpoch, nil)
	opKey := b.newOpKey("resume", agentID)
	spiHandle, opRes, err := drv.Resume(ctx, opKey, spi.ResumeSpec{
		Spawn:           spec,
		NativeSessionID: nativeSID,
	})
	if err := opResultError("Resume", opRes, err); err != nil {
		return core.SessionHandle{}, err
	}

	handle, err := b.registerAndKickoffSession(ctx, req.Spawn, agentID, harness, drv, spiHandle, opRes, "")
	if err != nil {
		return core.SessionHandle{}, err
	}
	if handle.SessionID == "" || handle.SessionID == spiHandle.InstanceID {
		if sess, lErr := b.lookupSession(agentID); lErr == nil {
			sess.setSessionID(nativeSID)
		}
		handle.SessionID = nativeSID
	}
	if handle.NodeID == "" {
		handle.NodeID = b.nodeID
	}
	return handle, nil
}

// Detach 实现 core.SessionDetacher：仅断开 holder 控制连接并保留受管进程树与 holder.sock 存活，供热重启重附着。
func (b *BridgeRunner) Detach(ctx context.Context, handle core.SessionHandle) error {
	sess, err := b.lookupSession(handle.AgentID)
	if err != nil {
		return err
	}
	// 先标记 detached 并取消内部监督协程，避免断连触发 markSessionExited 误删活 holder.sock。
	sess.detached.Store(true)
	if sess.bgCancel != nil {
		sess.bgCancel()
	}
	b.removeSession(sess)

	opKey := b.newOpKey("detach", sess.agentID)
	opRes, closeErr := sess.driver.Close(ctx, sess.spiHandle, opKey, spi.CloseDetach)
	err = opResultError("Detach", opRes, closeErr)
	if err != nil && !isSessionAlreadyExitedError(sess, opRes, err) {
		return err
	}
	return nil
}

// CloseDetach 断开全部存活受管会话的 holder 控制连接（保留受管进程树与套接字），供热重启退出使用。
func (b *BridgeRunner) CloseDetach(ctx context.Context) error {
	b.mu.RLock()
	handles := make([]core.SessionHandle, 0, len(b.sessions))
	for _, sess := range b.sessions {
		handles = append(handles, core.SessionHandle{
			AgentID:   sess.agentID,
			Harness:   sess.harness,
			SessionID: sess.getSessionID(),
			HolderUDS: sess.spiHandle.HolderUDS,
		})
	}
	b.mu.RUnlock()

	var errs []error
	for _, h := range handles {
		if err := b.Detach(ctx, h); err != nil && !errors.Is(err, core.ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
