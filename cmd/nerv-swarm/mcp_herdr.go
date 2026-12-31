package main

import (
	"fmt"
	"io"
	"os/exec"
	"path/filepath"

	"github.com/lose4578/nerv-swarm/cmd/nerv-swarm/herdr"
)

// attachHerdrBridge 在探测到 herdr-core 宿主终端环境时按需挂载会话桥接器，
// 返回 (OnSwarmChanged 回调, cleanup 释放函数)；未命中 Herdr 环境或找不到 nerv-board 时
// 安全降级为无桥接，不影响 MCP 正常运行。
func attachHerdrBridge(baseURL, authToken string, stderr io.Writer) (func(prevSwarmID, nextSwarmID string), func()) {
	noop := func() {}
	env, ok := herdr.DetectEnv()
	if !ok {
		return nil, noop
	}

	syncErr := newSyncWriter(stderr)
	boardBin, err := resolveBoardExecutable()
	if err != nil {
		fmt.Fprintf(syncErr, "nerv-swarm: 检测到 Herdr 环境但未找到 nerv-board 可执行文件，已降级关闭终端桥接: %v\n", err)
		return nil, noop
	}

	bridge := herdr.NewBridge(herdr.BridgeConfig{
		BaseURL:   baseURL,
		AuthToken: authToken,
		BoardBin:  boardBin,
		Env:       env,
		Logf: func(format string, args ...any) {
			fmt.Fprintf(syncErr, "nerv-swarm herdr: "+format+"\n", args...)
		},
	})
	return bridge.SetSwarm, bridge.Close
}

// resolveBoardExecutable 调用 herdr.ResolveBoardBin 解析 nerv-board 并核验其实际可执行路径。
func resolveBoardExecutable() (string, error) {
	candidate := herdr.ResolveBoardBin("")
	found, err := exec.LookPath(candidate)
	if err != nil {
		return "", err
	}
	if abs, err := filepath.Abs(found); err == nil {
		return abs, nil
	}
	return found, nil
}
