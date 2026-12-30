package app_test

import (
	"bytes"
	"context"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/arbiter"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestRuntimeLifecycleLogsWhenLogWriterConfigured 验证 P1-5：
// 1. 注入 LogWriter 时，新建蜂群、派生/终止/退出成员、Arbiter 触发告警与裁决结果均输出单行中文时间戳日志；
// 2. 更新已有蜂群标题不重复输出“新建蜂群”；
// 3. 未注入 LogWriter 时默认静默（io.Discard）零副作用。
func TestRuntimeLifecycleLogsWhenLogWriterConfigured(t *testing.T) {
	// 1. 默认 LogWriter == nil 静默运行不报错。
	silentRT, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		Runner: driverbridge.NewMockBridgeRunner(
			driverbridge.WithMockHarnesses([]core.HarnessCapability{{Name: "codex", Available: true}}),
		),
	})
	if err != nil {
		t.Fatalf("初始化默认静默 Runtime 失败: %v", err)
	}
	if err := silentRT.Close(context.Background()); err != nil {
		t.Fatalf("关闭静默 Runtime 失败: %v", err)
	}

	// 2. 注入 LogWriter，驱动完整生命周期并校验单行时间戳日志。
	logBuf := &syncLogBuffer{}
	mockRunner := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}},
		}),
	)
	workDir := t.TempDir()
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner,
		LogWriter:  logBuf,
		ArbiterExecutor: func(_ context.Context, _ arbiter.ArbiterRequest) (core.ArbiterVerdict, error) {
			return core.ArbiterVerdict{
				Decision: core.ArbiterDecisionContinue,
				Reason:   "继续观察",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("初始化带 LogWriter 的 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "运维日志测试蜂群",
		WorkDir: workDir,
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: %d %s", code, string(raw))
	}
	swarmID := created.Swarm.ID

	// 更新同一蜂群标题不应重复记录“新建蜂群”。
	updatedSwarm := created.Swarm
	updatedSwarm.Title = "运维日志测试蜂群（已改名）"
	if err := rt.Store().SaveSwarm(context.Background(), updatedSwarm); err != nil {
		t.Fatalf("更新蜂群标题失败: %v", err)
	}

	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 派生 worker-a（后续主动 kill）与 worker-b（后续触发硬告警并退出）。
	spawnA, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "worker-a",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "测试终止日志",
	})
	if isErr {
		t.Fatalf("spawn worker-a 失败: %s", errMsg)
	}
	_ = spawnA

	spawnB, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "worker-b",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "测试退出与告警日志",
	})
	if isErr {
		t.Fatalf("spawn worker-b 失败: %s", errMsg)
	}
	agentBID := spawnB["agents"].([]any)[0].(map[string]any)["agent_id"].(string)

	// 主动终止 worker-a。
	if _, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "kill",
		"name":   "worker-a",
	}); isErr {
		t.Fatalf("kill worker-a 失败: %s", errMsg)
	}

	// 向 worker-b 注入硬错误（CONTEXT_OVERFLOW）触发 Arbiter 告警与裁决，再注入退出事件。
	if err := mockRunner.EmitEvent(agentBID, core.RunnerEvent{
		Kind:  core.RunnerEventTurnFailed,
		Error: "CONTEXT_OVERFLOW: token limit exceeded",
	}); err != nil {
		t.Fatalf("注入 CONTEXT_OVERFLOW 失败: %v", err)
	}
	waitUntil(t, 3*time.Second, "等待 Arbiter 完成裁决并落日志", func() bool {
		out := logBuf.String()
		return strings.Contains(out, "Arbiter 触发告警") && strings.Contains(out, "Arbiter 裁决结果")
	})

	if err := mockRunner.EmitEvent(agentBID, core.RunnerEvent{
		Kind:     core.RunnerEventExited,
		ExitCode: 0,
	}); err != nil {
		t.Fatalf("注入 Exited 失败: %v", err)
	}
	waitUntil(t, 3*time.Second, "等待成员退出日志写入", func() bool {
		return strings.Contains(logBuf.String(), "成员退出")
	})

	out := logBuf.String()
	for _, want := range []string{
		"新建蜂群 swarm=" + swarmID,
		"派生成员 swarm=" + swarmID + " agent=worker-a",
		"派生成员 swarm=" + swarmID + " agent=worker-b",
		"终止成员 swarm=" + swarmID + " agent=worker-a",
		"Arbiter 触发告警 swarm=" + swarmID + " agent=worker-b",
		"Arbiter 裁决结果 swarm=" + swarmID + " agent=worker-b decision=continue",
		"成员退出 swarm=" + swarmID + " agent=worker-b exit_code=0",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("运维日志缺少预期条目 %q，实际输出:\n%s", want, out)
		}
	}

	if got := strings.Count(out, "新建蜂群 swarm="+swarmID); got != 1 {
		t.Fatalf("更新蜂群标题不应重复记录新建蜂群，实际次数=%d\n%s", got, out)
	}

	linePattern := regexp.MustCompile(`^\[nerv-swarm\] \d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} .+$`)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if !linePattern.MatchString(line) {
			t.Fatalf("运维日志格式不符合单行时间戳规范: %q", line)
		}
	}
}
