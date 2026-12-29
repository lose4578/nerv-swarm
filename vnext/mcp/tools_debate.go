package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/nerv-project/nerv/vnext/core"
)

type debateArgs struct {
	Topic        string   `json:"topic"`
	ContextRefs  []string `json:"context_refs,omitempty"`
	Participants []string `json:"participants,omitempty"`
	Blind        *bool    `json:"blind,omitempty"`
	Rounds       int      `json:"rounds,omitempty"`
}

func (e *Engine) handleDebate(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	if call.Role != RoleCoordinator {
		return nil, fmt.Errorf("%w: 仅 coordinator 可发起 debate", core.ErrUnauthorized)
	}
	var args debateArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	topic := strings.TrimSpace(args.Topic)
	if topic == "" {
		return nil, fmt.Errorf("%w: debate.topic 不能为空", core.ErrInvalidArgument)
	}
	rounds := args.Rounds
	if rounds == 0 {
		rounds = 1
	}
	if rounds != 1 && rounds != 2 {
		return nil, fmt.Errorf("%w: debate.rounds 仅支持 1 或 2，收到 %d", core.ErrInvalidArgument, rounds)
	}
	blind := true
	if args.Blind != nil {
		blind = *args.Blind
	}

	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}

	participants := e.resolveDebateParticipants(ctx, args.Participants)
	now := e.now().UTC()
	debateID := newRandomID("deb")
	channel := "#debate-" + debateID

	debate := core.Debate{
		ID:           debateID,
		SwarmID:      swarm.ID,
		OwnerID:      call.Actor.OwnerID,
		Topic:        topic,
		Channel:      channel,
		Blind:        blind,
		Rounds:       rounds,
		ContextRefs:  dedupeStrings(args.ContextRefs),
		Participants: participants,
		Status:       core.DebateStatusRunning,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := e.store.SaveDebate(ctx, debate); err != nil {
		return nil, fmt.Errorf("保存异步辩论任务失败: %w", err)
	}
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventDebate,
		SwarmID:     swarm.ID,
		Channel:     debate.Channel,
		Sender:      call.AgentName,
		Debate:      &debate,
		PublishedAt: now,
	})

	// 绑定引擎后台上下文异步执行，确保 MCP 调用在 <1s 内立即返回 running。
	e.bgWG.Add(1)
	go func(d core.Debate, workDir string) {
		defer e.bgWG.Done()
		e.runDebateAsync(d, workDir)
	}(debate, swarm.WorkDir)

	return map[string]any{
		"debate_id":    debate.ID,
		"status":       debate.Status,
		"participants": debate.Participants,
		"channel":      debate.Channel,
		"blind":        debate.Blind,
		"rounds":       debate.Rounds,
	}, nil
}

func (e *Engine) resolveDebateParticipants(ctx context.Context, specs []string) []core.DebateParticipant {
	if len(specs) > 0 {
		seen := make(map[string]int, len(specs))
		out := make([]core.DebateParticipant, 0, len(specs))
		for _, raw := range specs {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				continue
			}
			harness, model, _ := strings.Cut(raw, ":")
			harness = strings.TrimSpace(harness)
			model = strings.TrimSpace(model)
			baseName := strings.ToLower(strings.ReplaceAll(harness, "/", "-"))
			if baseName == "" {
				baseName = "reviewer"
			}
			seen[baseName]++
			name := baseName
			if seen[baseName] > 1 {
				name = fmt.Sprintf("%s-%d", baseName, seen[baseName])
			}
			out = append(out, core.DebateParticipant{
				Name:    name,
				Harness: harness,
				Model:   model,
				NodeID:  e.localNodeID,
			})
		}
		if len(out) > 0 {
			return out
		}
	}

	// 未指定参评者时自动从可用资源池抽取 2–3 个异构只读驱动。
	if e.runner != nil {
		if caps, err := e.runner.Harnesses(ctx); err == nil {
			var out []core.DebateParticipant
			for _, c := range caps {
				if !c.Available || strings.TrimSpace(c.Name) == "" {
					continue
				}
				model := ""
				if len(c.Models) > 0 {
					model = c.Models[0]
				}
				out = append(out, core.DebateParticipant{
					Name:    strings.ToLower(c.Name),
					Harness: c.Name,
					Model:   model,
					NodeID:  e.localNodeID,
				})
				if len(out) == 3 {
					break
				}
			}
			if len(out) >= 2 {
				return out
			}
		}
	}

	return []core.DebateParticipant{
		{Name: "critic-a", Harness: e.resolveDefaultHarness(ctx), NodeID: e.localNodeID},
		{Name: "critic-b", Harness: e.resolveDefaultHarness(ctx), NodeID: e.localNodeID},
	}
}

type debateRoundRecord struct {
	Round       int
	Participant core.DebateParticipant
	Position    string
	Err         error
	TimedOut    bool
}

func (e *Engine) runDebateAsync(debate core.Debate, workDir string) {
	runner := e.debateRunner
	if runner == nil {
		runner = func(ctx context.Context, req DebateParticipantRequest) (DebateParticipantResult, error) {
			return e.runDebateViaCoreRunner(ctx, workDir, req)
		}
	}

	allRounds := make([][]debateRoundRecord, 0, debate.Rounds)
	previousSummary := ""

	for round := 1; round <= debate.Rounds; round++ {
		if e.bgCtx.Err() != nil {
			return
		}
		roundCtx, cancel := context.WithTimeout(e.bgCtx, e.debateRoundTimeout)
		records := e.executeDebateRound(roundCtx, debate, round, previousSummary, runner)
		cancel()

		allRounds = append(allRounds, records)
		// 齐交或单轮超时后原子齐揭：生成本轮聚合摘要供下一轮或最终落盘使用。
		previousSummary = formatRevealedRound(round, records)
	}

	if e.bgCtx.Err() != nil {
		return
	}

	now := e.now().UTC()
	lastRound := allRounds[len(allRounds)-1]
	submittedCount := 0
	timeoutCount := 0
	for i, rec := range lastRound {
		p := rec.Participant
		p.Round = debate.Rounds
		if rec.Err != nil {
			p.Error = rec.Err.Error()
			if rec.TimedOut {
				timeoutCount++
			}
		} else {
			submittedCount++
			p.Position = rec.Position
			t := now
			p.SubmittedAt = &t
		}
		debate.Participants[i] = p
	}

	transcript := renderDebateTranscript(debate, allRounds)
	sum := sha256.Sum256([]byte(transcript))
	shaHex := hex.EncodeToString(sum[:])

	art, putErr := e.store.PutArtifact(e.bgCtx, core.Artifact{
		SHA256:      shaHex,
		URI:         core.ArtifactURI(shaHex),
		SwarmID:     debate.SwarmID,
		OwnerID:     debate.OwnerID,
		ContentType: "text/markdown; charset=utf-8",
		Filename:    fmt.Sprintf("debate-%s.md", debate.ID),
		Size:        int64(len(transcript)),
		Data:        []byte(transcript),
		CreatedAt:   now,
	})

	resultURI := ""
	if putErr != nil {
		debate.Status = core.DebateStatusFailed
		debate.Summary = fmt.Sprintf("主题「%s」齐揭产物写入对象柜失败: %v", firstLine(debate.Topic, 60), putErr)
	} else {
		resultURI = art.URI
		if resultURI == "" {
			resultURI = core.ArtifactURI(shaHex)
		}
		for i := range debate.Participants {
			debate.Participants[i].ArtifactURI = resultURI
		}
		switch {
		case submittedCount > 0:
			debate.Status = core.DebateStatusDone
		case timeoutCount == len(lastRound):
			debate.Status = core.DebateStatusTimedOut
		default:
			debate.Status = core.DebateStatusFailed
		}
		debate.Summary = buildDebateSummary(debate, submittedCount, timeoutCount)
	}

	debate.ResultURI = resultURI
	debate.UpdatedAt = now
	debate.CompletedAt = &now

	_ = e.store.SaveDebate(e.bgCtx, debate)
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventDebate,
		SwarmID:     debate.SwarmID,
		Channel:     debate.Channel,
		Sender:      "system",
		Debate:      &debate,
		PublishedAt: now,
	})

	// 在主群板自动发系统汇总帖并唤醒 @coordinator；若产物落盘失败则显式暴露错误且不附无效 artifact:// 引用。
	boardText := fmt.Sprintf("@coordinator [debate:%s %s] %s", debate.ID, debate.Status, debate.Summary)
	var refs []string
	if resultURI != "" {
		boardText += "\n完整立场: " + resultURI
		refs = []string{resultURI}
	}
	savedMsg, err := e.store.AppendMessage(e.bgCtx, core.Message{
		SwarmID:    debate.SwarmID,
		SenderName: "system",
		ActorID:    "system",
		OwnerID:    debate.OwnerID,
		Mentions:   []string{"coordinator"},
		Text:       boardText,
		Refs:       refs,
		Links:      refs,
		CreatedAt:  now,
	})
	if err == nil {
		e.bus.Publish(core.NewMessageEvent(savedMsg))
	}
}

func (e *Engine) executeDebateRound(
	roundCtx context.Context,
	debate core.Debate,
	round int,
	previousSummary string,
	runner DebateRunner,
) []debateRoundRecord {
	n := len(debate.Participants)
	records := make([]debateRoundRecord, n)

	// blind=true：并发拉起各参评者，立场严格缓冲在私有槽位互不可见，直至全部结束或超时后原子齐揭。
	if debate.Blind {
		var wg sync.WaitGroup
		wg.Add(n)
		for i, p := range debate.Participants {
			go func(idx int, part core.DebateParticipant) {
				defer wg.Done()
				res, err := runner(roundCtx, DebateParticipantRequest{
					DebateID:        debate.ID,
					SwarmID:         debate.SwarmID,
					Topic:           debate.Topic,
					Round:           round,
					Blind:           true,
					Participant:     part,
					ContextRefs:     slices.Clone(debate.ContextRefs),
					PreviousSummary: previousSummary,
				})
				if res.Harness != "" {
					part.Harness = res.Harness
				}
				if res.Model != "" {
					part.Model = res.Model
				}
				records[idx] = debateRoundRecord{
					Round:       round,
					Participant: part,
					Position:    strings.TrimSpace(res.Position),
					Err:         err,
					TimedOut:    errors.Is(err, context.DeadlineExceeded),
				}
			}(i, p)
		}
		wg.Wait()
		return records
	}

	// blind=false：顺序开放发言，后续参评者可见同轮前序立场。
	var visible strings.Builder
	if previousSummary != "" {
		visible.WriteString(previousSummary)
	}
	for i, part := range debate.Participants {
		res, err := runner(roundCtx, DebateParticipantRequest{
			DebateID:        debate.ID,
			SwarmID:         debate.SwarmID,
			Topic:           debate.Topic,
			Round:           round,
			Blind:           false,
			Participant:     part,
			ContextRefs:     slices.Clone(debate.ContextRefs),
			PreviousSummary: visible.String(),
		})
		if res.Harness != "" {
			part.Harness = res.Harness
		}
		if res.Model != "" {
			part.Model = res.Model
		}
		pos := strings.TrimSpace(res.Position)
		records[i] = debateRoundRecord{
			Round:       round,
			Participant: part,
			Position:    pos,
			Err:         err,
			TimedOut:    errors.Is(err, context.DeadlineExceeded),
		}
		if err == nil && pos != "" {
			if visible.Len() > 0 {
				visible.WriteByte('\n')
			}
			fmt.Fprintf(&visible, "- [%s]: %s", part.Name, pos)
		}
	}
	return records
}

func (e *Engine) runDebateViaCoreRunner(ctx context.Context, workDir string, req DebateParticipantRequest) (DebateParticipantResult, error) {
	if e.runner == nil {
		return DebateParticipantResult{}, fmt.Errorf("%w: 未配置 DebateRunner 或 Runner，无法执行辩论参评", core.ErrUnsupported)
	}
	prompt := fmt.Sprintf("议题：%s\n轮次：%d（只读独立评审，请直接给出简洁立场与风险权衡）", req.Topic, req.Round)
	if len(req.ContextRefs) > 0 {
		prompt += "\n参考引用：" + strings.Join(req.ContextRefs, ", ")
	}
	if req.PreviousSummary != "" {
		prompt += "\n\n前序已齐揭立场：\n" + req.PreviousSummary
	}

	handle, err := e.runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:   req.SwarmID,
		AgentID:   newRandomID("debp"),
		AgentName: req.Participant.Name,
		Role:      core.AgentRoleVerifier,
		Harness:   req.Participant.Harness,
		Model:     req.Participant.Model,
		Effort:    req.Participant.Effort,
		WorkDir:   workDir,
		ReadOnly:  true,
	})
	if err != nil {
		return DebateParticipantResult{}, err
	}
	defer func() {
		_ = e.runner.Kill(context.Background(), handle)
	}()

	evCh, err := e.runner.Events(ctx, handle)
	if err != nil {
		return DebateParticipantResult{}, err
	}
	turnID, err := e.runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: prompt})
	if err != nil {
		return DebateParticipantResult{}, err
	}

	var out strings.Builder
	for {
		select {
		case <-ctx.Done():
			return DebateParticipantResult{}, ctx.Err()
		case ev, ok := <-evCh:
			if !ok {
				pos := strings.TrimSpace(out.String())
				if pos == "" {
					return DebateParticipantResult{}, fmt.Errorf("参评者 %s 事件流提前关闭且无立场输出", req.Participant.Name)
				}
				return DebateParticipantResult{
					Position: pos,
					Harness:  req.Participant.Harness,
					Model:    req.Participant.Model,
				}, nil
			}
			if ev.TurnID != "" && turnID != "" && ev.TurnID != turnID {
				continue
			}
			switch ev.Kind {
			case core.RunnerEventOutputDelta:
				out.WriteString(ev.Text)
			case core.RunnerEventTurnDone:
				if out.Len() == 0 && ev.Text != "" {
					out.WriteString(ev.Text)
				}
				return DebateParticipantResult{
					Position: strings.TrimSpace(out.String()),
					Harness:  req.Participant.Harness,
					Model:    req.Participant.Model,
				}, nil
			case core.RunnerEventTurnFailed:
				return DebateParticipantResult{}, fmt.Errorf("参评者 %s 回合失败: %s", req.Participant.Name, ev.Error)
			case core.RunnerEventExited:
				pos := strings.TrimSpace(out.String())
				if pos != "" {
					return DebateParticipantResult{
						Position: pos,
						Harness:  req.Participant.Harness,
						Model:    req.Participant.Model,
					}, nil
				}
				return DebateParticipantResult{}, fmt.Errorf("参评者 %s 意外退出: %s", req.Participant.Name, ev.Error)
			}
		}
	}
}

func formatRevealedRound(round int, records []debateRoundRecord) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Round %d 齐揭立场\n", round)
	for _, r := range records {
		if r.Err != nil {
			fmt.Fprintf(&b, "- %s (%s): [未提交: %v]\n", r.Participant.Name, r.Participant.Harness, r.Err)
			continue
		}
		fmt.Fprintf(&b, "- %s (%s): %s\n", r.Participant.Name, r.Participant.Harness, r.Position)
	}
	return b.String()
}

func renderDebateTranscript(debate core.Debate, allRounds [][]debateRoundRecord) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Debate %s\n\n", debate.ID)
	fmt.Fprintf(&b, "- Topic: %s\n", debate.Topic)
	fmt.Fprintf(&b, "- Blind: %v | Rounds: %d\n", debate.Blind, debate.Rounds)
	if len(debate.ContextRefs) > 0 {
		fmt.Fprintf(&b, "- ContextRefs: %s\n", strings.Join(debate.ContextRefs, ", "))
	}
	b.WriteByte('\n')
	for _, roundRecs := range allRounds {
		if len(roundRecs) == 0 {
			continue
		}
		b.WriteString(formatRevealedRound(roundRecs[0].Round, roundRecs))
		b.WriteByte('\n')
	}
	return b.String()
}

func buildDebateSummary(debate core.Debate, submittedCount, timeoutCount int) string {
	parts := make([]string, 0, len(debate.Participants))
	for _, p := range debate.Participants {
		if p.Error != "" {
			parts = append(parts, fmt.Sprintf("%s=未提交(%s)", p.Name, firstLine(p.Error, 60)))
			continue
		}
		parts = append(parts, fmt.Sprintf("%s: %s", p.Name, firstLine(p.Position, 80)))
	}
	return fmt.Sprintf("主题「%s」齐揭 %d/%d（超时 %d）| %s",
		firstLine(debate.Topic, 60), submittedCount, len(debate.Participants), timeoutCount, strings.Join(parts, " ; "))
}

func firstLine(s string, maxRunes int) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	runes := []rune(line)
	if len(runes) <= maxRunes {
		return line
	}
	return string(runes[:maxRunes]) + "..."
}
