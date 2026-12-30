package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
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

	room, debate, err := e.StartBlindRoom(ctx, StartBlindRoomRequest{
		SwarmID:      call.SwarmID,
		OwnerID:      call.Actor.OwnerID,
		CreatedBy:    call.AgentName,
		AuthorType:   core.AuthorTypeAgent,
		Topic:        topic,
		ContextRefs:  args.ContextRefs,
		Participants: args.Participants,
		Rounds:       rounds,
		Blind:        blind,
	})
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"debate_id":    debate.ID,
		"room_id":      room.ID,
		"status":       debate.Status,
		"participants": slices.Clone(debate.Participants),
		"channel":      debate.Channel,
		"blind":        debate.Blind,
		"rounds":       debate.Rounds,
	}, nil
}

func (e *Engine) resolveDebateParticipants(ctx context.Context, specs []string) []core.DebateParticipant {
	if len(specs) > 0 {
		var caps []core.HarnessCapability
		if e.runner != nil {
			caps, _ = e.runner.Harnesses(ctx)
		}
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
			if model == "" {
				model = defaultModelForHarness(caps, harness)
			}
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

	// 未指定参评者时自动从可用资源池按真实模型家族去重抽取 2–3 个异构只读驱动，
	// 过滤通用别名 acp 与未配置二进制的 sdk（仅在无其他真实驱动时才兜底），杜绝 acp + antigravity 伪异构。
	if e.runner != nil {
		if caps, err := e.runner.Harnesses(ctx); err == nil {
			selected, fallbackHarness := selectDebateHarnesses(caps, 3)
			if len(selected) >= 2 {
				out := make([]core.DebateParticipant, 0, len(selected))
				for _, c := range selected {
					model := ""
					if len(c.Models) > 0 {
						model = c.Models[0]
					}
					out = append(out, core.DebateParticipant{
						Name:    strings.ToLower(strings.TrimSpace(c.Name)),
						Harness: strings.TrimSpace(c.Name),
						Model:   model,
						NodeID:  e.localNodeID,
					})
				}
				return out
			}
			if fallbackHarness != "" {
				fbModel := defaultModelForHarness(caps, fallbackHarness)
				return []core.DebateParticipant{
					{Name: "critic-a", Harness: fallbackHarness, Model: fbModel, NodeID: e.localNodeID},
					{Name: "critic-b", Harness: fallbackHarness, Model: fbModel, NodeID: e.localNodeID},
				}
			}
		}
	}

	def := e.resolveDefaultHarness(ctx)
	return []core.DebateParticipant{
		{Name: "critic-a", Harness: def, NodeID: e.localNodeID},
		{Name: "critic-b", Harness: def, NodeID: e.localNodeID},
	}
}

// selectDebateHarnesses 从可用能力池中按真实模型家族去重选型（最多 maxCount 个）。
// 若存在真实主驱动但去重后不足 2 个，绝不混入 acp 或未配置 sdk 凑数，而是返回单一最佳真实驱动名供退化双视角评审。
func selectDebateHarnesses(caps []core.HarnessCapability, maxCount int) ([]core.HarnessCapability, string) {
	primary, fallback := partitionAndRankHarnesses(caps)
	if len(primary) >= 2 {
		if maxCount > 0 && len(primary) > maxCount {
			return primary[:maxCount], ""
		}
		return primary, ""
	}
	if len(primary) == 1 {
		return nil, strings.TrimSpace(primary[0].Name)
	}
	if len(fallback) >= 2 {
		if maxCount > 0 && len(fallback) > maxCount {
			return fallback[:maxCount], ""
		}
		return fallback, ""
	}
	if len(fallback) == 1 {
		return nil, strings.TrimSpace(fallback[0].Name)
	}
	return nil, ""
}

func selectBestDefaultHarness(caps []core.HarnessCapability) string {
	primary, fallback := partitionAndRankHarnesses(caps)
	if len(primary) > 0 {
		return strings.TrimSpace(primary[0].Name)
	}
	if len(fallback) > 0 {
		return strings.TrimSpace(fallback[0].Name)
	}
	return ""
}

func partitionAndRankHarnesses(caps []core.HarnessCapability) (primary []core.HarnessCapability, fallback []core.HarnessCapability) {
	for _, c := range caps {
		if !c.Available || strings.TrimSpace(c.Name) == "" {
			continue
		}
		if isFallbackOnlyHarness(c) {
			fallback = append(fallback, c)
		} else {
			primary = append(primary, c)
		}
	}
	return dedupeAndRankByFamily(primary), dedupeAndRankByFamily(fallback)
}

func dedupeAndRankByFamily(caps []core.HarnessCapability) []core.HarnessCapability {
	if len(caps) == 0 {
		return nil
	}
	byFamily := make(map[string]core.HarnessCapability, len(caps))
	order := make([]string, 0, len(caps))
	for _, c := range caps {
		fam := harnessFamily(c)
		if existing, ok := byFamily[fam]; ok {
			// 同家族优先保留驱动名与家族名一致的规范主驱动。
			if strings.EqualFold(strings.TrimSpace(c.Name), fam) && !strings.EqualFold(strings.TrimSpace(existing.Name), fam) {
				byFamily[fam] = c
			}
			continue
		}
		byFamily[fam] = c
		order = append(order, fam)
	}
	out := make([]core.HarnessCapability, 0, len(order))
	for _, fam := range order {
		out = append(out, byFamily[fam])
	}
	slices.SortStableFunc(out, func(a, b core.HarnessCapability) int {
		pa := harnessFamilyPriority(harnessFamily(a))
		pb := harnessFamilyPriority(harnessFamily(b))
		if pa < pb {
			return -1
		}
		if pa > pb {
			return 1
		}
		return 0
	})
	return out
}

func isFallbackOnlyHarness(c core.HarnessCapability) bool {
	name := strings.ToLower(strings.TrimSpace(c.Name))
	if name == "acp" {
		return true
	}
	if name == "sdk" {
		bin := strings.TrimSpace(c.Binary)
		if bin == "" {
			return true
		}
		return strings.EqualFold(filepath.Base(bin), "nerv-sdk-worker")
	}
	return false
}

func harnessFamily(c core.HarnessCapability) string {
	name := strings.ToLower(strings.TrimSpace(c.Name))
	binBase := ""
	if b := strings.TrimSpace(c.Binary); b != "" {
		binBase = strings.ToLower(filepath.Base(b))
	}
	switch binBase {
	case "agy", "antigravity":
		return "antigravity"
	case "claude":
		return "claude"
	case "codex":
		return "codex"
	case "opencode":
		return "opencode"
	case "pi":
		return "pi"
	case "dsh":
		return "dsh"
	}
	switch name {
	case "antigravity", "acp":
		if binBase != "" && binBase != "agy" && binBase != "antigravity" {
			return "bin:" + binBase
		}
		return "antigravity"
	case "claude", "codex", "opencode", "pi", "dsh":
		return name
	default:
		if binBase != "" {
			return "bin:" + binBase
		}
		return name
	}
}

func harnessFamilyPriority(family string) int {
	switch family {
	case "claude":
		return 0
	case "codex":
		return 1
	case "antigravity":
		return 2
	case "opencode":
		return 3
	case "pi":
		return 4
	case "dsh":
		return 5
	default:
		return 10
	}
}

type debateRoundRecord struct {
	Round       int
	Participant core.DebateParticipant
	Position    string
	DurationMs  int64
	Err         error
	TimedOut    bool
}

func (e *Engine) runDebateAsync(debate core.Debate, roomID, workDir string) {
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
		for i, rec := range records {
			if i < len(debate.Participants) {
				if rec.Participant.Harness != "" {
					debate.Participants[i].Harness = rec.Participant.Harness
				}
				if rec.Participant.Model != "" {
					debate.Participants[i].Model = rec.Participant.Model
				}
			}
		}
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
		var totalDurMs int64
		for _, rnd := range allRounds {
			if i < len(rnd) {
				totalDurMs += rnd[i].DurationMs
			}
		}
		p.DurationMs = totalDurMs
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
	busDebate := debate
	busDebate.Participants = slices.Clone(debate.Participants)
	busDebate.ContextRefs = slices.Clone(debate.ContextRefs)
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventDebate,
		SwarmID:     debate.SwarmID,
		Channel:     debate.Channel,
		Sender:      "system",
		Debate:      &busDebate,
		PublishedAt: now,
	})

	// 将各轮异构参评立场作为 RoomMessage 追加进关联盲评会议室，并更新 Summary/ResultURI + 广播 BusEventRoom。
	if strings.TrimSpace(roomID) != "" {
		e.publishDebateResultToRoom(roomID, debate, allRounds, resultURI, now)
	}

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

func (e *Engine) publishDebateResultToRoom(roomID string, debate core.Debate, allRounds [][]debateRoundRecord, resultURI string, now time.Time) {
	if _, err := e.store.GetRoom(e.bgCtx, roomID); err != nil {
		return
	}

	var lastMsg *core.RoomMessage
	for _, roundRecs := range allRounds {
		for _, rec := range roundRecs {
			rawBody := strings.TrimSpace(rec.Position)
			if rec.Err != nil {
				rawBody = fmt.Sprintf("[未提交: %v]", rec.Err)
			} else if rawBody == "" {
				rawBody = "[空立场]"
			}

			body, spilledURI, spilled, spillErr := e.spillCollabText(
				e.bgCtx,
				debate.SwarmID,
				debate.OwnerID,
				fmt.Sprintf("debate-%s-r%d-%s.txt", debate.ID, rec.Round, rec.Participant.Name),
				rawBody,
				now,
			)
			if spillErr != nil {
				body = rawBody
				spilled = false
			}

			artURI := resultURI
			var refs []string
			if spilled && spilledURI != "" {
				artURI = spilledURI
				if resultURI != "" {
					refs = []string{resultURI}
				}
			}

			saved, appendErr := e.store.AppendRoomMessage(e.bgCtx, core.RoomMessage{
				ID:          newRandomID("rmsg"),
				RoomID:      roomID,
				SwarmID:     debate.SwarmID,
				Author:      rec.Participant.Name,
				AuthorType:  core.AuthorTypeAgent,
				Harness:     rec.Participant.Harness,
				Model:       rec.Participant.Model,
				Round:       rec.Round,
				Body:        body,
				ArtifactURI: artURI,
				Refs:        refs,
				CreatedAt:   now,
			})
			if appendErr == nil {
				cp := saved
				lastMsg = &cp
			}
		}
	}

	room, err := e.store.GetRoom(e.bgCtx, roomID)
	if err != nil {
		return
	}
	summary := strings.TrimSpace(debate.Summary)
	if summary == "" {
		summary = fmt.Sprintf("盲评已结束（%s）", debate.Status)
	}
	room.Summary = summary
	room.ResultURI = resultURI
	if debate.Status == core.DebateStatusDone || debate.Status == core.DebateStatusFailed || debate.Status == core.DebateStatusTimedOut {
		room.Status = core.RoomStatusClosed
		if room.ClosedAt == nil {
			closedAt := now
			room.ClosedAt = &closedAt
		}
	}
	room.UpdatedAt = now
	if err := e.store.SaveRoom(e.bgCtx, room); err != nil {
		return
	}

	busRoom := room
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     debate.SwarmID,
		Channel:     debate.Channel,
		Sender:      "system",
		Room:        &busRoom,
		RoomMessage: lastMsg,
		PublishedAt: now,
	})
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
				pStart := time.Now()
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
				durMs := time.Since(pStart).Milliseconds()
				if durMs < 0 {
					durMs = 0
				}
				if strings.TrimSpace(res.Harness) != "" {
					part.Harness = strings.TrimSpace(res.Harness)
				}
				if strings.TrimSpace(res.Model) != "" {
					part.Model = strings.TrimSpace(res.Model)
				}
				part.DurationMs = durMs
				pos := strings.TrimSpace(res.Position)
				if err == nil && pos == "" {
					err = errors.New("参评者返回空立场（可能受只读权限拒绝提前结束）")
				}
				records[idx] = debateRoundRecord{
					Round:       round,
					Participant: part,
					Position:    pos,
					DurationMs:  durMs,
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
		pStart := time.Now()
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
		durMs := time.Since(pStart).Milliseconds()
		if durMs < 0 {
			durMs = 0
		}
		if strings.TrimSpace(res.Harness) != "" {
			part.Harness = strings.TrimSpace(res.Harness)
		}
		if strings.TrimSpace(res.Model) != "" {
			part.Model = strings.TrimSpace(res.Model)
		}
		part.DurationMs = durMs
		pos := strings.TrimSpace(res.Position)
		if err == nil && pos == "" {
			err = errors.New("参评者返回空立场（可能受只读权限拒绝提前结束）")
		}
		records[i] = debateRoundRecord{
			Round:       round,
			Participant: part,
			Position:    pos,
			DurationMs:  durMs,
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

type sessionModelQuerier interface {
	SessionModel(agentID string) string
}

func defaultModelForHarness(caps []core.HarnessCapability, harness string) string {
	h := strings.TrimSpace(harness)
	if h == "" {
		return ""
	}
	for _, c := range caps {
		if strings.EqualFold(strings.TrimSpace(c.Name), h) && len(c.Models) > 0 {
			if m := strings.TrimSpace(c.Models[0]); m != "" {
				return m
			}
		}
	}
	return ""
}

func (e *Engine) resolveObjectiveModel(ctx context.Context, agentID, harness, existing string) string {
	if q, ok := e.runner.(sessionModelQuerier); ok && strings.TrimSpace(agentID) != "" {
		if m := strings.TrimSpace(q.SessionModel(agentID)); m != "" {
			return m
		}
	}
	if m := strings.TrimSpace(existing); m != "" {
		return m
	}
	if e.runner != nil {
		if caps, err := e.runner.Harnesses(ctx); err == nil {
			return defaultModelForHarness(caps, harness)
		}
	}
	return ""
}

func (e *Engine) runDebateViaCoreRunner(ctx context.Context, workDir string, req DebateParticipantRequest) (DebateParticipantResult, error) {
	if e.runner == nil {
		return DebateParticipantResult{}, fmt.Errorf("%w: 未配置 DebateRunner 或 Runner，无法执行辩论参评", core.ErrUnsupported)
	}
	prompt := fmt.Sprintf("议题：%s\n轮次：%d（只读独立评审）", req.Topic, req.Round)
	if len(req.ContextRefs) > 0 {
		prompt += "\n参考引用：" + strings.Join(req.ContextRefs, ", ")
	}
	if req.PreviousSummary != "" {
		prompt += "\n\n前序已齐揭立场：\n" + req.PreviousSummary
	}

	resolvedModel := e.resolveObjectiveModel(ctx, "", req.Participant.Harness, req.Participant.Model)
	handle, err := e.runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:   req.SwarmID,
		AgentID:   newRandomID("debp"),
		AgentName: req.Participant.Name,
		Role:      core.AgentRoleVerifier,
		Harness:   req.Participant.Harness,
		Model:     resolvedModel,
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

	actualHarness := firstNonEmpty(handle.Harness, req.Participant.Harness)
	finalizeResult := func(pos string) DebateParticipantResult {
		return DebateParticipantResult{
			Position: pos,
			Harness:  actualHarness,
			Model:    e.resolveObjectiveModel(ctx, handle.AgentID, actualHarness, resolvedModel),
		}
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
				return finalizeResult(pos), nil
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
				return finalizeResult(strings.TrimSpace(out.String())), nil
			case core.RunnerEventTurnFailed:
				return DebateParticipantResult{}, fmt.Errorf("参评者 %s 回合失败: %s", req.Participant.Name, ev.Error)
			case core.RunnerEventExited:
				pos := strings.TrimSpace(out.String())
				if pos != "" {
					return finalizeResult(pos), nil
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
		parts = append(parts, fmt.Sprintf("%s: %s", p.Name, firstSubstantiveLine(p.Position, 80)))
	}
	return fmt.Sprintf("主题「%s」齐揭 %d/%d（超时 %d）| %s",
		firstLine(debate.Topic, 60), submittedCount, len(debate.Participants), timeoutCount, strings.Join(parts, " ; "))
}

// firstSubstantiveLine 跳过前置空行、Markdown 分割线（---/***/___/===）与纯标题行（# ...），
// 提取第一句有实质观点的正文；仅当全篇只有标题行时再回退至首个标题。
func firstSubstantiveLine(s string, maxRunes int) string {
	trimmedAll := strings.TrimSpace(s)
	if trimmedAll == "" {
		return ""
	}
	var fallbackHeading string
	for _, rawLine := range strings.Split(trimmedAll, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || isMarkdownRuleLine(line) {
			continue
		}
		if isMarkdownHeadingLine(line) {
			if fallbackHeading == "" {
				fallbackHeading = line
			}
			continue
		}
		return truncateRunes(line, maxRunes)
	}
	if fallbackHeading != "" {
		return truncateRunes(fallbackHeading, maxRunes)
	}
	return firstLine(trimmedAll, maxRunes)
}

func isMarkdownHeadingLine(line string) bool {
	hashes := 0
	for hashes < len(line) && line[hashes] == '#' {
		hashes++
	}
	if hashes == 0 || hashes > 6 {
		return false
	}
	if hashes == len(line) {
		return true
	}
	next := line[hashes]
	if next == ' ' || next == '\t' {
		return true
	}
	return hashes >= 2
}

func isMarkdownRuleLine(line string) bool {
	var marker byte
	count := 0
	for i := 0; i < len(line); i++ {
		c := line[i]
		if c == ' ' || c == '\t' {
			continue
		}
		if c != '-' && c != '*' && c != '_' && c != '=' {
			return false
		}
		if marker == 0 {
			marker = c
		} else if c != marker {
			return false
		}
		count++
	}
	return count >= 3
}

func firstLine(s string, maxRunes int) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return truncateRunes(strings.TrimSpace(line), maxRunes)
}

func truncateRunes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "..."
}
