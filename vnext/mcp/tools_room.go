package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// StartBlindRoomRequest 描述创建并异步触发盲评会议室的统一参数（供 MCP room/debate 与 Headless API 复用）。
type StartBlindRoomRequest struct {
	SwarmID      string
	OwnerID      string
	CreatedBy    string
	AuthorType   core.AuthorType
	Topic        string
	ContextRefs  []string
	Participants []string
	Rounds       int
	Blind        bool
}

type roomArgs struct {
	Action       string   `json:"action"`
	RoomID       string   `json:"room_id,omitempty"`
	Topic        string   `json:"topic,omitempty"`
	Mode         string   `json:"mode,omitempty"`
	Text         string   `json:"text,omitempty"`
	ReplyTo      uint64   `json:"reply_to,omitempty"`
	Since        uint64   `json:"since,omitempty"`
	Limit        int      `json:"limit,omitempty"`
	Refs         []string `json:"refs,omitempty"`
	Participants []string `json:"participants,omitempty"`
	Rounds       int      `json:"rounds,omitempty"`
	Summary      string   `json:"summary,omitempty"`
}

// StartBlindRoom 创建 mode="blind" 异步会议室并立即关联触发后台异构盲评（<1s 非阻塞返回）。
// 盲评完结后自动把各参评立场作为 RoomMessage 追加进会议室、更新 Summary/ResultURI 并广播 BusEventRoom。
func (e *Engine) StartBlindRoom(ctx context.Context, req StartBlindRoomRequest) (core.Room, core.Debate, error) {
	topic := strings.TrimSpace(req.Topic)
	if topic == "" {
		return core.Room{}, core.Debate{}, fmt.Errorf("%w: topic 不能为空", core.ErrInvalidArgument)
	}
	rounds := req.Rounds
	if rounds == 0 {
		rounds = 1
	}
	if rounds != 1 && rounds != 2 {
		return core.Room{}, core.Debate{}, fmt.Errorf("%w: rounds 仅支持 1 或 2，收到 %d", core.ErrInvalidArgument, rounds)
	}
	swarm, err := e.requireSwarm(ctx, req.SwarmID)
	if err != nil {
		return core.Room{}, core.Debate{}, err
	}

	ownerID := strings.TrimSpace(req.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	createdBy := strings.TrimSpace(req.CreatedBy)
	if createdBy == "" {
		createdBy = "coordinator"
	}
	authorType := req.AuthorType
	if authorType == "" {
		authorType = core.AuthorTypeAgent
	} else if !authorType.Valid() {
		return core.Room{}, core.Debate{}, fmt.Errorf("%w: 非法 author_type %q", core.ErrInvalidArgument, authorType)
	}

	participants := e.resolveDebateParticipants(ctx, req.Participants)
	now := e.now().UTC()
	roomID := newRandomID("room")
	debateID := newRandomID("deb")
	channel := "#debate-" + debateID

	room := core.Room{
		ID:         roomID,
		SwarmID:    swarm.ID,
		OwnerID:    ownerID,
		Topic:      topic,
		Mode:       core.RoomModeBlind,
		Status:     core.RoomStatusOpen,
		CreatedBy:  createdBy,
		AuthorType: authorType,
		DebateID:   debateID,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	if err := e.store.SaveRoom(ctx, room); err != nil {
		return core.Room{}, core.Debate{}, fmt.Errorf("保存盲评会议室失败: %w", err)
	}

	debate := core.Debate{
		ID:           debateID,
		SwarmID:      swarm.ID,
		OwnerID:      ownerID,
		Topic:        topic,
		Channel:      channel,
		Blind:        req.Blind,
		Rounds:       rounds,
		ContextRefs:  dedupeStrings(req.ContextRefs),
		Participants: participants,
		Status:       core.DebateStatusRunning,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := e.store.SaveDebate(ctx, debate); err != nil {
		return core.Room{}, core.Debate{}, fmt.Errorf("保存异步辩论任务失败: %w", err)
	}

	busRoom := room
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     swarm.ID,
		Channel:     debate.Channel,
		Sender:      createdBy,
		Room:        &busRoom,
		PublishedAt: now,
	})

	busDebate := debate
	busDebate.Participants = slices.Clone(debate.Participants)
	busDebate.ContextRefs = slices.Clone(debate.ContextRefs)
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventDebate,
		SwarmID:     swarm.ID,
		Channel:     debate.Channel,
		Sender:      createdBy,
		Debate:      &busDebate,
		PublishedAt: now,
	})

	// 绑定引擎后台上下文异步执行（深拷贝切片隔离底层数组，避免与回包序列化竞争），确保调用在 <1s 内立即返回。
	asyncDebate := debate
	asyncDebate.Participants = slices.Clone(debate.Participants)
	asyncDebate.ContextRefs = slices.Clone(debate.ContextRefs)
	e.bgWG.Add(1)
	go func(d core.Debate, rid, workDir string) {
		defer e.bgWG.Done()
		e.runDebateAsync(d, rid, workDir)
	}(asyncDebate, room.ID, swarm.WorkDir)

	return room, debate, nil
}

func (e *Engine) handleRoom(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args roomArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	switch strings.ToLower(strings.TrimSpace(args.Action)) {
	case "open":
		return e.handleRoomOpen(ctx, call, args)
	case "list":
		return e.handleRoomList(ctx, call, args)
	case "read":
		return e.handleRoomRead(ctx, call, args)
	case "post":
		return e.handleRoomPost(ctx, call, args)
	case "close":
		return e.handleRoomClose(ctx, call, args)
	default:
		return nil, fmt.Errorf("%w: room.action 仅支持 open|list|read|post|close，收到 %q", core.ErrInvalidArgument, args.Action)
	}
}

func (e *Engine) handleRoomOpen(ctx context.Context, call CallContext, args roomArgs) (any, error) {
	topic := strings.TrimSpace(args.Topic)
	if topic == "" {
		return nil, fmt.Errorf("%w: room.topic 不能为空", core.ErrInvalidArgument)
	}
	mode := core.RoomMode(strings.ToLower(strings.TrimSpace(args.Mode)))
	if mode == "" {
		mode = core.RoomModeOpen
	}
	if !mode.Valid() {
		return nil, fmt.Errorf("%w: 非法 room.mode %q（仅支持 open|blind）", core.ErrInvalidArgument, args.Mode)
	}

	if mode == core.RoomModeBlind {
		room, debate, err := e.StartBlindRoom(ctx, StartBlindRoomRequest{
			SwarmID:      call.SwarmID,
			OwnerID:      call.Actor.OwnerID,
			CreatedBy:    call.AgentName,
			AuthorType:   core.AuthorTypeAgent,
			Topic:        topic,
			ContextRefs:  args.Refs,
			Participants: args.Participants,
			Rounds:       args.Rounds,
			Blind:        true,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"room":          room,
			"room_id":       room.ID,
			"debate_id":     debate.ID,
			"status":        room.Status,
			"debate_status": debate.Status,
			"participants":  slices.Clone(debate.Participants),
		}, nil
	}

	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	now := e.now().UTC()
	room := core.Room{
		ID:         newRandomID("room"),
		SwarmID:    swarm.ID,
		OwnerID:    call.Actor.OwnerID,
		Topic:      topic,
		Mode:       core.RoomModeOpen,
		Status:     core.RoomStatusOpen,
		CreatedBy:  call.AgentName,
		AuthorType: core.AuthorTypeAgent,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	if err := e.store.SaveRoom(ctx, room); err != nil {
		return nil, fmt.Errorf("保存会议室失败: %w", err)
	}
	busRoom := room
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Room:        &busRoom,
		PublishedAt: now,
	})
	return map[string]any{
		"room":    room,
		"room_id": room.ID,
		"status":  room.Status,
	}, nil
}

func (e *Engine) handleRoomList(ctx context.Context, call CallContext, args roomArgs) (any, error) {
	if args.Limit < 0 {
		return nil, fmt.Errorf("%w: room.limit 不能为负数 (%d)", core.ErrInvalidArgument, args.Limit)
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	rooms, err := e.store.ListRooms(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	if rooms == nil {
		rooms = []core.Room{}
	}
	if args.Limit > 0 && len(rooms) > args.Limit {
		rooms = rooms[:args.Limit]
	}
	return map[string]any{
		"rooms": rooms,
	}, nil
}

func (e *Engine) handleRoomRead(ctx context.Context, call CallContext, args roomArgs) (any, error) {
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" {
		return nil, fmt.Errorf("%w: room.room_id 不能为空", core.ErrInvalidArgument)
	}
	if args.Limit < 0 {
		return nil, fmt.Errorf("%w: room.limit 不能为负数 (%d)", core.ErrInvalidArgument, args.Limit)
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	room, err := e.store.GetRoom(ctx, roomID)
	if err != nil {
		return nil, err
	}
	if room.SwarmID != swarm.ID {
		return nil, fmt.Errorf("%w: 会议室 %s 不属于当前蜂群", core.ErrNotFound, roomID)
	}

	limit := args.Limit
	if limit == 0 {
		limit = 50
	}
	msgs, head, err := e.store.ListRoomMessages(ctx, room.ID, args.Since, limit)
	if err != nil {
		return nil, err
	}
	if msgs == nil {
		msgs = []core.RoomMessage{}
	}
	truncated := len(msgs) > 0 && msgs[len(msgs)-1].Seq < head

	resp := map[string]any{
		"room":      room,
		"messages":  msgs,
		"head":      head,
		"truncated": truncated,
	}
	if room.DebateID != "" {
		if deb, dErr := e.store.GetDebate(ctx, room.DebateID); dErr == nil {
			resp["debate"] = deb
		}
	}
	return resp, nil
}

func (e *Engine) handleRoomPost(ctx context.Context, call CallContext, args roomArgs) (any, error) {
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" {
		return nil, fmt.Errorf("%w: room.room_id 不能为空", core.ErrInvalidArgument)
	}
	if strings.TrimSpace(args.Text) == "" {
		return nil, fmt.Errorf("%w: room.text 不能为空", core.ErrInvalidArgument)
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	room, err := e.store.GetRoom(ctx, roomID)
	if err != nil {
		return nil, err
	}
	if room.SwarmID != swarm.ID {
		return nil, fmt.Errorf("%w: 会议室 %s 不属于当前蜂群", core.ErrNotFound, roomID)
	}
	if room.Status == core.RoomStatusClosed {
		return nil, fmt.Errorf("%w: 会议室 %s 已关闭，无法继续发言", core.ErrInvalidArgument, room.ID)
	}

	now := e.now().UTC()
	// 在 Spill 裁剪前从完整原文提取非否定语境 @mentions。
	mentions := core.ExtractMentions(args.Text)
	body, artifactURI, spilled, err := e.spillCollabText(ctx, swarm.ID, call.Actor.OwnerID, "room-message-spill.txt", args.Text, now)
	if err != nil {
		return nil, err
	}

	saved, err := e.store.AppendRoomMessage(ctx, core.RoomMessage{
		ID:          newRandomID("rmsg"),
		RoomID:      room.ID,
		SwarmID:     swarm.ID,
		Author:      call.AgentName,
		AuthorType:  core.AuthorTypeAgent,
		Body:        body,
		ArtifactURI: artifactURI,
		Refs:        dedupeStrings(args.Refs),
		Mentions:    mentions,
		ReplyToSeq:  args.ReplyTo,
		CreatedAt:   now,
	})
	if err != nil {
		return nil, fmt.Errorf("写入会议室发言失败: %w", err)
	}

	updatedRoom, getErr := e.store.GetRoom(ctx, room.ID)
	if getErr != nil {
		updatedRoom = room
		updatedRoom.MessageCount++
		updatedRoom.UpdatedAt = now
	}
	busRoom := updatedRoom
	busMsg := saved
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Mentions:    slices.Clone(saved.Mentions),
		Room:        &busRoom,
		RoomMessage: &busMsg,
		PublishedAt: now,
	})

	// 100% 异步无阻塞：仅当正文含非否定 @name 时向主板投递轻量指针 room://<id>#<seq>，绝不打断运行中任务。
	pointerURI := fmt.Sprintf("room://%s#%d", room.ID, saved.Seq)
	e.postAsyncMentionPointer(
		ctx,
		swarm.ID,
		call.AgentName,
		call.Actor.ID,
		call.Actor.OwnerID,
		pointerURI,
		fmt.Sprintf("[room:%s #%d] %s", room.ID, saved.Seq, firstLine(args.Text, 120)),
		saved.Mentions,
		now,
	)

	mentionsOut := saved.Mentions
	if mentionsOut == nil {
		mentionsOut = []string{}
	}
	resp := map[string]any{
		"room_id":  room.ID,
		"message":  saved,
		"seq":      saved.Seq,
		"head":     saved.Seq,
		"mentions": mentionsOut,
		"spilled":  spilled,
	}
	if saved.ArtifactURI != "" {
		resp["artifact_uri"] = saved.ArtifactURI
	}
	return resp, nil
}

func (e *Engine) handleRoomClose(ctx context.Context, call CallContext, args roomArgs) (any, error) {
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" {
		return nil, fmt.Errorf("%w: room.room_id 不能为空", core.ErrInvalidArgument)
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	room, err := e.store.GetRoom(ctx, roomID)
	if err != nil {
		return nil, err
	}
	if room.SwarmID != swarm.ID {
		return nil, fmt.Errorf("%w: 会议室 %s 不属于当前蜂群", core.ErrNotFound, roomID)
	}

	now := e.now().UTC()
	room.Status = core.RoomStatusClosed
	if summary := strings.TrimSpace(args.Summary); summary != "" {
		room.Summary = summary
	}
	room.UpdatedAt = now
	if room.ClosedAt == nil {
		closedAt := now
		room.ClosedAt = &closedAt
	}
	if err := e.store.SaveRoom(ctx, room); err != nil {
		return nil, fmt.Errorf("关闭会议室失败: %w", err)
	}

	busRoom := room
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Room:        &busRoom,
		PublishedAt: now,
	})
	return map[string]any{
		"room": room,
	}, nil
}

func (e *Engine) spillCollabText(ctx context.Context, swarmID, ownerID, filename, text string, now time.Time) (inlineText, artifactURI string, spilled bool, err error) {
	plan, err := core.PlanInlineOrSpill(text, core.SpillOptions{
		ThresholdBytes: e.spillThreshold,
	})
	if err != nil {
		return "", "", false, err
	}
	if !plan.Spilled {
		return plan.InlineText, "", false, nil
	}
	art, putErr := e.store.PutArtifact(ctx, core.Artifact{
		SHA256:      plan.SHA256,
		URI:         plan.URI,
		SwarmID:     swarmID,
		OwnerID:     ownerID,
		ContentType: "text/plain; charset=utf-8",
		Filename:    filename,
		Size:        int64(len(text)),
		Data:        []byte(text),
		CreatedAt:   now,
	})
	if putErr != nil {
		return "", "", false, fmt.Errorf("写入 Spill 对象柜失败: %w", putErr)
	}
	uri := art.URI
	if uri == "" {
		uri = plan.URI
	}
	return plan.InlineText, uri, true, nil
}

// postAsyncMentionPointer 在会议室发言或论坛回帖含非否定 @mentions 时，
// 仅向对应活跃蜂群主板投递一条轻量异步指针消息（不打断任何运行中 Agent）。
func (e *Engine) postAsyncMentionPointer(
	ctx context.Context,
	swarmID, sender, actorID, ownerID, pointerURI, snippet string,
	mentions []string,
	now time.Time,
) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" || len(mentions) == 0 {
		return
	}
	targets := filterSelfMentions(mentions, sender)
	if len(targets) == 0 {
		return
	}
	sw, err := e.store.GetSwarm(ctx, sid)
	if err != nil || sw.Status != core.SwarmStatusActive {
		return
	}
	if strings.TrimSpace(ownerID) == "" {
		ownerID = core.DefaultOwnerID
	}
	if strings.TrimSpace(actorID) == "" {
		actorID = sender
	}
	text := fmt.Sprintf("%s %s\n查看: %s", formatMentionPrefix(targets), snippet, pointerURI)
	saved, err := e.store.AppendMessage(ctx, core.Message{
		SwarmID:    sid,
		SenderName: sender,
		ActorID:    actorID,
		OwnerID:    ownerID,
		Mentions:   targets,
		Text:       text,
		Refs:       []string{pointerURI},
		Links:      []string{pointerURI},
		CreatedAt:  now,
	})
	if err == nil {
		e.bus.Publish(core.NewMessageEvent(saved))
	}
}

func filterSelfMentions(mentions []string, sender string) []string {
	if len(mentions) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{}, len(mentions))
	for _, m := range mentions {
		m = strings.ToLower(strings.TrimSpace(m))
		if m == "" || strings.EqualFold(m, sender) {
			continue
		}
		if _, dup := seen[m]; dup {
			continue
		}
		seen[m] = struct{}{}
		out = append(out, m)
	}
	return out
}

func formatMentionPrefix(mentions []string) string {
	parts := make([]string, len(mentions))
	for i, m := range mentions {
		parts[i] = "@" + m
	}
	return strings.Join(parts, " ")
}
