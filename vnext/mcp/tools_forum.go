package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

type forumArgs struct {
	Action    string   `json:"action"`
	ThreadID  string   `json:"thread_id,omitempty"`
	ProjectID string   `json:"project_id,omitempty"`
	Category  string   `json:"category,omitempty"`
	Title     string   `json:"title,omitempty"`
	Text      string   `json:"text,omitempty"`
	Query     string   `json:"query,omitempty"`
	Tags      []string `json:"tags,omitempty"`
	Refs      []string `json:"refs,omitempty"`
	Status    string   `json:"status,omitempty"`
	Since     uint64   `json:"since,omitempty"`
	Limit     int      `json:"limit,omitempty"`
}

func (e *Engine) handleForum(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args forumArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	switch strings.ToLower(strings.TrimSpace(args.Action)) {
	case "list":
		return e.handleForumList(ctx, call, args)
	case "search":
		return e.handleForumSearch(ctx, call, args)
	case "read":
		return e.handleForumRead(ctx, call, args)
	case "post":
		return e.handleForumPost(ctx, call, args)
	case "reply":
		return e.handleForumReply(ctx, call, args)
	case "status":
		return e.handleForumStatus(ctx, call, args)
	default:
		return nil, fmt.Errorf("%w: forum.action 仅支持 list|search|read|post|reply|status，收到 %q", core.ErrInvalidArgument, args.Action)
	}
}

func (e *Engine) resolveForumProjectID(ctx context.Context, call CallContext, argProjectID string) string {
	if p := strings.TrimSpace(argProjectID); p != "" {
		return p
	}
	if sid := strings.TrimSpace(call.SwarmID); sid != "" {
		if sw, err := e.store.GetSwarm(ctx, sid); err == nil && strings.TrimSpace(sw.WorkDir) != "" {
			return ProjectIDForWorkDir(sw.WorkDir)
		}
	}
	if strings.TrimSpace(call.WorkDir) != "" {
		return ProjectIDForWorkDir(call.WorkDir)
	}
	if strings.TrimSpace(e.defaultWorkDir) != "" {
		return ProjectIDForWorkDir(e.defaultWorkDir)
	}
	return core.GlobalForumProjectID
}

func (e *Engine) handleForumList(ctx context.Context, call CallContext, args forumArgs) (any, error) {
	if args.Limit < 0 {
		return nil, fmt.Errorf("%w: forum.limit 不能为负数 (%d)", core.ErrInvalidArgument, args.Limit)
	}
	category := strings.TrimSpace(args.Category)
	if category != "" {
		normCat, err := core.NormalizeForumCategory(category)
		if err != nil {
			return nil, err
		}
		category = normCat
	}
	status := strings.ToLower(strings.TrimSpace(args.Status))
	if status != "" && !core.ForumThreadStatus(status).Valid() {
		return nil, fmt.Errorf("%w: 非法 forum.status %q（仅支持 open|pinned|resolved）", core.ErrInvalidArgument, args.Status)
	}

	projectID := e.resolveForumProjectID(ctx, call, args.ProjectID)
	limit := args.Limit
	if limit == 0 {
		limit = 20
	}
	threads, err := e.store.ListForumThreads(ctx, projectID, category, status, limit)
	if err != nil {
		return nil, err
	}
	if threads == nil {
		threads = []core.ForumThread{}
	}
	return map[string]any{
		"project_id": projectID,
		"threads":    threads,
	}, nil
}

func (e *Engine) handleForumSearch(ctx context.Context, call CallContext, args forumArgs) (any, error) {
	if args.Limit < 0 {
		return nil, fmt.Errorf("%w: forum.limit 不能为负数 (%d)", core.ErrInvalidArgument, args.Limit)
	}
	query := strings.TrimSpace(args.Query)
	if query == "" {
		return nil, fmt.Errorf("%w: forum.query 不能为空", core.ErrInvalidArgument)
	}
	projectID := e.resolveForumProjectID(ctx, call, args.ProjectID)
	limit := args.Limit
	if limit == 0 {
		limit = 20
	}
	threads, err := e.store.SearchForumThreads(ctx, projectID, query, limit)
	if err != nil {
		return nil, err
	}
	if threads == nil {
		threads = []core.ForumThread{}
	}
	return map[string]any{
		"project_id": projectID,
		"query":      query,
		"threads":    threads,
	}, nil
}

func (e *Engine) handleForumRead(ctx context.Context, _ CallContext, args forumArgs) (any, error) {
	threadID := strings.TrimSpace(args.ThreadID)
	if threadID == "" {
		return nil, fmt.Errorf("%w: forum.thread_id 不能为空", core.ErrInvalidArgument)
	}
	if args.Limit < 0 {
		return nil, fmt.Errorf("%w: forum.limit 不能为负数 (%d)", core.ErrInvalidArgument, args.Limit)
	}
	thread, err := e.store.GetForumThread(ctx, threadID)
	if err != nil {
		return nil, err
	}
	limit := args.Limit
	if limit == 0 {
		limit = 50
	}
	replies, head, err := e.store.ListForumReplies(ctx, thread.ID, args.Since, limit)
	if err != nil {
		return nil, err
	}
	if replies == nil {
		replies = []core.ForumReply{}
	}
	truncated := len(replies) > 0 && replies[len(replies)-1].Seq < head
	return map[string]any{
		"thread":    thread,
		"replies":   replies,
		"head":      head,
		"truncated": truncated,
	}, nil
}

func (e *Engine) handleForumPost(ctx context.Context, call CallContext, args forumArgs) (any, error) {
	title := strings.TrimSpace(args.Title)
	if title == "" {
		return nil, fmt.Errorf("%w: forum.title 不能为空", core.ErrInvalidArgument)
	}
	if strings.TrimSpace(args.Text) == "" {
		return nil, fmt.Errorf("%w: forum.text 不能为空", core.ErrInvalidArgument)
	}
	category, err := core.NormalizeForumCategory(args.Category)
	if err != nil {
		return nil, err
	}
	projectID := e.resolveForumProjectID(ctx, call, args.ProjectID)
	swarmID := strings.TrimSpace(call.SwarmID)
	now := e.now().UTC()

	body, artifactURI, spilled, err := e.spillCollabText(ctx, swarmID, call.Actor.OwnerID, "forum-thread-spill.txt", args.Text, now)
	if err != nil {
		return nil, err
	}

	thread := core.ForumThread{
		ID:          newRandomID("fth"),
		ProjectID:   projectID,
		SwarmID:     swarmID,
		OwnerID:     call.Actor.OwnerID,
		Category:    category,
		Title:       title,
		Body:        body,
		ArtifactURI: artifactURI,
		Author:      call.AgentName,
		AuthorType:  core.AuthorTypeAgent,
		Status:      core.ForumStatusOpen,
		Tags:        dedupeStrings(args.Tags),
		Refs:        dedupeStrings(args.Refs),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := e.store.SaveForumThread(ctx, thread); err != nil {
		return nil, fmt.Errorf("保存论坛主题帖失败: %w", err)
	}

	busThread := thread
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventForum,
		SwarmID:     thread.SwarmID,
		Sender:      call.AgentName,
		ForumThread: &busThread,
		PublishedAt: now,
	})

	resp := map[string]any{
		"thread_id": thread.ID,
		"thread":    thread,
		"spilled":   spilled,
	}
	if thread.ArtifactURI != "" {
		resp["artifact_uri"] = thread.ArtifactURI
	}
	return resp, nil
}

func (e *Engine) handleForumReply(ctx context.Context, call CallContext, args forumArgs) (any, error) {
	threadID := strings.TrimSpace(args.ThreadID)
	if threadID == "" {
		return nil, fmt.Errorf("%w: forum.thread_id 不能为空", core.ErrInvalidArgument)
	}
	if strings.TrimSpace(args.Text) == "" {
		return nil, fmt.Errorf("%w: forum.text 不能为空", core.ErrInvalidArgument)
	}
	thread, err := e.store.GetForumThread(ctx, threadID)
	if err != nil {
		return nil, err
	}

	now := e.now().UTC()
	// 在 Spill 裁剪前从完整原文提取非否定语境 @mentions。
	mentions := core.ExtractMentions(args.Text)
	eventSwarmID := strings.TrimSpace(call.SwarmID)
	if eventSwarmID == "" {
		eventSwarmID = strings.TrimSpace(thread.SwarmID)
	}

	body, artifactURI, spilled, err := e.spillCollabText(ctx, eventSwarmID, call.Actor.OwnerID, "forum-reply-spill.txt", args.Text, now)
	if err != nil {
		return nil, err
	}

	saved, err := e.store.AppendForumReply(ctx, core.ForumReply{
		ID:          newRandomID("freply"),
		ThreadID:    thread.ID,
		Author:      call.AgentName,
		AuthorType:  core.AuthorTypeAgent,
		Body:        body,
		ArtifactURI: artifactURI,
		Refs:        dedupeStrings(args.Refs),
		Mentions:    mentions,
		CreatedAt:   now,
	})
	if err != nil {
		return nil, fmt.Errorf("写入论坛回复失败: %w", err)
	}

	updatedThread, getErr := e.store.GetForumThread(ctx, thread.ID)
	if getErr != nil {
		updatedThread = thread
		updatedThread.ReplyCount++
		updatedThread.UpdatedAt = now
	}
	busThread := updatedThread
	busReply := saved
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventForum,
		SwarmID:     eventSwarmID,
		Sender:      call.AgentName,
		Mentions:    slices.Clone(saved.Mentions),
		ForumThread: &busThread,
		ForumReply:  &busReply,
		PublishedAt: now,
	})

	// 100% 异步无阻塞：含非否定 @mentions 且有活跃蜂群时向主板投递轻量指针 forum://<thread_id>#<seq>。
	if eventSwarmID != "" {
		pointerURI := fmt.Sprintf("forum://%s#%d", thread.ID, saved.Seq)
		e.postAsyncMentionPointer(
			ctx,
			eventSwarmID,
			call.AgentName,
			call.Actor.ID,
			call.Actor.OwnerID,
			pointerURI,
			fmt.Sprintf("[forum:%s #%d] %s", thread.ID, saved.Seq, firstLine(args.Text, 120)),
			saved.Mentions,
			now,
		)
	}

	mentionsOut := saved.Mentions
	if mentionsOut == nil {
		mentionsOut = []string{}
	}
	resp := map[string]any{
		"thread_id": thread.ID,
		"reply":     saved,
		"seq":       saved.Seq,
		"head":      saved.Seq,
		"mentions":  mentionsOut,
		"spilled":   spilled,
	}
	if saved.ArtifactURI != "" {
		resp["artifact_uri"] = saved.ArtifactURI
	}
	return resp, nil
}

func (e *Engine) handleForumStatus(ctx context.Context, call CallContext, args forumArgs) (any, error) {
	threadID := strings.TrimSpace(args.ThreadID)
	if threadID == "" {
		return nil, fmt.Errorf("%w: forum.thread_id 不能为空", core.ErrInvalidArgument)
	}
	st := core.ForumThreadStatus(strings.ToLower(strings.TrimSpace(args.Status)))
	if !st.Valid() {
		return nil, fmt.Errorf("%w: 非法 forum.status %q（仅支持 open|pinned|resolved）", core.ErrInvalidArgument, args.Status)
	}
	thread, err := e.store.GetForumThread(ctx, threadID)
	if err != nil {
		return nil, err
	}

	now := e.now().UTC()
	thread.Status = st
	thread.UpdatedAt = now
	if err := e.store.SaveForumThread(ctx, thread); err != nil {
		return nil, fmt.Errorf("更新论坛帖子状态失败: %w", err)
	}

	eventSwarmID := strings.TrimSpace(call.SwarmID)
	if eventSwarmID == "" {
		eventSwarmID = strings.TrimSpace(thread.SwarmID)
	}
	busThread := thread
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventForum,
		SwarmID:     eventSwarmID,
		Sender:      call.AgentName,
		ForumThread: &busThread,
		PublishedAt: now,
	})
	return map[string]any{
		"thread": thread,
	}, nil
}
