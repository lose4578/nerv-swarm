package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

type postArgs struct {
	Text        string   `json:"text"`
	To          string   `json:"to,omitempty"`
	Done        bool     `json:"done,omitempty"`
	AttachPaths []string `json:"attach_paths,omitempty"`
	Refs        []string `json:"refs,omitempty"`
	MemoryNote  string   `json:"memory_note,omitempty"`
}

func (e *Engine) handlePost(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args postArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.Text) == "" {
		return nil, fmt.Errorf("%w: post.text 不能为空", core.ErrInvalidArgument)
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}

	channel, toMentions, err := parsePostTarget(args.To)
	if err != nil {
		return nil, err
	}
	// 私聊通道 dm:<peer> 严格仅唤醒目标 <peer>，避免私聊正文中提及第三人导致误唤醒；
	// 非私聊通道在 Spill 裁剪前从完整原文提取否定语境感知的 @name 列表。
	var mentions []string
	if strings.HasPrefix(channel, "dm:") {
		mentions = dedupeStrings(toMentions)
	} else {
		mentions = dedupeStrings(append(toMentions, core.ExtractMentions(args.Text)...))
	}

	// 处理受限目录大文件直读入柜（attach_paths）。
	refs := dedupeStrings(args.Refs)
	if len(args.AttachPaths) > 0 {
		workDir := e.resolveCallerWorkDir(ctx, swarm, call)
		allowedRoots := e.allowedAttachRoots(workDir)
		for _, p := range args.AttachPaths {
			art, attachErr := e.attachFileToArtifact(ctx, swarm.ID, call.Actor.OwnerID, workDir, allowedRoots, p)
			if attachErr != nil {
				return nil, attachErr
			}
			refs = append(refs, art.URI)
		}
		refs = dedupeStrings(refs)
	}

	now := e.now().UTC()

	// 自动 Inline & Spill：超阈值原文写入 SHA-256 对象柜，消息仅保留热内联头尾摘要与指针。
	plan, err := core.PlanInlineOrSpill(args.Text, core.SpillOptions{
		ThresholdBytes: e.spillThreshold,
	})
	if err != nil {
		return nil, err
	}

	msg := core.Message{
		SwarmID:    swarm.ID,
		Channel:    channel,
		SenderName: call.AgentName,
		ActorID:    call.Actor.ID,
		OwnerID:    call.Actor.OwnerID,
		Mentions:   mentions,
		Text:       plan.InlineText,
		Refs:       refs,
		Done:       args.Done,
		MemoryNote: strings.TrimSpace(args.MemoryNote),
		CreatedAt:  now,
	}

	if plan.Spilled {
		art, putErr := e.store.PutArtifact(ctx, core.Artifact{
			SHA256:      plan.SHA256,
			URI:         plan.URI,
			SwarmID:     swarm.ID,
			OwnerID:     call.Actor.OwnerID,
			ContentType: "text/plain; charset=utf-8",
			Filename:    "message-spill.txt",
			Size:        int64(len(args.Text)),
			Data:        []byte(args.Text),
			CreatedAt:   now,
		})
		if putErr != nil {
			return nil, fmt.Errorf("写入 Spill 对象柜失败: %w", putErr)
		}
		msg.Summary = plan.Summary
		msg.SpilledURI = art.URI
		msg.Links = dedupeStrings(append([]string{art.URI}, refs...))
	} else if len(refs) > 0 {
		msg.Links = refs
	}

	saved, err := e.store.AppendMessage(ctx, msg)
	if err != nil {
		return nil, fmt.Errorf("写入消息流失败: %w", err)
	}

	// 若携带 memory_note，自动补齐 source_refs=[msg://<seq>, ...] 写入项目活记忆。
	memoryURI := ""
	if msg.MemoryNote != "" {
		sourceRefs := []string{fmt.Sprintf("msg://%d", saved.Seq)}
		if saved.SpilledURI != "" {
			sourceRefs = append(sourceRefs, saved.SpilledURI)
		}
		sourceRefs = dedupeStrings(append(sourceRefs, saved.Refs...))

		entry, memErr := e.store.AddMemory(ctx, core.MemoryEntry{
			ID:         newRandomID("mem"),
			ProjectID:  ProjectIDForWorkDir(swarm.WorkDir),
			SwarmID:    swarm.ID,
			OwnerID:    call.Actor.OwnerID,
			Author:     call.AgentName,
			Note:       msg.MemoryNote,
			SourceRefs: sourceRefs,
			CreatedAt:  now,
		})
		if memErr != nil {
			return nil, fmt.Errorf("写入项目活记忆失败: %w", memErr)
		}
		if entry.URI != "" {
			memoryURI = entry.URI
		} else {
			memoryURI = core.MemoryURI(entry.ID)
		}
	}

	// 更新发言者客观通道轨迹、已见游标与最后进展时间（不阻断正常发帖）。
	e.touchSenderFootprint(ctx, swarm.ID, call.AgentName, saved.Channel, saved.Seq, now)
	e.advanceMemberCursor(swarm.ID, call.AgentName, saved.Seq)

	// 若本次为结单发帖（done=true），先于事件广播同步通知运行态/Arbiter 记录 done_posted=true，消除退出竞态。
	if saved.Done && e.onAgentDone != nil {
		e.onAgentDone(swarm.ID, call.AgentName)
	}

	// 落盘后经 EventBus 即时唤醒被点名或私信目标成员。
	e.bus.Publish(core.NewMessageEvent(saved))

	mentionsOut := saved.Mentions
	if mentionsOut == nil {
		mentionsOut = []string{}
	}
	refsOut := saved.Refs
	if refsOut == nil {
		refsOut = []string{}
	}
	linksOut := saved.Links
	if linksOut == nil {
		linksOut = []string{}
	}
	resp := map[string]any{
		"seq":      saved.Seq,
		"channel":  saved.Channel,
		"mentions": mentionsOut,
		"spilled":  plan.Spilled,
		"refs":     refsOut,
		"links":    linksOut,
		"head":     saved.Seq,
	}
	if saved.SpilledURI != "" {
		resp["spilled_uri"] = saved.SpilledURI
	}
	if memoryURI != "" {
		resp["memory_uri"] = memoryURI
	}
	return resp, nil
}

func parsePostTarget(rawTo string) (channel string, mentions []string, err error) {
	to := strings.TrimSpace(rawTo)
	if to == "" {
		return "", nil, nil
	}
	switch {
	case strings.HasPrefix(to, "#"):
		if len(to) == 1 {
			return "", nil, fmt.Errorf("%w: 频道名不能为空 %q", core.ErrInvalidArgument, to)
		}
		return to, nil, nil
	case strings.HasPrefix(strings.ToLower(to), "dm:"):
		peer := strings.ToLower(strings.TrimSpace(to[3:]))
		if peer == "" {
			return "", nil, fmt.Errorf("%w: 私聊目标不能为空 %q", core.ErrInvalidArgument, to)
		}
		return "dm:" + peer, []string{peer}, nil
	case strings.HasPrefix(to, "@"):
		target := strings.ToLower(strings.TrimSpace(to[1:]))
		if target == "" {
			return "", nil, fmt.Errorf("%w: @目标不能为空 %q", core.ErrInvalidArgument, to)
		}
		return "", []string{target}, nil
	default:
		return "", []string{strings.ToLower(to)}, nil
	}
}

func (e *Engine) resolveCallerWorkDir(ctx context.Context, swarm core.SwarmInfo, call CallContext) string {
	if a, found, err := e.lookupCallerAgent(ctx, swarm.ID, call.AgentName); err == nil && found && strings.TrimSpace(a.WorkDir) != "" {
		return filepath.Clean(a.WorkDir)
	}
	if strings.TrimSpace(call.WorkDir) != "" {
		return filepath.Clean(call.WorkDir)
	}
	return filepath.Clean(swarm.WorkDir)
}

func (e *Engine) allowedAttachRoots(workDir string) []string {
	tmpRoot := e.tempDir
	if tmpRoot == "" {
		tmpRoot = os.TempDir()
	}
	rawRoots := []string{workDir, tmpRoot}
	var out []string
	for _, r := range rawRoots {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		abs, err := filepath.Abs(r)
		if err != nil {
			continue
		}
		abs = filepath.Clean(abs)
		out = append(out, abs)
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			out = append(out, filepath.Clean(resolved))
		}
	}
	return dedupeStrings(out)
}

func (e *Engine) attachFileToArtifact(ctx context.Context, swarmID, ownerID, workDir string, allowedRoots []string, rawPath string) (core.Artifact, error) {
	p := strings.TrimSpace(rawPath)
	if p == "" {
		return core.Artifact{}, fmt.Errorf("%w: attach_paths 不能包含空路径", core.ErrInvalidArgument)
	}
	candidate := p
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(workDir, candidate)
	}
	cleaned, err := filepath.Abs(candidate)
	if err != nil {
		return core.Artifact{}, fmt.Errorf("%w: 解析附件路径 %q 失败: %v", core.ErrInvalidArgument, rawPath, err)
	}
	cleaned = filepath.Clean(cleaned)

	// 先做词法边界校验，避免对越界不存在文件泄露探测信息。
	if !isWithinAnyRoot(cleaned, allowedRoots) {
		return core.Artifact{}, fmt.Errorf("%w: 拒绝读取越界路径 %q（仅允许当前工作目录或临时目录）", core.ErrUnauthorized, rawPath)
	}

	// 再解析符号链接并二次边界校验，彻底封死目录内软链逃逸。
	realPath, err := filepath.EvalSymlinks(cleaned)
	if err != nil {
		return core.Artifact{}, fmt.Errorf("解析附件文件 %q 失败: %w", rawPath, err)
	}
	realPath = filepath.Clean(realPath)
	if !isWithinAnyRoot(realPath, allowedRoots) {
		return core.Artifact{}, fmt.Errorf("%w: 拒绝符号链接越界路径 %q", core.ErrUnauthorized, rawPath)
	}

	info, err := os.Stat(realPath)
	if err != nil {
		return core.Artifact{}, fmt.Errorf("读取附件元信息 %q 失败: %w", rawPath, err)
	}
	if info.IsDir() {
		return core.Artifact{}, fmt.Errorf("%w: attach_paths 不支持目录 %q", core.ErrInvalidArgument, rawPath)
	}
	if !info.Mode().IsRegular() {
		return core.Artifact{}, fmt.Errorf("%w: attach_paths 仅支持普通文件 %q", core.ErrInvalidArgument, rawPath)
	}
	maxBytes := e.maxAttachBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxAttachFileBytes
	}
	if info.Size() > maxBytes {
		return core.Artifact{}, fmt.Errorf("%w: 附件 %q 大小 %d 字节超过上限 %d 字节", core.ErrInvalidArgument, rawPath, info.Size(), maxBytes)
	}

	f, err := os.Open(realPath)
	if err != nil {
		return core.Artifact{}, fmt.Errorf("打开附件文件 %q 失败: %w", rawPath, err)
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return core.Artifact{}, fmt.Errorf("读取附件文件 %q 失败: %w", rawPath, err)
	}
	if int64(len(data)) > maxBytes {
		return core.Artifact{}, fmt.Errorf("%w: 附件 %q 实际大小超过上限 %d 字节", core.ErrInvalidArgument, rawPath, maxBytes)
	}
	sum := sha256.Sum256(data)
	shaHex := hex.EncodeToString(sum[:])

	return e.store.PutArtifact(ctx, core.Artifact{
		SHA256:      shaHex,
		URI:         core.ArtifactURI(shaHex),
		SwarmID:     swarmID,
		OwnerID:     ownerID,
		ContentType: http.DetectContentType(data),
		Filename:    filepath.Base(realPath),
		Size:        int64(len(data)),
		Data:        data,
		CreatedAt:   e.now().UTC(),
	})
}

func isWithinAnyRoot(target string, roots []string) bool {
	for _, root := range roots {
		rel, err := filepath.Rel(root, target)
		if err != nil {
			continue
		}
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)) {
			return true
		}
	}
	return false
}

func (e *Engine) touchSenderFootprint(ctx context.Context, swarmID, sender, channel string, seq int64, now time.Time) {
	// 仅在调用方已注册为群成员时轻量刷新其游标与通道轨迹。
	a, found, err := e.lookupCallerAgent(ctx, swarmID, sender)
	if err != nil || !found {
		return
	}
	t := now.UTC()
	if a.Footprint == nil {
		a.Footprint = &core.ContextFootprint{Badge: core.HealthBadgeFresh}
	}
	if channel != "" {
		a.Footprint.ActiveChannels = dedupeStrings(append(a.Footprint.ActiveChannels, channel))
	}
	a.Footprint.LastProgressAt = &t
	if seq > a.LastSeq {
		a.LastSeq = seq
	}
	a.UpdatedAt = t
	_ = e.store.SaveAgent(ctx, a)
}

type readArgs struct {
	Since   int64   `json:"since,omitempty"`
	Seqs    []int64 `json:"seqs,omitempty"`
	Tail    int     `json:"tail,omitempty"`
	Channel string  `json:"channel,omitempty"`
	Limit   int     `json:"limit,omitempty"`
}

func (e *Engine) handleRead(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args readArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.Since < 0 || args.Tail < 0 || args.Limit < 0 {
		return nil, fmt.Errorf("%w: since/tail/limit 不能为负数", core.ErrInvalidArgument)
	}
	if len(args.Seqs) > 0 && args.Tail > 0 {
		return nil, fmt.Errorf("%w: seqs 与 tail 互斥", core.ErrInvalidArgument)
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}

	limit := args.Limit
	if limit == 0 && len(args.Seqs) == 0 && args.Tail == 0 {
		limit = 20
	}

	res, err := e.store.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID: swarm.ID,
		Channel: strings.TrimSpace(args.Channel),
		Since:   args.Since,
		Seqs:    args.Seqs,
		Tail:    args.Tail,
		Limit:   limit,
	})
	if err != nil {
		return nil, err
	}
	msgs := res.Messages
	if msgs == nil {
		msgs = []core.Message{}
	}
	var seenSeq int64
	for _, m := range msgs {
		if m.Seq > seenSeq {
			seenSeq = m.Seq
		}
	}
	if len(args.Seqs) == 0 && strings.TrimSpace(args.Channel) == "" && !res.Truncated && res.Head > seenSeq {
		seenSeq = res.Head
	}
	if seenSeq > 0 {
		e.advanceMemberCursor(swarm.ID, call.AgentName, seenSeq)
	}
	return map[string]any{
		"messages":  msgs,
		"head":      res.Head,
		"truncated": res.Truncated,
	}, nil
}

type waitArgs struct {
	Since        int64  `json:"since,omitempty"`
	MentionsOnly *bool  `json:"mentions_only,omitempty"`
	Channel      string `json:"channel,omitempty"`
	TimeoutSec   *int   `json:"timeout_sec,omitempty"`
}

func (e *Engine) handleWait(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args waitArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.Since < 0 {
		return nil, fmt.Errorf("%w: wait.since 不能为负数 (%d)", core.ErrInvalidArgument, args.Since)
	}
	waitTimeout := e.waitTimeout
	isAntigravity := strings.EqualFold(strings.TrimSpace(call.ClientHarness), "antigravity")
	if args.TimeoutSec != nil {
		if *args.TimeoutSec < MinWaitTimeoutSec || *args.TimeoutSec > MaxWaitTimeoutSec {
			return nil, fmt.Errorf("%w: wait.timeout_sec 必须在 %d..%d 之间 (%d)", core.ErrInvalidArgument, MinWaitTimeoutSec, MaxWaitTimeoutSec, *args.TimeoutSec)
		}
		sec := *args.TimeoutSec
		if isAntigravity && sec > AntigravityMaxWaitTimeoutSec {
			sec = AntigravityMaxWaitTimeoutSec
		}
		waitTimeout = time.Duration(sec) * time.Second
	} else if isAntigravity && waitTimeout > AntigravityDefaultWaitTimeout {
		waitTimeout = AntigravityDefaultWaitTimeout
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}

	mentionsOnly := true
	if args.MentionsOnly != nil {
		mentionsOnly = *args.MentionsOnly
	}

	waitCtx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()

	e.incWaitCount(swarm.ID, call.AgentName)
	defer e.decWaitCount(swarm.ID, call.AgentName)

	events, err := e.bus.Wait(waitCtx, core.WaitFilter{
		SwarmID:      swarm.ID,
		MemberName:   call.AgentName,
		Channel:      strings.TrimSpace(args.Channel),
		Since:        args.Since,
		MentionsOnly: mentionsOnly,
	})
	if err != nil {
		// 心跳超时返回 status:"quiet" + 权威 head + 紧凑非退出同伴客观摘要，绝不报错。
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			head, headErr := e.store.HeadSeq(ctx, swarm.ID)
			if headErr != nil {
				return nil, headErr
			}
			active := e.buildWaitActivePeers(ctx, swarm.ID, call.AgentName)
			return map[string]any{
				"status":   "quiet",
				"head":     head,
				"messages": []core.Message{},
				"active":   active,
			}, nil
		}
		return nil, err
	}

	msgs := make([]core.Message, 0, len(events))
	var maxSeq int64
	for _, ev := range events {
		if ev.Seq > maxSeq {
			maxSeq = ev.Seq
		}
		if ev.Message != nil {
			msgs = append(msgs, *ev.Message)
		}
	}
	head, err := e.store.HeadSeq(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	if maxSeq > head {
		head = maxSeq
	}
	if maxSeq > 0 {
		e.advanceMemberCursor(swarm.ID, call.AgentName, maxSeq)
	}
	return map[string]any{
		"status":   "events",
		"head":     head,
		"messages": msgs,
	}, nil
}

type waitActivePeer struct {
	Name            string          `json:"name"`
	State           core.AgentState `json:"state"`
	Turns           int             `json:"turns"`
	Errors          int             `json:"errors"`
	LastProgressSec int64           `json:"last_progress_sec"`
}

// buildWaitActivePeers 返回非退出同伴的紧凑客观状态摘要（排除调用方自身与 stopped/killed），
// 附带在 wait quiet 心跳回包中以省去纯盲询。
func (e *Engine) buildWaitActivePeers(ctx context.Context, swarmID, selfName string) []waitActivePeer {
	agents, err := e.store.ListAgents(ctx, swarmID)
	if err != nil || len(agents) == 0 {
		return []waitActivePeer{}
	}
	now := e.now().UTC()
	out := make([]waitActivePeer, 0, len(agents))
	for _, a := range agents {
		if strings.EqualFold(a.Name, selfName) {
			continue
		}
		if a.State == core.AgentStateStopped || a.State == core.AgentStateKilled {
			continue
		}
		turns := 0
		errStreak := 0
		var refTime time.Time
		if a.Footprint != nil {
			turns = a.Footprint.AgeTurns
			errStreak = a.Footprint.ErrorStreak
			if a.Footprint.LastProgressAt != nil && !a.Footprint.LastProgressAt.IsZero() {
				refTime = a.Footprint.LastProgressAt.UTC()
			}
		}
		if refTime.IsZero() {
			if !a.UpdatedAt.IsZero() {
				refTime = a.UpdatedAt.UTC()
			} else if !a.CreatedAt.IsZero() {
				refTime = a.CreatedAt.UTC()
			}
		}
		var lastProgressSec int64
		if !refTime.IsZero() {
			if sec := int64(now.Sub(refTime).Seconds()); sec > 0 {
				lastProgressSec = sec
			}
		}
		out = append(out, waitActivePeer{
			Name:            a.Name,
			State:           a.State,
			Turns:           turns,
			Errors:          errStreak,
			LastProgressSec: lastProgressSec,
		})
	}
	slices.SortFunc(out, func(a, b waitActivePeer) int {
		if a.Name == "coordinator" && b.Name != "coordinator" {
			return -1
		}
		if b.Name == "coordinator" && a.Name != "coordinator" {
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

type recallArgs struct {
	URI   string `json:"uri,omitempty"`
	Query string `json:"query,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

func (e *Engine) handleRecall(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args recallArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	uri := strings.TrimSpace(args.URI)
	query := strings.TrimSpace(args.Query)
	if uri == "" && query == "" {
		return nil, fmt.Errorf("%w: recall 必须指定 uri 或 query", core.ErrInvalidArgument)
	}

	if uri != "" {
		return e.recallByURI(ctx, call, uri, args.Limit)
	}
	return e.recallByQuery(ctx, call, query, args.Limit)
}

func (e *Engine) recallByURI(ctx context.Context, call CallContext, uri string, limit int) (any, error) {
	switch {
	case strings.HasPrefix(uri, "guide://"):
		content, ok := skills.Get(uri)
		if !ok {
			return nil, fmt.Errorf("%w: 未知按需指南 %q", core.ErrNotFound, uri)
		}
		return map[string]any{
			"kind":    "guide",
			"uri":     uri,
			"content": content,
		}, nil

	case strings.HasPrefix(uri, "artifact://"):
		if _, err := core.ParseArtifactURI(uri); err != nil {
			return nil, err
		}
		art, err := e.store.GetArtifact(ctx, uri)
		if err != nil {
			return nil, err
		}
		encoding := "utf-8"
		content := string(art.Data)
		if !utf8.Valid(art.Data) {
			encoding = "base64"
			content = base64.StdEncoding.EncodeToString(art.Data)
		}
		return map[string]any{
			"kind":         "artifact",
			"uri":          art.URI,
			"sha256":       art.SHA256,
			"content_type": art.ContentType,
			"filename":     art.Filename,
			"size":         art.Size,
			"encoding":     encoding,
			"content":      content,
		}, nil

	case strings.HasPrefix(uri, "msg://"):
		swarm, err := e.requireSwarm(ctx, call.SwarmID)
		if err != nil {
			return nil, err
		}
		seqStr := strings.TrimSpace(strings.TrimPrefix(uri, "msg://"))
		seq, err := strconv.ParseInt(seqStr, 10, 64)
		if err != nil || seq <= 0 {
			return nil, fmt.Errorf("%w: 非法消息 URI %q", core.ErrInvalidArgument, uri)
		}
		res, err := e.store.ReadMessages(ctx, core.ReadMessagesQuery{
			SwarmID: swarm.ID,
			Seqs:    []int64{seq},
		})
		if err != nil {
			return nil, err
		}
		if len(res.Messages) == 0 {
			return nil, fmt.Errorf("%w: 消息 %s 不存在", core.ErrNotFound, uri)
		}
		return map[string]any{
			"kind":    "message",
			"uri":     uri,
			"message": res.Messages[0],
			"head":    res.Head,
		}, nil

	case strings.HasPrefix(uri, "mem://"):
		id := strings.TrimSpace(strings.TrimPrefix(uri, "mem://"))
		if id == "" {
			return nil, fmt.Errorf("%w: 非法记忆 URI %q", core.ErrInvalidArgument, uri)
		}
		entry, err := e.store.GetMemory(ctx, id)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"kind":   "memory",
			"uri":    core.MemoryURI(entry.ID),
			"memory": entry,
		}, nil

	case strings.HasPrefix(uri, "room://"):
		if limit < 0 {
			return nil, fmt.Errorf("%w: recall.limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
		}
		roomID, seq, hasSeq, err := parseCollabRecallURI(uri, "room://")
		if err != nil {
			return nil, err
		}
		room, err := e.store.GetRoom(ctx, roomID)
		if err != nil {
			return nil, err
		}
		if limit == 0 {
			limit = 50
		}
		var since uint64
		if hasSeq && seq > 0 {
			since = seq - 1
		}
		msgs, head, err := e.store.ListRoomMessages(ctx, room.ID, since, limit)
		if err != nil {
			return nil, err
		}
		if msgs == nil {
			msgs = []core.RoomMessage{}
		}
		resp := map[string]any{
			"kind":     "room",
			"uri":      uri,
			"room":     room,
			"messages": msgs,
			"head":     head,
		}
		if room.DebateID != "" {
			if deb, dErr := e.store.GetDebate(ctx, room.DebateID); dErr == nil {
				resp["debate"] = deb
			}
		}
		return resp, nil

	case strings.HasPrefix(uri, "forum://"):
		if limit < 0 {
			return nil, fmt.Errorf("%w: recall.limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
		}
		threadID, seq, hasSeq, err := parseCollabRecallURI(uri, "forum://")
		if err != nil {
			return nil, err
		}
		thread, err := e.store.GetForumThread(ctx, threadID)
		if err != nil {
			return nil, err
		}
		if limit == 0 {
			limit = 50
		}
		var since uint64
		if hasSeq && seq > 0 {
			since = seq - 1
		}
		replies, head, err := e.store.ListForumReplies(ctx, thread.ID, since, limit)
		if err != nil {
			return nil, err
		}
		if replies == nil {
			replies = []core.ForumReply{}
		}
		return map[string]any{
			"kind":    "forum",
			"uri":     uri,
			"thread":  thread,
			"replies": replies,
			"head":    head,
		}, nil

	default:
		return nil, fmt.Errorf("%w: 不支持的 recall URI 协议 %q", core.ErrInvalidArgument, uri)
	}
}

func parseCollabRecallURI(uri, prefix string) (id string, seq uint64, hasSeq bool, err error) {
	rest := strings.TrimSpace(strings.TrimPrefix(uri, prefix))
	rawID, rawSeq, found := strings.Cut(rest, "#")
	id = strings.TrimSpace(rawID)
	if id == "" {
		return "", 0, false, fmt.Errorf("%w: 非法协作 URI %q", core.ErrInvalidArgument, uri)
	}
	if !found {
		return id, 0, false, nil
	}
	parsed, pErr := strconv.ParseUint(strings.TrimSpace(rawSeq), 10, 64)
	if pErr != nil || parsed == 0 {
		return "", 0, false, fmt.Errorf("%w: 非法协作 URI 序号 %q", core.ErrInvalidArgument, uri)
	}
	return id, parsed, true, nil
}

func (e *Engine) recallByQuery(ctx context.Context, call CallContext, query string, limit int) (any, error) {
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: recall.limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
	}
	if limit == 0 {
		limit = 10
	}
	projectID := ProjectIDForWorkDir(swarm.WorkDir)
	entries, err := e.store.SearchMemory(ctx, projectID, query, limit)
	if err != nil {
		return nil, err
	}
	if entries == nil {
		entries = []core.MemoryEntry{}
	}
	return map[string]any{
		"kind":       "memory_search",
		"project_id": projectID,
		"query":      query,
		"entries":    entries,
	}, nil
}

type verdictArgs struct {
	Decision         core.ArbiterDecision `json:"decision"`
	Reason           string               `json:"reason"`
	ReplaceBase      core.ReplaceBase     `json:"replace_base,omitempty"`
	NudgeText        string               `json:"nudge_text,omitempty"`
	GroundTruthBrief string               `json:"ground_truth_brief,omitempty"`
	HumanQuestion    string               `json:"human_question,omitempty"`
}

func (e *Engine) handleVerdict(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	if call.Role != RoleArbiter {
		return nil, fmt.Errorf("%w: 仅 Fresh Arbiter 端点可提交 verdict", core.ErrUnauthorized)
	}
	var args verdictArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}

	verdict := core.ArbiterVerdict{
		Decision:         args.Decision,
		Reason:           strings.TrimSpace(args.Reason),
		ReplaceBase:      args.ReplaceBase,
		NudgeText:        strings.TrimSpace(args.NudgeText),
		GroundTruthBrief: strings.TrimSpace(args.GroundTruthBrief),
		HumanQuestion:    strings.TrimSpace(args.HumanQuestion),
		IssuedAt:         e.now().UTC(),
	}
	if verdict.Decision == core.ArbiterDecisionReplaceWithGroundTruth && verdict.ReplaceBase == "" {
		verdict.ReplaceBase = core.ReplaceBaseSnapshot
	}
	if err := verdict.Validate(); err != nil {
		return nil, err
	}

	if e.verdictHandler != nil {
		if err := e.verdictHandler(ctx, call, verdict); err != nil {
			return nil, err
		}
	}

	return map[string]any{
		"accepted":     true,
		"decision":     verdict.Decision,
		"reason":       verdict.Reason,
		"replace_base": verdict.ReplaceBase,
	}, nil
}
