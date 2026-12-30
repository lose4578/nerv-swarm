package api

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// StartBlindRoomRequest 描述通过 REST API 创建并异步触发盲评会议室的输入参数。
type StartBlindRoomRequest struct {
	SwarmID      string
	OwnerID      string
	CreatedBy    string
	AuthorType   core.AuthorType
	Topic        string
	Participants []string
	Rounds       int
	ContextRefs  []string
}

// MentionNotice 描述会议室发言或论坛回帖触发的轻量异步主板指针通知载荷（零阻塞，不打断运行中任务）。
type MentionNotice struct {
	SwarmID    string
	Sender     string
	ActorID    string
	OwnerID    string
	PointerURI string
	Snippet    string
	Mentions   []string
	CreatedAt  time.Time
}

// ListRoomsResponse 描述 GET /v1/rooms 响应结构。
type ListRoomsResponse struct {
	Rooms []core.Room `json:"rooms"`
}

// RoomResponse 描述 POST /v1/rooms 与 POST /v1/rooms/{id}/close 响应结构。
type RoomResponse struct {
	Room core.Room `json:"room"`
}

// RoomDetailResponse 描述 GET /v1/rooms/{id} 响应结构。
type RoomDetailResponse struct {
	Room     core.Room          `json:"room"`
	Messages []core.RoomMessage `json:"messages"`
	Head     uint64             `json:"head"`
	Debate   *core.Debate       `json:"debate,omitempty"`
}

// CreateRoomRequest 描述 POST /v1/rooms 请求体。
type CreateRoomRequest struct {
	SwarmID      string          `json:"swarm_id"`
	Topic        string          `json:"topic"`
	Mode         core.RoomMode   `json:"mode,omitempty"`
	Author       string          `json:"author,omitempty"`
	AuthorType   core.AuthorType `json:"author_type,omitempty"`
	Participants []string        `json:"participants,omitempty"`
	Rounds       int             `json:"rounds,omitempty"`
	ContextRefs  []string        `json:"context_refs,omitempty"`
	Refs         []string        `json:"refs,omitempty"`
}

// PostRoomMessageRequest 描述 POST /v1/rooms/{id}/messages 请求体。
type PostRoomMessageRequest struct {
	Text       string          `json:"text"`
	Author     string          `json:"author,omitempty"`
	AuthorType core.AuthorType `json:"author_type,omitempty"`
	ReplyToSeq uint64          `json:"reply_to_seq,omitempty"`
	Refs       []string        `json:"refs,omitempty"`
}

// PostRoomMessageResponse 描述 POST /v1/rooms/{id}/messages 响应体。
type PostRoomMessageResponse struct {
	Message core.RoomMessage `json:"message"`
	Head    uint64           `json:"head"`
}

// CloseRoomRequest 描述 POST /v1/rooms/{id}/close 可选请求体。
type CloseRoomRequest struct {
	Summary string `json:"summary,omitempty"`
}

// ListForumThreadsResponse 描述 GET /v1/forum/threads 响应结构。
type ListForumThreadsResponse struct {
	ProjectID string             `json:"project_id"`
	Threads   []core.ForumThread `json:"threads"`
}

// ForumThreadResponse 描述 POST /v1/forum/threads 与 PATCH /v1/forum/threads/{id} 响应结构。
type ForumThreadResponse struct {
	Thread core.ForumThread `json:"thread"`
}

// ForumThreadDetailResponse 描述 GET /v1/forum/threads/{id} 响应结构。
type ForumThreadDetailResponse struct {
	Thread  core.ForumThread  `json:"thread"`
	Replies []core.ForumReply `json:"replies"`
	Head    uint64            `json:"head"`
}

// CreateForumThreadRequest 描述 POST /v1/forum/threads 请求体。
type CreateForumThreadRequest struct {
	ProjectID  string          `json:"project_id,omitempty"`
	SwarmID    string          `json:"swarm_id,omitempty"`
	Category   string          `json:"category,omitempty"`
	Title      string          `json:"title"`
	Body       string          `json:"body"`
	Author     string          `json:"author,omitempty"`
	AuthorType core.AuthorType `json:"author_type,omitempty"`
	Tags       []string        `json:"tags,omitempty"`
	Refs       []string        `json:"refs,omitempty"`
}

// PostForumReplyRequest 描述 POST /v1/forum/threads/{id}/replies 请求体。
type PostForumReplyRequest struct {
	Text       string          `json:"text"`
	Author     string          `json:"author,omitempty"`
	AuthorType core.AuthorType `json:"author_type,omitempty"`
	Refs       []string        `json:"refs,omitempty"`
}

// PostForumReplyResponse 描述 POST /v1/forum/threads/{id}/replies 响应体。
type PostForumReplyResponse struct {
	Reply core.ForumReply `json:"reply"`
	Head  uint64          `json:"head"`
}

// UpdateForumThreadRequest 描述 PATCH /v1/forum/threads/{id} 请求体。
type UpdateForumThreadRequest struct {
	Status core.ForumThreadStatus `json:"status"`
}

func (s *Server) registerCollabRoutes(mux *http.ServeMux) {
	constResource := func(res string) func(*http.Request) string {
		return func(*http.Request) string { return res }
	}
	roomResource := func(r *http.Request) string {
		return "room:" + strings.TrimSpace(r.PathValue("id"))
	}
	roomsListResource := func(r *http.Request) string {
		if sid := strings.TrimSpace(r.URL.Query().Get("swarm_id")); sid != "" {
			return "swarm:" + sid + ":rooms"
		}
		return "rooms"
	}
	swarmIDFromQuery := func(r *http.Request) string {
		return strings.TrimSpace(r.URL.Query().Get("swarm_id"))
	}
	forumListResource := func(r *http.Request) string {
		pid := strings.TrimSpace(r.URL.Query().Get("project_id"))
		if pid == "" {
			pid = s.defaultProjectID
		}
		if pid == "" {
			return "forum"
		}
		return "forum:" + pid
	}
	forumThreadResource := func(r *http.Request) string {
		return "forum_thread:" + strings.TrimSpace(r.PathValue("id"))
	}

	mux.Handle("GET /v1/rooms",
		s.authMW.WrapFunc(ActionRoomsList, roomsListResource, swarmIDFromQuery, s.handleListRooms))
	mux.Handle("POST /v1/rooms",
		s.authMW.WrapFunc(ActionRoomsCreate, constResource("rooms"), nil, s.handleCreateRoom))
	mux.Handle("GET /v1/rooms/{id}",
		s.authMW.WrapFunc(ActionRoomsRead, roomResource, nil, s.handleGetRoom))
	mux.Handle("POST /v1/rooms/{id}/messages",
		s.authMW.WrapFunc(ActionRoomsPost, roomResource, nil, s.handlePostRoomMessage))
	mux.Handle("POST /v1/rooms/{id}/close",
		s.authMW.WrapFunc(ActionRoomsClose, roomResource, nil, s.handleCloseRoom))

	mux.Handle("GET /v1/forum/threads",
		s.authMW.WrapFunc(ActionForumList, forumListResource, nil, s.handleListForumThreads))
	mux.Handle("POST /v1/forum/threads",
		s.authMW.WrapFunc(ActionForumCreate, constResource("forum"), nil, s.handleCreateForumThread))
	mux.Handle("GET /v1/forum/threads/{id}",
		s.authMW.WrapFunc(ActionForumRead, forumThreadResource, nil, s.handleGetForumThread))
	mux.Handle("POST /v1/forum/threads/{id}/replies",
		s.authMW.WrapFunc(ActionForumReply, forumThreadResource, nil, s.handlePostForumReply))
	mux.Handle("PATCH /v1/forum/threads/{id}",
		s.authMW.WrapFunc(ActionForumUpdate, forumThreadResource, nil, s.handlePatchForumThread))
}

func (s *Server) handleListRooms(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	swarmID := strings.TrimSpace(r.URL.Query().Get("swarm_id"))
	rooms, err := s.store.ListRooms(ctx, swarmID)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取会议室列表失败: %w", err))
		return
	}
	if rooms == nil {
		rooms = []core.Room{}
	}
	writeJSON(w, http.StatusOK, ListRoomsResponse{Rooms: rooms})
}

func (s *Server) handleCreateRoom(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)

	var req CreateRoomRequest
	if err := s.decodeJSONBody(r, &req, false); err != nil {
		writeBodyDecodeError(w, err)
		return
	}

	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "room.swarm_id 不能为空")
		return
	}
	topic := strings.TrimSpace(req.Topic)
	if topic == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "room.topic 不能为空")
		return
	}
	mode := core.RoomMode(strings.ToLower(strings.TrimSpace(string(req.Mode))))
	if mode == "" {
		mode = core.RoomModeOpen
	}
	if !mode.Valid() {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 room.mode %q（仅支持 open|blind）", req.Mode))
		return
	}
	author := strings.TrimSpace(req.Author)
	if author == "" {
		author = "human"
	}
	authorType := core.AuthorType(strings.ToLower(strings.TrimSpace(string(req.AuthorType))))
	if authorType == "" {
		authorType = core.AuthorTypeHuman
	}
	if !authorType.Valid() {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 author_type %q（仅支持 human|agent）", req.AuthorType))
		return
	}
	if mode == core.RoomModeBlind && req.Rounds != 0 && req.Rounds != 1 && req.Rounds != 2 {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("盲评 rounds 仅支持 1 或 2，收到 %d", req.Rounds))
		return
	}

	if _, err := s.store.GetSwarm(ctx, swarmID); err != nil {
		writeAPIError(w, err)
		return
	}

	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}

	if mode == core.RoomModeBlind && s.startBlindRoom != nil {
		room, err := s.startBlindRoom(ctx, StartBlindRoomRequest{
			SwarmID:      swarmID,
			OwnerID:      ownerID,
			CreatedBy:    author,
			AuthorType:   authorType,
			Topic:        topic,
			Participants: req.Participants,
			Rounds:       req.Rounds,
			ContextRefs:  dedupeStrings(append(req.ContextRefs, req.Refs...)),
		})
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, RoomResponse{Room: room})
		return
	}

	roomID, err := newRandomID("room")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	now := s.now().UTC()
	room := core.Room{
		ID:         roomID,
		SwarmID:    swarmID,
		OwnerID:    ownerID,
		Topic:      topic,
		Mode:       mode,
		Status:     core.RoomStatusOpen,
		CreatedBy:  author,
		AuthorType: authorType,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	if err := s.store.SaveRoom(ctx, room); err != nil {
		writeAPIError(w, fmt.Errorf("保存会议室失败: %w", err))
		return
	}

	busRoom := room
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     swarmID,
		Sender:      author,
		Room:        &busRoom,
		PublishedAt: now,
	})
	writeJSON(w, http.StatusCreated, RoomResponse{Room: room})
}

func (s *Server) handleGetRoom(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	roomID := strings.TrimSpace(r.PathValue("id"))
	if roomID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "room id 不能为空")
		return
	}

	q := r.URL.Query()
	since, err := parseNonNegUint64Query(q.Get("since"), "since")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	limit, err := parseNonNegIntQuery(q.Get("limit"), "limit")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	room, err := s.store.GetRoom(ctx, roomID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	msgs, head, err := s.store.ListRoomMessages(ctx, room.ID, since, limit)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取会议室消息失败: %w", err))
		return
	}
	if msgs == nil {
		msgs = []core.RoomMessage{}
	}

	resp := RoomDetailResponse{
		Room:     room,
		Messages: msgs,
		Head:     head,
	}
	if room.DebateID != "" {
		if deb, dErr := s.store.GetDebate(ctx, room.DebateID); dErr == nil {
			resp.Debate = &deb
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handlePostRoomMessage(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)
	roomID := strings.TrimSpace(r.PathValue("id"))
	if roomID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "room id 不能为空")
		return
	}

	var req PostRoomMessageRequest
	if err := s.decodeJSONBody(r, &req, false); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "message.text 不能为空")
		return
	}

	author := strings.TrimSpace(req.Author)
	if author == "" {
		author = "human"
	}
	authorType := core.AuthorType(strings.ToLower(strings.TrimSpace(string(req.AuthorType))))
	if authorType == "" {
		authorType = core.AuthorTypeHuman
	}
	if !authorType.Valid() {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 author_type %q（仅支持 human|agent）", req.AuthorType))
		return
	}

	room, err := s.store.GetRoom(ctx, roomID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if room.Status == core.RoomStatusClosed {
		writeError(w, http.StatusConflict, "room_closed", "目标会议室已关闭，无法继续发言")
		return
	}

	now := s.now().UTC()
	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	actorID := strings.TrimSpace(actor.ID)
	if actorID == "" {
		actorID = author
	}

	// Spill 裁剪前从完整原文提取非否定语境 @mentions。
	mentions := core.ExtractMentions(req.Text)
	body, artifactURI, err := s.spillCollabText(ctx, room.SwarmID, ownerID, "room-message-spill.txt", req.Text, now)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	msgID, err := newRandomID("rmsg")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	saved, err := s.store.AppendRoomMessage(ctx, core.RoomMessage{
		ID:          msgID,
		RoomID:      room.ID,
		SwarmID:     room.SwarmID,
		Author:      author,
		AuthorType:  authorType,
		Body:        body,
		ArtifactURI: artifactURI,
		Refs:        dedupeStrings(req.Refs),
		Mentions:    mentions,
		ReplyToSeq:  req.ReplyToSeq,
		CreatedAt:   now,
	})
	if err != nil {
		writeAPIError(w, fmt.Errorf("写入会议室发言失败: %w", err))
		return
	}

	updatedRoom, getErr := s.store.GetRoom(ctx, room.ID)
	if getErr != nil {
		updatedRoom = room
		updatedRoom.MessageCount++
		updatedRoom.UpdatedAt = now
	}
	busRoom := updatedRoom
	busMsg := saved
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     room.SwarmID,
		Sender:      saved.Author,
		Mentions:    slices.Clone(saved.Mentions),
		Room:        &busRoom,
		RoomMessage: &busMsg,
		PublishedAt: now,
	})

	// 100% 异步无阻塞：正文含非否定 @name 时向主板发轻量指针 room://<id>#<seq>，不阻塞运行中任务。
	if room.SwarmID != "" && len(saved.Mentions) > 0 {
		pointerURI := fmt.Sprintf("room://%s#%d", room.ID, saved.Seq)
		s.dispatchMentionNotice(ctx, MentionNotice{
			SwarmID:    room.SwarmID,
			Sender:     saved.Author,
			ActorID:    actorID,
			OwnerID:    ownerID,
			PointerURI: pointerURI,
			Snippet:    fmt.Sprintf("[room:%s #%d] %s", room.ID, saved.Seq, firstLineSnippet(req.Text, 120)),
			Mentions:   saved.Mentions,
			CreatedAt:  now,
		})
	}

	writeJSON(w, http.StatusCreated, PostRoomMessageResponse{
		Message: saved,
		Head:    saved.Seq,
	})
}

func (s *Server) handleCloseRoom(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)
	roomID := strings.TrimSpace(r.PathValue("id"))
	if roomID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "room id 不能为空")
		return
	}

	var req CloseRoomRequest
	if err := s.decodeJSONBody(r, &req, true); err != nil {
		writeBodyDecodeError(w, err)
		return
	}

	room, err := s.store.GetRoom(ctx, roomID)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	now := s.now().UTC()
	room.Status = core.RoomStatusClosed
	if summary := strings.TrimSpace(req.Summary); summary != "" {
		room.Summary = summary
	}
	room.UpdatedAt = now
	if room.ClosedAt == nil {
		closedAt := now
		room.ClosedAt = &closedAt
	}
	if err := s.store.SaveRoom(ctx, room); err != nil {
		writeAPIError(w, fmt.Errorf("关闭会议室失败: %w", err))
		return
	}

	busRoom := room
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventRoom,
		SwarmID:     room.SwarmID,
		Sender:      resolveHumanSenderName(actor),
		Room:        &busRoom,
		PublishedAt: now,
	})
	writeJSON(w, http.StatusOK, RoomResponse{Room: room})
}

func (s *Server) handleListForumThreads(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := r.URL.Query()

	projectID := strings.TrimSpace(q.Get("project_id"))
	if projectID == "" {
		projectID = s.defaultProjectID
	}
	queryText := strings.TrimSpace(q.Get("q"))
	category := strings.TrimSpace(q.Get("category"))
	if category != "" {
		normCat, err := core.NormalizeForumCategory(category)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		category = normCat
	}
	status := strings.ToLower(strings.TrimSpace(q.Get("status")))
	if status != "" && !core.ForumThreadStatus(status).Valid() {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 forum status %q（仅支持 open|pinned|resolved）", status))
		return
	}
	limit, err := parseNonNegIntQuery(q.Get("limit"), "limit")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	var threads []core.ForumThread
	if queryText != "" {
		searchLimit := limit
		if category != "" || status != "" {
			searchLimit = 0
		}
		threads, err = s.store.SearchForumThreads(ctx, projectID, queryText, searchLimit)
		if err != nil {
			writeAPIError(w, fmt.Errorf("检索论坛主题失败: %w", err))
			return
		}
		if category != "" || status != "" {
			filtered := make([]core.ForumThread, 0, len(threads))
			for _, th := range threads {
				if category != "" && th.Category != category {
					continue
				}
				if status != "" && string(th.Status) != status {
					continue
				}
				filtered = append(filtered, th)
				if limit > 0 && len(filtered) >= limit {
					break
				}
			}
			threads = filtered
		}
	} else {
		threads, err = s.store.ListForumThreads(ctx, projectID, category, status, limit)
		if err != nil {
			writeAPIError(w, fmt.Errorf("读取论坛主题列表失败: %w", err))
			return
		}
	}

	if threads == nil {
		threads = []core.ForumThread{}
	}
	writeJSON(w, http.StatusOK, ListForumThreadsResponse{
		ProjectID: projectID,
		Threads:   threads,
	})
}

func (s *Server) handleCreateForumThread(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)

	var req CreateForumThreadRequest
	if err := s.decodeJSONBody(r, &req, false); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "thread.title 不能为空")
		return
	}
	if strings.TrimSpace(req.Body) == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "thread.body 不能为空")
		return
	}
	category, err := core.NormalizeForumCategory(req.Category)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	author := strings.TrimSpace(req.Author)
	if author == "" {
		author = "human"
	}
	authorType := core.AuthorType(strings.ToLower(strings.TrimSpace(string(req.AuthorType))))
	if authorType == "" {
		authorType = core.AuthorTypeHuman
	}
	if !authorType.Valid() {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 author_type %q（仅支持 human|agent）", req.AuthorType))
		return
	}

	swarmID := strings.TrimSpace(req.SwarmID)
	projectID := strings.TrimSpace(req.ProjectID)
	if projectID == "" {
		projectID = s.defaultProjectID
	}
	if projectID == "" && swarmID != "" {
		if sw, swErr := s.store.GetSwarm(ctx, swarmID); swErr == nil && strings.TrimSpace(sw.WorkDir) != "" {
			projectID = projectIDForWorkDir(sw.WorkDir)
		}
	}
	if projectID == "" {
		projectID = core.GlobalForumProjectID
	}

	now := s.now().UTC()
	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	body, artifactURI, err := s.spillCollabText(ctx, swarmID, ownerID, "forum-thread-spill.txt", req.Body, now)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	threadID, err := newRandomID("fth")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	thread := core.ForumThread{
		ID:          threadID,
		ProjectID:   projectID,
		SwarmID:     swarmID,
		OwnerID:     ownerID,
		Category:    category,
		Title:       title,
		Body:        body,
		ArtifactURI: artifactURI,
		Author:      author,
		AuthorType:  authorType,
		Status:      core.ForumStatusOpen,
		Tags:        dedupeStrings(req.Tags),
		Refs:        dedupeStrings(req.Refs),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := s.store.SaveForumThread(ctx, thread); err != nil {
		writeAPIError(w, fmt.Errorf("保存论坛主题帖失败: %w", err))
		return
	}

	busThread := thread
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventForum,
		SwarmID:     thread.SwarmID,
		Sender:      thread.Author,
		ForumThread: &busThread,
		PublishedAt: now,
	})
	writeJSON(w, http.StatusCreated, ForumThreadResponse{Thread: thread})
}

func (s *Server) handleGetForumThread(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	threadID := strings.TrimSpace(r.PathValue("id"))
	if threadID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "thread id 不能为空")
		return
	}

	q := r.URL.Query()
	since, err := parseNonNegUint64Query(q.Get("since"), "since")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	limit, err := parseNonNegIntQuery(q.Get("limit"), "limit")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	thread, err := s.store.GetForumThread(ctx, threadID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	replies, head, err := s.store.ListForumReplies(ctx, thread.ID, since, limit)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取论坛回复失败: %w", err))
		return
	}
	if replies == nil {
		replies = []core.ForumReply{}
	}
	writeJSON(w, http.StatusOK, ForumThreadDetailResponse{
		Thread:  thread,
		Replies: replies,
		Head:    head,
	})
}

func (s *Server) handlePostForumReply(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)
	threadID := strings.TrimSpace(r.PathValue("id"))
	if threadID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "thread id 不能为空")
		return
	}

	var req PostForumReplyRequest
	if err := s.decodeJSONBody(r, &req, false); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "reply.text 不能为空")
		return
	}
	author := strings.TrimSpace(req.Author)
	if author == "" {
		author = "human"
	}
	authorType := core.AuthorType(strings.ToLower(strings.TrimSpace(string(req.AuthorType))))
	if authorType == "" {
		authorType = core.AuthorTypeHuman
	}
	if !authorType.Valid() {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 author_type %q（仅支持 human|agent）", req.AuthorType))
		return
	}

	thread, err := s.store.GetForumThread(ctx, threadID)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	now := s.now().UTC()
	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	actorID := strings.TrimSpace(actor.ID)
	if actorID == "" {
		actorID = author
	}

	// Spill 裁剪前从完整原文提取非否定语境 @mentions。
	mentions := core.ExtractMentions(req.Text)
	body, artifactURI, err := s.spillCollabText(ctx, thread.SwarmID, ownerID, "forum-reply-spill.txt", req.Text, now)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	replyID, err := newRandomID("freply")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	saved, err := s.store.AppendForumReply(ctx, core.ForumReply{
		ID:          replyID,
		ThreadID:    thread.ID,
		Author:      author,
		AuthorType:  authorType,
		Body:        body,
		ArtifactURI: artifactURI,
		Refs:        dedupeStrings(req.Refs),
		Mentions:    mentions,
		CreatedAt:   now,
	})
	if err != nil {
		writeAPIError(w, fmt.Errorf("写入论坛回复失败: %w", err))
		return
	}

	updatedThread, getErr := s.store.GetForumThread(ctx, thread.ID)
	if getErr != nil {
		updatedThread = thread
		updatedThread.ReplyCount++
		updatedThread.UpdatedAt = now
	}
	busThread := updatedThread
	busReply := saved
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventForum,
		SwarmID:     updatedThread.SwarmID,
		Sender:      saved.Author,
		Mentions:    slices.Clone(saved.Mentions),
		ForumThread: &busThread,
		ForumReply:  &busReply,
		PublishedAt: now,
	})

	// 100% 异步无阻塞：若帖子关联 SwarmID 且含非否定 @name，向主板发轻量指针 forum://<thread_id>#<seq>。
	if updatedThread.SwarmID != "" && len(saved.Mentions) > 0 {
		pointerURI := fmt.Sprintf("forum://%s#%d", thread.ID, saved.Seq)
		s.dispatchMentionNotice(ctx, MentionNotice{
			SwarmID:    updatedThread.SwarmID,
			Sender:     saved.Author,
			ActorID:    actorID,
			OwnerID:    ownerID,
			PointerURI: pointerURI,
			Snippet:    fmt.Sprintf("[forum:%s #%d] %s", thread.ID, saved.Seq, firstLineSnippet(req.Text, 120)),
			Mentions:   saved.Mentions,
			CreatedAt:  now,
		})
	}

	writeJSON(w, http.StatusCreated, PostForumReplyResponse{
		Reply: saved,
		Head:  saved.Seq,
	})
}

func (s *Server) handlePatchForumThread(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)
	threadID := strings.TrimSpace(r.PathValue("id"))
	if threadID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "thread id 不能为空")
		return
	}

	var req UpdateForumThreadRequest
	if err := s.decodeJSONBody(r, &req, false); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	status := core.ForumThreadStatus(strings.ToLower(strings.TrimSpace(string(req.Status))))
	if !status.Valid() {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 forum status %q（仅支持 open|pinned|resolved）", req.Status))
		return
	}

	thread, err := s.store.GetForumThread(ctx, threadID)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	now := s.now().UTC()
	thread.Status = status
	thread.UpdatedAt = now
	if err := s.store.SaveForumThread(ctx, thread); err != nil {
		writeAPIError(w, fmt.Errorf("更新论坛帖子状态失败: %w", err))
		return
	}

	busThread := thread
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventForum,
		SwarmID:     thread.SwarmID,
		Sender:      resolveHumanSenderName(actor),
		ForumThread: &busThread,
		PublishedAt: now,
	})
	writeJSON(w, http.StatusOK, ForumThreadResponse{Thread: thread})
}

func (s *Server) spillCollabText(ctx context.Context, swarmID, ownerID, filename, text string, now time.Time) (inlineText, artifactURI string, err error) {
	plan, err := core.PlanInlineOrSpill(text, core.SpillOptions{
		ThresholdBytes: s.spillThreshold,
	})
	if err != nil {
		return "", "", err
	}
	if !plan.Spilled {
		return plan.InlineText, "", nil
	}
	art, putErr := s.store.PutArtifact(ctx, core.Artifact{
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
		return "", "", fmt.Errorf("写入 Spill 对象柜失败: %w", putErr)
	}
	uri := art.URI
	if uri == "" {
		uri = plan.URI
	}
	return plan.InlineText, uri, nil
}

func (s *Server) dispatchMentionNotice(ctx context.Context, notice MentionNotice) {
	targets := filterSelfMentions(notice.Mentions, notice.Sender)
	if len(targets) == 0 || strings.TrimSpace(notice.SwarmID) == "" {
		return
	}
	notice.Mentions = targets
	if s.notifyMentions != nil {
		_ = s.notifyMentions(ctx, notice)
		return
	}
	s.defaultNotifyMentions(ctx, notice)
}

func (s *Server) defaultNotifyMentions(ctx context.Context, notice MentionNotice) {
	sw, err := s.store.GetSwarm(ctx, notice.SwarmID)
	if err != nil || sw.Status != core.SwarmStatusActive {
		return
	}
	ownerID := strings.TrimSpace(notice.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	actorID := strings.TrimSpace(notice.ActorID)
	if actorID == "" {
		actorID = notice.Sender
	}
	createdAt := notice.CreatedAt
	if createdAt.IsZero() {
		createdAt = s.now().UTC()
	}
	text := fmt.Sprintf("%s %s\n查看: %s", formatMentionPrefix(notice.Mentions), notice.Snippet, notice.PointerURI)
	saved, err := s.store.AppendMessage(ctx, core.Message{
		SwarmID:    notice.SwarmID,
		SenderName: notice.Sender,
		ActorID:    actorID,
		OwnerID:    ownerID,
		Mentions:   slices.Clone(notice.Mentions),
		Text:       text,
		Refs:       []string{notice.PointerURI},
		Links:      []string{notice.PointerURI},
		CreatedAt:  createdAt,
	})
	if err == nil {
		s.bus.Publish(core.NewMessageEvent(saved))
	}
}

func parseNonNegUint64Query(raw, name string) (uint64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: 参数 %s 必须为非负整数 (%q)", core.ErrInvalidArgument, name, raw)
	}
	return v, nil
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

func firstLineSnippet(s string, maxRunes int) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	line = strings.TrimSpace(line)
	runes := []rune(line)
	if len(runes) <= maxRunes {
		return line
	}
	return string(runes[:maxRunes]) + "..."
}
