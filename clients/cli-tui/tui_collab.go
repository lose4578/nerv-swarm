package clitui

import (
	"context"
	"fmt"
	"slices"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	detailDebounce     = 120 * time.Millisecond // 光标快速滑动时合并详情拉取
	detailRefreshEvery = 2 * time.Second        // 同一对象的详情自动刷新最短间隔
	detailRPCTimeout   = 5 * time.Second
	roomMessageLimit   = 100
	agentActivityLimit = 20
	forumSearchLimit   = 50
	blindRoundDeadline = 5 * time.Minute
)

// ---------- 选中对象的异步详情（Agent 活动 / 会议室消息） ----------

// agentActivity 是右栏展示用的单条 Agent 活动。
type agentActivity struct {
	kind    string
	title   string
	summary string
	status  string
	at      string
}

// detailLoader 保存当前选中对象的异步详情；gen 随对象切换递增，过期返回一律丢弃以防乱序覆盖。
type detailLoader struct {
	key      string
	gen      uint64
	busy     bool
	loadedAt time.Time
	err      error
	activity []agentActivity
	messages []BoardMessageItem
}

type detailDueMsg struct{ gen uint64 }

type detailLoadedMsg struct {
	gen      uint64
	err      error
	activity []agentActivity
	messages []BoardMessageItem
}

// detailSubject 返回需要异步补全详情的对象：详情弹窗优先，其次为当前选中项。
func (m *BoardTUIModel) detailSubject() any {
	if m.modal.kind == modalDetail && m.modal.subject != nil {
		return m.modal.subject
	}
	return m.currentSubject()
}

// syncDetail 在每次状态变更后对齐异步详情：对象变化时防抖拉取，同一对象按最短间隔刷新。
func (m *BoardTUIModel) syncDetail() tea.Cmd {
	key := ""
	if m.cfg.Clients != nil {
		switch s := m.detailSubject().(type) {
		case BoardAgentItem, BoardRoomItem:
			key = subjectKey(s)
		}
	}
	if key != m.detail.key {
		m.detail = detailLoader{key: key, gen: m.detail.gen + 1, busy: key != ""}
		if key == "" {
			return nil
		}
		gen := m.detail.gen
		return tea.Tick(detailDebounce, func(time.Time) tea.Msg { return detailDueMsg{gen: gen} })
	}
	if key == "" || m.detail.busy || isOptionalRPCErr(m.detail.err) || time.Since(m.detail.loadedAt) < detailRefreshEvery {
		return nil
	}
	m.detail.busy = true
	return m.cmdLoadDetail()
}

func (m *BoardTUIModel) cmdLoadDetail() tea.Cmd {
	gen := m.detail.gen
	switch s := m.detailSubject().(type) {
	case BoardAgentItem:
		return cmdLoadAgentActivity(m.ctx, m.cfg.Clients, m.cfg.Global, s.AgentID, gen)
	case BoardRoomItem:
		return cmdLoadRoomMessages(m.ctx, m.cfg.Clients, s.RoomScopeRef, gen)
	default:
		return nil
	}
}

// detailOf 返回指定对象的异步详情；正在展示的不是该对象时返回空详情。
func (m *BoardTUIModel) detailOf(subject any) detailLoader {
	if m.detail.key != subjectKey(subject) {
		return detailLoader{}
	}
	return m.detail
}

func (m *BoardTUIModel) applyDetail(msg detailLoadedMsg) {
	if msg.gen != m.detail.gen {
		return
	}
	m.detail.busy = false
	m.detail.loadedAt = time.Now()
	m.detail.err = msg.err
	if msg.err == nil {
		m.detail.activity = msg.activity
		m.detail.messages = msg.messages
	}
}

// cmdLoadAgentActivity 读取 AgentActivityService 最近活动窗口（同 Owner 鉴权由服务端执行），按最新在前返回。
func cmdLoadAgentActivity(parent context.Context, clients *Clients, g GlobalConfig, agentID string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(parentOrBg(parent), detailRPCTimeout)
		defer cancel()
		cli := nervv1alpha1connect.NewAgentActivityServiceClient(clients.HTTPClient, clients.BaseURL,
			connect.WithInterceptors(identityInterceptor(g, clients.AuthToken)))
		resp, err := cli.ListAgentActivity(ctx, connect.NewRequest(&nervv1alpha1.ListAgentActivityRequest{
			AgentId: agentID,
			Limit:   agentActivityLimit,
		}))
		if err != nil {
			return detailLoadedMsg{gen: gen, err: err}
		}
		items := make([]agentActivity, 0, len(resp.Msg.GetItems()))
		for _, it := range resp.Msg.GetItems() {
			items = append(items, agentActivity{
				kind:    shortEnumName(it.GetKind().String(), "AGENT_ACTIVITY_KIND_"),
				title:   it.GetTitle(),
				summary: it.GetSummary(),
				status:  it.GetStatus(),
				at:      unixNanoRFC3339(it.GetCreatedAtUnixNs()),
			})
		}
		slices.Reverse(items)
		return detailLoadedMsg{gen: gen, activity: items}
	}
}

// cmdLoadRoomMessages 读取会议室最近消息（盲稿在揭晓前由服务端保持不可见）；无消息时返回非 nil 空切片。
func cmdLoadRoomMessages(parent context.Context, clients *Clients, roomRef string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(parentOrBg(parent), detailRPCTimeout)
		defer cancel()
		resp, err := clients.Collab.ReadMessages(ctx, connect.NewRequest(&nervv1.ReadMessagesRequest{
			ScopeRef: roomRef,
			Latest:   true,
			Limit:    roomMessageLimit,
		}))
		if err != nil {
			return detailLoadedMsg{gen: gen, err: err}
		}
		return detailLoadedMsg{gen: gen, messages: boardMessagesFromProto(resp.Msg.GetMessages())}
	}
}

// ---------- 会议室写操作 ----------

// cmdSpeakInRoom 在讨论室发言；盲评室则以 ROUND_ENTRY 提交当前轮盲稿（首交即定由服务端裁决）。
func cmdSpeakInRoom(parent context.Context, clients *Clients, g GlobalConfig, room BoardRoomItem, body string) tea.Cmd {
	req := &nervv1.PostMessageRequest{
		ScopeRef: room.RoomScopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     body,
	}
	done := "已在会议室发言"
	if isBlindRoom(room) {
		req.Intent = nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY
		req.Round = room.Round
		done = fmt.Sprintf("已提交第 %d 轮盲稿", room.Round)
	}
	return cmdPost(parent, clients, g, req, func(uint64) string { return done })
}

func isBlindRoom(room BoardRoomItem) bool { return room.Rhythm == "BLIND_ROUND" }

type roomSpec struct {
	projectID string
	topic     string
	blind     bool
	members   []BoardAgentItem
}

// cmdCreateRoom 建立讨论室或盲评室：发起人固定为 MODERATOR，受邀 Agent 为 VOTER；盲评室建成后立即开启第 1 轮。
func cmdCreateRoom(parent context.Context, clients *Clients, g GlobalConfig, spec roomSpec) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Collab == nil {
			return actionDoneMsg{message: "未连接到 CollabService"}
		}
		id, err := uuid.NewV7()
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("生成会议室 ID 失败: %v", err)}
		}
		roomID := "room-" + id.String()[24:]

		cfg := &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        roomID,
			Topic:          spec.topic,
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{{
				ParticipantId: g.Subject,
				Principal: &nervv1.Principal{
					Issuer: g.Issuer, SubjectId: g.Subject, OwnerId: g.Owner,
					Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
				},
				Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR,
			}},
		}
		if spec.blind {
			cfg.Preset = "room_blind_round"
			cfg.WakePolicy = nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS
			cfg.Rhythm = nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND
			cfg.EscrowEnabled = true
		}
		voters := make([]string, 0, len(spec.members))
		for _, ag := range spec.members {
			voters = append(voters, ag.AgentID)
			cfg.Participants = append(cfg.Participants, &nervv1.RoomParticipant{
				ParticipantId: ag.AgentID,
				Principal: &nervv1.Principal{
					Issuer: g.Issuer, SubjectId: ag.AgentID, OwnerId: firstNonEmpty(ag.OwnerID, g.Owner),
					Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
				},
				Role: nervv1.RoomRole_ROOM_ROLE_VOTER,
			})
		}

		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		opKey, err := g.NewOpKey("room:" + roomID)
		if err != nil {
			return actionDoneMsg{message: err.Error()}
		}
		resp, err := clients.Collab.CreateRoom(ctx, connect.NewRequest(&nervv1.CreateRoomRequest{
			OpKey: opKey, ProjectId: spec.projectID, Config: cfg,
		}))
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("新建会议室失败: %v", err)}
		}
		if card := resp.Msg.GetPendingCardId(); card != "" {
			return actionDoneMsg{warn: true, refresh: true, message: "跨 Owner 建房需双签确认，卡片 ID: " + card}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{message: cliErr.Message}
		}

		roomRef := resp.Msg.GetRoomScopeRef()
		done := actionDoneMsg{
			ok: true, refresh: true, selectTab: tabRooms, selectKey: "room:" + roomRef,
			message: fmt.Sprintf("已新建讨论室「%s」", spec.topic),
		}
		if !spec.blind {
			return done
		}
		if _, err := controlRoom(ctx, clients, g, &nervv1.ControlRoomRequest{
			RoomScopeRef: roomRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
			Round:        1,
			RoundSpec: &nervv1.BlindRoundOpenSpec{
				Round:       1,
				PhaseRev:    1,
				PromptRef:   spec.topic,
				Voters:      voters,
				MinQuorum:   uint32(len(voters)),
				Deadline:    timestamppb.New(time.Now().Add(blindRoundDeadline)),
				OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
				EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
			},
		}); err != nil {
			done.ok, done.warn = false, true
			done.message = fmt.Sprintf("盲评室已建成，但第 1 轮开启失败: %v", err)
			return done
		}
		done.message = fmt.Sprintf("已新建盲评室「%s」并开启第 1 轮（%d 票）", spec.topic, len(voters))
		return done
	}
}

// cmdPromoteRoom 将会议室结论毕业沉淀到论坛。
func cmdPromoteRoom(parent context.Context, clients *Clients, g GlobalConfig, roomRef, targetForum, title, body string) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Collab == nil {
			return actionDoneMsg{message: "未连接到 CollabService"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		resp, err := controlRoom(ctx, clients, g, &nervv1.ControlRoomRequest{
			RoomScopeRef:   roomRef,
			Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
			TargetScopeRef: targetForum,
			SummaryTitle:   title,
			SummaryBody:    body,
		})
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("毕业沉淀失败: %v", err)}
		}
		if card := resp.GetPendingCardId(); card != "" {
			return actionDoneMsg{warn: true, refresh: true, message: "毕业沉淀需双签确认，卡片 ID: " + card}
		}
		return actionDoneMsg{ok: true, refresh: true, message: fmt.Sprintf("已毕业沉淀到论坛「%s」", firstNonEmpty(title, targetForum))}
	}
}

func controlRoom(ctx context.Context, clients *Clients, g GlobalConfig, req *nervv1.ControlRoomRequest) (*nervv1.ControlRoomResponse, error) {
	opKey, err := g.NewOpKey(req.GetRoomScopeRef())
	if err != nil {
		return nil, err
	}
	req.OpKey = opKey
	resp, err := clients.Collab.ControlRoom(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	if resp.Msg.GetPendingCardId() == "" {
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return nil, cliErr
		}
	}
	return resp.Msg, nil
}

// ---------- 公共论坛 ----------

// forumSearch 保存服务端 FTS5 检索态；query 为空表示未处于检索视图。
type forumSearch struct {
	query   string
	gen     uint64
	loading bool
	hits    []BoardForumPostItem
	err     error
}

type forumSearchMsg struct {
	gen  uint64
	hits []BoardForumPostItem
	err  error
}

func cmdSearchForum(parent context.Context, clients *Clients, query string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.GlobalForum == nil {
			return forumSearchMsg{gen: gen, err: fmt.Errorf("未连接到 GlobalForumService")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		resp, err := clients.GlobalForum.SearchGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.SearchGlobalForumRequest{
			Query: query,
			Limit: forumSearchLimit,
		}))
		if err != nil {
			return forumSearchMsg{gen: gen, err: err}
		}
		return forumSearchMsg{gen: gen, hits: forumPostsFromProto(resp.Msg.GetMatches())}
	}
}

func cmdPostForum(parent context.Context, clients *Clients, g GlobalConfig, title, body string, refs []string) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.GlobalForum == nil {
			return actionDoneMsg{message: "未连接到 GlobalForumService"}
		}
		opKey, err := g.NewOpKey(fmt.Sprintf("forum://%s/global/1", g.Issuer))
		if err != nil {
			return actionDoneMsg{message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		resp, err := clients.GlobalForum.PostGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.PostGlobalForumRequest{
			OpKey: opKey, Title: title, Body: body, RefUris: refs,
		}))
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("论坛发帖失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{message: cliErr.Message}
		}
		seq := resp.Msg.GetPost().GetRef().GetSeq()
		return actionDoneMsg{
			ok: true, refresh: true, selectTab: tabForum, selectKey: fmt.Sprintf("post:%d", seq),
			message: fmt.Sprintf("已发布论坛新帖 #%d", seq),
		}
	}
}
