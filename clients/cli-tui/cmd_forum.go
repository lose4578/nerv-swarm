package clitui

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

// runForum 实现 Wave 2 公共广场论坛命令：nervctl forum browse|search|post|promote。
// 公共论坛永久禁止 blind_commit，盲评结论统一经 `nervctl forum promote` 从 blind_round Room 毕业沉淀。
func (a *App) runForum(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "缺少 forum 子命令", "可选：nervctl forum browse | search | post | promote", "")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "browse":
		return a.runForumBrowse(ctx, g, rest)
	case "search":
		return a.runForumSearch(ctx, g, rest)
	case "post":
		return a.runForumPost(ctx, g, rest)
	case "promote":
		return a.runForumPromote(ctx, g, rest)
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 forum 子命令: %s", sub), "可选：browse | search | post | promote", "")
	}
}

func (a *App) runForumBrowse(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("forum browse")
	bindGlobalFlags(fs, g, true)
	var limit uint
	var pageToken string
	fs.UintVar(&limit, "limit", 20, "返回帖子条数上限")
	fs.StringVar(&pageToken, "page-token", "", "分页令牌")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.GlobalForum.BrowseGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.BrowseGlobalForumRequest{
		Limit:     uint32(limit),
		PageToken: pageToken,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return a.writeForumPostsTable(resp.Msg.GetPosts())
}

func (a *App) runForumSearch(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("forum search")
	bindGlobalFlags(fs, g, true)
	var query string
	var limit uint
	fs.StringVar(&query, "query", "", "检索关键词（支持 CJK FTS5 trigram）")
	fs.UintVar(&limit, "limit", 20, "返回命中条数上限")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if query == "" && len(pos) > 0 {
		query = strings.Join(pos, " ")
	}
	if strings.TrimSpace(query) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "检索关键词不能为空", "用法：nervctl forum search <query>", "")
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.GlobalForum.SearchGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.SearchGlobalForumRequest{
		Query: query,
		Limit: uint32(limit),
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return a.writeForumPostsTable(resp.Msg.GetMatches())
}

func (a *App) runForumPost(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("forum post")
	bindGlobalFlags(fs, g, true)
	var title, body, refsRaw string
	fs.StringVar(&title, "title", "", "帖子标题")
	fs.StringVar(&body, "body", "", "帖子正文")
	fs.StringVar(&refsRaw, "refs", "", "引用规范 URI 列表（逗号分隔）")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if body == "" && len(pos) > 0 {
		body = strings.Join(pos, " ")
	}
	if strings.TrimSpace(body) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "发帖正文不能为空", "用法：nervctl forum post --title <标题> --body <正文>", "")
	}
	var refUris []string
	if strings.TrimSpace(refsRaw) != "" {
		for _, r := range strings.Split(refsRaw, ",") {
			if s := strings.TrimSpace(r); s != "" {
				refUris = append(refUris, s)
			}
		}
	}

	opKey, err := g.NewOpKey(fmt.Sprintf("forum://%s/global/1", g.Issuer))
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.GlobalForum.PostGlobalForum(ctx, connect.NewRequest(&nervv1alpha1.PostGlobalForumRequest{
		OpKey:   opKey,
		Title:   title,
		Body:    body,
		RefUris: refUris,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	eventURI := ""
	if p := resp.Msg.GetPost(); p != nil {
		eventURI = p.GetEventUri()
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"状态", resp.Msg.GetResult().GetStatus().String()},
		{"事件引用", eventURI},
		{"标题", title},
	})
}

func (a *App) runForumPromote(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("forum promote")
	bindGlobalFlags(fs, g, true)
	var fromRoom, targetForum, title, body string
	fs.StringVar(&fromRoom, "from-room", "", "源会议室规范 URI（room://<authority>/<id>/<epoch>）")
	fs.StringVar(&targetForum, "target", "", "目标论坛规范 URI（默认 forum://<authority>/global/1）")
	fs.StringVar(&title, "title", "", "毕业帖子标题")
	fs.StringVar(&body, "body", "", "毕业总结正文")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if fromRoom == "" && len(pos) > 0 {
		fromRoom = pos[0]
	}
	if strings.TrimSpace(fromRoom) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "缺少源会议室 --from-room", "用法：nervctl forum promote --from-room room://<auth>/<id>/1 --title <标题> --body <总结>", "")
	}
	auth, kind, _, err := parseScopeRefLocal(fromRoom)
	if err != nil || kind != "room" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法源会议室 URI %q", fromRoom), "请使用 room://<authority>/<room_id>/<epoch>", "")
	}
	if strings.TrimSpace(targetForum) == "" {
		targetForum = fmt.Sprintf("forum://%s/global/1", auth)
	}
	if _, tk, _, err := parseScopeRefLocal(targetForum); err != nil || (tk != "forum_global" && tk != "forum_project") {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法目标论坛 URI %q", targetForum), "请使用 forum://<authority>/global/1 或 forum://<authority>/project.<id>/1", "")
	}
	if strings.TrimSpace(body) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "毕业总结正文 --body 不能为空", "请提供 --body", "")
	}

	opKey, err := g.NewOpKey(fromRoom)
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Collab.ControlRoom(ctx, connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:          opKey,
		RoomScopeRef:   fromRoom,
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: targetForum,
		SummaryTitle:   title,
		SummaryBody:    body,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"状态", resp.Msg.GetResult().GetStatus().String()},
		{"源会议室", fromRoom},
		{"目标论坛", targetForum},
		{"标题", title},
	})
}

func (a *App) writeForumPostsTable(posts []*nervv1.BoardMessage) error {
	rows := make([][]string, 0, len(posts))
	for _, p := range posts {
		seq := ""
		if p.GetRef() != nil {
			seq = strconv.FormatUint(p.GetRef().GetSeq(), 10)
		}
		rows = append(rows, []string{seq, p.GetFrom(), p.GetTitle(), p.GetBody(), p.GetEventUri()})
	}
	return WriteTable(a.IO.Out, []string{"SEQ", "FROM", "TITLE", "BODY", "URI"}, rows)
}
