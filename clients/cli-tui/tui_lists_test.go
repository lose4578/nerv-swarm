package clitui

import "testing"

func TestChannelLabelCanonicalAndLegacyDM(t *testing.T) {
	m := &BoardTUIModel{
		Snapshot: BoardSnapshot{
			Agents: []BoardAgentItem{
				{AgentID: "ag-1", Name: "alice"},
				{AgentID: "ag-2", Name: "bob"},
			},
		},
	}

	cases := []struct {
		channel string
		want    string
	}{
		{mainChannel, "#" + mainChannelLabel},
		{"backend", "#backend"},
		{"dm:alice:bob", "私信 @alice ↔ @bob"},
		{"DM:ag-1:ag-2", "私信 @alice ↔ @bob"},
		{"dm:coordinator:worker-1", "私信 @coordinator ↔ @worker-1"},
		{"dm:verifier", "私信 @verifier"},
		{"DM:ag-1", "私信 @alice"},
		{"dm:", "#dm:"},
		{"dm:a:b:c", "#dm:a:b:c"},
	}
	for _, tc := range cases {
		if got := m.channelLabel(tc.channel); got != tc.want {
			t.Fatalf("channelLabel(%q) = %q，期望 %q", tc.channel, got, tc.want)
		}
	}
}

func TestBoardChannelsOrdersCanonicalDMsLast(t *testing.T) {
	m := &BoardTUIModel{
		Snapshot: BoardSnapshot{
			Messages: []BoardMessageItem{
				{Seq: 1, Channel: "dm:alice:bob", Body: "私聊消息"},
				{Seq: 2, Channel: "design", Body: "设计频道"},
				{Seq: 3, Channel: "", Body: "主板消息"},
				{Seq: 4, Channel: "dm:verifier", Body: "历史单段私聊"},
			},
		},
	}

	chips := m.boardChannels()
	wantLabels := []string{"#全部", "#" + mainChannelLabel, "#design", "私信 @alice ↔ @bob", "私信 @verifier"}
	if len(chips) != len(wantLabels) {
		t.Fatalf("频道胶囊数量不匹配: got=%+v wantLabels=%v", chips, wantLabels)
	}
	for i, want := range wantLabels {
		if chips[i].label != want {
			t.Fatalf("第 %d 个频道胶囊标签不匹配: got=%q want=%q (all=%+v)", i, chips[i].label, want, chips)
		}
	}
}
