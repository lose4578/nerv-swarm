package spi

import (
	"testing"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

func TestDMChannelV2CodecRoundTripAndStrictRejection(t *testing.T) {
	cases := [][2]string{
		{"human:alice_1", "human:bob"},
		{"human:bob", "human:alice_1"},
		{"owner_a.team:sub_1/node", "agent:worker_2*"},
		{"用户_甲", "用户_乙"},
		{"same_subject_1", "same_subject_1"},
	}

	// 验证顺序无关性（FormatDMChannel(a,b) == FormatDMChannel(b,a)）及精确往返解码。
	chAB, err := FormatDMChannel("human:alice_1", "human:bob")
	if err != nil {
		t.Fatalf("FormatDMChannel 失败: %v", err)
	}
	chBA, err := FormatDMChannel("human:bob", "human:alice_1")
	if err != nil {
		t.Fatalf("FormatDMChannel(逆序) 失败: %v", err)
	}
	if chAB != chBA {
		t.Fatalf("DM 频道必须顺序无关: %q != %q", chAB, chBA)
	}
	wantAB := "dm.v2.68756d616e3a616c6963655f31_68756d616e3a626f62"
	if chAB != wantAB {
		t.Fatalf("规范编码不符: got=%q want=%q", chAB, wantAB)
	}

	for _, pair := range cases {
		ch, err := FormatDMChannel(pair[0], pair[1])
		if err != nil {
			t.Fatalf("FormatDMChannel(%q, %q) 失败: %v", pair[0], pair[1], err)
		}
		p1, p2, err := ParseDMChannel(ch)
		if err != nil {
			t.Fatalf("ParseDMChannel(%q) 失败: %v", ch, err)
		}
		exp1, exp2 := pair[0], pair[1]
		if exp1 > exp2 {
			exp1, exp2 = exp2, exp1
		}
		if p1 != exp1 || p2 != exp2 {
			t.Fatalf("往返解码失配: got=(%q,%q) want=(%q,%q)", p1, p2, exp1, exp2)
		}
	}

	// 严格拒绝非法输入
	if _, err := FormatDMChannel("", "human:bob"); ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("空主体必须返 INVALID_SCOPE_REF，实际 err=%v", err)
	}
	badChannels := []string{
		"dm.human:alice_1_human:bob",                                      // 旧未编码格式
		"dm.v2.",                                                          // 空载荷
		"dm.v2.61",                                                        // 缺少下划线
		"dm.v2.61_62_63",                                                  // 多余下划线
		"dm.v2._62",                                                       // 空左段
		"dm.v2.61_",                                                       // 空右段
		"dm.v2.6_62",                                                      // 奇数长 hex
		"dm.v2.6A_6b",                                                     // 大写 hex 非规范
		"dm.v2.62_61",                                                     // 未排序 ("b" > "a")
		"dm.v2.ff_62",                                                     // 非法 UTF-8 字节
		"main",                                                            // 非 DM 前缀
		"dm.v2.68756d616e3a626f62_68756d616e3a616c6963655f31",             // 未排序的合法主体
	}
	for _, bad := range badChannels {
		if p1, p2, err := ParseDMChannel(bad); err == nil || ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
			t.Fatalf("非法 DM 频道 %q 必须返 INVALID_SCOPE_REF，实际 (%q,%q) err=%v", bad, p1, p2, err)
		}
	}
}
