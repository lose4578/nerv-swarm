package core

import (
	"fmt"
	"strings"
	"time"
)

// AuthorType 标识异步会议室或论坛发言者的主体类型（人类或受管 Agent）。
type AuthorType string

const (
	AuthorTypeHuman AuthorType = "human"
	AuthorTypeAgent AuthorType = "agent"
)

// Valid 报告 AuthorType 是否为已定义枚举值。
func (t AuthorType) Valid() bool {
	return t == AuthorTypeHuman || t == AuthorTypeAgent
}

// RoomMode 描述异步会议室的讨论模式（自由异步讨论室或盲评对抗室）。
type RoomMode string

const (
	RoomModeOpen  RoomMode = "open"
	RoomModeBlind RoomMode = "blind"
)

// Valid 报告 RoomMode 是否为已定义枚举值。
func (m RoomMode) Valid() bool {
	return m == RoomModeOpen || m == RoomModeBlind
}

// RoomStatus 描述异步会议室的生命周期状态。
type RoomStatus string

const (
	RoomStatusOpen   RoomStatus = "open"
	RoomStatusClosed RoomStatus = "closed"
)

// Valid 报告 RoomStatus 是否为已定义枚举值。
func (s RoomStatus) Valid() bool {
	return s == RoomStatusOpen || s == RoomStatusClosed
}

// Room 描述一个 100% 异步无阻塞的会议室会话元数据。
type Room struct {
	ID           string     `json:"id"`
	SwarmID      string     `json:"swarm_id"`
	OwnerID      string     `json:"owner_id,omitempty"`
	Topic        string     `json:"topic"`
	Mode         RoomMode   `json:"mode"`
	Status       RoomStatus `json:"status"`
	CreatedBy    string     `json:"created_by,omitempty"`
	AuthorType   AuthorType `json:"author_type,omitempty"`
	DebateID     string     `json:"debate_id,omitempty"`
	Summary      string     `json:"summary,omitempty"`
	ResultURI    string     `json:"result_uri,omitempty"`
	MessageCount int        `json:"message_count"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	ClosedAt     *time.Time `json:"closed_at,omitempty"`
}

// RoomMessage 描述异步会议室中按单调 Seq 顺序追加的一条发言记录。
type RoomMessage struct {
	ID          string     `json:"id"`
	RoomID      string     `json:"room_id"`
	SwarmID     string     `json:"swarm_id"`
	Seq         uint64     `json:"seq"`
	Author      string     `json:"author"`
	AuthorType  AuthorType `json:"author_type,omitempty"`
	Harness     string     `json:"harness,omitempty"`
	Model       string     `json:"model,omitempty"`
	Round       int        `json:"round,omitempty"`
	Body        string     `json:"body"`
	ArtifactURI string     `json:"artifact_uri,omitempty"`
	Refs        []string   `json:"refs,omitempty"`
	Mentions    []string   `json:"mentions,omitempty"`
	ReplyToSeq  uint64     `json:"reply_to_seq,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
}

// ForumThreadStatus 描述论坛主题帖的当前流转状态。
type ForumThreadStatus string

const (
	ForumStatusOpen     ForumThreadStatus = "open"
	ForumStatusPinned   ForumThreadStatus = "pinned"
	ForumStatusResolved ForumThreadStatus = "resolved"
)

// Valid 报告 ForumThreadStatus 是否为已定义枚举值。
func (s ForumThreadStatus) Valid() bool {
	switch s {
	case ForumStatusOpen, ForumStatusPinned, ForumStatusResolved:
		return true
	default:
		return false
	}
}

const (
	// DefaultForumCategory 为论坛主题帖的默认分类。
	DefaultForumCategory = "discussion"
	// GlobalForumProjectID 标识跨项目共享的全局论坛命名空间。
	GlobalForumProjectID = "global"

	ForumCategoryDiscussion = "discussion"
	ForumCategoryProposal   = "proposal"
	ForumCategoryADR        = "adr"
	ForumCategoryPitfall    = "pitfall"
	ForumCategoryQuestion   = "question"
)

// ValidForumCategory 报告论坛主题分类是否在受支持集合内。
func ValidForumCategory(category string) bool {
	switch strings.ToLower(strings.TrimSpace(category)) {
	case ForumCategoryDiscussion, ForumCategoryProposal, ForumCategoryADR, ForumCategoryPitfall, ForumCategoryQuestion:
		return true
	default:
		return false
	}
}

// NormalizeForumCategory 归一化论坛主题分类（空值默认 discussion，非法值直接报错）。
func NormalizeForumCategory(raw string) (string, error) {
	c := strings.ToLower(strings.TrimSpace(raw))
	if c == "" {
		return DefaultForumCategory, nil
	}
	if !ValidForumCategory(c) {
		return "", fmt.Errorf("%w: 非法论坛分类 %q（仅支持 discussion|proposal|adr|pitfall|question）", ErrInvalidArgument, raw)
	}
	return c, nil
}

// ForumThread 描述支持跨项目沉淀、置顶排序与全文检索的异步论坛主题帖。
type ForumThread struct {
	ID          string            `json:"id"`
	ProjectID   string            `json:"project_id"`
	SwarmID     string            `json:"swarm_id,omitempty"`
	OwnerID     string            `json:"owner_id,omitempty"`
	Category    string            `json:"category"`
	Title       string            `json:"title"`
	Body        string            `json:"body"`
	ArtifactURI string            `json:"artifact_uri,omitempty"`
	Author      string            `json:"author"`
	AuthorType  AuthorType        `json:"author_type,omitempty"`
	Status      ForumThreadStatus `json:"status"`
	Tags        []string          `json:"tags,omitempty"`
	Refs        []string          `json:"refs,omitempty"`
	ReplyCount  int               `json:"reply_count"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// ForumReply 描述论坛主题帖下按单调 Seq 顺序追加的一条异步回复。
type ForumReply struct {
	ID          string     `json:"id"`
	ThreadID    string     `json:"thread_id"`
	Seq         uint64     `json:"seq"`
	Author      string     `json:"author"`
	AuthorType  AuthorType `json:"author_type,omitempty"`
	Body        string     `json:"body"`
	ArtifactURI string     `json:"artifact_uri,omitempty"`
	Refs        []string   `json:"refs,omitempty"`
	Mentions    []string   `json:"mentions,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
}
