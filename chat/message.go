package chat

import (
	"context"
	"time"
)

type Platform string

const (
	PlatformTwitch  Platform = "twitch"
	PlatformYouTube Platform = "youtube"
	PlatformKick    Platform = "kick"
)

func (p Platform) Valid() bool {
	return p == PlatformTwitch || p == PlatformYouTube || p == PlatformKick
}

type EventType string

const (
	EventChat           EventType = "chat"
	EventSub            EventType = "sub"
	EventGift           EventType = "gift"
	EventSuperchat      EventType = "superchat"
	EventFollow         EventType = "follow"
	EventRaid           EventType = "raid"
	EventMod            EventType = "mod"
	EventRecording      EventType = "recording"
	EventMessageChanged EventType = "message_changed"
	EventMessageRemoved EventType = "message_removed"
	EventStateChanged   EventType = "state_changed"
)

// ReplyRef identifies the message being replied to.
type ReplyRef struct {
	Name      string `json:"name,omitempty"`
	UserID    string `json:"user_id,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	Text      string `json:"text,omitempty"`
}

// Visibility controls where a message is shown. A nil Visibility means both public and private are true.
type Visibility struct {
	Private bool `json:"private"`
	Public  bool `json:"public"`
}

// Message is the normalized chat/event payload across all streaming platforms.
type Message struct {
	ID                string            `json:"id"`
	Platform          Platform          `json:"platform"`
	Channel           string            `json:"channel"`
	UserID            string            `json:"user_id,omitempty"`
	Username          string            `json:"username"`
	Text              string            `json:"text"`
	Event             EventType         `json:"event"`
	Timestamp         time.Time         `json:"timestamp"`
	Badges            []string          `json:"badges,omitempty"`
	Meta              map[string]string `json:"meta,omitempty"`
	Avatar            string            `json:"avatar,omitempty"`
	Color             string            `json:"color,omitempty"`
	Reply             *ReplyRef         `json:"reply,omitempty"`
	Edited            bool              `json:"edited,omitempty"`
	DeletedOnPlatform bool              `json:"deleted_on_platform,omitempty"`
	MarkedAsDeleted   bool              `json:"marked_as_deleted,omitempty"`
	Visibility        *Visibility       `json:"visibility,omitempty"`
	MentionedAs       string            `json:"mentioned_as,omitempty"`
	Link              string            `json:"link,omitempty"`
}

// IsPublic reports whether the message is publicly visible (true when Visibility is nil).
func (m Message) IsPublic() bool {
	return m.Visibility == nil || m.Visibility.Public
}

// IsPrivate reports whether the message is privately visible (true when Visibility is nil).
func (m Message) IsPrivate() bool {
	return m.Visibility == nil || m.Visibility.Private
}

// Adapter connects a single streaming platform for reading and admin sending.
type Adapter interface {
	Platform() Platform
	Run(ctx context.Context, out chan<- Message) error
	Send(ctx context.Context, channel, text string) error
}
