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
	EventChat      EventType = "chat"
	EventSub       EventType = "sub"
	EventGift      EventType = "gift"
	EventSuperchat EventType = "superchat"
	EventFollow    EventType = "follow"
	EventRaid      EventType = "raid"
	EventMod       EventType = "mod"
	EventRecording EventType = "recording"
)

// Message is the normalized chat/event payload across all streaming platforms.
type Message struct {
	ID        string            `json:"id"`
	Platform  Platform          `json:"platform"`
	Channel   string            `json:"channel"`
	UserID    string            `json:"user_id,omitempty"`
	Username  string            `json:"username"`
	Text      string            `json:"text"`
	Event     EventType         `json:"event"`
	Timestamp time.Time         `json:"timestamp"`
	Badges    []string          `json:"badges,omitempty"`
	Meta      map[string]string `json:"meta,omitempty"`
}

// Adapter connects a single streaming platform for reading and admin sending.
type Adapter interface {
	Platform() Platform
	Run(ctx context.Context, out chan<- Message) error
	Send(ctx context.Context, channel, text string) error
}
