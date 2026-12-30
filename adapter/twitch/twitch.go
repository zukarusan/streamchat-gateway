package twitch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	irc "github.com/gempir/go-twitch-irc/v4"

	"github.com/zukarusan/streamchat-gateway/chat"
)

type Config struct {
	Channels   []string
	Username   string
	OAuthToken string // "oauth:..." for read+write; empty for anonymous read-only.
}

type Adapter struct {
	cfg    Config
	mu     sync.RWMutex
	client *irc.Client
}

func New(cfg Config) *Adapter {
	return &Adapter{cfg: cfg}
}

func (a *Adapter) Platform() chat.Platform {
	return chat.PlatformTwitch
}

func (a *Adapter) Run(ctx context.Context, out chan<- chat.Message) error {
	var client *irc.Client
	if a.cfg.OAuthToken != "" && a.cfg.Username != "" {
		client = irc.NewClient(a.cfg.Username, a.cfg.OAuthToken)
	} else {
		client = irc.NewAnonymousClient()
	}

	a.mu.Lock()
	a.client = client
	a.mu.Unlock()

	client.OnPrivateMessage(func(msg irc.PrivateMessage) {
		m := chat.Message{
			ID:        msg.ID,
			Platform:  chat.PlatformTwitch,
			Channel:   msg.Channel,
			UserID:    msg.User.ID,
			Username:  msg.User.Name,
			Text:      msg.Message,
			Event:     chat.EventChat,
			Timestamp: msg.Time.UTC(),
			Badges:    badgeKeys(msg.User.Badges),
		}
		if msg.User.Color != "" {
			m.Meta = map[string]string{"color": msg.User.Color}
		}
		select {
		case out <- m:
		case <-ctx.Done():
		}
	})

	client.OnUserNoticeMessage(func(msg irc.UserNoticeMessage) {
		text := msg.Message
		if text == "" {
			text = msg.SystemMsg
		}
		m := chat.Message{
			ID:        msg.ID,
			Platform:  chat.PlatformTwitch,
			Channel:   msg.Channel,
			UserID:    msg.User.ID,
			Username:  msg.User.Name,
			Text:      text,
			Event:     mapNoticeEvent(msg.MsgID),
			Timestamp: msg.Time.UTC(),
			Badges:    badgeKeys(msg.User.Badges),
			Meta:      map[string]string{"msg_id": msg.MsgID},
		}
		select {
		case out <- m:
		case <-ctx.Done():
		}
	})

	for _, ch := range a.cfg.Channels {
		if ch = strings.TrimSpace(strings.TrimPrefix(ch, "#")); ch != "" {
			client.Join(ch)
		}
	}

	go func() {
		<-ctx.Done()
		_ = client.Disconnect()
	}()

	err := client.Connect()
	if ctx.Err() != nil || errors.Is(err, irc.ErrClientDisconnected) {
		return ctx.Err()
	}
	return err
}

func (a *Adapter) Send(_ context.Context, channel, text string) error {
	if a.cfg.OAuthToken == "" || a.cfg.Username == "" {
		return errors.New("twitch admin send requires username and oauth_token")
	}
	a.mu.RLock()
	client := a.client
	a.mu.RUnlock()
	if client == nil {
		return errors.New("twitch adapter not connected")
	}
	channel = strings.TrimSpace(strings.TrimPrefix(channel, "#"))
	if channel == "" {
		return fmt.Errorf("%w: empty twitch channel", chat.ErrInvalidInput)
	}
	client.Say(channel, text)
	return nil
}

func mapNoticeEvent(msgID string) chat.EventType {
	switch msgID {
	case "sub", "resub":
		return chat.EventSub
	case "subgift", "submysterygift", "anonsubgift":
		return chat.EventGift
	case "raid":
		return chat.EventRaid
	default:
		return chat.EventChat
	}
}

func badgeKeys(badges map[string]int) []string {
	if len(badges) == 0 {
		return nil
	}
	out := make([]string, 0, len(badges))
	for k := range badges {
		out = append(out, k)
	}
	return out
}
