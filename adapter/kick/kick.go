package kick

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/scorfly/gokick"

	"github.com/zukarusan/streamchat-gateway/chat"
)

type Config struct {
	ChatroomIDs     []string
	PusherURL       string // Optional override; when set, uses legacy Pusher WebSocket transport instead of Centrifugo.
	WebBaseURL      string // Base URL for Kick Centrifugo negotiation (defaults to https://web.kick.com).
	UserAccessToken string // Required for Kick official API admin send via gokick.
	Logger          *slog.Logger
}

type Adapter struct {
	cfg             Config
	sender          *gokick.Client
	logger          *slog.Logger
	allowLoopbackWS bool
}

func New(cfg Config) (*Adapter, error) {
	if cfg.WebBaseURL == "" {
		cfg.WebBaseURL = defaultWebBaseURL
	}
	cfg.WebBaseURL = strings.TrimRight(cfg.WebBaseURL, "/")
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	var sender *gokick.Client
	if cfg.UserAccessToken != "" {
		c, err := gokick.NewClient(&gokick.ClientOptions{
			UserAccessToken: cfg.UserAccessToken,
		})
		if err != nil {
			return nil, fmt.Errorf("create gokick client: %w", err)
		}
		sender = c
	}

	return &Adapter{cfg: cfg, sender: sender, logger: logger}, nil
}

func (a *Adapter) Platform() chat.Platform {
	return chat.PlatformKick
}

func (a *Adapter) Run(ctx context.Context, out chan<- chat.Message) error {
	if len(a.cfg.ChatroomIDs) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	// shortcut: Kick read defaults to undocumented Centrifugo web negotiation; override with platforms.kick.pusher_url if needed.
	for {
		var err error
		if a.cfg.PusherURL != "" {
			err = a.connectAndRead(ctx, out)
		} else {
			err = a.connectAndReadCentrifugo(ctx, out)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		a.logger.Warn("kick websocket disconnected, retrying", "err", err)
		timer := time.NewTimer(3 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (a *Adapter) connectAndRead(ctx context.Context, out chan<- chat.Message) error {
	if err := validateWSURL(a.cfg.PusherURL, false, a.allowLoopbackWS); err != nil {
		return fmt.Errorf("invalid kick pusher ws url: %w", err)
	}
	conn, resp, err := safeWSDialer(a.allowLoopbackWS).DialContext(ctx, a.cfg.PusherURL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	conn.SetReadLimit(maxWSReadBytes)

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()

	for _, id := range a.cfg.ChatroomIDs {
		sub := map[string]any{
			"event": "pusher:subscribe",
			"data":  map[string]string{"auth": "", "channel": fmt.Sprintf("chatrooms.%s.v2", id)},
		}
		if err := conn.WriteJSON(sub); err != nil {
			return err
		}
	}

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var env pusherEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			continue
		}
		if env.Event == "pusher:ping" {
			_ = conn.WriteJSON(map[string]any{"event": "pusher:pong", "data": map[string]any{}})
			continue
		}
		msg, ok := parseKickEvent(env)
		if !ok {
			continue
		}
		select {
		case out <- msg:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Send dispatches an admin message via Kick's official API. Channel must be the broadcaster's numeric user ID.
func (a *Adapter) Send(ctx context.Context, channel, text string) error {
	if a.sender == nil {
		return errors.New("kick admin send requires user_access_token")
	}
	broadcasterID, err := strconv.Atoi(channel)
	if err != nil {
		return fmt.Errorf("%w: kick channel must be numeric broadcaster user id", chat.ErrInvalidInput)
	}
	_, err = a.sender.SendChatMessage(ctx, &broadcasterID, text, nil, gokick.MessageTypeUser)
	return err
}

type pusherEnvelope struct {
	Event   string `json:"event"`
	Channel string `json:"channel"`
	Data    string `json:"data"`
}

type kickChatPayload struct {
	ID         string `json:"id"`
	ChatroomID int    `json:"chatroom_id"`
	Content    string `json:"content"`
	CreatedAt  string `json:"created_at"`
	Sender     struct {
		ID       int    `json:"id"`
		Username string `json:"username"`
		Identity struct {
			Color  string `json:"color"`
			Badges []struct {
				Type string `json:"type"`
			} `json:"badges"`
		} `json:"identity"`
	} `json:"sender"`
}

func parseKickEvent(env pusherEnvelope) (chat.Message, bool) {
	return parseKickEventData(env.Event, env.Channel, json.RawMessage(env.Data))
}

func unwrapJSONPayload(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return []byte(s)
		}
	}
	return trimmed
}

func parseKickEventData(event, channel string, rawData json.RawMessage) (chat.Message, bool) {
	data := unwrapJSONPayload(rawData)
	if len(data) == 0 {
		return chat.Message{}, false
	}
	switch event {
	case `App\Events\ChatMessageEvent`, `App\Events\ChatMessageSentEvent`, "ChatMessageSentEvent":
		var p kickChatPayload
		if err := json.Unmarshal(data, &p); err != nil {
			return chat.Message{}, false
		}
		ts, err := time.Parse(time.RFC3339Nano, p.CreatedAt)
		if err != nil {
			ts = time.Now().UTC()
		}
		badges := make([]string, 0, len(p.Sender.Identity.Badges))
		for _, b := range p.Sender.Identity.Badges {
			badges = append(badges, b.Type)
		}
		var meta map[string]string
		if p.Sender.Identity.Color != "" {
			meta = map[string]string{"color": p.Sender.Identity.Color}
		}
		return chat.Message{
			ID:        p.ID,
			Platform:  chat.PlatformKick,
			Channel:   strconv.Itoa(p.ChatroomID),
			UserID:    strconv.Itoa(p.Sender.ID),
			Username:  p.Sender.Username,
			Text:      p.Content,
			Event:     chat.EventChat,
			Timestamp: ts.UTC(),
			Badges:    badges,
			Meta:      meta,
		}, true
	case `App\Events\SubscriptionEvent`, `App\Events\GiftedSubscriptionsEvent`:
		eventType := chat.EventSub
		if event == `App\Events\GiftedSubscriptionsEvent` {
			eventType = chat.EventGift
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			return chat.Message{}, false
		}
		username, _ := raw["username"].(string)
		if username == "" {
			username, _ = raw["gifter_username"].(string)
		}
		return chat.Message{
			Platform:  chat.PlatformKick,
			Channel:   channel,
			Username:  username,
			Text:      event,
			Event:     eventType,
			Timestamp: time.Now().UTC(),
		}, true
	default:
		return chat.Message{}, false
	}
}
