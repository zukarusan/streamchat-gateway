package youtube

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/api/option"
	yt "google.golang.org/api/youtube/v3"

	"github.com/zukarusan/streamchat-gateway/chat"
)

type Config struct {
	APIKey       string
	OAuthToken   string // Bearer token required for LiveChatMessages.Insert (admin send).
	LiveChatIDs  []string
	PollInterval time.Duration
	Logger       *slog.Logger
}

type Adapter struct {
	cfg    Config
	svc    *yt.Service
	logger *slog.Logger
}

func New(ctx context.Context, cfg Config) (*Adapter, error) {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	var opts []option.ClientOption
	switch {
	case cfg.OAuthToken != "":
		ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: cfg.OAuthToken})
		opts = append(opts, option.WithTokenSource(ts))
	case cfg.APIKey != "":
		opts = append(opts, option.WithAPIKey(cfg.APIKey))
	default:
		return nil, errors.New("youtube adapter requires api_key or oauth_token")
	}

	svc, err := yt.NewService(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("create youtube service: %w", err)
	}
	return &Adapter{cfg: cfg, svc: svc, logger: logger}, nil
}

func (a *Adapter) Platform() chat.Platform {
	return chat.PlatformYouTube
}

func (a *Adapter) Run(ctx context.Context, out chan<- chat.Message) error {
	if len(a.cfg.LiveChatIDs) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	var wg sync.WaitGroup
	for _, chatID := range a.cfg.LiveChatIDs {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			a.pollLoop(ctx, id, out)
		}(chatID)
	}
	wg.Wait()
	return ctx.Err()
}

func (a *Adapter) pollLoop(ctx context.Context, liveChatID string, out chan<- chat.Message) {
	// shortcut: Data API v3 polling consumes ~5 quota units/request; swap to liveChatMessages.streamList (gRPC) if high volume.
	var pageToken string
	for {
		call := a.svc.LiveChatMessages.List(liveChatID, []string{"snippet", "authorDetails"}).Context(ctx)
		if pageToken != "" {
			call = call.PageToken(pageToken)
		}
		resp, err := call.Do()
		wait := a.cfg.PollInterval
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			a.logger.Warn("youtube poll failed", "live_chat_id", liveChatID, "err", err)
		} else {
			pageToken = resp.NextPageToken
			if apiWait := time.Duration(resp.PollingIntervalMillis) * time.Millisecond; apiWait > wait {
				wait = apiWait
			}
			for _, item := range resp.Items {
				m := toChatMessage(liveChatID, item)
				select {
				case out <- m:
				case <-ctx.Done():
					return
				}
			}
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (a *Adapter) Send(ctx context.Context, channel, text string) error {
	if a.cfg.OAuthToken == "" {
		return errors.New("youtube admin send requires oauth_token")
	}
	msg := &yt.LiveChatMessage{
		Snippet: &yt.LiveChatMessageSnippet{
			LiveChatId: channel,
			Type:       "textMessageEvent",
			TextMessageDetails: &yt.LiveChatTextMessageDetails{
				MessageText: text,
			},
		},
	}
	_, err := a.svc.LiveChatMessages.Insert([]string{"snippet"}, msg).Context(ctx).Do()
	return err
}

func toChatMessage(liveChatID string, item *yt.LiveChatMessage) chat.Message {
	var ts time.Time
	var text, eventRaw string
	var meta map[string]string
	if item.Snippet != nil {
		text = item.Snippet.DisplayMessage
		eventRaw = item.Snippet.Type
		if parsed, err := time.Parse(time.RFC3339Nano, item.Snippet.PublishedAt); err == nil {
			ts = parsed.UTC()
		}
		if item.Snippet.SuperChatDetails != nil {
			meta = map[string]string{
				"amount":   item.Snippet.SuperChatDetails.AmountDisplayString,
				"currency": item.Snippet.SuperChatDetails.Currency,
			}
		}
	}
	var userID, username string
	var badges []string
	if item.AuthorDetails != nil {
		userID = item.AuthorDetails.ChannelId
		username = item.AuthorDetails.DisplayName
		if item.AuthorDetails.IsChatOwner {
			badges = append(badges, "owner")
		}
		if item.AuthorDetails.IsChatModerator {
			badges = append(badges, "mod")
		}
		if item.AuthorDetails.IsChatSponsor {
			badges = append(badges, "member")
		}
	}
	return chat.Message{
		ID:        item.Id,
		Platform:  chat.PlatformYouTube,
		Channel:   liveChatID,
		UserID:    userID,
		Username:  username,
		Text:      text,
		Event:     mapYTEvent(eventRaw),
		Timestamp: ts,
		Badges:    badges,
		Meta:      meta,
	}
}

func mapYTEvent(t string) chat.EventType {
	switch t {
	case "superChatEvent", "superStickerEvent":
		return chat.EventSuperchat
	case "newSponsorEvent", "memberMilestoneChatEvent":
		return chat.EventSub
	case "membershipGiftingEvent":
		return chat.EventGift
	default:
		return chat.EventChat
	}
}
