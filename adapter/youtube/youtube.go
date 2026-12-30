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

// ReaderStrategy defines how live chat messages are ingested from YouTube.
type ReaderStrategy interface {
	Read(ctx context.Context, out chan<- chat.Message) error
}

type Config struct {
	// UseOfficialAPI switches ingestion from free InnerTube (default) to YouTube Data API v3.
	UseOfficialAPI bool
	VideoIDs       []string // Live video IDs for InnerTube strategy.
	LiveChatIDs    []string // Live chat IDs for official Data API v3 strategy.
	APIKey         string   // Official Data API v3 read-only key.
	OAuthToken     string   // Bearer token required for LiveChatMessages.Insert (admin send).
	PollInterval   time.Duration
	BaseURL        string // Optional InnerTube base URL override (defaults to https://www.youtube.com).
	Strategy       ReaderStrategy
	Logger         *slog.Logger
}

type Adapter struct {
	cfg    Config
	reader ReaderStrategy
	svc    *yt.Service
	logger *slog.Logger
}

func New(ctx context.Context, cfg Config) (*Adapter, error) {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 3 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	var svc *yt.Service
	if cfg.UseOfficialAPI || cfg.OAuthToken != "" {
		var err error
		svc, err = newYouTubeService(ctx, cfg.APIKey, cfg.OAuthToken)
		if err != nil {
			return nil, err
		}
	}

	reader := cfg.Strategy
	if reader == nil {
		if cfg.UseOfficialAPI {
			reader = &apiStrategy{
				svc:          svc,
				liveChatIDs:  cfg.LiveChatIDs,
				pollInterval: cfg.PollInterval,
				logger:       logger,
			}
		} else {
			reader = newInnerTubeStrategy(cfg.VideoIDs, cfg.PollInterval, cfg.BaseURL, logger)
		}
	}

	return &Adapter{cfg: cfg, reader: reader, svc: svc, logger: logger}, nil
}

func newYouTubeService(ctx context.Context, apiKey, oauthToken string) (*yt.Service, error) {
	var opts []option.ClientOption
	switch {
	case oauthToken != "":
		ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: oauthToken})
		opts = append(opts, option.WithTokenSource(ts))
	case apiKey != "":
		opts = append(opts, option.WithAPIKey(apiKey))
	default:
		return nil, errors.New("youtube official API requires api_key or oauth_token")
	}
	svc, err := yt.NewService(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("create youtube service: %w", err)
	}
	return svc, nil
}

func (a *Adapter) Platform() chat.Platform {
	return chat.PlatformYouTube
}

func (a *Adapter) Run(ctx context.Context, out chan<- chat.Message) error {
	return a.reader.Read(ctx, out)
}

func (a *Adapter) Send(ctx context.Context, channel, text string) error {
	if a.cfg.OAuthToken == "" || a.svc == nil {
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

// apiStrategy polls the official YouTube Data API v3 (feature-flagged via use_official_api).
type apiStrategy struct {
	svc          *yt.Service
	liveChatIDs  []string
	pollInterval time.Duration
	logger       *slog.Logger
}

func (s *apiStrategy) Read(ctx context.Context, out chan<- chat.Message) error {
	if len(s.liveChatIDs) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	var wg sync.WaitGroup
	for _, chatID := range s.liveChatIDs {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			s.pollLoop(ctx, id, out)
		}(chatID)
	}
	wg.Wait()
	return ctx.Err()
}

func (s *apiStrategy) pollLoop(ctx context.Context, liveChatID string, out chan<- chat.Message) {
	// shortcut: Data API v3 polling consumes ~5 quota units/request; default InnerTube strategy avoids quota, or upgrade to liveChatMessages.streamList.
	var pageToken string
	for {
		call := s.svc.LiveChatMessages.List(liveChatID, []string{"snippet", "authorDetails"}).Context(ctx)
		if pageToken != "" {
			call = call.PageToken(pageToken)
		}
		resp, err := call.Do()
		wait := s.pollInterval
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.logger.Warn("youtube api poll failed", "live_chat_id", liveChatID, "err", err)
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
