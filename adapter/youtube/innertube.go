package youtube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

const (
	defaultYTBaseURL      = "https://www.youtube.com"
	defaultClientVersion  = "2.20260101.00.00"
	innerTubeUserAgent    = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	maxBootstrapBodyBytes = 4 << 20
	maxPollBodyBytes      = 2 << 20
)

var (
	reInnerTubeKey   = regexp.MustCompile(`"INNERTUBE_API_KEY":"([^"]+)"`)
	reClientVersion  = regexp.MustCompile(`"INNERTUBE_CLIENT_VERSION":"([^"]+)"`)
	reContinuation   = regexp.MustCompile(`"(?:invalidation|timed)ContinuationData":\{[^}]*"continuation":"([^"]+)"`)
	reAnyContinuaton = regexp.MustCompile(`"continuation":"([^"]+)"`)
)

// innerTubeStrategy reads live chat via YouTube's public web popout InnerTube endpoint (no Data API v3 quota).
type innerTubeStrategy struct {
	videoIDs     []string
	pollInterval time.Duration
	baseURL      string
	client       *http.Client
	logger       *slog.Logger
}

func newInnerTubeStrategy(videoIDs []string, pollInterval time.Duration, baseURL string, logger *slog.Logger) *innerTubeStrategy {
	if baseURL == "" {
		baseURL = defaultYTBaseURL
	}
	return &innerTubeStrategy{
		videoIDs:     videoIDs,
		pollInterval: pollInterval,
		baseURL:      strings.TrimRight(baseURL, "/"),
		client:       &http.Client{Timeout: 15 * time.Second},
		logger:       logger,
	}
}

func (s *innerTubeStrategy) Read(ctx context.Context, out chan<- chat.Message) error {
	if len(s.videoIDs) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	var wg sync.WaitGroup
	for _, vid := range s.videoIDs {
		wg.Add(1)
		go func(videoID string) {
			defer wg.Done()
			s.runVideo(ctx, videoID, out)
		}(vid)
	}
	wg.Wait()
	return ctx.Err()
}

func (s *innerTubeStrategy) runVideo(ctx context.Context, videoID string, out chan<- chat.Message) {
	// shortcut: InnerTube web endpoint is undocumented and read-only; flip platforms.youtube.use_official_api=true if YouTube breaks the web contract.
	for {
		err := s.streamVideo(ctx, videoID, out)
		if ctx.Err() != nil {
			return
		}
		s.logger.Warn("youtube innertube stream interrupted, retrying", "video_id", videoID, "err", err)
		if !sleepCtx(ctx, s.pollInterval) {
			return
		}
	}
}

func (s *innerTubeStrategy) streamVideo(ctx context.Context, videoID string, out chan<- chat.Message) error {
	apiKey, clientVer, continuation, err := s.bootstrap(ctx, videoID)
	if err != nil {
		return err
	}
	for continuation != "" {
		msgs, nextCont, wait, err := s.pollOnce(ctx, videoID, apiKey, clientVer, continuation)
		if err != nil {
			return err
		}
		for _, m := range msgs {
			select {
			case out <- m:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		continuation = nextCont
		if wait < s.pollInterval {
			wait = s.pollInterval
		}
		if !sleepCtx(ctx, wait) {
			return ctx.Err()
		}
	}
	return errors.New("live chat continuation ended")
}

func (s *innerTubeStrategy) bootstrap(ctx context.Context, videoID string) (apiKey, clientVer, continuation string, err error) {
	u := fmt.Sprintf("%s/live_chat?is_popout=1&v=%s", s.baseURL, url.QueryEscape(videoID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", "", "", err
	}
	req.Header.Set("User-Agent", innerTubeUserAgent)

	resp, err := s.client.Do(req)
	if err != nil {
		return "", "", "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", "", "", fmt.Errorf("bootstrap status %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBootstrapBodyBytes))
	if err != nil {
		return "", "", "", err
	}
	body := string(raw)

	keyMatch := reInnerTubeKey.FindStringSubmatch(body)
	if len(keyMatch) < 2 {
		return "", "", "", errors.New("INNERTUBE_API_KEY not found in live_chat page")
	}
	apiKey = keyMatch[1]

	clientVer = defaultClientVersion
	if verMatch := reClientVersion.FindStringSubmatch(body); len(verMatch) >= 2 {
		clientVer = verMatch[1]
	}

	if c := extractAllChatContinuation(body); c != "" {
		continuation = c
	} else if m := reContinuation.FindStringSubmatch(body); len(m) >= 2 {
		continuation = m[1]
	} else if m := reAnyContinuaton.FindStringSubmatch(body); len(m) >= 2 {
		continuation = m[1]
	}
	if continuation == "" {
		return "", "", "", errors.New("live chat continuation token not found (stream may be offline)")
	}
	return apiKey, clientVer, continuation, nil
}

func (s *innerTubeStrategy) pollOnce(ctx context.Context, videoID, apiKey, clientVer, continuation string) ([]chat.Message, string, time.Duration, error) {
	payload := map[string]any{
		"context": map[string]any{
			"client": map[string]string{
				"clientName":    "WEB",
				"clientVersion": clientVer,
			},
		},
		"continuation": continuation,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, "", 0, err
	}

	u := fmt.Sprintf("%s/youtubei/v1/live_chat/get_live_chat?key=%s", s.baseURL, url.QueryEscape(apiKey))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, "", 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", innerTubeUserAgent)

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, "", 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, "", 0, fmt.Errorf("get_live_chat status %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPollBodyBytes))
	if err != nil {
		return nil, "", 0, err
	}

	var parsed innerTubeResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, "", 0, err
	}

	cont := parsed.ContinuationContents.LiveChatContinuation
	nextCont, wait := extractContinuation(cont.Continuations)
	msgs := make([]chat.Message, 0, len(cont.Actions))
	for _, act := range cont.Actions {
		if m, ok := parseInnerTubeItem(videoID, act.AddChatItemAction.Item); ok {
			msgs = append(msgs, m)
		}
	}
	return msgs, nextCont, wait, nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

type innerTubeResponse struct {
	ContinuationContents struct {
		LiveChatContinuation struct {
			Continuations []innerTubeContinuation `json:"continuations"`
			Actions       []struct {
				AddChatItemAction struct {
					Item innerTubeItem `json:"item"`
				} `json:"addChatItemAction"`
			} `json:"actions"`
		} `json:"liveChatContinuation"`
	} `json:"continuationContents"`
}

type innerTubeContinuation struct {
	Invalidation *continuationData `json:"invalidationContinuationData"`
	Timed        *continuationData `json:"timedContinuationData"`
	Reload       *continuationData `json:"reloadContinuationData"`
}

type continuationData struct {
	Continuation string `json:"continuation"`
	TimeoutMs    int64  `json:"timeoutMs"`
}

type innerTubeItem struct {
	TextMessage    *chatItemRenderer `json:"liveChatTextMessageRenderer"`
	PaidMessage    *chatItemRenderer `json:"liveChatPaidMessageRenderer"`
	PaidSticker    *chatItemRenderer `json:"liveChatPaidStickerRenderer"`
	MembershipItem *chatItemRenderer `json:"liveChatMembershipItemRenderer"`
	GiftPurchase   *giftItemRenderer `json:"liveChatSponsorshipsGiftPurchaseAnnouncementRenderer"`
}

type chatItemRenderer struct {
	ID                      string        `json:"id"`
	TimestampUsec           string        `json:"timestampUsec"`
	AuthorExternalChannelID string        `json:"authorExternalChannelId"`
	AuthorName              simpleTextObj `json:"authorName"`
	Message                 runsObj       `json:"message"`
	HeaderSubtext           runsObj       `json:"headerSubtext"`
	PurchaseAmountText      simpleTextObj `json:"purchaseAmountText"`
	AuthorBadges            []struct {
		Badge struct {
			Tooltip string `json:"tooltip"`
			Icon    struct {
				IconType string `json:"iconType"`
			} `json:"icon"`
		} `json:"liveChatAuthorBadgeRenderer"`
	} `json:"authorBadges"`
}

type giftItemRenderer struct {
	ID                      string `json:"id"`
	TimestampUsec           string `json:"timestampUsec"`
	AuthorExternalChannelID string `json:"authorExternalChannelId"`
	Header                  struct {
		Renderer struct {
			AuthorName  simpleTextObj `json:"authorName"`
			PrimaryText runsObj       `json:"primaryText"`
		} `json:"liveChatSponsorshipsHeaderRenderer"`
	} `json:"header"`
}

type simpleTextObj struct {
	SimpleText string `json:"simpleText"`
}

type runsObj struct {
	Runs []struct {
		Text  string `json:"text"`
		Emoji *struct {
			Shortcuts []string `json:"shortcuts"`
		} `json:"emoji"`
	} `json:"runs"`
}

func extractAllChatContinuation(body string) string {
	searchFrom := 0
	if idx := strings.Index(body, `"sortFilterSubMenuRenderer"`); idx >= 0 {
		searchFrom = idx
	}
	keyIdx := strings.Index(body[searchFrom:], `"subMenuItems"`)
	if keyIdx < 0 {
		return ""
	}
	i := searchFrom + keyIdx + len(`"subMenuItems"`)
	for i < len(body) && (body[i] == ' ' || body[i] == '\t' || body[i] == '\n' || body[i] == '\r') {
		i++
	}
	if i >= len(body) || body[i] != ':' {
		return ""
	}
	i++
	for i < len(body) && (body[i] == ' ' || body[i] == '\t' || body[i] == '\n' || body[i] == '\r') {
		i++
	}
	arr := extractJSONArray(body[i:])
	if arr == "" {
		return ""
	}

	var items []struct {
		Title        string `json:"title"`
		Continuation struct {
			Reload struct {
				Continuation string `json:"continuation"`
			} `json:"reloadContinuationData"`
		} `json:"continuation"`
	}
	if err := json.Unmarshal([]byte(arr), &items); err != nil {
		return ""
	}
	for _, it := range items {
		if strings.EqualFold(strings.TrimSpace(it.Title), "live chat") && it.Continuation.Reload.Continuation != "" {
			return it.Continuation.Reload.Continuation
		}
	}
	if len(items) >= 2 && items[1].Continuation.Reload.Continuation != "" {
		return items[1].Continuation.Reload.Continuation
	}
	return ""
}

func extractJSONArray(s string) string {
	if len(s) == 0 || s[0] != '[' {
		return ""
	}
	depth := 0
	inString := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '[':
			depth++
		case ']':
			depth--
			if depth == 0 {
				return s[:i+1]
			}
		}
	}
	return ""
}

func extractContinuation(list []innerTubeContinuation) (string, time.Duration) {
	for _, c := range list {
		if c.Invalidation != nil && c.Invalidation.Continuation != "" {
			return c.Invalidation.Continuation, time.Duration(c.Invalidation.TimeoutMs) * time.Millisecond
		}
		if c.Timed != nil && c.Timed.Continuation != "" {
			return c.Timed.Continuation, time.Duration(c.Timed.TimeoutMs) * time.Millisecond
		}
		if c.Reload != nil && c.Reload.Continuation != "" {
			return c.Reload.Continuation, time.Duration(c.Reload.TimeoutMs) * time.Millisecond
		}
	}
	return "", 0
}

func parseInnerTubeItem(videoID string, item innerTubeItem) (chat.Message, bool) {
	switch {
	case item.TextMessage != nil:
		return buildInnerTubeMsg(videoID, chat.EventChat, item.TextMessage), true
	case item.PaidMessage != nil:
		return buildInnerTubeMsg(videoID, chat.EventSuperchat, item.PaidMessage), true
	case item.PaidSticker != nil:
		return buildInnerTubeMsg(videoID, chat.EventSuperchat, item.PaidSticker), true
	case item.MembershipItem != nil:
		return buildInnerTubeMsg(videoID, chat.EventSub, item.MembershipItem), true
	case item.GiftPurchase != nil:
		g := item.GiftPurchase
		return chat.Message{
			ID:        g.ID,
			Platform:  chat.PlatformYouTube,
			Channel:   videoID,
			UserID:    g.AuthorExternalChannelID,
			Username:  g.Header.Renderer.AuthorName.SimpleText,
			Text:      flattenRuns(g.Header.Renderer.PrimaryText),
			Event:     chat.EventGift,
			Timestamp: parseTimestampUsec(g.TimestampUsec),
		}, true
	default:
		return chat.Message{}, false
	}
}

func buildInnerTubeMsg(videoID string, event chat.EventType, r *chatItemRenderer) chat.Message {
	text := flattenRuns(r.Message)
	if text == "" {
		text = flattenRuns(r.HeaderSubtext)
	}
	var badges []string
	for _, b := range r.AuthorBadges {
		switch strings.ToUpper(b.Badge.Icon.IconType) {
		case "OWNER":
			badges = append(badges, "owner")
		case "MODERATOR":
			badges = append(badges, "mod")
		case "VERIFIED":
			badges = append(badges, "verified")
		default:
			if b.Badge.Tooltip != "" {
				badges = append(badges, strings.ToLower(b.Badge.Tooltip))
			}
		}
	}
	var meta map[string]string
	if r.PurchaseAmountText.SimpleText != "" {
		meta = map[string]string{"amount": r.PurchaseAmountText.SimpleText}
	}
	return chat.Message{
		ID:        r.ID,
		Platform:  chat.PlatformYouTube,
		Channel:   videoID,
		UserID:    r.AuthorExternalChannelID,
		Username:  r.AuthorName.SimpleText,
		Text:      text,
		Event:     event,
		Timestamp: parseTimestampUsec(r.TimestampUsec),
		Badges:    badges,
		Meta:      meta,
	}
}

func flattenRuns(r runsObj) string {
	var b strings.Builder
	for _, run := range r.Runs {
		if run.Text != "" {
			b.WriteString(run.Text)
		} else if run.Emoji != nil && len(run.Emoji.Shortcuts) > 0 {
			b.WriteString(run.Emoji.Shortcuts[0])
		}
	}
	return b.String()
}

func parseTimestampUsec(raw string) time.Time {
	usec, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || usec <= 0 {
		return time.Now().UTC()
	}
	return time.UnixMicro(usec).UTC()
}
