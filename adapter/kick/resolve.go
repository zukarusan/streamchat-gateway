package kick

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/zukarusan/streamchat-gateway/chat"
)

const (
	defaultPublicAPIBaseURL = "https://kick.com"
	maxChannelLookupBytes   = 1 << 20 // 1 MiB
)

// ParseKickSlug extracts and validates a lowercase Kick channel slug from a handle or kick.com URL.
func ParseKickSlug(target string) (slug string, ok bool) {
	return chat.ParseKickSlug(target)
}

// ResolveChatroomID resolves a Kick channel slug to its numeric chatroom ID via Kick's public API.
func ResolveChatroomID(ctx context.Context, baseURL, slug string) (string, error) {
	parsedSlug, ok := ParseKickSlug(slug)
	if !ok {
		return "", fmt.Errorf("%w: invalid kick channel slug %q", chat.ErrInvalidInput, slug)
	}

	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = defaultPublicAPIBaseURL
	}
	if ctx == nil {
		ctx = context.Background()
	}

	reqCtx, cancel := context.WithTimeout(ctx, kickHTTPTimeout)
	defer cancel()

	endpoint := fmt.Sprintf("%s/api/v2/channels/%s", base, url.PathEscape(parsedSlug))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", fmt.Errorf("build kick channel lookup request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	client := &http.Client{Timeout: kickHTTPTimeout}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("kick channel lookup: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return "", fmt.Errorf("kick channel %q not found", parsedSlug)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("kick channel lookup returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxChannelLookupBytes))
	if err != nil {
		return "", fmt.Errorf("read kick channel response: %w", err)
	}

	var payload struct {
		Chatroom *struct {
			ID int64 `json:"id"`
		} `json:"chatroom"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", fmt.Errorf("decode kick channel response: %w", err)
	}
	if payload.Chatroom == nil || payload.Chatroom.ID <= 0 {
		return "", fmt.Errorf("kick channel %q missing valid chatroom id", parsedSlug)
	}
	return strconv.FormatInt(payload.Chatroom.ID, 10), nil
}
