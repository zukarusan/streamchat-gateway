package kick

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"github.com/zukarusan/streamchat-gateway/chat"
)

const (
	defaultWebBaseURL     = "https://web.kick.com"
	defaultCentrifugoURL  = "wss://realtime.us-east-1.platform.kick.com/connection/websocket"
	maxNegotiateBodyBytes = 64 << 10
	kickHTTPTimeout       = 10 * time.Second
)

type negotiateRequest struct {
	Client struct {
		ID   string `json:"id"`
		Type string `json:"type"`
	} `json:"client"`
	Capabilities struct {
		AcceptedProviders []struct {
			Provider string `json:"provider"`
		} `json:"accepted_providers"`
	} `json:"capabilities"`
}

type negotiateResponse struct {
	URL        string `json:"url"`
	WSURL      string `json:"ws_url"`
	Connection struct {
		URL   string `json:"url"`
		WSURL string `json:"ws_url"`
	} `json:"connection"`
	Data struct {
		URL        string `json:"url"`
		WSURL      string `json:"ws_url"`
		Connection struct {
			URL   string `json:"url"`
			WSURL string `json:"ws_url"`
		} `json:"connection"`
	} `json:"data"`
}

type tokenResponse struct {
	Token string `json:"token"`
	Data  struct {
		Token string `json:"token"`
	} `json:"data"`
}

type centrifugoConnect struct {
	Token string `json:"token,omitempty"`
}

type centrifugoFrame struct {
	Channel string          `json:"channel"`
	Data    json.RawMessage `json:"data"`
	Push    *struct {
		Channel string `json:"channel"`
		Pub     *struct {
			Data json.RawMessage `json:"data"`
		} `json:"pub"`
	} `json:"push"`
}

type centrifugoEvent struct {
	Event   string          `json:"event"`
	Channel string          `json:"channel"`
	Data    json.RawMessage `json:"data"`
}

func (a *Adapter) connectAndReadCentrifugo(ctx context.Context, out chan<- chat.Message) error {
	httpClient := &http.Client{Timeout: kickHTTPTimeout}

	wsURL, err := a.negotiateCentrifugoURL(ctx, httpClient, a.cfg.ChatroomIDs[0])
	if err != nil {
		return err
	}
	token := a.fetchCentrifugoToken(ctx, httpClient)
	if ctx.Err() != nil {
		return ctx.Err()
	}

	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return fmt.Errorf("dial kick centrifugo: %w", err)
	}
	defer func() { _ = conn.Close() }()

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()

	connectFrame := map[string]any{
		"id":      1,
		"connect": centrifugoConnect{Token: token},
	}
	if err := conn.WriteJSON(connectFrame); err != nil {
		return fmt.Errorf("send centrifugo connect: %w", err)
	}

	for i, id := range a.cfg.ChatroomIDs {
		subFrame := map[string]any{
			"id": 2 + i,
			"subscribe": map[string]any{
				"channel": fmt.Sprintf("chatrooms.%s.v2", id),
				"flag":    1,
			},
		}
		if err := conn.WriteJSON(subFrame); err != nil {
			return fmt.Errorf("send centrifugo subscribe: %w", err)
		}
	}

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		for _, line := range bytes.Split(raw, []byte{'\n'}) {
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				continue
			}
			if bytes.Equal(line, []byte("{}")) {
				if err := conn.WriteMessage(websocket.TextMessage, []byte("{}")); err != nil {
					return err
				}
				continue
			}
			msg, ok := parseCentrifugoLine(line)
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
}

func (a *Adapter) negotiateCentrifugoURL(ctx context.Context, client *http.Client, chatroomID string) (string, error) {
	clientID, err := randomClientID()
	if err != nil {
		return "", fmt.Errorf("generate kick client id: %w", err)
	}

	var bodyReq negotiateRequest
	bodyReq.Client.ID = clientID
	bodyReq.Client.Type = "web"
	bodyReq.Capabilities.AcceptedProviders = []struct {
		Provider string `json:"provider"`
	}{{Provider: "centrifugo"}}

	payload, err := json.Marshal(bodyReq)
	if err != nil {
		return "", fmt.Errorf("marshal kick negotiate request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/api/v1/realtime/channels/%s/chat/connection", a.cfg.WebBaseURL, chatroomID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("build kick negotiate request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("kick realtime negotiate: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("kick realtime negotiate returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxNegotiateBodyBytes))
	if err != nil {
		return "", fmt.Errorf("read kick negotiate response: %w", err)
	}
	return parseNegotiateURL(body)
}

func parseNegotiateURL(body []byte) (string, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return defaultCentrifugoURL, nil
	}
	var res negotiateResponse
	if err := json.Unmarshal(trimmed, &res); err != nil {
		return "", fmt.Errorf("decode kick negotiate response: %w", err)
	}
	for _, candidate := range []string{
		res.URL,
		res.WSURL,
		res.Connection.URL,
		res.Connection.WSURL,
		res.Data.URL,
		res.Data.WSURL,
		res.Data.Connection.URL,
		res.Data.Connection.WSURL,
	} {
		if u := strings.TrimSpace(candidate); u != "" {
			return u, nil
		}
	}
	return defaultCentrifugoURL, nil
}

func (a *Adapter) fetchCentrifugoToken(ctx context.Context, client *http.Client) string {
	endpoint := a.cfg.WebBaseURL + "/api/v1/realtime/auth/connection"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader([]byte("{}")))
	if err != nil {
		return ""
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			a.logger.Debug("kick realtime auth request failed, continuing without token", "err", err)
		}
		return ""
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		a.logger.Debug("kick realtime auth returned non-2xx, continuing without token", "status", resp.StatusCode)
		return ""
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxNegotiateBodyBytes))
	if err != nil {
		return ""
	}
	var res tokenResponse
	if err := json.Unmarshal(body, &res); err != nil {
		return ""
	}
	if t := strings.TrimSpace(res.Token); t != "" {
		return t
	}
	return strings.TrimSpace(res.Data.Token)
}

func parseCentrifugoLine(line []byte) (chat.Message, bool) {
	var frame centrifugoFrame
	if err := json.Unmarshal(line, &frame); err != nil {
		return chat.Message{}, false
	}
	var (
		channel string
		payload json.RawMessage
	)
	switch {
	case frame.Push != nil && frame.Push.Pub != nil && len(frame.Push.Pub.Data) > 0:
		channel = frame.Push.Channel
		payload = frame.Push.Pub.Data
	case len(frame.Data) > 0:
		channel = frame.Channel
		payload = frame.Data
	default:
		return chat.Message{}, false
	}

	inner := unwrapJSONPayload(payload)
	if len(inner) == 0 {
		return chat.Message{}, false
	}
	var ev centrifugoEvent
	if err := json.Unmarshal(inner, &ev); err != nil {
		return chat.Message{}, false
	}
	if ev.Channel != "" {
		channel = ev.Channel
	}
	return parseKickEventData(ev.Event, channel, ev.Data)
}

func randomClientID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
