package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

type fakeSender struct {
	platform chat.Platform
	last     string
}

func (f *fakeSender) Platform() chat.Platform                        { return f.platform }
func (f *fakeSender) Run(ctx context.Context, _ chan<- chat.Message) error { <-ctx.Done(); return ctx.Err() }
func (f *fakeSender) Send(_ context.Context, ch, text string) error  { f.last = ch + ":" + text; return nil }

func TestHTTPQuerySSEAndAdminSend(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})
	tw := &fakeSender{platform: chat.PlatformTwitch}
	hub.Register(tw)

	hub.Publish(chat.Message{ID: "1", Platform: chat.PlatformTwitch, Channel: "ch1", Username: "alice", Text: "hi", Event: chat.EventChat, Timestamp: time.Now().UTC()})
	hub.Publish(chat.Message{ID: "2", Platform: chat.PlatformKick, Channel: "ch2", Username: "bob", Text: "yo", Event: chat.EventSub, Timestamp: time.Now().UTC()})

	ts := httptest.NewServer(New(hub, "secret").Handler())
	defer ts.Close()

	// Query filtered by platform.
	resp, err := http.Get(ts.URL + "/v1/chats?limit=5&window=5m&platform=kick")
	if err != nil {
		t.Fatalf("GET /v1/chats: %v", err)
	}
	var qRes struct {
		Messages []chat.Message `json:"messages"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&qRes)
	_ = resp.Body.Close()
	if len(qRes.Messages) != 1 || qRes.Messages[0].ID != "2" {
		t.Fatalf("unexpected query result: %+v", qRes.Messages)
	}

	// Admin send auth check + success.
	body := `{"platform":"twitch","channel":"ch1","text":"hello from admin"}`
	res, err := http.Post(ts.URL+"/v1/admin/send", "application/json", bytes.NewBufferString(body))
	if err != nil || res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %v %v", res, err)
	}
	_ = res.Body.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/admin/send", bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer secret")
	res, err = http.DefaultClient.Do(req)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with token, got %v %v", res, err)
	}
	_ = res.Body.Close()
	if tw.last != "ch1:hello from admin" {
		t.Fatalf("adapter sent = %q", tw.last)
	}

	// SSE filtered stream.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/chats/stream?event=superchat", nil)
	sres, err := http.DefaultClient.Do(sreq)
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	defer func() { _ = sres.Body.Close() }()

	go func() {
		time.Sleep(50 * time.Millisecond)
		hub.Publish(chat.Message{ID: "skip", Platform: chat.PlatformYouTube, Username: "x", Text: "no", Event: chat.EventChat})
		hub.Publish(chat.Message{ID: "hit", Platform: chat.PlatformYouTube, Username: "vip", Text: "$20", Event: chat.EventSuperchat})
	}()

	scanner := bufio.NewScanner(sres.Body)
	var dataLine string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			dataLine = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if !strings.Contains(dataLine, `"id":"hit"`) {
		t.Fatalf("expected SSE data for hit, got %q", dataLine)
	}
}
