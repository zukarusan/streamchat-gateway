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
	slot := time.Date(2026, 12, 30, 0, 0, 30, 0, time.UTC)
	hub.Publish(chat.Message{ID: "range1", Platform: chat.PlatformYouTube, Channel: "ch3", Username: "cara", Text: "midnight", Event: chat.EventChat, Timestamp: slot})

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

	// Query by explicit [from, to] time range (00:00 to 00:01).
	rResp, err := http.Get(ts.URL + "/v1/chats?from=2026-12-30T00:00:00Z&to=2026-12-30T00:01:00Z")
	if err != nil {
		t.Fatalf("GET /v1/chats range: %v", err)
	}
	var rangeRes struct {
		Messages []chat.Message `json:"messages"`
	}
	_ = json.NewDecoder(rResp.Body).Decode(&rangeRes)
	_ = rResp.Body.Close()
	if len(rangeRes.Messages) != 1 || rangeRes.Messages[0].ID != "range1" {
		t.Fatalf("unexpected range result: %+v", rangeRes.Messages)
	}

	// Reject inverted range.
	badResp, err := http.Get(ts.URL + "/v1/chats?from=2026-12-30T00:02:00Z&to=2026-12-30T00:01:00Z")
	if err != nil || badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on inverted range, got %v %v", badResp, err)
	}
	_ = badResp.Body.Close()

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

	// Timed recording: POST /v1/recordings -> SSE event: recording -> GET /v1/recordings/{id}.
	recStreamCtx, recCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer recCancel()
	recSReq, _ := http.NewRequestWithContext(recStreamCtx, http.MethodGet, ts.URL+"/v1/chats/stream?event=recording", nil)
	recSRes, err := http.DefaultClient.Do(recSReq)
	if err != nil {
		t.Fatalf("GET recording SSE: %v", err)
	}
	defer func() { _ = recSRes.Body.Close() }()

	recRes, err := http.Post(ts.URL+"/v1/recordings", "application/json", bytes.NewBufferString(`{"duration":"120ms"}`))
	if err != nil || recRes.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /v1/recordings = %v, %v", recRes, err)
	}
	var started chat.Recording
	_ = json.NewDecoder(recRes.Body).Decode(&started)
	_ = recRes.Body.Close()

	hub.Publish(chat.Message{ID: "rec-msg", Platform: chat.PlatformTwitch, Username: "u", Text: "recorded", Event: chat.EventChat})

	recScanner := bufio.NewScanner(recSRes.Body)
	var recEventLine string
	for recScanner.Scan() {
		line := recScanner.Text()
		if strings.HasPrefix(line, "data: ") {
			recEventLine = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if !strings.Contains(recEventLine, started.ID) || !strings.Contains(recEventLine, "rec-msg") {
		t.Fatalf("expected recording SSE event with id %q and rec-msg, got %q", started.ID, recEventLine)
	}

	getRecRes, err := http.Get(ts.URL + "/v1/recordings/" + started.ID)
	if err != nil || getRecRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/recordings/%s = %v, %v", started.ID, getRecRes, err)
	}
	var fetched chat.Recording
	_ = json.NewDecoder(getRecRes.Body).Decode(&fetched)
	_ = getRecRes.Body.Close()
	if !fetched.Done || len(fetched.Messages) == 0 {
		t.Fatalf("expected done recording with messages, got %+v", fetched)
	}
}

func TestHTTPStateAndIngestEvents(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})
	hub.SetServiceStatus(chat.ServiceStatus{
		TypeID:                "twitch",
		InstanceID:            "default",
		Name:                  "twitch",
		Enabled:               true,
		ConnectionState:       chat.StateConnected,
		Viewers:               25,
		ViewersCounterEnabled: true,
		Followers:             100,
	})
	hub.SetServiceStatus(chat.ServiceStatus{
		TypeID:                "kick",
		InstanceID:            "default",
		Name:                  "kick",
		Enabled:               true,
		ConnectionState:       chat.StateConnecting,
		Viewers:               -1,
		ViewersCounterEnabled: true,
		Followers:             -1,
	})

	ts := httptest.NewServer(New(hub, "secret").Handler())
	defer ts.Close()

	// GET /v1/state
	stateRes, err := http.Get(ts.URL + "/v1/state")
	if err != nil || stateRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/state = %v, %v", stateRes, err)
	}
	var snap chat.StateSnapshot
	_ = json.NewDecoder(stateRes.Body).Decode(&snap)
	_ = stateRes.Body.Close()
	if snap.Viewers != 25 || len(snap.Services) != 2 {
		t.Fatalf("unexpected state snapshot: %+v", snap)
	}

	// POST /v1/events requires Bearer auth when admin_token is set.
	single := `{"id":"e1","platform":"twitch","channel":"c","username":"alice","text":"hello"}`
	unauthRes, err := http.Post(ts.URL+"/v1/events", "application/json", bytes.NewBufferString(single))
	if err != nil || unauthRes.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %v %v", unauthRes, err)
	}
	_ = unauthRes.Body.Close()

	postEvents := func(body string) (*http.Response, error) {
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/events", bytes.NewBufferString(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer secret")
		req.Header.Set("Content-Type", "application/json")
		return http.DefaultClient.Do(req)
	}

	// Malformed JSON and non-object/non-array payloads return 400.
	for _, bad := range []string{`{bad`, ``, `null`, `"str"`} {
		res, err := postEvents(bad)
		if err != nil || res.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected 400 for body %q, got %v %v", bad, res, err)
		}
		_ = res.Body.Close()
	}

	// Single object ingest.
	res, err := postEvents(single)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("POST single event = %v, %v", res, err)
	}
	var ir chat.IngestResult
	_ = json.NewDecoder(res.Body).Decode(&ir)
	_ = res.Body.Close()
	if len(ir.Added) != 1 || ir.Added[0] != "e1" {
		t.Fatalf("unexpected single ingest result: %+v", ir)
	}

	// Array ingest: duplicate ignore + new message + edit.
	batch := `[
		{"id":"e1","platform":"twitch","channel":"c","username":"alice","text":"dup"},
		{"id":"e2","platform":"kick","channel":"c","username":"bob","text":"hi"},
		{"id":"e1","platform":"twitch","channel":"c","text":"hello v2","edited":true}
	]`
	bRes, err := postEvents(batch)
	if err != nil || bRes.StatusCode != http.StatusOK {
		t.Fatalf("POST batch events = %v, %v", bRes, err)
	}
	var bir chat.IngestResult
	_ = json.NewDecoder(bRes.Body).Decode(&bir)
	_ = bRes.Body.Close()
	if len(bir.Added) != 1 || bir.Added[0] != "e2" ||
		len(bir.Ignored) != 1 || bir.Ignored[0] != "e1" ||
		len(bir.Updated) != 1 || bir.Updated[0] != "e1" {
		t.Fatalf("unexpected batch ingest result: %+v", bir)
	}
}
