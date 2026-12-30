package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
	"github.com/zukarusan/streamchat-gateway/config"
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

	// Timed recording: POST /v1/recordings requires auth -> SSE event: recording -> GET /v1/recordings/{id}.
	unauthRecRes, err := http.Post(ts.URL+"/v1/recordings", "application/json", bytes.NewBufferString(`{"duration":"120ms"}`))
	if err != nil || unauthRecRes.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token on POST /v1/recordings, got %v %v", unauthRecRes, err)
	}
	_ = unauthRecRes.Body.Close()

	recStreamCtx, recCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer recCancel()
	recSReq, _ := http.NewRequestWithContext(recStreamCtx, http.MethodGet, ts.URL+"/v1/chats/stream?event=recording", nil)
	recSRes, err := http.DefaultClient.Do(recSReq)
	if err != nil {
		t.Fatalf("GET recording SSE: %v", err)
	}
	defer func() { _ = recSRes.Body.Close() }()

	recReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/recordings", bytes.NewBufferString(`{"duration":"120ms"}`))
	recReq.Header.Set("Authorization", "Bearer secret")
	recReq.Header.Set("Content-Type", "application/json")
	recRes, err := http.DefaultClient.Do(recReq)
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

func TestHTTPConnectionsAPI(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})

	// Nil manager: GET returns empty list, POST/DELETE require auth then return 501.
	nilSrv := httptest.NewServer(New(hub, "secret").Handler())
	defer nilSrv.Close()

	listRes, err := http.Get(nilSrv.URL + "/v1/connections")
	if err != nil || listRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/connections (nil cm) = %v, %v", listRes, err)
	}
	var listBody struct {
		Connections []chat.ConnectionInfo `json:"connections"`
	}
	_ = json.NewDecoder(listRes.Body).Decode(&listBody)
	_ = listRes.Body.Close()
	if listBody.Connections == nil || len(listBody.Connections) != 0 {
		t.Fatalf("expected empty non-nil connections slice, got %+v", listBody.Connections)
	}

	doReq := func(method, url, token, body string, out any) int {
		t.Helper()
		req, err := http.NewRequest(method, url, bytes.NewBufferString(body))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, url, err)
		}
		defer func() { _ = res.Body.Close() }()
		if out != nil {
			_ = json.NewDecoder(res.Body).Decode(out)
		}
		return res.StatusCode
	}

	if code := doReq(http.MethodPost, nilSrv.URL+"/v1/connections", "", `{"platform":"kick","target":"123"}`, nil); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", code)
	}
	if code := doReq(http.MethodPost, nilSrv.URL+"/v1/connections", "secret", `{"platform":"kick","target":"123"}`, nil); code != http.StatusNotImplemented {
		t.Fatalf("expected 501 with nil manager, got %d", code)
	}
	if code := doReq(http.MethodDelete, nilSrv.URL+"/v1/connections/kick:123", "secret", "", nil); code != http.StatusNotImplemented {
		t.Fatalf("expected 501 delete with nil manager, got %d", code)
	}

	// Configured ConnectionManager with max 1 runtime slot.
	cm := chat.NewConnectionManager(context.Background(), hub, func(_ context.Context, p chat.Platform, target string) (chat.Adapter, error) {
		if target == "999" {
			return nil, chat.ErrUnknownPlatform
		}
		return &fakeSender{platform: p}, nil
	}, chat.WithMaxConnections(1))
	defer cm.Wait()
	cm.RegisterStatic(chat.PlatformTwitch, "staticch")

	srv := New(hub, "secret")
	srv.SetConnectionManager(cm)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Unauthenticated GET lists static connection.
	listBody.Connections = nil
	if code := doReq(http.MethodGet, ts.URL+"/v1/connections", "", "", &listBody); code != http.StatusOK || len(listBody.Connections) != 1 || listBody.Connections[0].Source != "static" {
		t.Fatalf("unexpected GET /v1/connections: status=%d body=%+v", code, listBody)
	}

	// 400 invalid input.
	if code := doReq(http.MethodPost, ts.URL+"/v1/connections", "secret", `{"platform":"kick","target":"not-a-number"}`, nil); code != http.StatusBadRequest {
		t.Fatalf("expected 400 invalid input, got %d", code)
	}

	// 404 unknown platform from factory.
	if code := doReq(http.MethodPost, ts.URL+"/v1/connections", "secret", `{"platform":"kick","target":"999"}`, nil); code != http.StatusNotFound {
		t.Fatalf("expected 404 unknown platform, got %d", code)
	}

	// 201 create YouTube connection via URL.
	var created chat.ConnectionInfo
	if code := doReq(http.MethodPost, ts.URL+"/v1/connections", "secret", `{"platform":"youtube","target":"https://youtu.be/dQw4w9WgXcQ"}`, &created); code != http.StatusCreated || created.ID != "youtube:dQw4w9WgXcQ" || created.Source != "runtime" {
		t.Fatalf("expected 201 youtube connection, got status=%d body=%+v", code, created)
	}

	// 409 duplicate with existing id.
	var dupBody map[string]string
	if code := doReq(http.MethodPost, ts.URL+"/v1/connections", "secret", `{"platform":"youtube","target":"dQw4w9WgXcQ"}`, &dupBody); code != http.StatusConflict || dupBody["id"] != "youtube:dQw4w9WgXcQ" {
		t.Fatalf("expected 409 with existing id, got status=%d body=%+v", code, dupBody)
	}

	// 429 cap reached.
	if code := doReq(http.MethodPost, ts.URL+"/v1/connections", "secret", `{"platform":"kick","target":"123"}`, nil); code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 cap reached, got %d", code)
	}

	// 409 deleting static, 404 deleting missing, 401 without token, 200 deleting runtime.
	if code := doReq(http.MethodDelete, ts.URL+"/v1/connections/twitch:staticch", "secret", "", nil); code != http.StatusConflict {
		t.Fatalf("expected 409 deleting static, got %d", code)
	}
	if code := doReq(http.MethodDelete, ts.URL+"/v1/connections/kick:missing", "secret", "", nil); code != http.StatusNotFound {
		t.Fatalf("expected 404 deleting missing, got %d", code)
	}
	if code := doReq(http.MethodDelete, ts.URL+"/v1/connections/youtube:dQw4w9WgXcQ", "", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 deleting without token, got %d", code)
	}
	var delBody map[string]any
	if code := doReq(http.MethodDelete, ts.URL+"/v1/connections/youtube:dQw4w9WgXcQ", "secret", "", &delBody); code != http.StatusOK || delBody["ok"] != true || delBody["id"] != "youtube:dQw4w9WgXcQ" {
		t.Fatalf("expected 200 deleting runtime, got status=%d body=%+v", code, delBody)
	}
}

func TestHTTPVideoIDAliasFilter(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 20})
	now := time.Now().UTC()
	recTime := now.Add(-2 * time.Minute)
	hub.Publish(chat.Message{ID: "a", Platform: chat.PlatformYouTube, Channel: "vidA", Username: "u1", Text: "bword-a", Event: chat.EventChat, Timestamp: recTime})
	hub.Publish(chat.Message{ID: "b", Platform: chat.PlatformYouTube, Channel: "vidB", Username: "u2", Text: "bword-b", Event: chat.EventChat, Timestamp: recTime})
	hub.Publish(chat.Message{ID: "c", Platform: chat.PlatformYouTube, Channel: "vidC", Username: "u3", Text: "bword-c", Event: chat.EventChat, Timestamp: recTime})

	ts := httptest.NewServer(New(hub, "").Handler())
	defer ts.Close()

	// GET /v1/chats?channel=vidA&video_id=vidB
	resp, err := http.Get(ts.URL + "/v1/chats?channel=vidA&video_id=vidB,")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/chats alias = %v, %v", resp, err)
	}
	var qRes struct {
		Messages []chat.Message `json:"messages"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&qRes)
	_ = resp.Body.Close()
	if len(qRes.Messages) != 2 || qRes.Messages[0].ID != "a" || qRes.Messages[1].ID != "b" {
		t.Fatalf("unexpected alias query messages: %+v", qRes.Messages)
	}

	// GET /v1/chats/stream?video_id=vidA,vidB
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/chats/stream?video_id=vidA,vidB", nil)
	sres, err := http.DefaultClient.Do(sreq)
	if err != nil {
		t.Fatalf("GET SSE video_id: %v", err)
	}
	defer func() { _ = sres.Body.Close() }()

	go func() {
		time.Sleep(50 * time.Millisecond)
		hub.Publish(chat.Message{ID: "skip-c", Platform: chat.PlatformYouTube, Channel: "vidC", Username: "u", Text: "nope"})
		hub.Publish(chat.Message{ID: "hit-b", Platform: chat.PlatformYouTube, Channel: "vidB", Username: "u", Text: "yes"})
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
	if !strings.Contains(dataLine, `"id":"hit-b"`) {
		t.Fatalf("expected SSE hit-b, got %q", dataLine)
	}

	// POST /v1/recordings merges query video_id with JSON filter; body contains wins over query contains.
	past := recTime.Add(-30 * time.Second).Format(time.RFC3339)
	recBody := `{"start_at":"` + past + `","duration":"1m","filter":{"channels":["vidB"],"contains":"bword"}}`
	recRes, err := http.Post(ts.URL+"/v1/recordings?video_id=vidA&contains=qword", "application/json", bytes.NewBufferString(recBody))
	if err != nil || recRes.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/recordings merge = %v, %v", recRes, err)
	}
	var started chat.Recording
	_ = json.NewDecoder(recRes.Body).Decode(&started)
	_ = recRes.Body.Close()

	// Both vidA (from query video_id) and vidB (from JSON channels) match body contains "bword"; vidC is excluded.
	if !started.Done || len(started.Messages) != 2 || started.Messages[0].ID != "a" || started.Messages[1].ID != "b" {
		t.Fatalf("expected merged recording to capture messages a and b, got %+v", started)
	}
}

func TestHTTPRuntimeConfigAPI(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 20})

	// Nil runtime config returns 501 (after auth check on PATCH).
	nilSrv := httptest.NewServer(New(hub, "secret").Handler())
	defer nilSrv.Close()

	if res, err := http.Get(nilSrv.URL + "/v1/config"); err != nil || res.StatusCode != http.StatusNotImplemented {
		t.Fatalf("GET /v1/config (nil) = %v, %v", res, err)
	} else {
		_ = res.Body.Close()
	}

	reqUnauth, _ := http.NewRequest(http.MethodPatch, nilSrv.URL+"/v1/config", bytes.NewBufferString(`{}`))
	if res, err := http.DefaultClient.Do(reqUnauth); err != nil || res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("PATCH /v1/config (nil, no auth) = %v, %v", res, err)
	} else {
		_ = res.Body.Close()
	}

	reqAuthNil, _ := http.NewRequest(http.MethodPatch, nilSrv.URL+"/v1/config", bytes.NewBufferString(`{}`))
	reqAuthNil.Header.Set("Authorization", "Bearer secret")
	if res, err := http.DefaultClient.Do(reqAuthNil); err != nil || res.StatusCode != http.StatusNotImplemented {
		t.Fatalf("PATCH /v1/config (nil, auth) = %v, %v", res, err)
	} else {
		_ = res.Body.Close()
	}

	cfg := config.Config{
		Server: config.ServerConfig{
			HTTPAddr:   ":18080",
			GRPCAddr:   ":19090",
			AdminToken: "secret-admin-token",
		},
		Hub: config.HubConfig{HistorySize: 20},
		PubSub: config.PubSubConfig{
			PublishFilter: chat.Filter{Events: []chat.EventType{chat.EventSuperchat}},
		},
		Emotes: config.EmotesConfig{Enabled: false, TTL: time.Hour},
		Media:  config.MediaConfig{Enabled: false, MaxBytes: 5 << 20, Secret: "secret-media-hmac"},
		Platforms: config.PlatformConfig{
			Twitch:  config.TwitchConfig{Enabled: true, Username: "bot", OAuthToken: "oauth:secret-twitch"},
			YouTube: config.YouTubeConfig{PollInterval: 3 * time.Second, APIKey: "secret-yt-key", OAuthToken: "secret-yt-oauth"},
			Kick:    config.KickConfig{UserAccessToken: "secret-kick-token"},
		},
	}
	rtCfg := config.NewRuntimeConfigManager(cfg, config.RuntimeConfigHooks{
		OnFilter:        hub.SetIngressPolicy,
		OnPublishFilter: hub.SetPublishFilter,
	})

	srv := New(hub, "secret-admin-token")
	srv.SetRuntimeConfig(rtCfg)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// GET /v1/config returns 200 and contains zero secrets.
	getRes, err := http.Get(ts.URL + "/v1/config")
	if err != nil || getRes.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/config = %v, %v", getRes, err)
	}
	getBytes, _ := io.ReadAll(getRes.Body)
	_ = getRes.Body.Close()
	getBody := string(getBytes)
	for _, secret := range []string{"secret-admin-token", "secret-media-hmac", "oauth:secret-twitch", "secret-yt-key", "secret-yt-oauth", "secret-kick-token"} {
		if strings.Contains(getBody, secret) {
			t.Fatalf("GET /v1/config leaked secret %q: %s", secret, getBody)
		}
	}

	patchCfg := func(token, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPatch, ts.URL+"/v1/config", bytes.NewBufferString(body))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("PATCH /v1/config: %v", err)
		}
		defer func() { _ = res.Body.Close() }()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, b
	}

	// Missing / wrong token -> 401.
	if code, _ := patchCfg("", `{"media":{"enabled":true}}`); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", code)
	}
	if code, _ := patchCfg("wrong", `{"media":{"enabled":true}}`); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", code)
	}

	// Invalid regex / secret field / restart_required / unknown field -> 400.
	for _, bad := range []string{
		`{"filter":{"blocked_regex":["("]}}`,
		`{"admin_token":"x"}`,
		`{"platforms":{"twitch":{"oauth_token":"x"}}}`,
		`{"restart_required":{"http_addr":":9000"}}`,
		`{"unknown_key":123}`,
	} {
		if code, _ := patchCfg("secret-admin-token", bad); code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d", bad, code)
		}
	}

	// Oversized patch (> 64 KiB) -> 413.
	tooBig := `{"filter":{"blocked_words":["` + strings.Repeat("a", 65*1024) + `"]}}`
	if code, _ := patchCfg("secret-admin-token", tooBig); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", code)
	}

	// Valid patch updates filter and pubsub.publish_filter live.
	validPatch := `{
		"filter": {"blocked_words": ["badword"], "blocked_regex": ["(?i)scam\\d+"]},
		"pubsub": {"publish_filter": {"events": ["chat"]}}
	}`
	code, body := patchCfg("secret-admin-token", validPatch)
	if code != http.StatusOK {
		t.Fatalf("expected 200 on valid patch, got %d: %s", code, string(body))
	}
	var snap config.RuntimeConfig
	if err := json.Unmarshal(body, &snap); err != nil {
		t.Fatalf("decode patch response: %v", err)
	}
	if len(snap.Filter.BlockedWords) != 1 || snap.Filter.BlockedWords[0] != "badword" {
		t.Fatalf("unexpected updated filter: %+v", snap.Filter)
	}

	// Subscribe to SSE stream and verify live hub.Publish honors new filter + publish_filter.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/chats/stream", nil)
	sres, err := http.DefaultClient.Do(sreq)
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	defer func() { _ = sres.Body.Close() }()

	go func() {
		time.Sleep(50 * time.Millisecond)
		// Blocked by updated filter word/regex.
		hub.Publish(chat.Message{ID: "blk1", Platform: chat.PlatformTwitch, Username: "u1", Text: "contains badword", Event: chat.EventChat})
		hub.Publish(chat.Message{ID: "blk2", Platform: chat.PlatformTwitch, Username: "u2", Text: "visit scam99", Event: chat.EventChat})
		// Allowed in history, but excluded by updated publish_filter (events=["chat"]).
		hub.Publish(chat.Message{ID: "hist-only", Platform: chat.PlatformTwitch, Username: "vip", Text: "$10", Event: chat.EventSuperchat})
		// Allowed in both history and pub/sub.
		hub.Publish(chat.Message{ID: "live-chat", Platform: chat.PlatformTwitch, Username: "u3", Text: "hello world", Event: chat.EventChat})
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
	if !strings.Contains(dataLine, `"id":"live-chat"`) {
		t.Fatalf("expected SSE live-chat after runtime patch, got %q", dataLine)
	}

	hist := hub.LatestN(10, chat.Filter{})
	if len(hist) != 2 || hist[0].ID != "hist-only" || hist[1].ID != "live-chat" {
		t.Fatalf("expected only [hist-only, live-chat] in history, got %+v", hist)
	}
}

func TestHTTPRuntimeConfigSaveAPI(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 20})

	// Nil runtime config returns 401 without auth and 501 with auth.
	nilSrv := httptest.NewServer(New(hub, "secret").Handler())
	defer nilSrv.Close()

	postSave := func(url, token string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, url+"/v1/config/save", nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/config/save: %v", err)
		}
		defer func() { _ = res.Body.Close() }()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, b
	}

	if code, _ := postSave(nilSrv.URL, ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth, got %d", code)
	}
	if code, _ := postSave(nilSrv.URL, "secret"); code != http.StatusNotImplemented {
		t.Fatalf("expected 501 with nil runtimeCfg, got %d", code)
	}

	cfg := config.Config{
		Server: config.ServerConfig{
			HTTPAddr:   ":18080",
			GRPCAddr:   ":19090",
			AdminToken: "secret-admin-token",
		},
		Hub:    config.HubConfig{HistorySize: 20},
		Emotes: config.EmotesConfig{Enabled: false, TTL: time.Hour},
		Media:  config.MediaConfig{Enabled: false, MaxBytes: 5 << 20, Secret: "secret-media-hmac"},
		Platforms: config.PlatformConfig{
			Twitch:  config.TwitchConfig{Enabled: true, Channels: []string{"static_ch"}, Username: "bot", OAuthToken: "oauth:secret-twitch"},
			YouTube: config.YouTubeConfig{VideoIDs: []string{"vid123"}, PollInterval: 3 * time.Second, APIKey: "secret-yt-key", OAuthToken: "secret-yt-oauth"},
			Kick:    config.KickConfig{ChatroomIDs: []string{"98765"}, UserAccessToken: "secret-kick-token"},
		},
	}
	rtCfg := config.NewRuntimeConfigManager(cfg, config.RuntimeConfigHooks{})
	srv := New(hub, "secret-admin-token")
	srv.SetRuntimeConfig(rtCfg)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Auth required on POST /v1/config/save.
	if code, _ := postSave(ts.URL, ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", code)
	}
	if code, _ := postSave(ts.URL, "wrong"); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", code)
	}

	// Missing CONFIG_PATH -> 409 Conflict.
	if code, body := postSave(ts.URL, "secret-admin-token"); code != http.StatusConflict {
		t.Fatalf("expected 409 when configPath unset, got %d: %s", code, string(body))
	}

	dir := t.TempDir()

	// Read-only file -> 409 Conflict.
	roPath := filepath.Join(dir, "readonly.yaml")
	if err := os.WriteFile(roPath, []byte("hub:\n  history_size: 20\n"), 0o600); err != nil {
		t.Fatalf("WriteFile roPath: %v", err)
	}
	if err := os.Chmod(roPath, 0o444); err != nil {
		t.Fatalf("Chmod roPath: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(roPath, 0o600) })
	rtCfg.SetConfigPath(roPath)
	if code, body := postSave(ts.URL, "secret-admin-token"); code != http.StatusConflict {
		t.Fatalf("expected 409 on read-only file, got %d: %s", code, string(body))
	}

	// Symlink target -> 409 Conflict.
	t.Run("symlink_readonly", func(t *testing.T) {
		targetPath := filepath.Join(dir, "target.yaml")
		if err := os.WriteFile(targetPath, []byte("hub:\n  history_size: 20\n"), 0o600); err != nil {
			t.Fatalf("WriteFile targetPath: %v", err)
		}
		linkPath := filepath.Join(dir, "link.yaml")
		if err := os.Symlink(targetPath, linkPath); err != nil {
			t.Skipf("symlinks unsupported in this environment: %v", err)
		}
		rtCfg.SetConfigPath(linkPath)
		if code, body := postSave(ts.URL, "secret-admin-token"); code != http.StatusConflict {
			t.Fatalf("expected 409 on symlink target, got %d: %s", code, string(body))
		}
	})

	// Patch runtime config and save to writable path -> 200 and clean roundtrip.
	savePath := filepath.Join(dir, "config.yaml")
	rtCfg.SetConfigPath(savePath)

	patchReq, _ := http.NewRequest(http.MethodPatch, ts.URL+"/v1/config", bytes.NewBufferString(`{"filter":{"blocked_words":["spamword"]},"media":{"enabled":true}}`))
	patchReq.Header.Set("Authorization", "Bearer secret-admin-token")
	patchReq.Header.Set("Content-Type", "application/json")
	patchRes, err := http.DefaultClient.Do(patchReq)
	if err != nil {
		t.Fatalf("PATCH /v1/config: %v", err)
	}
	_ = patchRes.Body.Close()
	if patchRes.StatusCode != http.StatusOK {
		t.Fatalf("PATCH /v1/config = %d", patchRes.StatusCode)
	}

	code, body := postSave(ts.URL, "secret-admin-token")
	if code != http.StatusOK {
		t.Fatalf("expected 200 on valid save, got %d: %s", code, string(body))
	}
	var saveResp struct {
		OK   bool   `json:"ok"`
		File string `json:"file"`
	}
	if err := json.Unmarshal(body, &saveResp); err != nil {
		t.Fatalf("decode save response: %v", err)
	}
	if !saveResp.OK || saveResp.File != "config.yaml" {
		t.Fatalf("unexpected save response: %+v", saveResp)
	}

	raw, err := os.ReadFile(savePath)
	if err != nil {
		t.Fatalf("ReadFile(savePath): %v", err)
	}
	for _, secret := range []string{"secret-admin-token", "secret-media-hmac", "oauth:secret-twitch", "secret-yt-key", "secret-yt-oauth", "secret-kick-token", "admin_token", "oauth_token", "api_key", "user_access_token"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("saved YAML leaked %q", secret)
		}
	}

	loaded, err := config.Load(savePath)
	if err != nil {
		t.Fatalf("config.Load(savePath): %v", err)
	}
	if !loaded.Media.Enabled || len(loaded.Filter.BlockedWords) != 1 || loaded.Filter.BlockedWords[0] != "spamword" {
		t.Fatalf("loaded config mismatch: media=%+v filter=%+v", loaded.Media, loaded.Filter)
	}
	if len(loaded.Platforms.Twitch.Channels) != 1 || loaded.Platforms.Twitch.Channels[0] != "static_ch" ||
		len(loaded.Platforms.YouTube.VideoIDs) != 1 || loaded.Platforms.YouTube.VideoIDs[0] != "vid123" ||
		len(loaded.Platforms.Kick.ChatroomIDs) != 1 || loaded.Platforms.Kick.ChatroomIDs[0] != "98765" {
		t.Fatalf("loaded static platform targets mismatch: %+v", loaded.Platforms)
	}
}

func TestHTTPGetChatsCursorPagination(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})
	base := time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)
	for i, id := range []string{"c1", "c2", "c3", "c4", "c5"} {
		hub.Publish(chat.Message{
			ID:        id,
			Platform:  chat.PlatformTwitch,
			Channel:   "ch1",
			Username:  "alice",
			Text:      id,
			Event:     chat.EventChat,
			Timestamp: base.Add(time.Duration(i) * time.Second),
		})
	}

	ts := httptest.NewServer(New(hub, "").Handler())
	defer ts.Close()

	getIDs := func(query string) []string {
		t.Helper()
		resp, err := http.Get(ts.URL + "/v1/chats" + query)
		if err != nil {
			t.Fatalf("GET /v1/chats%s: %v", query, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /v1/chats%s status = %d", query, resp.StatusCode)
		}
		var out struct {
			Messages []chat.Message `json:"messages"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		ids := make([]string, len(out.Messages))
		for i, m := range out.Messages {
			ids[i] = m.ID
		}
		return ids
	}

	p1 := getIDs("?limit=2")
	if len(p1) != 2 || p1[0] != "c4" || p1[1] != "c5" {
		t.Fatalf("page 1 = %v, want [c4 c5]", p1)
	}
	p2 := getIDs("?before_id=" + p1[0] + "&limit=2")
	if len(p2) != 2 || p2[0] != "c2" || p2[1] != "c3" {
		t.Fatalf("page 2 = %v, want [c2 c3]", p2)
	}
	p3 := getIDs("?before_id=" + p2[0] + "&limit=2")
	if len(p3) != 1 || p3[0] != "c1" {
		t.Fatalf("page 3 = %v, want [c1]", p3)
	}
	p4 := getIDs("?before_id=" + p3[0] + "&limit=2")
	if len(p4) != 0 {
		t.Fatalf("page 4 = %v, want []", p4)
	}

	// Reject combining before_id with window or from/to.
	for _, bad := range []string{"?before_id=c3&window=5m", "?before_id=c3&from=2026-12-30T00:00:00Z"} {
		resp, err := http.Get(ts.URL + "/v1/chats" + bad)
		if err != nil || resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %v %v", bad, resp, err)
		}
		_ = resp.Body.Close()
	}
}

func TestHTTPAuthHardening(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})
	tw := &fakeSender{platform: chat.PlatformTwitch}
	hub.Register(tw)

	// Token set: missing Bearer prefix and unauthenticated StartRecording return 401.
	tokenSrv := New(hub, "secret")
	t.Run("missing bearer prefix", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/send", bytes.NewBufferString(`{"platform":"twitch","channel":"c","text":"hi"}`))
		req.Header.Set("Authorization", "secret")
		rec := httptest.NewRecorder()
		tokenSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})
	t.Run("start recording requires auth", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/recordings", bytes.NewBufferString(`{"duration":"1s"}`))
		rec := httptest.NewRecorder()
		tokenSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	// Empty ADMIN_TOKEN: non-loopback RemoteAddr returns 401 unless allow_insecure_admin is enabled.
	openSrv := New(hub, "")
	t.Run("empty token rejects non-loopback remote", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/recordings", bytes.NewBufferString(`{"duration":"1s"}`))
		req.RemoteAddr = "203.0.113.10:1234"
		rec := httptest.NewRecorder()
		openSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})
	t.Run("empty token allows loopback remote", func(t *testing.T) {
		past := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
		req := httptest.NewRequest(http.MethodPost, "/v1/recordings", bytes.NewBufferString(`{"start_at":"`+past+`","duration":"1m"}`))
		req.RemoteAddr = "127.0.0.1:4321"
		rec := httptest.NewRecorder()
		openSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
	})
	t.Run("allow_insecure_admin allows non-loopback remote", func(t *testing.T) {
		insecureSrv := New(hub, "")
		insecureSrv.SetAllowInsecureAdmin(true)
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/send", bytes.NewBufferString(`{"platform":"twitch","channel":"c","text":"hi"}`))
		req.RemoteAddr = "203.0.113.10:1234"
		rec := httptest.NewRecorder()
		insecureSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
	})
}
