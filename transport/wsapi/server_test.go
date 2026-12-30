package wsapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/zukarusan/streamchat-gateway/chat"
)

type rawFrame struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

func dialWS(t *testing.T, serverURL string, header http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(serverURL, "http") + "/v1/ws"
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, header)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	return conn, resp, err
}

func readFrame(t *testing.T, conn *websocket.Conn) rawFrame {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	_, payload, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read ws message: %v", err)
	}
	var f rawFrame
	if err := json.Unmarshal(payload, &f); err != nil {
		t.Fatalf("unmarshal frame %q: %v", string(payload), err)
	}
	return f
}

func readNextEventFrame(t *testing.T, conn *websocket.Conn) rawFrame {
	t.Helper()
	for {
		f := readFrame(t, conn)
		if f.Type == "SERVER_ALIVE" {
			continue
		}
		return f
	}
}

func TestWSSyncEventsAndPing(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})
	hub.SetServiceStatus(chat.ServiceStatus{
		TypeID:                "twitch",
		InstanceID:            "default",
		Name:                  "twitch",
		Enabled:               true,
		ConnectionState:       chat.StateConnected,
		Viewers:               42,
		ViewersCounterEnabled: true,
		Followers:             100,
	})
	hub.Publish(chat.Message{
		ID:        "init-1",
		Platform:  chat.PlatformTwitch,
		Channel:   "ch1",
		Username:  "alice",
		Text:      "initial",
		Event:     chat.EventChat,
		Timestamp: time.Now().UTC(),
	})

	mux := http.NewServeMux()
	mux.Handle("GET /v1/ws", New(hub))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	conn, resp, err := dialWS(t, ts.URL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// 1. HELLO
	hello := readFrame(t, conn)
	if hello.Type != "HELLO" {
		t.Fatalf("frame 1 type = %q, want HELLO", hello.Type)
	}
	var hp helloPayload
	if err := json.Unmarshal(hello.Data, &hp); err != nil {
		t.Fatalf("unmarshal HELLO data: %v", err)
	}
	if hp.App.Name != "streamchat-gateway" || hp.App.Version != "0.1.0-alpha.3" {
		t.Fatalf("unexpected app info: %+v", hp.App)
	}
	if len(hp.Services) != 1 || hp.Services[0].TypeID != "twitch" {
		t.Fatalf("unexpected HELLO services: %+v", hp.Services)
	}

	// 2. STATES_CHANGED
	stateFrame := readFrame(t, conn)
	if stateFrame.Type != "STATES_CHANGED" {
		t.Fatalf("frame 2 type = %q, want STATES_CHANGED", stateFrame.Type)
	}
	var snap chat.StateSnapshot
	if err := json.Unmarshal(stateFrame.Data, &snap); err != nil {
		t.Fatalf("unmarshal STATES_CHANGED data: %v", err)
	}
	if snap.Viewers != 42 || len(snap.Services) != 1 || snap.Services[0].ConnectionState != chat.StateConnected {
		t.Fatalf("unexpected initial state snapshot: %+v", snap)
	}

	// 3. NEW_MESSAGES_RECEIVED
	msgFrame := readFrame(t, conn)
	if msgFrame.Type != "NEW_MESSAGES_RECEIVED" {
		t.Fatalf("frame 3 type = %q, want NEW_MESSAGES_RECEIVED", msgFrame.Type)
	}
	var mp messagesPayload
	if err := json.Unmarshal(msgFrame.Data, &mp); err != nil {
		t.Fatalf("unmarshal NEW_MESSAGES_RECEIVED data: %v", err)
	}
	if len(mp.Messages) != 1 || mp.Messages[0].ID != "init-1" {
		t.Fatalf("unexpected initial messages: %+v", mp.Messages)
	}

	// Unknown command is ignored; PING receives PONG with null data.
	if err := conn.WriteJSON(map[string]string{"type": "UNKNOWN_CMD"}); err != nil {
		t.Fatalf("write UNKNOWN_CMD: %v", err)
	}
	if err := conn.WriteJSON(map[string]string{"type": "PING"}); err != nil {
		t.Fatalf("write PING: %v", err)
	}
	pong := readNextEventFrame(t, conn)
	if pong.Type != "PONG" || string(pong.Data) != "null" {
		t.Fatalf("got %q %s, want PONG null", pong.Type, string(pong.Data))
	}

	// Live Publish -> NEW_MESSAGES_RECEIVED
	hub.Publish(chat.Message{
		ID:       "live-1",
		Platform: chat.PlatformKick,
		Channel:  "ch2",
		Username: "bob",
		Text:     "hello live",
		Event:    chat.EventChat,
	})
	live := readNextEventFrame(t, conn)
	if live.Type != "NEW_MESSAGES_RECEIVED" {
		t.Fatalf("live type = %q, want NEW_MESSAGES_RECEIVED", live.Type)
	}
	mp = messagesPayload{}
	if err := json.Unmarshal(live.Data, &mp); err != nil {
		t.Fatalf("unmarshal live data: %v", err)
	}
	if len(mp.Messages) != 1 || mp.Messages[0].ID != "live-1" {
		t.Fatalf("unexpected live messages: %+v", mp.Messages)
	}

	// SetServiceStatus -> STATES_CHANGED
	hub.SetServiceStatus(chat.ServiceStatus{
		TypeID:                "twitch",
		InstanceID:            "default",
		Name:                  "twitch",
		Enabled:               true,
		ConnectionState:       chat.StateConnected,
		Viewers:               99,
		ViewersCounterEnabled: true,
		Followers:             100,
	})
	st := readNextEventFrame(t, conn)
	if st.Type != "STATES_CHANGED" {
		t.Fatalf("state update type = %q, want STATES_CHANGED", st.Type)
	}
	snap = chat.StateSnapshot{}
	if err := json.Unmarshal(st.Data, &snap); err != nil {
		t.Fatalf("unmarshal updated state: %v", err)
	}
	if snap.Viewers != 99 {
		t.Fatalf("updated viewers = %d, want 99", snap.Viewers)
	}

	// IngestLocal edit -> MESSAGES_CHANGED
	hub.IngestLocal([]chat.Message{{
		ID:       "live-1",
		Platform: chat.PlatformKick,
		Channel:  "ch2",
		Text:     "edited text",
		Edited:   true,
	}})
	edited := readNextEventFrame(t, conn)
	if edited.Type != "MESSAGES_CHANGED" {
		t.Fatalf("edit type = %q, want MESSAGES_CHANGED", edited.Type)
	}
	mp = messagesPayload{}
	if err := json.Unmarshal(edited.Data, &mp); err != nil {
		t.Fatalf("unmarshal edited data: %v", err)
	}
	if len(mp.Messages) != 1 || !mp.Messages[0].Edited || mp.Messages[0].Text != "edited text" {
		t.Fatalf("unexpected edited message: %+v", mp.Messages)
	}

	// IngestLocal delete -> MESSAGES_CHANGED
	hub.IngestLocal([]chat.Message{{
		ID:              "live-1",
		Platform:        chat.PlatformKick,
		Channel:         "ch2",
		MarkedAsDeleted: true,
	}})
	deleted := readNextEventFrame(t, conn)
	if deleted.Type != "MESSAGES_CHANGED" {
		t.Fatalf("delete type = %q, want MESSAGES_CHANGED", deleted.Type)
	}
	mp = messagesPayload{}
	if err := json.Unmarshal(deleted.Data, &mp); err != nil {
		t.Fatalf("unmarshal deleted data: %v", err)
	}
	if len(mp.Messages) != 1 || !mp.Messages[0].MarkedAsDeleted {
		t.Fatalf("unexpected deleted message: %+v", mp.Messages)
	}

	// Clean disconnect should not panic subsequent publishes.
	if err := conn.Close(); err != nil {
		t.Fatalf("close ws: %v", err)
	}
	time.Sleep(25 * time.Millisecond)
	hub.Publish(chat.Message{ID: "after-close", Platform: chat.PlatformTwitch, Channel: "ch1", Username: "u", Text: "bye"})
}

func TestWSOmitsEmptySnapshotAndEmitsRemoved(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 2})
	mux := http.NewServeMux()
	mux.Handle("GET /v1/ws", New(hub))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	conn, resp, err := dialWS(t, ts.URL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if f := readFrame(t, conn); f.Type != "HELLO" {
		t.Fatalf("frame 1 = %q, want HELLO", f.Type)
	}
	if f := readFrame(t, conn); f.Type != "STATES_CHANGED" {
		t.Fatalf("frame 2 = %q, want STATES_CHANGED", f.Type)
	}

	hub.IngestLocal([]chat.Message{
		{ID: "r1", Platform: chat.PlatformTwitch, Channel: "c", Username: "u", Text: "one"},
		{ID: "r2", Platform: chat.PlatformTwitch, Channel: "c", Username: "u", Text: "two"},
		{ID: "r3", Platform: chat.PlatformTwitch, Channel: "c", Username: "u", Text: "three"},
	})

	var types []string
	for i := 0; i < 4; i++ {
		types = append(types, readNextEventFrame(t, conn).Type)
	}
	want := []string{"NEW_MESSAGES_RECEIVED", "NEW_MESSAGES_RECEIVED", "MESSAGES_REMOVED", "NEW_MESSAGES_RECEIVED"}
	for i := range want {
		if types[i] != want[i] {
			t.Fatalf("frame[%d] = %q, want %q (all=%v)", i, types[i], want[i], types)
		}
	}
}

func TestWSCheckOrigin(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 4})
	mux := http.NewServeMux()
	mux.Handle("GET /v1/ws", New(hub, "https://overlay.example.com"))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	cases := []struct {
		name   string
		origin string
		allow  bool
	}{
		{name: "empty", origin: "", allow: true},
		{name: "localhost", origin: "http://localhost:3000", allow: true},
		{name: "ipv4_loopback", origin: "http://127.0.0.1:5173", allow: true},
		{name: "ipv6_loopback", origin: "http://[::1]:8080", allow: true},
		{name: "configured", origin: "https://overlay.example.com", allow: true},
		{name: "untrusted", origin: "https://evil.example", allow: false},
		{name: "subdomain_spoof", origin: "http://localhost.evil.example", allow: false},
		{name: "non_http_scheme", origin: "file://localhost", allow: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hdr := http.Header{}
			if tc.origin != "" {
				hdr.Set("Origin", tc.origin)
			}
			conn, resp, err := dialWS(t, ts.URL, hdr)
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			if tc.allow {
				if err != nil {
					t.Fatalf("expected origin %q to be allowed, got err=%v", tc.origin, err)
				}
				_ = conn.Close()
				return
			}
			if err == nil {
				_ = conn.Close()
				t.Fatalf("expected origin %q to be rejected", tc.origin)
			}
			if resp == nil || resp.StatusCode != http.StatusForbidden {
				t.Fatalf("expected 403 for origin %q, got resp=%v err=%v", tc.origin, resp, err)
			}
		})
	}
}

func TestWSVideoIDFilter(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})
	hub.SetServiceStatus(chat.ServiceStatus{
		TypeID:          "youtube",
		InstanceID:      "default",
		Name:            "youtube",
		Enabled:         true,
		ConnectionState: chat.StateConnected,
		Viewers:         10,
	})
	now := time.Now().UTC()
	hub.Publish(chat.Message{ID: "a", Platform: chat.PlatformYouTube, Channel: "vidA", Username: "u1", Text: "one", Timestamp: now})
	hub.Publish(chat.Message{ID: "b", Platform: chat.PlatformYouTube, Channel: "vidB", Username: "u2", Text: "two", Timestamp: now})
	hub.Publish(chat.Message{ID: "c", Platform: chat.PlatformYouTube, Channel: "vidC", Username: "u3", Text: "three", Timestamp: now})

	mux := http.NewServeMux()
	mux.Handle("GET /v1/ws", New(hub))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/v1/ws?video_id=vidA,vidB"
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// HELLO and STATES_CHANGED remain unfiltered.
	if f := readFrame(t, conn); f.Type != "HELLO" {
		t.Fatalf("frame 1 = %q, want HELLO", f.Type)
	}
	if f := readFrame(t, conn); f.Type != "STATES_CHANGED" {
		t.Fatalf("frame 2 = %q, want STATES_CHANGED", f.Type)
	}

	// Snapshot includes only vidA and vidB.
	snapFrame := readFrame(t, conn)
	if snapFrame.Type != "NEW_MESSAGES_RECEIVED" {
		t.Fatalf("frame 3 = %q, want NEW_MESSAGES_RECEIVED", snapFrame.Type)
	}
	var mp messagesPayload
	if err := json.Unmarshal(snapFrame.Data, &mp); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if len(mp.Messages) != 2 || mp.Messages[0].ID != "a" || mp.Messages[1].ID != "b" {
		t.Fatalf("unexpected filtered snapshot: %+v", mp.Messages)
	}

	// Live deltas skip vidC and deliver vidA.
	hub.Publish(chat.Message{ID: "live-c", Platform: chat.PlatformYouTube, Channel: "vidC", Username: "u", Text: "skip"})
	hub.Publish(chat.Message{ID: "live-a", Platform: chat.PlatformYouTube, Channel: "vidA", Username: "u", Text: "keep"})

	live := readNextEventFrame(t, conn)
	mp = messagesPayload{}
	if err := json.Unmarshal(live.Data, &mp); err != nil {
		t.Fatalf("unmarshal live: %v", err)
	}
	if len(mp.Messages) != 1 || mp.Messages[0].ID != "live-a" {
		t.Fatalf("expected live-a, got %+v", mp.Messages)
	}
}
