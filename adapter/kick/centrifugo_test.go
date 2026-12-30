package kick

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func TestParseNegotiateURL(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{name: "empty defaults", body: "", want: defaultCentrifugoURL},
		{name: "empty object defaults", body: `{}`, want: defaultCentrifugoURL},
		{name: "url", body: `{"url":"wss://a.example/ws"}`, want: "wss://a.example/ws"},
		{name: "ws_url", body: `{"ws_url":"wss://b.example/ws"}`, want: "wss://b.example/ws"},
		{name: "connection.url", body: `{"connection":{"url":"wss://c.example/ws"}}`, want: "wss://c.example/ws"},
		{name: "data.url", body: `{"data":{"url":"wss://d.example/ws"}}`, want: "wss://d.example/ws"},
		{
			name: "connections centrifugo",
			body: `{"data":{"connections":[{"credentials":{"url":"wss://realtime.us-east-1.platform.kick.com/connection/websocket"},"provider":"centrifugo"}],"mode":"websocket"},"message":"success"}`,
			want: "wss://realtime.us-east-1.platform.kick.com/connection/websocket",
		},
		{
			name: "connections prefers centrifugo",
			body: `{"data":{"connections":[{"credentials":{"url":"wss://other.example/ws"},"provider":"pusher"},{"credentials":{"url":"wss://centri.example/ws"},"provider":"Centrifugo"}]}}`,
			want: "wss://centri.example/ws",
		},
		{
			name: "connections fallback first non-empty",
			body: `{"data":{"connections":[{"credentials":{"url":""},"provider":"centrifugo"},{"credentials":{"url":"wss://fallback.example/ws"},"provider":"custom"}]}}`,
			want: "wss://fallback.example/ws",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseNegotiateURL([]byte(tc.body))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
	if _, err := parseNegotiateURL([]byte("<html>challenge</html>")); err == nil {
		t.Fatal("expected error for invalid json negotiate response")
	}

	unsafeBodies := []struct {
		name string
		body string
	}{
		{"insecure ws", `{"url":"ws://a.example/ws"}`},
		{"userinfo", `{"url":"wss://user:pass@a.example/ws"}`},
		{"localhost", `{"url":"wss://localhost/ws"}`},
		{"loopback ipv4", `{"url":"wss://127.0.0.1/ws"}`},
		{"loopback ipv6", `{"url":"wss://[::1]/ws"}`},
		{"private ipv4", `{"url":"wss://10.0.0.1/ws"}`},
		{"metadata ip", `{"url":"wss://169.254.169.254/ws"}`},
	}
	for _, tc := range unsafeBodies {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			if got, err := parseNegotiateURL([]byte(tc.body)); err == nil {
				t.Fatalf("expected error for %s, got %q", tc.name, got)
			}
		})
	}
}

func TestCentrifugoNegotiateTokenFramesAndMessages(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srvErrs := make(chan error, 8)
	pongCh := make(chan string, 1)
	negotiatedClientID := make(chan string, 1)
	var wsURL string

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/realtime/channels/42/chat/connection", func(w http.ResponseWriter, r *http.Request) {
		var req negotiateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			srvErrs <- err
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if req.Client.ID == "" || req.Client.Type != "web" {
			srvErrs <- errors.New("unexpected negotiate client payload")
		}
		if len(req.Capabilities.AcceptedProviders) != 1 || req.Capabilities.AcceptedProviders[0].Provider != "centrifugo" {
			srvErrs <- errors.New("missing centrifugo capability")
		}
		select {
		case negotiatedClientID <- req.Client.ID:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"connections": []map[string]any{
					{
						"provider":    "centrifugo",
						"credentials": map[string]any{"url": wsURL},
					},
				},
				"mode": "websocket",
			},
			"message": "success",
		})
	})
	mux.HandleFunc("POST /api/v1/realtime/auth/connection", func(w http.ResponseWriter, r *http.Request) {
		var authReq struct {
			ClientID string `json:"client_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&authReq); err != nil {
			srvErrs <- err
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		wantClientID := <-negotiatedClientID
		if authReq.ClientID == "" || authReq.ClientID != wantClientID {
			srvErrs <- errors.New("auth client_id did not match negotiate client.id")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"token": "tok-123"},
		})
	})
	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			srvErrs <- err
			return
		}
		defer func() { _ = conn.Close() }()

		var connectFrame struct {
			ID      int `json:"id"`
			Connect struct {
				Token string `json:"token"`
			} `json:"connect"`
		}
		if err := conn.ReadJSON(&connectFrame); err != nil {
			srvErrs <- err
			return
		}
		if connectFrame.ID != 1 || connectFrame.Connect.Token != "tok-123" {
			srvErrs <- errors.New("unexpected connect frame")
		}

		var subFrame struct {
			ID        int `json:"id"`
			Subscribe struct {
				Channel string `json:"channel"`
				Flag    int    `json:"flag"`
			} `json:"subscribe"`
		}
		if err := conn.ReadJSON(&subFrame); err != nil {
			srvErrs <- err
			return
		}
		if subFrame.ID != 2 || subFrame.Subscribe.Channel != "chatrooms.42.v2" || subFrame.Subscribe.Flag != 1 {
			srvErrs <- errors.New("unexpected subscribe frame")
		}

		batch := strings.Join([]string{
			`{"id":1,"connect":{"client":"c1"}}`,
			`{}`,
			`{"push":{"channel":"chatrooms.42.v2","pub":{"data":{"event":"App\\Events\\ChatMessageEvent","data":"{\"id\":\"m1\",\"chatroom_id\":42,\"content\":\"from string\",\"created_at\":\"2026-01-01T00:00:00Z\",\"sender\":{\"id\":7,\"username\":\"alice\"}}"}}}}`,
			`{"push":{"channel":"chatrooms.42.v2","pub":{"data":{"event":"ChatMessageSentEvent","data":{"id":"m2","chatroom_id":42,"content":"from object","created_at":"2026-01-01T00:00:01Z","sender":{"id":8,"username":"bob"}}}}}}`,
			`{"channel":"chatrooms.42.v2","data":{"event":"App\\Events\\ChatMessageEvent","data":{"id":"m3","chatroom_id":42,"content":"from top","created_at":"2026-01-01T00:00:02Z","sender":{"id":9,"username":"carol"}}}}`,
		}, "\n")
		if err := conn.WriteMessage(websocket.TextMessage, []byte(batch)); err != nil {
			srvErrs <- err
			return
		}
		_, pong, err := conn.ReadMessage()
		if err == nil {
			pongCh <- strings.TrimSpace(string(pong))
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	wsURL = "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	ad, err := New(Config{
		ChatroomIDs: []string{"42"},
		WebBaseURL:  srv.URL,
	})
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	ad.allowLoopbackWS = true

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan chat.Message, 8)
	done := make(chan error, 1)
	go func() {
		done <- ad.Run(ctx, out)
	}()

	want := []struct {
		id       string
		username string
		text     string
	}{
		{id: "m1", username: "alice", text: "from string"},
		{id: "m2", username: "bob", text: "from object"},
		{id: "m3", username: "carol", text: "from top"},
	}
	for _, w := range want {
		select {
		case msg := <-out:
			if msg.ID != w.id || msg.Platform != chat.PlatformKick || msg.Channel != "42" || msg.Username != w.username || msg.Text != w.text {
				t.Fatalf("unexpected msg: got %+v, want %+v", msg, w)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for message %s", w.id)
		}
	}

	select {
	case pong := <-pongCh:
		if pong != "{}" {
			t.Fatalf("expected {} pong, got %q", pong)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for {} pong")
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for adapter shutdown")
	}

	close(srvErrs)
	for err := range srvErrs {
		t.Errorf("server assertion failed: %v", err)
	}
}

func TestCentrifugoAuthFailureDoesNotDialWS(t *testing.T) {
	cases := []struct {
		name     string
		wantErr  string
		authFunc func(w http.ResponseWriter, r *http.Request)
	}{
		{
			name:    "http 400",
			wantErr: "400",
			authFunc: func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "bad request", http.StatusBadRequest)
			},
		},
		{
			name:    "empty token",
			wantErr: "empty token",
			authFunc: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{"token": "  "},
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wsDialed atomic.Bool
			var wsURL string

			mux := http.NewServeMux()
			mux.HandleFunc("POST /api/v1/realtime/channels/99/chat/connection", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"connections": []map[string]any{
							{
								"provider":    "centrifugo",
								"credentials": map[string]any{"url": wsURL},
							},
						},
					},
				})
			})
			mux.HandleFunc("POST /api/v1/realtime/auth/connection", tc.authFunc)
			mux.HandleFunc("GET /ws", func(w http.ResponseWriter, _ *http.Request) {
				wsDialed.Store(true)
				http.Error(w, "unexpected ws dial", http.StatusInternalServerError)
			})

			srv := httptest.NewServer(mux)
			defer srv.Close()
			wsURL = "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

			ad, err := New(Config{
				ChatroomIDs: []string{"99"},
				WebBaseURL:  srv.URL,
			})
			if err != nil {
				t.Fatalf("new adapter: %v", err)
			}
			ad.allowLoopbackWS = true

			err = ad.connectAndReadCentrifugo(context.Background(), make(chan chat.Message, 1))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
			if wsDialed.Load() {
				t.Fatal("expected websocket dial to be skipped when auth fails")
			}
		})
	}
}

func TestCentrifugoNegotiateHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer srv.Close()

	ad, err := New(Config{
		ChatroomIDs: []string{"42"},
		WebBaseURL:  srv.URL,
	})
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	ad.allowLoopbackWS = true
	err = ad.connectAndReadCentrifugo(context.Background(), make(chan chat.Message, 1))
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected HTTP 403 error, got %v", err)
	}
}

func TestPusherURLOverrideSelectsPusher(t *testing.T) {
	webHit := make(chan struct{}, 1)
	webSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		webHit <- struct{}{}
		http.Error(w, "should not be called", http.StatusInternalServerError)
	}))
	defer webSrv.Close()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	pusherSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		var sub struct {
			Event string `json:"event"`
			Data  struct {
				Channel string `json:"channel"`
			} `json:"data"`
		}
		if err := conn.ReadJSON(&sub); err != nil {
			return
		}
		if sub.Event == "pusher:subscribe" && sub.Data.Channel == "chatrooms.42.v2" {
			_ = conn.WriteJSON(pusherEnvelope{
				Event:   `App\Events\ChatMessageEvent`,
				Channel: "chatrooms.42.v2",
				Data:    `{"id":"p1","chatroom_id":42,"content":"pusher ok","created_at":"2026-01-01T00:00:00Z","sender":{"id":5,"username":"legacy"}}`,
			})
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer pusherSrv.Close()

	pusherWS := "ws" + strings.TrimPrefix(pusherSrv.URL, "http")
	ad, err := New(Config{
		ChatroomIDs: []string{"42"},
		PusherURL:   pusherWS,
		WebBaseURL:  webSrv.URL,
	})
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	ad.allowLoopbackWS = true

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan chat.Message, 1)
	done := make(chan error, 1)
	go func() {
		done <- ad.Run(ctx, out)
	}()

	select {
	case msg := <-out:
		if msg.ID != "p1" || msg.Text != "pusher ok" || msg.Username != "legacy" {
			t.Fatalf("unexpected pusher msg: %+v", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pusher message")
	}

	select {
	case <-webHit:
		t.Fatal("centrifugo web endpoint should not be called when PusherURL is set")
	default:
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for shutdown")
	}
}
