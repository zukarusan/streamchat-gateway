package wsapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"github.com/zukarusan/streamchat-gateway/chat"
	"github.com/zukarusan/streamchat-gateway/transport/httpapi"
)

const (
	appName    = "streamchat-gateway"
	appVersion = "0.1.0-alpha.3"

	snapshotMessageLimit = 30
	subBufferSize        = 64
	maxReadBytes         = 4096
	aliveInterval        = 5 * time.Second
	writeWait            = 5 * time.Second
	pongWait             = 30 * time.Second
)

// Frame is the JSON envelope exchanged over GET /v1/ws.
type Frame struct {
	Type string `json:"type"`
	Data any    `json:"data"`
}

// AppInfo identifies the gateway in the initial HELLO frame.
type AppInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type helloPayload struct {
	App      AppInfo              `json:"app"`
	Services []chat.ServiceStatus `json:"services"`
}

type messagesPayload struct {
	Messages []chat.Message `json:"messages"`
}

type clientFrame struct {
	Type string `json:"type"`
}

// Server serves the WebSocket live event stream with initial snapshot and delta sync.
type Server struct {
	hub            *chat.Hub
	allowedOrigins map[string]struct{}
	upgrader       websocket.Upgrader
}

// New creates a WebSocket server backed by hub.
// Loopback origins (localhost, 127.0.0.1, ::1) and empty origins are always allowed;
// pass additional exact origins (e.g. "https://overlay.example.com") in allowedOrigins.
func New(hub *chat.Hub, allowedOrigins ...string) *Server {
	allowed := make(map[string]struct{}, len(allowedOrigins))
	for _, o := range allowedOrigins {
		if norm := strings.TrimRight(strings.ToLower(strings.TrimSpace(o)), "/"); norm != "" {
			allowed[norm] = struct{}{}
		}
	}
	s := &Server{
		hub:            hub,
		allowedOrigins: allowed,
	}
	s.upgrader = websocket.Upgrader{
		CheckOrigin: s.checkOrigin,
	}
	return s
}

func (s *Server) Handler() http.Handler {
	return s
}

// shortcut: single-node in-process hub fan-out drops events for slow WS clients; back with a bounded cursor or broker if replay guarantees are needed.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	readStarted := false
	readDone := make(chan struct{})
	defer func() {
		_ = conn.Close()
		if readStarted {
			<-readDone
		}
	}()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	filter := httpapi.ParseFilter(r)

	// Subscribe before snapshotting so updates emitted during handshake are not lost.
	events := s.hub.Subscribe(ctx, filter, subBufferSize)

	snap := s.hub.State()
	recent := s.hub.LatestN(snapshotMessageLimit, filter)

	if err := writeFrame(conn, Frame{
		Type: "HELLO",
		Data: helloPayload{
			App:      AppInfo{Name: appName, Version: appVersion},
			Services: snap.Services,
		},
	}); err != nil {
		return
	}
	if err := writeFrame(conn, Frame{
		Type: "STATES_CHANGED",
		Data: snap,
	}); err != nil {
		return
	}
	if len(recent) > 0 {
		if err := writeFrame(conn, Frame{
			Type: "NEW_MESSAGES_RECEIVED",
			Data: messagesPayload{Messages: recent},
		}); err != nil {
			return
		}
	}

	pongCh := make(chan struct{}, 1)
	readStarted = true
	go func() {
		defer close(readDone)
		defer cancel()
		conn.SetReadLimit(maxReadBytes)
		_ = conn.SetReadDeadline(time.Now().Add(pongWait))
		conn.SetPongHandler(func(string) error {
			return conn.SetReadDeadline(time.Now().Add(pongWait))
		})
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(pongWait))
			var cmd clientFrame
			if err := json.Unmarshal(raw, &cmd); err != nil {
				continue
			}
			if cmd.Type == "PING" {
				select {
				case pongCh <- struct{}{}:
				default:
				}
			}
		}
	}()

	alive := time.NewTicker(aliveInterval)
	defer alive.Stop()

	for {
		select {
		case ev, open := <-events:
			if !open {
				return
			}
			if err := writeFrame(conn, eventToFrame(&ev, s.hub.State)); err != nil {
				return
			}
		case <-pongCh:
			if err := writeFrame(conn, Frame{Type: "PONG", Data: nil}); err != nil {
				return
			}
		case <-alive.C:
			if err := writeFrame(conn, Frame{Type: "SERVER_ALIVE", Data: nil}); err != nil {
				return
			}
			if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
				return
			}
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	norm := strings.TrimRight(strings.ToLower(origin), "/")
	if _, ok := s.allowedOrigins[norm]; ok {
		return true
	}
	host := strings.ToLower(u.Hostname())
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func eventToFrame(ev *chat.Message, fallbackState func() chat.StateSnapshot) Frame {
	switch ev.Event {
	case chat.EventStateChanged:
		if raw, ok := ev.Meta["state_json"]; ok && json.Valid([]byte(raw)) {
			return Frame{Type: "STATES_CHANGED", Data: json.RawMessage(raw)}
		}
		return Frame{Type: "STATES_CHANGED", Data: fallbackState()}
	case chat.EventMessageChanged:
		return Frame{Type: "MESSAGES_CHANGED", Data: messagesPayload{Messages: []chat.Message{*ev}}}
	case chat.EventMessageRemoved:
		return Frame{Type: "MESSAGES_REMOVED", Data: messagesPayload{Messages: []chat.Message{*ev}}}
	default:
		return Frame{Type: "NEW_MESSAGES_RECEIVED", Data: messagesPayload{Messages: []chat.Message{*ev}}}
	}
}

func writeFrame(conn *websocket.Conn, f Frame) error {
	if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}
	return conn.WriteJSON(f)
}
