package httpapi

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

const maxEventsBodyBytes = 1 << 20 // 1 MiB

type Server struct {
	hub        *chat.Hub
	adminToken string
	mux        *http.ServeMux
}

func New(hub *chat.Hub, adminToken string) *Server {
	s := &Server{
		hub:        hub,
		adminToken: adminToken,
		mux:        http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /v1/state", s.handleGetState)
	s.mux.HandleFunc("POST /v1/events", s.handleIngestEvents)
	s.mux.HandleFunc("GET /v1/chats", s.handleGetChats)
	s.mux.HandleFunc("GET /v1/chats/stream", s.handleStreamChats)
	s.mux.HandleFunc("POST /v1/recordings", s.handleStartRecording)
	s.mux.HandleFunc("GET /v1/recordings/{id}", s.handleGetRecording)
	s.mux.HandleFunc("POST /v1/admin/send", s.handleAdminSend)
	return s
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"dropped": s.hub.Dropped(),
	})
}

func (s *Server) handleGetState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.hub.State())
}

func (s *Server) handleIngestEvents(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxEventsBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		writeError(w, http.StatusBadRequest, "empty json body")
		return
	}

	var msgs []chat.Message
	switch trimmed[0] {
	case '[':
		if err := json.Unmarshal(trimmed, &msgs); err != nil {
			writeError(w, http.StatusBadRequest, "invalid json array body")
			return
		}
	case '{':
		var m chat.Message
		if err := json.Unmarshal(trimmed, &m); err != nil {
			writeError(w, http.StatusBadRequest, "invalid json object body")
			return
		}
		msgs = []chat.Message{m}
	default:
		writeError(w, http.StatusBadRequest, "expected json object or array")
		return
	}

	writeJSON(w, http.StatusOK, s.hub.IngestLocal(msgs))
}

func (s *Server) handleGetChats(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var limit int
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = n
	}

	var window time.Duration
	if raw := q.Get("window"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			writeError(w, http.StatusBadRequest, "invalid window duration (e.g. 5m, 30s)")
			return
		}
		window = d
	}

	var from, to time.Time
	if raw := q.Get("from"); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid from timestamp (use RFC3339, e.g. 2026-12-30T00:00:00Z)")
			return
		}
		from = t.UTC()
	}
	if raw := q.Get("to"); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid to timestamp (use RFC3339, e.g. 2026-12-30T00:01:00Z)")
			return
		}
		to = t.UTC()
	}
	if window > 0 && (!from.IsZero() || !to.IsZero()) {
		writeError(w, http.StatusBadRequest, "cannot combine window with from/to")
		return
	}
	if !from.IsZero() && !to.IsZero() && from.After(to) {
		writeError(w, http.StatusBadRequest, "from must not be after to")
		return
	}

	var msgs []chat.Message
	if !from.IsZero() || !to.IsZero() {
		msgs = s.hub.QueryRange(limit, from, to, parseFilter(r))
	} else {
		msgs = s.hub.Query(limit, window, parseFilter(r))
	}
	if msgs == nil {
		msgs = []chat.Message{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

func (s *Server) handleStreamChats(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher.Flush()

	ch := s.hub.Subscribe(r.Context(), parseFilter(r), 64)
	keepalive := time.NewTicker(20 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case m, open := <-ch:
			if !open {
				return
			}
			data, err := json.Marshal(m)
			if err != nil {
				continue
			}
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", m.Event, data)
			flusher.Flush()
		case <-keepalive.C:
			_, _ = fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

type startRecordingRequest struct {
	StartAt  string      `json:"start_at,omitempty"` // RFC3339; empty defaults to now.
	Duration string      `json:"duration"`           // Go duration, e.g. "1m", "30s".
	Filter   chat.Filter `json:"filter,omitempty"`
}

func (s *Server) handleStartRecording(w http.ResponseWriter, r *http.Request) {
	var req startRecordingRequest
	r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	dur, err := time.ParseDuration(req.Duration)
	if err != nil || dur <= 0 {
		writeError(w, http.StatusBadRequest, "invalid duration (e.g. 1m, 30s)")
		return
	}
	var startAt time.Time
	if req.StartAt != "" {
		parsed, err := time.Parse(time.RFC3339Nano, req.StartAt)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid start_at timestamp (use RFC3339)")
			return
		}
		startAt = parsed.UTC()
	}

	// Recording outlives the HTTP trigger request.
	rec, err := s.hub.StartRecording(context.Background(), startAt, dur, req.Filter)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	code := http.StatusAccepted
	if rec.Done {
		code = http.StatusOK
	}
	writeJSON(w, code, rec)
}

func (s *Server) handleGetRecording(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rec, ok := s.hub.GetRecording(id)
	if !ok {
		writeError(w, http.StatusNotFound, "recording not found")
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

type sendRequest struct {
	Platform chat.Platform `json:"platform"`
	Channel  string        `json:"channel"`
	Text     string        `json:"text"`
}

func (s *Server) handleAdminSend(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	var req sendRequest
	r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	if err := s.hub.Send(r.Context(), req.Platform, req.Channel, req.Text); err != nil {
		switch {
		case errors.Is(err, chat.ErrInvalidInput):
			writeError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, chat.ErrUnknownPlatform):
			writeError(w, http.StatusNotFound, err.Error())
		default:
			writeError(w, http.StatusBadGateway, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) authorized(r *http.Request) bool {
	if s.adminToken == "" {
		return true
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.adminToken)) == 1
}

func parseFilter(r *http.Request) chat.Filter {
	q := r.URL.Query()
	var f chat.Filter
	for _, p := range splitCSV(q["platform"]) {
		f.Platforms = append(f.Platforms, chat.Platform(p))
	}
	f.Channels = splitCSV(q["channel"])
	for _, e := range splitCSV(q["event"]) {
		f.Events = append(f.Events, chat.EventType(e))
	}
	f.Users = splitCSV(q["user"])
	f.Contains = q.Get("contains")
	return f
}

func splitCSV(vals []string) []string {
	var out []string
	for _, v := range vals {
		for _, part := range strings.Split(v, ",") {
			if s := strings.TrimSpace(part); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
