package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
	"github.com/zukarusan/streamchat-gateway/config"
)

const (
	maxEventsBodyBytes  = 1 << 20  // 1 MiB
	maxConfigPatchBytes = 64 << 10 // 64 KiB
	defaultChatsLimit   = 100
	maxChatsLimit       = 1000
)

type Server struct {
	hub                *chat.Hub
	conns              *chat.ConnectionManager
	runtimeCfg         *config.RuntimeConfigManager
	adminToken         string
	allowInsecureAdmin bool
	mux                *http.ServeMux
}

func New(hub *chat.Hub, adminToken string) *Server {
	s := &Server{
		hub:        hub,
		adminToken: adminToken,
		mux:        http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /v1/state", s.handleGetState)
	s.mux.HandleFunc("GET /v1/config", s.handleGetConfig)
	s.mux.HandleFunc("PATCH /v1/config", s.handlePatchConfig)
	s.mux.HandleFunc("POST /v1/config/save", s.handleSaveConfig)
	s.mux.HandleFunc("GET /v1/connections", s.handleListConnections)
	s.mux.HandleFunc("POST /v1/connections", s.handleAddConnection)
	s.mux.HandleFunc("DELETE /v1/connections/{id}", s.handleRemoveConnection)
	s.mux.HandleFunc("POST /v1/events", s.handleIngestEvents)
	s.mux.HandleFunc("GET /v1/chats", s.handleGetChats)
	s.mux.HandleFunc("GET /v1/chats/stream", s.handleStreamChats)
	s.mux.HandleFunc("POST /v1/recordings", s.handleStartRecording)
	s.mux.HandleFunc("GET /v1/recordings/{id}", s.handleGetRecording)
	s.mux.HandleFunc("POST /v1/admin/send", s.handleAdminSend)
	return s
}

func (s *Server) SetConnectionManager(cm *chat.ConnectionManager) {
	s.conns = cm
}

func (s *Server) SetRuntimeConfig(rc *config.RuntimeConfigManager) {
	s.runtimeCfg = rc
}

func (s *Server) SetAllowInsecureAdmin(allow bool) {
	s.allowInsecureAdmin = allow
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

func (s *Server) handleGetConfig(w http.ResponseWriter, _ *http.Request) {
	if s.runtimeCfg == nil {
		writeError(w, http.StatusNotImplemented, "runtime config not configured")
		return
	}
	writeJSON(w, http.StatusOK, s.runtimeCfg.Snapshot())
}

func (s *Server) handlePatchConfig(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if s.runtimeCfg == nil {
		writeError(w, http.StatusNotImplemented, "runtime config not configured")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxConfigPatchBytes)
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

	snap, err := s.runtimeCfg.Apply(raw)
	if err != nil {
		if errors.Is(err, chat.ErrInvalidInput) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleSaveConfig(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if s.runtimeCfg == nil {
		writeError(w, http.StatusNotImplemented, "runtime config not configured")
		return
	}

	path, err := s.runtimeCfg.Save()
	if err != nil {
		switch {
		case errors.Is(err, config.ErrNoConfigPath):
			writeError(w, http.StatusConflict, "no CONFIG_PATH configured; start gateway with -config or CONFIG_PATH")
		case errors.Is(err, config.ErrConfigReadOnly):
			writeError(w, http.StatusConflict, "config path is read-only (e.g. Kubernetes ConfigMap mount)")
		default:
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":   true,
		"file": filepath.Base(path),
	})
}

func (s *Server) handleListConnections(w http.ResponseWriter, _ *http.Request) {
	if s.conns == nil {
		writeJSON(w, http.StatusOK, map[string]any{"connections": []chat.ConnectionInfo{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"connections": s.conns.List()})
}

type addConnectionRequest struct {
	Platform chat.Platform `json:"platform"`
	Target   string        `json:"target"`
}

func (s *Server) handleAddConnection(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if s.conns == nil {
		writeError(w, http.StatusNotImplemented, "connections api not configured")
		return
	}

	var req addConnectionRequest
	r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	info, err := s.conns.Add(req.Platform, req.Target)
	if err != nil {
		var existsErr *chat.ConnectionExistsError
		switch {
		case errors.As(err, &existsErr):
			writeJSON(w, http.StatusConflict, map[string]string{
				"error": existsErr.Error(),
				"id":    existsErr.ID,
			})
		case errors.Is(err, chat.ErrConnectionExists):
			writeError(w, http.StatusConflict, err.Error())
		case errors.Is(err, chat.ErrInvalidInput):
			writeError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, chat.ErrUnknownPlatform):
			writeError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, chat.ErrTooManyConnections):
			writeError(w, http.StatusTooManyRequests, err.Error())
		default:
			writeError(w, http.StatusBadGateway, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusCreated, info)
}

func (s *Server) handleRemoveConnection(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if s.conns == nil {
		writeError(w, http.StatusNotImplemented, "connections api not configured")
		return
	}

	id := r.PathValue("id")
	if err := s.conns.Remove(r.Context(), id); err != nil {
		switch {
		case errors.Is(err, chat.ErrConnectionNotFound):
			writeError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, chat.ErrStaticConnection):
			writeError(w, http.StatusConflict, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			writeError(w, http.StatusGatewayTimeout, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": id})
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
	limit := defaultChatsLimit
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = clampChatsLimit(n)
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
	beforeID := strings.TrimSpace(q.Get("before_id"))
	if beforeID != "" && (window > 0 || !from.IsZero() || !to.IsZero()) {
		writeError(w, http.StatusBadRequest, "cannot combine before_id with window or from/to")
		return
	}

	var msgs []chat.Message
	switch {
	case beforeID != "":
		msgs = s.hub.QueryBefore(beforeID, limit, ParseFilter(r))
	case !from.IsZero() || !to.IsZero():
		msgs = s.hub.QueryRange(limit, from, to, ParseFilter(r))
	default:
		msgs = s.hub.Query(limit, window, ParseFilter(r))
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

	ch := s.hub.Subscribe(r.Context(), ParseFilter(r), 64)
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
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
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

	filter := mergeFilters(ParseFilter(r), req.Filter)
	// Recording outlives the HTTP trigger request.
	rec, err := s.hub.StartRecording(context.Background(), startAt, dur, filter)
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
	if s.adminToken != "" {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || got == "" {
			return false
		}
		gotSum := sha256.Sum256([]byte(got))
		wantSum := sha256.Sum256([]byte(s.adminToken))
		return subtle.ConstantTimeCompare(gotSum[:], wantSum[:]) == 1
	}
	if s.allowInsecureAdmin {
		return true
	}
	return isLoopbackRemote(r.RemoteAddr)
}

func isLoopbackRemote(remoteAddr string) bool {
	host := strings.TrimSpace(remoteAddr)
	if host == "" {
		return false
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func clampChatsLimit(limit int) int {
	if limit <= 0 {
		return defaultChatsLimit
	}
	if limit > maxChatsLimit {
		return maxChatsLimit
	}
	return limit
}

// ParseFilter extracts message filters from query params, merging channel and video_id CSV aliases.
func ParseFilter(r *http.Request) chat.Filter {
	q := r.URL.Query()
	var f chat.Filter
	for _, p := range splitCSV(q["platform"]) {
		f.Platforms = append(f.Platforms, chat.Platform(p))
	}
	f.Channels = append(splitCSV(q["channel"]), splitCSV(q["video_id"])...)
	for _, e := range splitCSV(q["event"]) {
		f.Events = append(f.Events, chat.EventType(e))
	}
	f.Users = splitCSV(q["user"])
	f.Contains = q.Get("contains")
	return f
}

func mergeFilters(query, body chat.Filter) chat.Filter {
	out := chat.Filter{
		Platforms: append(slices.Clone(body.Platforms), query.Platforms...),
		Channels:  append(slices.Clone(body.Channels), query.Channels...),
		Events:    append(slices.Clone(body.Events), query.Events...),
		Users:     append(slices.Clone(body.Users), query.Users...),
		Contains:  body.Contains,
	}
	if out.Contains == "" {
		out.Contains = query.Contains
	}
	return out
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
