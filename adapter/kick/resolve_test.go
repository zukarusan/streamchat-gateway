package kick

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func TestParseKickSlug(t *testing.T) {
	cases := []struct {
		name   string
		input  string
		want   string
		wantOK bool
	}{
		{name: "bare", input: "gmhikaru", want: "gmhikaru", wantOK: true},
		{name: "bare_mixed_case", input: "  GMHikaru_1-2  ", want: "gmhikaru_1-2", wantOK: true},
		{name: "at_handle", input: "@gmhikaru", want: "gmhikaru", wantOK: true},
		{name: "https_root", input: "https://kick.com/gmhikaru", want: "gmhikaru", wantOK: true},
		{name: "https_www_slash", input: "https://www.kick.com/GMHikaru/", want: "gmhikaru", wantOK: true},
		{name: "http_root", input: "http://kick.com/gmhikaru", want: "gmhikaru", wantOK: true},
		{name: "schemeless", input: "kick.com/gmhikaru", want: "gmhikaru", wantOK: true},
		{name: "empty", input: "   ", wantOK: false},
		{name: "only_at", input: "@", wantOK: false},
		{name: "double_at", input: "@@gmhikaru", wantOK: false},
		{name: "numeric_only", input: "1762730", wantOK: false},
		{name: "bad_host", input: "https://evil.com/gmhikaru", wantOK: false},
		{name: "spoof_host", input: "https://kick.com.evil.com/gmhikaru", wantOK: false},
		{name: "query_ssrf", input: "https://kick.com/gmhikaru?next=http://169.254.169.254", wantOK: false},
		{name: "fragment", input: "https://kick.com/gmhikaru#chat", wantOK: false},
		{name: "userinfo", input: "https://user@kick.com/gmhikaru", wantOK: false},
		{name: "port", input: "https://kick.com:8443/gmhikaru", wantOK: false},
		{name: "multi_segment", input: "https://kick.com/categories/games", wantOK: false},
		{name: "reserved_categories", input: "https://kick.com/categories", wantOK: false},
		{name: "reserved_browse", input: "browse", wantOK: false},
		{name: "reserved_following", input: "@following", wantOK: false},
		{name: "reserved_search", input: "search", wantOK: false},
		{name: "reserved_login", input: "login", wantOK: false},
		{name: "reserved_terms", input: "terms", wantOK: false},
		{name: "traversal", input: "https://kick.com/../admin", wantOK: false},
		{name: "dot_chars", input: "gm.hikaru", wantOK: false},
		{name: "too_long", input: strings.Repeat("a", 65), wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ParseKickSlug(tc.input)
			if ok != tc.wantOK || got != tc.want {
				t.Fatalf("ParseKickSlug(%q) = (%q, %v), want (%q, %v)", tc.input, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestResolveChatroomID(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Fatalf("unexpected method: %s", r.Method)
			}
			if r.URL.Path != "/api/v2/channels/gmhikaru" {
				t.Fatalf("unexpected path: %s", r.URL.Path)
			}
			if got := r.Header.Get("Accept"); got != "application/json" {
				t.Fatalf("unexpected Accept header: %q", got)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":1809320,"slug":"gmhikaru","chatroom":{"id":1762730}}`))
		}))
		defer srv.Close()

		id, err := ResolveChatroomID(context.Background(), srv.URL, "gmhikaru")
		if err != nil {
			t.Fatalf("ResolveChatroomID err: %v", err)
		}
		if id != "1762730" {
			t.Fatalf("got %q, want 1762730", id)
		}
	})

	t.Run("not_found", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		_, err := ResolveChatroomID(context.Background(), srv.URL, "missing_ch")
		if err == nil || !strings.Contains(err.Error(), `kick channel "missing_ch" not found`) {
			t.Fatalf("unexpected err: %v", err)
		}
	})

	t.Run("forbidden_waf", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
		}))
		defer srv.Close()

		_, err := ResolveChatroomID(context.Background(), srv.URL, "gmhikaru")
		if err == nil || !strings.Contains(err.Error(), "HTTP 403") {
			t.Fatalf("unexpected err: %v", err)
		}
	})

	t.Run("invalid_json", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{bad json`))
		}))
		defer srv.Close()

		if _, err := ResolveChatroomID(context.Background(), srv.URL, "gmhikaru"); err == nil {
			t.Fatal("expected decode error")
		}
	})

	t.Run("missing_or_zero_chatroom_id", func(t *testing.T) {
		for _, body := range []string{`{"slug":"gmhikaru"}`, `{"chatroom":{"id":0}}`, `{"chatroom":{"id":-5}}`} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			_, err := ResolveChatroomID(context.Background(), srv.URL, "gmhikaru")
			srv.Close()
			if err == nil {
				t.Fatalf("expected error for body %s", body)
			}
		}
	})

	t.Run("invalid_slug_rejected_before_http", func(t *testing.T) {
		_, err := ResolveChatroomID(context.Background(), "http://127.0.0.1:0", "../bad")
		if !errors.Is(err, chat.ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput, got %v", err)
		}
	})
}
