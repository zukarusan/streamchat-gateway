package media

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return fn(r)
}

func publicResolver(_ context.Context, _ string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
}

func TestSignerRoundTripAndRandomSecret(t *testing.T) {
	s, err := NewSigner(nil)
	if err != nil {
		t.Fatalf("NewSigner(nil): %v", err)
	}
	raw := "https://cdn.example.com/emote.png"
	sig := s.Sign(raw)
	if !s.Verify(raw, sig) {
		t.Fatal("expected generated signature to verify")
	}
	if s.Verify(raw+"?tamper=1", sig) {
		t.Fatal("expected tampered URL to fail verification")
	}
	if s.Verify(raw, "badhex!") {
		t.Fatal("expected invalid hex signature to fail verification")
	}
	u, err := url.Parse(s.ProxyURL(raw))
	if err != nil {
		t.Fatalf("parse ProxyURL: %v", err)
	}
	if u.Path != "/media" || u.Query().Get("url") != raw || u.Query().Get("sig") != sig {
		t.Fatalf("unexpected ProxyURL: %s", u.String())
	}
}

func TestHandlerValidImageAndHeaders(t *testing.T) {
	signer, err := NewSigner([]byte("test-secret"))
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	pngBytes := []byte("\x89PNG\r\n\x1a\nfake")
	h := Handler(
		signer,
		withResolver(publicResolver),
		withTransport(roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode:    http.StatusOK,
				ContentLength: int64(len(pngBytes)),
				Header:        http.Header{"Content-Type": []string{"image/png"}},
				Body:          io.NopCloser(bytes.NewReader(pngBytes)),
			}, nil
		})),
	)

	req := httptest.NewRequest(http.MethodGet, signer.ProxyURL("https://cdn.example.com/emote.png"), nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%q)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "image/png" {
		t.Fatalf("Content-Type = %q, want image/png", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'none'; sandbox" {
		t.Fatalf("Content-Security-Policy = %q, want default-src 'none'; sandbox", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "public, max-age=3600" {
		t.Fatalf("Cache-Control = %q, want public, max-age=3600", got)
	}
	if !bytes.Equal(rec.Body.Bytes(), pngBytes) {
		t.Fatalf("body mismatch: %q", rec.Body.Bytes())
	}
}

func TestHandlerAuthSchemeAndMethodChecks(t *testing.T) {
	signer, err := NewSigner([]byte("test-secret"))
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	h := Handler(signer, withResolver(publicResolver))

	tests := []struct {
		name   string
		method string
		target string
		want   int
	}{
		{"missing sig", http.MethodGet, "/media?url=" + url.QueryEscape("https://cdn.example.com/a.png"), http.StatusForbidden},
		{"bad sig", http.MethodGet, "/media?url=" + url.QueryEscape("https://cdn.example.com/a.png") + "&sig=deadbeef", http.StatusForbidden},
		{"file scheme", http.MethodGet, signer.ProxyURL("file:///etc/passwd"), http.StatusBadRequest},
		{"ftp scheme", http.MethodGet, signer.ProxyURL("ftp://cdn.example.com/a.png"), http.StatusBadRequest},
		{"post method", http.MethodPost, signer.ProxyURL("https://cdn.example.com/a.png"), http.StatusMethodNotAllowed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestHandlerSSRFGuards(t *testing.T) {
	signer, err := NewSigner([]byte("test-secret"))
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	h := Handler(signer)

	blockedTargets := []string{
		"http://127.0.0.1/secret.png",
		"http://10.0.0.1/internal.png",
		"http://169.254.169.254/latest/meta-data/",
		"http://[::1]/secret.png",
		"http://[::ffff:127.0.0.1]/secret.png",
		"http://100.100.100.200/latest/meta-data/",
		"http://0.0.0.0/a.png",
		"http://224.0.0.1/a.png",
	}
	for _, raw := range blockedTargets {
		t.Run(raw, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, signer.ProxyURL(raw), nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("url %s status = %d, want 403", raw, rec.Code)
			}
		})
	}
}

func TestHandlerRedirectValidation(t *testing.T) {
	signer, err := NewSigner([]byte("test-secret"))
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	t.Run("blocks redirect to metadata ip", func(t *testing.T) {
		h := Handler(
			signer,
			withResolver(publicResolver),
			withTransport(roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"http://169.254.169.254/latest/meta-data/"}},
					Body:       io.NopCloser(bytes.NewReader(nil)),
				}, nil
			})),
		)
		req := httptest.NewRequest(http.MethodGet, signer.ProxyURL("https://cdn.example.com/start.png"), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
	})

	t.Run("rejects more than 3 redirects", func(t *testing.T) {
		h := Handler(
			signer,
			withResolver(publicResolver),
			withTransport(roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"https://cdn.example.com/loop.png"}},
					Body:       io.NopCloser(bytes.NewReader(nil)),
				}, nil
			})),
		)
		req := httptest.NewRequest(http.MethodGet, signer.ProxyURL("https://cdn.example.com/start.png"), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502", rec.Code)
		}
	})
}

func TestHandlerRejectsNonImageAndOversizedBody(t *testing.T) {
	signer, err := NewSigner([]byte("test-secret"))
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	t.Run("non-image content type", func(t *testing.T) {
		h := Handler(
			signer,
			withResolver(publicResolver),
			withTransport(roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/html; charset=utf-8"}},
					Body:       io.NopCloser(bytes.NewReader([]byte("<script>alert(1)</script>"))),
				}, nil
			})),
		)
		req := httptest.NewRequest(http.MethodGet, signer.ProxyURL("https://cdn.example.com/not-image"), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("status = %d, want 415", rec.Code)
		}
	})

	t.Run("svg content type blocked", func(t *testing.T) {
		h := Handler(
			signer,
			withResolver(publicResolver),
			withTransport(roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"image/svg+xml; charset=utf-8"}},
					Body:       io.NopCloser(bytes.NewReader([]byte(`<svg onload="alert(1)"/>`))),
				}, nil
			})),
		)
		req := httptest.NewRequest(http.MethodGet, signer.ProxyURL("https://cdn.example.com/xss.svg"), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("status = %d, want 415", rec.Code)
		}
	})

	t.Run("chunked body exceeds maxBytes", func(t *testing.T) {
		h := Handler(
			signer,
			WithMaxBytes(8),
			withResolver(publicResolver),
			withTransport(roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					ContentLength: -1,
					Header:        http.Header{"Content-Type": []string{"image/png"}},
					Body:          io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("a"), 9))),
				}, nil
			})),
		)
		req := httptest.NewRequest(http.MethodGet, signer.ProxyURL("https://cdn.example.com/big.png"), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
	})
}
