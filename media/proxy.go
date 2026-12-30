package media

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

const (
	DefaultMaxBytes  int64 = 5 << 20 // 5 MiB
	defaultRedirects       = 3
	defaultTimeout         = 10 * time.Second
	cacheControl           = "public, max-age=3600"
)

var (
	errBadScheme        = errors.New("invalid url scheme")
	errBlockedTarget    = errors.New("target address blocked")
	errResolveFailed    = errors.New("failed to resolve target host")
	errTooManyRedirects = errors.New("too many redirects")

	extraBlockedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),
		netip.MustParsePrefix("100.64.0.0/10"), // CGNAT / Alibaba Cloud metadata
		netip.MustParsePrefix("192.0.0.0/24"),
		netip.MustParsePrefix("198.18.0.0/15"),
	}

	allowedRasterImageTypes = map[string]struct{}{
		"image/png":  {},
		"image/jpeg": {},
		"image/gif":  {},
		"image/webp": {},
		"image/avif": {},
	}
)

type Signer struct {
	secret []byte
}

// NewSigner creates an HMAC-SHA256 signer. When secret is empty, a random
// 32-byte secret is generated via crypto/rand.
func NewSigner(secret []byte) (*Signer, error) {
	if len(secret) == 0 {
		buf := make([]byte, 32)
		if _, err := rand.Read(buf); err != nil {
			return nil, fmt.Errorf("generate media secret: %w", err)
		}
		return &Signer{secret: buf}, nil
	}
	copied := make([]byte, len(secret))
	copy(copied, secret)
	return &Signer{secret: copied}, nil
}

func (s *Signer) Sign(rawURL string) string {
	mac := hmac.New(sha256.New, s.secret)
	_, _ = mac.Write([]byte(rawURL))
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *Signer) ProxyURL(rawURL string) string {
	q := url.Values{}
	q.Set("url", rawURL)
	q.Set("sig", s.Sign(rawURL))
	return "/media?" + q.Encode()
}

func (s *Signer) Verify(rawURL, sig string) bool {
	if s == nil || len(s.secret) == 0 || rawURL == "" || sig == "" {
		return false
	}
	got, err := hex.DecodeString(sig)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, s.secret)
	_, _ = mac.Write([]byte(rawURL))
	return hmac.Equal(got, mac.Sum(nil))
}

type Option func(*proxy)

func WithMaxBytes(n int64) Option {
	return func(p *proxy) {
		if n > 0 {
			p.maxBytes = n
		}
	}
}

func WithTimeout(d time.Duration) Option {
	return func(p *proxy) {
		if d > 0 {
			p.timeout = d
		}
	}
}

func withResolver(fn resolveFunc) Option {
	return func(p *proxy) {
		if fn != nil {
			p.resolve = fn
		}
	}
}

func withTransport(rt http.RoundTripper) Option {
	return func(p *proxy) {
		if rt != nil {
			p.transport = rt
		}
	}
}

type resolveFunc func(ctx context.Context, host string) ([]netip.Addr, error)

type proxy struct {
	signer       *Signer
	maxBytes     int64
	maxRedirects int
	timeout      time.Duration
	resolve      resolveFunc
	transport    http.RoundTripper
	client       *http.Client
}

func Handler(signer *Signer, opts ...Option) http.Handler {
	p := &proxy{
		signer:       signer,
		maxBytes:     DefaultMaxBytes,
		maxRedirects: defaultRedirects,
		timeout:      defaultTimeout,
		resolve: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}

	transport := p.transport
	if transport == nil {
		dialer := &net.Dialer{Timeout: 5 * time.Second}
		transport = &http.Transport{
			Proxy: nil,
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				ips, err := p.resolveAndValidate(ctx, host)
				if err != nil {
					return nil, err
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].String(), port))
			},
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConnsPerHost: 10,
		}
	}

	p.client = &http.Client{
		Timeout:   p.timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > p.maxRedirects {
				return errTooManyRedirects
			}
			_, err := p.validateURL(req.Context(), req.URL)
			return err
		},
	}
	return p
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	q := r.URL.Query()
	rawURL := q.Get("url")
	sig := q.Get("sig")
	if !p.signer.Verify(rawURL, sig) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	parsed, err := url.Parse(rawURL)
	if err != nil || !isAllowedScheme(parsed) {
		http.Error(w, "invalid url", http.StatusBadRequest)
		return
	}

	if _, err := p.resolveAndValidate(r.Context(), parsed.Hostname()); err != nil {
		writeTargetError(w, err)
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, parsed.String(), nil)
	if err != nil {
		http.Error(w, "invalid url", http.StatusBadRequest)
		return
	}

	resp, err := p.client.Do(req)
	if err != nil {
		writeTargetError(w, err)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	normalizedMediaType := strings.ToLower(mediaType)
	if _, ok := allowedRasterImageTypes[normalizedMediaType]; !ok {
		http.Error(w, "unsupported media type", http.StatusUnsupportedMediaType)
		return
	}

	if resp.ContentLength > p.maxBytes {
		http.Error(w, "media too large", http.StatusRequestEntityTooLarge)
		return
	}

	// shortcut: buffers up to maxBytes+1 per request to return 413 on chunked oversized responses; stream via spill buffer if concurrency exceeds memory budget.
	data, err := io.ReadAll(io.LimitReader(resp.Body, p.maxBytes+1))
	if err != nil {
		http.Error(w, "upstream read error", http.StatusBadGateway)
		return
	}
	if int64(len(data)) > p.maxBytes {
		http.Error(w, "media too large", http.StatusRequestEntityTooLarge)
		return
	}

	w.Header().Set("Content-Type", normalizedMediaType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	w.Header().Set("Cache-Control", cacheControl)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (p *proxy) validateURL(ctx context.Context, u *url.URL) ([]netip.Addr, error) {
	if !isAllowedScheme(u) {
		return nil, errBadScheme
	}
	return p.resolveAndValidate(ctx, u.Hostname())
}

func (p *proxy) resolveAndValidate(ctx context.Context, host string) ([]netip.Addr, error) {
	if host == "" {
		return nil, errBadScheme
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if isBlockedAddr(addr) {
			return nil, errBlockedTarget
		}
		return []netip.Addr{addr.Unmap()}, nil
	}

	addrs, err := p.resolve(ctx, host)
	if err != nil || len(addrs) == 0 {
		return nil, errResolveFailed
	}
	out := make([]netip.Addr, 0, len(addrs))
	for _, addr := range addrs {
		if isBlockedAddr(addr) {
			return nil, errBlockedTarget
		}
		out = append(out, addr.Unmap())
	}
	return out, nil
}

func isAllowedScheme(u *url.URL) bool {
	if u == nil || u.Host == "" {
		return false
	}
	return u.Scheme == "http" || u.Scheme == "https"
}

func isBlockedAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() ||
		addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() {
		return true
	}
	for _, prefix := range extraBlockedPrefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func writeTargetError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errBlockedTarget):
		http.Error(w, "forbidden", http.StatusForbidden)
	case errors.Is(err, errBadScheme):
		http.Error(w, "invalid url", http.StatusBadRequest)
	default:
		http.Error(w, "upstream error", http.StatusBadGateway)
	}
}
