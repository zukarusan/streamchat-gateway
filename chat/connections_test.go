package chat

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubConnAdapter struct {
	platform Platform
	runFn    func(ctx context.Context, out chan<- Message) error
	statusFn atomic.Value // func(ServiceStatus)
}

func (a *stubConnAdapter) Platform() Platform { return a.platform }

func (a *stubConnAdapter) Run(ctx context.Context, out chan<- Message) error {
	if a.runFn != nil {
		return a.runFn(ctx, out)
	}
	<-ctx.Done()
	return ctx.Err()
}

func (a *stubConnAdapter) Send(_ context.Context, _, _ string) error { return nil }

func (a *stubConnAdapter) SetStatusCallback(fn func(ServiceStatus)) {
	a.statusFn.Store(fn)
}

func (a *stubConnAdapter) report(s ServiceStatus) {
	if v := a.statusFn.Load(); v != nil {
		if fn, ok := v.(func(ServiceStatus)); ok && fn != nil {
			fn(s)
		}
	}
}

func TestNormalizeTarget(t *testing.T) {
	cases := []struct {
		name     string
		platform Platform
		raw      string
		want     string
		wantErr  bool
	}{
		// YouTube valid
		{name: "yt_raw_id", platform: PlatformYouTube, raw: "  dQw4w9WgXcQ  ", want: "dQw4w9WgXcQ"},
		{name: "yt_youtu_be", platform: PlatformYouTube, raw: "https://youtu.be/dQw4w9WgXcQ", want: "dQw4w9WgXcQ"},
		{name: "yt_youtu_be_query", platform: PlatformYouTube, raw: "https://youtu.be/AbC123_-xyz?si=foo", want: "AbC123_-xyz"},
		{name: "yt_watch", platform: PlatformYouTube, raw: "https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=42", want: "dQw4w9WgXcQ"},
		{name: "yt_live_chat", platform: PlatformYouTube, raw: "https://m.youtube.com/live_chat?v=dQw4w9WgXcQ&is_popout=1", want: "dQw4w9WgXcQ"},
		{name: "yt_live_path", platform: PlatformYouTube, raw: "http://music.youtube.com/live/dQw4w9WgXcQ/", want: "dQw4w9WgXcQ"},
		{name: "yt_embed", platform: PlatformYouTube, raw: "https://youtube.com/embed/dQw4w9WgXcQ", want: "dQw4w9WgXcQ"},
		{name: "yt_shorts", platform: PlatformYouTube, raw: "https://youtube.com/shorts/dQw4w9WgXcQ", want: "dQw4w9WgXcQ"},
		{name: "yt_schemeless", platform: PlatformYouTube, raw: "youtube.com/watch?v=dQw4w9WgXcQ", want: "dQw4w9WgXcQ"},
		// YouTube invalid
		{name: "yt_empty", platform: PlatformYouTube, raw: "   ", wantErr: true},
		{name: "yt_short_id", platform: PlatformYouTube, raw: "shortID", wantErr: true},
		{name: "yt_handle", platform: PlatformYouTube, raw: "https://www.youtube.com/@somehandle/live", wantErr: true},
		{name: "yt_spoof_prefix", platform: PlatformYouTube, raw: "https://evil-youtube.com/watch?v=dQw4w9WgXcQ", wantErr: true},
		{name: "yt_spoof_suffix", platform: PlatformYouTube, raw: "https://youtube.com.evil.com/watch?v=dQw4w9WgXcQ", wantErr: true},
		{name: "yt_js_scheme", platform: PlatformYouTube, raw: "javascript:alert(1)", wantErr: true},
		{name: "yt_file_scheme", platform: PlatformYouTube, raw: "file:///etc/passwd", wantErr: true},
		{name: "yt_youtu_be_extra", platform: PlatformYouTube, raw: "https://youtu.be/dQw4w9WgXcQ/extra", wantErr: true},
		{name: "yt_watch_bad_id", platform: PlatformYouTube, raw: "https://youtube.com/watch?v=bad", wantErr: true},
		// Twitch valid
		{name: "tw_login", platform: PlatformTwitch, raw: "ShRoUd", want: "shroud"},
		{name: "tw_hash", platform: PlatformTwitch, raw: " #Shroud ", want: "shroud"},
		{name: "tw_at", platform: PlatformTwitch, raw: "@User_123", want: "user_123"},
		{name: "tw_url", platform: PlatformTwitch, raw: "https://twitch.tv/Shroud", want: "shroud"},
		{name: "tw_popout", platform: PlatformTwitch, raw: "https://www.twitch.tv/popout/Shroud/chat", want: "shroud"},
		{name: "tw_schemeless", platform: PlatformTwitch, raw: "m.twitch.tv/Foo_Bar", want: "foo_bar"},
		// Twitch invalid
		{name: "tw_empty", platform: PlatformTwitch, raw: "", wantErr: true},
		{name: "tw_double_hash", platform: PlatformTwitch, raw: "##shroud", wantErr: true},
		{name: "tw_hash_at", platform: PlatformTwitch, raw: "#@shroud", wantErr: true},
		{name: "tw_too_long", platform: PlatformTwitch, raw: "abcdefghijklmnopqrstuvwxyz", wantErr: true},
		{name: "tw_bad_char", platform: PlatformTwitch, raw: "foo-bar", wantErr: true},
		{name: "tw_spoof_host", platform: PlatformTwitch, raw: "https://evil-twitch.tv/shroud", wantErr: true},
		{name: "tw_videos_path", platform: PlatformTwitch, raw: "https://twitch.tv/shroud/videos/123", wantErr: true},
		// Kick valid
		{name: "kick_id", platform: PlatformKick, raw: "123456", want: "123456"},
		{name: "kick_leading_zeros", platform: PlatformKick, raw: " 00042 ", want: "42"},
		// Kick invalid
		{name: "kick_zero", platform: PlatformKick, raw: "0", wantErr: true},
		{name: "kick_zeros", platform: PlatformKick, raw: "000", wantErr: true},
		{name: "kick_neg", platform: PlatformKick, raw: "-5", wantErr: true},
		{name: "kick_slug", platform: PlatformKick, raw: "https://kick.com/xqc", wantErr: true},
		{name: "kick_alpha", platform: PlatformKick, raw: "123abc", wantErr: true},
		// Platform invalid
		{name: "bad_platform", platform: Platform("rumble"), raw: "abc", wantErr: true},
		{name: "empty_platform", platform: Platform(""), raw: "abc", wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeTarget(tc.platform, tc.raw)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidInput) {
					t.Fatalf("expected ErrInvalidInput, got got=%q err=%v", got, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestConnectionManagerLifecycle(t *testing.T) {
	hub := NewHub(Options{HistorySize: 10})
	baseCtx, baseCancel := context.WithCancel(context.Background())
	defer baseCancel()

	var created atomic.Int32
	var adpRef *stubConnAdapter
	exited := make(chan struct{}, 2)

	cm := NewConnectionManager(baseCtx, hub, func(_ context.Context, p Platform, _ string) (Adapter, error) {
		n := created.Add(1)
		a := &stubConnAdapter{
			platform: p,
			runFn: func(ctx context.Context, out chan<- Message) error {
				if n == 1 {
					out <- Message{ID: "m1", Platform: p, Channel: "dQw4w9WgXcQ", Username: "alice", Text: "hi"}
					<-ctx.Done()
					exited <- struct{}{}
					return ctx.Err()
				}
				return errors.New("upstream boom")
			},
		}
		if n == 1 {
			adpRef = a
		}
		return a, nil
	})

	if list := cm.List(); list == nil || len(list) != 0 {
		t.Fatalf("expected empty non-nil list, got %#v", list)
	}

	// Register static (including opaque official live_chat_id).
	staticTW := cm.RegisterStatic(PlatformTwitch, "#StaticCh")
	if staticTW.ID != "twitch:staticch" || staticTW.Source != "static" {
		t.Fatalf("unexpected static twitch info: %+v", staticTW)
	}
	staticYT := cm.RegisterStatic(PlatformYouTube, "Cg0KC2xpdmVjaGF0")
	if staticYT.ID != "youtube:Cg0KC2xpdmVjaGF0" || staticYT.Source != "static" {
		t.Fatalf("unexpected static opaque yt info: %+v", staticYT)
	}

	// Duplicate against static returns ConnectionExistsError with existing ID.
	_, err := cm.Add(PlatformTwitch, "https://twitch.tv/staticch")
	var existsErr *ConnectionExistsError
	if !errors.As(err, &existsErr) || !errors.Is(err, ErrConnectionExists) || existsErr.ID != "twitch:staticch" {
		t.Fatalf("expected ConnectionExistsError for static dup, got %v", err)
	}

	// Add runtime connection; verify first message promotes state -> connected and publishes to hub.
	info, err := cm.Add(PlatformYouTube, "https://youtu.be/dQw4w9WgXcQ")
	if err != nil {
		t.Fatalf("Add yt: %v", err)
	}
	if info.ID != "youtube:dQw4w9WgXcQ" || info.Source != "runtime" {
		t.Fatalf("unexpected runtime info: %+v", info)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		msgs := hub.LatestN(5, Filter{})
		if len(msgs) == 1 && msgs[0].ID == "m1" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if msgs := hub.LatestN(5, Filter{}); len(msgs) != 1 || msgs[0].ID != "m1" {
		t.Fatalf("expected published message m1, got %+v", msgs)
	}

	findConn := func(id string) ConnectionInfo {
		for _, c := range cm.List() {
			if c.ID == id {
				return c
			}
		}
		t.Fatalf("connection %q not found in %+v", id, cm.List())
		return ConnectionInfo{}
	}
	if got := findConn("youtube:dQw4w9WgXcQ"); got.State != string(StateConnected) {
		t.Fatalf("expected state connected, got %+v", got)
	}

	// StatusReporter updates state and detail.
	adpRef.report(ServiceStatus{ConnectionState: StateWaitingForLive, Detail: "offline"})
	if got := findConn("youtube:dQw4w9WgXcQ"); got.State != string(StateWaitingForLive) || got.Error != "offline" {
		t.Fatalf("expected waiting_for_live/offline, got %+v", got)
	}

	// Remove static -> ErrStaticConnection; missing -> ErrConnectionNotFound.
	if err := cm.Remove(context.Background(), "twitch:staticch"); !errors.Is(err, ErrStaticConnection) {
		t.Fatalf("expected ErrStaticConnection, got %v", err)
	}
	if err := cm.Remove(context.Background(), "twitch:missing"); !errors.Is(err, ErrConnectionNotFound) {
		t.Fatalf("expected ErrConnectionNotFound, got %v", err)
	}

	// Remove runtime cancels context and waits for goroutine exit.
	if err := cm.Remove(context.Background(), "youtube:dQw4w9WgXcQ"); err != nil {
		t.Fatalf("Remove yt: %v", err)
	}
	select {
	case <-exited:
	default:
		t.Fatalf("Remove returned before adapter goroutine exited")
	}

	// Non-cancel adapter error records state "error" and error message.
	errInfo, err := cm.Add(PlatformKick, "12345")
	if err != nil {
		t.Fatalf("Add kick: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c := findConn(errInfo.ID)
		if c.State == "error" && c.Error == "upstream boom" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c := findConn(errInfo.ID); c.State != "error" || c.Error != "upstream boom" {
		t.Fatalf("expected error state with upstream boom, got %+v", c)
	}

	baseCancel()
	cm.Wait()
}

func TestConnectionManagerMaxCapRollbackAndRace(t *testing.T) {
	hub := NewHub(Options{HistorySize: 10})
	failOnce := true
	var mu sync.Mutex

	cm := NewConnectionManager(context.Background(), hub, func(_ context.Context, p Platform, _ string) (Adapter, error) {
		mu.Lock()
		shouldFail := failOnce
		failOnce = false
		mu.Unlock()
		if shouldFail {
			return nil, errors.New("factory failed")
		}
		return &stubConnAdapter{platform: p}, nil
	}, WithMaxConnections(2))

	// Factory error rolls back slot reservation.
	if _, err := cm.Add(PlatformTwitch, "ch1"); err == nil {
		t.Fatalf("expected factory error")
	}
	if len(cm.List()) != 0 {
		t.Fatalf("expected rollback on factory failure, got %+v", cm.List())
	}

	// Concurrent Adds for same target: exactly one succeeds.
	var okCount, dupCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := cm.Add(PlatformTwitch, "ch1")
			if err == nil {
				okCount.Add(1)
			} else if errors.Is(err, ErrConnectionExists) {
				dupCount.Add(1)
			}
		}()
	}
	wg.Wait()
	if okCount.Load() != 1 || dupCount.Load() != 9 {
		t.Fatalf("expected 1 ok and 9 dup, got ok=%d dup=%d", okCount.Load(), dupCount.Load())
	}

	if _, err := cm.Add(PlatformKick, "200"); err != nil {
		t.Fatalf("Add 2nd: %v", err)
	}
	if _, err := cm.Add(PlatformKick, "300"); !errors.Is(err, ErrTooManyConnections) {
		t.Fatalf("expected ErrTooManyConnections, got %v", err)
	}

	_ = cm.Remove(context.Background(), "twitch:ch1")
	_ = cm.Remove(context.Background(), "kick:200")
	cm.Wait()
}

func TestConnectionManagerRemoveDuringFactory(t *testing.T) {
	hub := NewHub(Options{HistorySize: 10})
	entered := make(chan struct{})
	release := make(chan struct{})
	var runCalled atomic.Bool

	cm := NewConnectionManager(context.Background(), hub, func(_ context.Context, p Platform, _ string) (Adapter, error) {
		close(entered)
		<-release
		return &stubConnAdapter{
			platform: p,
			runFn: func(ctx context.Context, _ chan<- Message) error {
				runCalled.Store(true)
				<-ctx.Done()
				return ctx.Err()
			},
		}, nil
	})

	addDone := make(chan error, 1)
	go func() {
		_, err := cm.Add(PlatformKick, "777")
		addDone <- err
	}()

	<-entered
	rmDone := make(chan error, 1)
	go func() {
		rmDone <- cm.Remove(context.Background(), "kick:777")
	}()

	// Give Remove a moment to delete the reserved entry, then release factory.
	time.Sleep(20 * time.Millisecond)
	close(release)

	if err := <-addDone; err != nil {
		t.Fatalf("Add err: %v", err)
	}
	if err := <-rmDone; err != nil {
		t.Fatalf("Remove err: %v", err)
	}
	if runCalled.Load() {
		t.Fatalf("expected adapter.Run not to be started after Remove raced with factory")
	}
	if len(cm.List()) != 0 {
		t.Fatalf("expected empty list, got %+v", cm.List())
	}
	cm.Wait()
}

func TestConnectionManagerYouTubeLiveChatIDs(t *testing.T) {
	hub := NewHub(Options{HistorySize: 10})
	factory := func(_ context.Context, p Platform, _ string) (Adapter, error) {
		return &stubConnAdapter{platform: p}, nil
	}

	// Default mode keeps strict 11-char/URL video ID normalization.
	defaultCM := NewConnectionManager(context.Background(), hub, factory)
	defer defaultCM.Wait()
	if _, err := defaultCM.Add(PlatformYouTube, "Cg0KC2xpdmVjaGF0"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for liveChatId when option disabled, got %v", err)
	}

	// Official API opt-in accepts opaque liveChatId tokens and rejects slashes/spaces/empty.
	cm := NewConnectionManager(context.Background(), hub, factory, WithYouTubeLiveChatIDs(true))
	defer cm.Wait()

	info, err := cm.Add(PlatformYouTube, "  Cg0KC2xpdmVjaGF0  ")
	if err != nil {
		t.Fatalf("expected liveChatId to be accepted, got %v", err)
	}
	if info.ID != "youtube:Cg0KC2xpdmVjaGF0" || info.Target != "Cg0KC2xpdmVjaGF0" {
		t.Fatalf("unexpected info: %+v", info)
	}
	for _, bad := range []string{"", "   ", "bad/id", "has space"} {
		if _, err := cm.Add(PlatformYouTube, bad); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput for %q, got %v", bad, err)
		}
	}
	_ = cm.Remove(context.Background(), info.ID)
}

func TestConnectionManagerKickSlugResolution(t *testing.T) {
	hub := NewHub(Options{HistorySize: 10})
	var resolverCalls atomic.Int32
	var resolverErr error
	var factoryTargets []string

	cm := NewConnectionManager(
		context.Background(),
		hub,
		func(_ context.Context, p Platform, target string) (Adapter, error) {
			factoryTargets = append(factoryTargets, target)
			return &stubConnAdapter{platform: p}, nil
		},
		WithKickResolver(func(_ context.Context, slug string) (string, error) {
			resolverCalls.Add(1)
			if resolverErr != nil {
				return "", resolverErr
			}
			if slug == "gmhikaru" {
				return "1762730", nil
			}
			return "999999", nil
		}),
	)
	defer cm.Wait()

	// Numeric ID bypasses resolver.
	numInfo, err := cm.Add(PlatformKick, "424242")
	if err != nil {
		t.Fatalf("Add numeric kick: %v", err)
	}
	if numInfo.ID != "kick:424242" || resolverCalls.Load() != 0 {
		t.Fatalf("expected numeric fast-path without resolver call, got info=%+v calls=%d", numInfo, resolverCalls.Load())
	}

	// Slug resolves and stores canonical kick:<chatroomID>.
	slugInfo, err := cm.Add(PlatformKick, "https://www.kick.com/GMHikaru/")
	if err != nil {
		t.Fatalf("Add slug kick: %v", err)
	}
	if slugInfo.ID != "kick:1762730" || slugInfo.Target != "1762730" {
		t.Fatalf("unexpected resolved info: %+v", slugInfo)
	}
	if resolverCalls.Load() != 1 || len(factoryTargets) != 2 || factoryTargets[1] != "1762730" {
		t.Fatalf("unexpected resolverCalls=%d factoryTargets=%v", resolverCalls.Load(), factoryTargets)
	}

	// Duplicate detection across slug and numeric chatroom ID.
	_, err = cm.Add(PlatformKick, "1762730")
	var existsErr *ConnectionExistsError
	if !errors.As(err, &existsErr) || !errors.Is(err, ErrConnectionExists) || existsErr.ID != "kick:1762730" {
		t.Fatalf("expected duplicate ConnectionExistsError kick:1762730, got %v", err)
	}
	_, err = cm.Add(PlatformKick, "@gmhikaru")
	if !errors.As(err, &existsErr) || existsErr.ID != "kick:1762730" {
		t.Fatalf("expected duplicate ConnectionExistsError for @gmhikaru, got %v", err)
	}

	// Invalid slug returns ErrInvalidInput without invoking resolver.
	beforeCalls := resolverCalls.Load()
	for _, bad := range []string{"0", "https://evil.com/gmhikaru", "https://kick.com/categories", "https://kick.com/gmhikaru?x=1"} {
		if _, err := cm.Add(PlatformKick, bad); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput for %q, got %v", bad, err)
		}
	}
	if resolverCalls.Load() != beforeCalls {
		t.Fatalf("expected invalid slugs not to invoke resolver, calls %d -> %d", beforeCalls, resolverCalls.Load())
	}

	// Resolver error propagates directly (not wrapped as ErrInvalidInput).
	resolverErr = errors.New("kick channel lookup returned HTTP 403")
	_, err = cm.Add(PlatformKick, "other_channel")
	if err == nil || errors.Is(err, ErrInvalidInput) || err.Error() != resolverErr.Error() {
		t.Fatalf("expected resolver error propagation, got %v", err)
	}

	_ = cm.Remove(context.Background(), "kick:424242")
	_ = cm.Remove(context.Background(), "kick:1762730")
}
