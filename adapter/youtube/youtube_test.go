package youtube

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func TestStrategySelection(t *testing.T) {
	ctx := context.Background()

	// Default (UseOfficialAPI=false) selects free InnerTube with zero credentials.
	adp, err := New(ctx, Config{VideoIDs: []string{"vid123"}})
	if err != nil {
		t.Fatalf("New default innertube: %v", err)
	}
	if _, ok := adp.reader.(*innerTubeStrategy); !ok {
		t.Fatalf("expected *innerTubeStrategy, got %T", adp.reader)
	}

	// Feature flag enabled without credentials fails fast.
	if _, err := New(ctx, Config{UseOfficialAPI: true}); err == nil {
		t.Fatal("expected error when use_official_api=true without api_key/oauth_token")
	}

	// Feature flag enabled with API key selects official API strategy.
	apiAdp, err := New(ctx, Config{UseOfficialAPI: true, APIKey: "dummy-key"})
	if err != nil {
		t.Fatalf("New official API: %v", err)
	}
	if _, ok := apiAdp.reader.(*apiStrategy); !ok {
		t.Fatalf("expected *apiStrategy, got %T", apiAdp.reader)
	}
}

func TestInnerTubeStrategyStream(t *testing.T) {
	var seenCont string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/live_chat":
			_, _ = w.Write([]byte(`<html><script>ytcfg.set({"INNERTUBE_API_KEY":"key123","INNERTUBE_CLIENT_VERSION":"2.2026"});var ytInitialData={"continuationContents":{"liveChatContinuation":{"continuations":[{"invalidationContinuationData":{"continuation":"cont-1","timeoutMs":50}}]}}};</script></html>`))
		case "/youtubei/v1/live_chat/get_live_chat":
			var body struct {
				Continuation string `json:"continuation"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			seenCont = body.Continuation
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"continuationContents": {
					"liveChatContinuation": {
						"continuations": [{"timedContinuationData": {"continuation": "cont-2", "timeoutMs": 50}}],
						"actions": [
							{"addChatItemAction": {"item": {"liveChatTextMessageRenderer": {
								"id": "m1",
								"timestampUsec": "1735689600000000",
								"authorExternalChannelId": "uc1",
								"authorName": {"simpleText": "alice"},
								"message": {"runs": [{"text": "hello "}, {"emoji": {"shortcuts": [":wave:"]}}]},
								"authorBadges": [{"liveChatAuthorBadgeRenderer": {"icon": {"iconType": "MODERATOR"}}}]
							}}}},
							{"addChatItemAction": {"item": {"liveChatPaidMessageRenderer": {
								"id": "m2",
								"timestampUsec": "1735689601000000",
								"authorExternalChannelId": "uc2",
								"authorName": {"simpleText": "vip"},
								"purchaseAmountText": {"simpleText": "$25.00"},
								"message": {"runs": [{"text": "gg!"}]}
							}}}}
						]
					}
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	adp, err := New(context.Background(), Config{
		VideoIDs:     []string{"vid42"},
		BaseURL:      srv.URL,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out := make(chan chat.Message, 4)
	go func() { _ = adp.Run(ctx, out) }()

	m1 := <-out
	m2 := <-out
	cancel()

	if seenCont != "cont-1" && seenCont != "cont-2" {
		t.Fatalf("unexpected continuation token sent: %q", seenCont)
	}
	if m1.ID != "m1" || m1.Channel != "vid42" || m1.Username != "alice" || m1.Text != "hello :wave:" || m1.Event != chat.EventChat || len(m1.Badges) != 1 || m1.Badges[0] != "mod" {
		t.Fatalf("unexpected m1: %+v", m1)
	}
	if m2.ID != "m2" || m2.Event != chat.EventSuperchat || m2.Meta["amount"] != "$25.00" || m2.Text != "gg!" {
		t.Fatalf("unexpected m2: %+v", m2)
	}
}
