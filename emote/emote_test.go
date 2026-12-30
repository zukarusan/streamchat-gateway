package emote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRefreshGlobalLookupAndResolveText(t *testing.T) {
	var bttvCalls atomic.Int32
	bttv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		bttvCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"id":"abc123","code":"KEKW"}]`))
	}))
	defer bttv.Close()

	ffz := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"default_sets": [3],
			"sets": {
				"3": {
					"emoticons": [
						{"name": "LULW", "urls": {"1": "//cdn.frankerfacez.com/emote/1/1", "2": "//cdn.frankerfacez.com/emote/1/2"}}
					]
				}
			}
		}`))
	}))
	defer ffz.Close()

	sevenTV := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"emotes": [
				{
					"id": "stv1",
					"name": "CatJam",
					"data": {
						"host": {
							"url": "//cdn.7tv.app/emote/stv1",
							"files": [{"name": "1x.webp"}, {"name": "2x.webp"}]
						}
					}
				}
			]
		}`))
	}))
	defer sevenTV.Close()

	now := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	store := NewStore(
		WithTTL(time.Minute),
		WithClock(func() time.Time { return now }),
		WithBaseURLs(bttv.URL, ffz.URL, sevenTV.URL),
		WithHTTPClient(bttv.Client()),
	)

	if err := store.RefreshGlobal(context.Background()); err != nil {
		t.Fatalf("RefreshGlobal: %v", err)
	}
	if bttvCalls.Load() != 1 {
		t.Fatalf("bttvCalls = %d, want 1", bttvCalls.Load())
	}

	// Within TTL, RefreshGlobal must reuse cache.
	if err := store.RefreshGlobal(context.Background()); err != nil {
		t.Fatalf("cached RefreshGlobal: %v", err)
	}
	if bttvCalls.Load() != 1 {
		t.Fatalf("bttvCalls after cached refresh = %d, want 1", bttvCalls.Load())
	}

	// After TTL expires, RefreshGlobal fetches again.
	now = now.Add(2 * time.Minute)
	if err := store.RefreshGlobal(context.Background()); err != nil {
		t.Fatalf("expired RefreshGlobal: %v", err)
	}
	if bttvCalls.Load() != 2 {
		t.Fatalf("bttvCalls after ttl expiry = %d, want 2", bttvCalls.Load())
	}

	em, ok := store.Lookup("KEKW")
	if !ok || em.Provider != ProviderBTTV || em.URL != "https://cdn.betterttv.net/emote/abc123/2x" {
		t.Fatalf("KEKW = %+v (ok=%v)", em, ok)
	}
	em, ok = store.Lookup("LULW")
	if !ok || em.Provider != ProviderFFZ || em.URL != "https://cdn.frankerfacez.com/emote/1/2" {
		t.Fatalf("LULW = %+v (ok=%v)", em, ok)
	}
	em, ok = store.Lookup("CatJam")
	if !ok || em.Provider != Provider7TV || em.URL != "https://cdn.7tv.app/emote/stv1/2x.webp" {
		t.Fatalf("CatJam = %+v (ok=%v)", em, ok)
	}

	got := store.ResolveText("hi KEKW  CatJam\tKEKW unknown LULW CatJam")
	if len(got) != 3 {
		t.Fatalf("ResolveText len = %d, got %+v", len(got), got)
	}
	if got[0].Code != "KEKW" || got[1].Code != "CatJam" || got[2].Code != "LULW" {
		t.Fatalf("ResolveText order = %+v", got)
	}
}

func TestRefreshGlobalPartialOutageTolerance(t *testing.T) {
	bttv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer bttv.Close()

	ffz := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"default_sets":[3],"sets":{"3":{"emoticons":[{"name":"Pog","urls":{"2":"https://cdn.frankerfacez.com/emote/2/2"}}]}}}`))
	}))
	defer ffz.Close()

	sevenTV := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"emotes":[{"id":"s1","name":"EZ"}]}`))
	}))
	defer sevenTV.Close()

	store := NewStore(
		WithBaseURLs(bttv.URL, ffz.URL, sevenTV.URL),
		WithHTTPClient(ffz.Client()),
	)

	err := store.RefreshGlobal(context.Background())
	if err == nil {
		t.Fatal("expected partial error when BTTV returns 500")
	}

	if _, ok := store.Lookup("Pog"); !ok {
		t.Fatal("expected FFZ emote Pog to be cached despite BTTV outage")
	}
	if em, ok := store.Lookup("EZ"); !ok || em.URL != "https://cdn.7tv.app/emote/s1/2x.webp" {
		t.Fatalf("expected 7TV fallback URL for EZ, got %+v (ok=%v)", em, ok)
	}
}
