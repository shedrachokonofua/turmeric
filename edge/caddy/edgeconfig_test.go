package turmeric

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func edgeConfigDocument(t *testing.T, kid string) map[string]any {
	t.Helper()
	key := []byte(strings.Repeat("k", 32))
	signed, err := SignRemoteConfig(RemoteConfigClaims{Kid: kid, Project: "project", Version: 1, Iat: 123, Config: json.RawMessage(`{"enabled":true}`)}, key)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]any{"v": 1, "project": "project", "signing_key": map[string]any{"kid": kid, "key": base64.RawURLEncoding.EncodeToString(key)}, "allowed_origins": []string{"https://example.com"}, "token_ttl_secs": 60, "consent": map[string]any{"mode": "opt_in"}, "sdk": map[string]any{"path": "/_turmeric/s/0123456789abcdef.js", "integrity": "sha384-" + strings.Repeat("A", 64)}, "remote_config": signed, "max_age_secs": 10}
}

const testProjectID = "8c7c1e2a-5b3d-4f6e-9a0b-1c2d3e4f5a6b"
const testProjectBID = "1b2c3d4e-5f60-4718-92a3-b4c5d6e7f809"

func newTestEdgeCache(t *testing.T, server *httptest.Server, now func() time.Time) *EdgeConfigCache {
	t.Helper()
	cache, err := NewEdgeConfigCache(server.URL+"/", "secret", testProjectID, time.Second, server.Client(), now)
	if err != nil {
		t.Fatal(err)
	}
	return cache
}

func TestEdgeConfigResponse(t *testing.T) {
	doc := edgeConfigDocument(t, "key-1")
	doc["future_field"] = map[string]any{"supported_later": true}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("X-Turmeric-Project") != testProjectID {
			t.Errorf("project header = %q, want %q", r.Header.Get("X-Turmeric-Project"), testProjectID)
		}
		if r.Method != http.MethodGet || r.URL.RequestURI() != "/api/v1/edge/config" || r.Header.Get("Authorization") != "Bearer secret" {
			t.Errorf("unexpected request: %s %s authorization=%q", r.Method, r.URL, r.Header.Get("Authorization"))
		}
		json.NewEncoder(w).Encode(doc)
	}))
	defer server.Close()
	cache := newTestEdgeCache(t, server, nil)
	if calls.Load() != 0 {
		t.Fatal("constructor performed I/O")
	}
	got, ok := cache.Get(context.Background())
	if !ok || got == nil {
		t.Fatal("valid response rejected")
	}
	if got.Project != "project" || got.SigningKey.Kid != "key-1" || string(got.SigningKey.Key) != strings.Repeat("k", 32) || got.TokenTTLSecs != 60 || got.MaxAgeSecs != 10 || got.Consent.Mode != "opt_in" || len(got.AllowedOrigins) != 1 || got.SDK == nil || got.RemoteConfig == nil || got.RemoteConfig.Project != "project" {
		t.Fatalf("unexpected snapshot: %+v", got)
	}
	again, ok := cache.Get(context.Background())
	if !ok || again != got || calls.Load() != 1 {
		t.Fatal("fresh snapshot was not reused")
	}
}

func TestEdgeConfigInvalidResponses(t *testing.T) {
	tests := []struct {
		name   string
		change func(map[string]any)
	}{
		{"unsupported version", func(d map[string]any) { d["v"] = 2 }},
		{"invalid JSON type", func(d map[string]any) { d["token_ttl_secs"] = "60" }},
		{"empty project", func(d map[string]any) { d["project"] = "" }},
		{"empty kid", func(d map[string]any) { d["signing_key"].(map[string]any)["kid"] = "" }},
		{"invalid key", func(d map[string]any) { d["signing_key"].(map[string]any)["key"] = "!" }},
		{"zero ttl", func(d map[string]any) { d["token_ttl_secs"] = 0 }},
		{"negative age", func(d map[string]any) { d["max_age_secs"] = -1 }},
		{"overflow age", func(d map[string]any) { d["max_age_secs"] = int64(9223372036) }},
		{"unsupported consent", func(d map[string]any) { d["consent"] = map[string]any{"mode": "opt_out"} }},
		{"origin path", func(d map[string]any) { d["allowed_origins"] = []string{"https://example.com/path"} }},
		{"duplicate origins", func(d map[string]any) { d["allowed_origins"] = []string{"https://example.com", "https://example.com"} }},
		{"invalid sdk path", func(d map[string]any) { d["sdk"].(map[string]any)["path"] = "/evil.js" }},
		{"invalid sdk integrity", func(d map[string]any) { d["sdk"].(map[string]any)["integrity"] = "sha384-bad" }},
		{"bad remote signature", func(d map[string]any) {
			key := []byte(strings.Repeat("x", 32))
			signed, err := SignRemoteConfig(RemoteConfigClaims{Kid: "key-1", Project: "project", Config: json.RawMessage(`{}`)}, key)
			if err != nil {
				t.Fatal(err)
			}
			d["remote_config"] = signed
		}},
		{"remote project mismatch", func(d map[string]any) { d["project"] = "other" }},
	}
	for _, field := range []string{"v", "project", "signing_key", "allowed_origins", "token_ttl_secs", "consent", "sdk", "remote_config", "max_age_secs"} {
		field := field
		tests = append(tests, struct {
			name   string
			change func(map[string]any)
		}{"missing " + field, func(d map[string]any) { delete(d, field) }})
		if field != "sdk" {
			tests = append(tests, struct {
				name   string
				change func(map[string]any)
			}{"null " + field, func(d map[string]any) { d[field] = nil }})
		}
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := edgeConfigDocument(t, "key-1")
			tt.change(doc)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(doc) }))
			defer server.Close()
			got, ok := newTestEdgeCache(t, server, nil).Get(context.Background())
			if ok || got != nil {
				t.Fatalf("invalid response accepted: %+v", got)
			}
		})
	}
	t.Run("nullable sdk", func(t *testing.T) {
		doc := edgeConfigDocument(t, "key-1")
		doc["sdk"] = nil
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(doc) }))
		defer server.Close()
		got, ok := newTestEdgeCache(t, server, nil).Get(context.Background())
		if !ok || got.SDK != nil {
			t.Fatal("null sdk rejected")
		}
	})
}

func TestEdgeConfigCoalescesConcurrentFetches(t *testing.T) {
	doc := edgeConfigDocument(t, "key-1")
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release
		json.NewEncoder(w).Encode(doc)
	}))
	defer server.Close()
	cache := newTestEdgeCache(t, server, nil)
	const clients = 32
	var wg sync.WaitGroup
	wg.Add(clients)
	results := make(chan *EdgeConfig, clients)
	for i := 0; i < clients; i++ {
		go func() {
			defer wg.Done()
			got, ok := cache.Get(context.Background())
			if !ok {
				t.Error("concurrent Get failed")
			}
			results <- got
		}()
	}
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got, ok := cache.Get(ctx); ok || got != nil {
		t.Error("canceled waiter returned snapshot")
	}
	close(release)
	wg.Wait()
	close(results)
	var first *EdgeConfig
	for got := range results {
		if first == nil {
			first = got
		}
		if got != first {
			t.Error("different snapshots returned")
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("fetches=%d, want 1", calls.Load())
	}
}

func TestEdgeConfigRotationAndStaleBounds(t *testing.T) {
	first, second := edgeConfigDocument(t, "key-1"), edgeConfigDocument(t, "key-2")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			json.NewEncoder(w).Encode(first)
		case 2:
			json.NewEncoder(w).Encode(second)
		default:
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		}
	}))
	defer server.Close()
	now := time.Unix(1000, 0)
	cache := newTestEdgeCache(t, server, func() time.Time { return now })
	initial, ok := cache.Get(context.Background())
	if !ok {
		t.Fatal("initial fetch failed")
	}
	now = now.Add(10*time.Second - time.Nanosecond)
	got, ok := cache.Get(context.Background())
	if !ok || got != initial || calls.Load() != 1 {
		t.Fatal("fresh snapshot not reused")
	}
	now = now.Add(time.Nanosecond)
	rotated, ok := cache.Get(context.Background())
	if !ok || rotated.SigningKey.Kid != "key-2" || rotated.RemoteConfig.Kid != "key-2" || calls.Load() != 2 {
		t.Fatal("rotation at freshness boundary failed")
	}
	now = now.Add(10 * time.Second)
	got, ok = cache.Get(context.Background())
	if !ok || got != rotated || calls.Load() != 3 {
		t.Fatal("failed refresh did not serve stale")
	}
	now = now.Add(5*time.Second - time.Nanosecond)
	got, ok = cache.Get(context.Background())
	if !ok || got != rotated || calls.Load() != 3 {
		t.Fatal("negative cache not respected")
	}
	now = now.Add(time.Nanosecond)
	cache.Get(context.Background())
	if calls.Load() != 4 {
		t.Fatal("failure not retried at retry boundary")
	}
	now = time.Unix(1000, 0).Add(620*time.Second - time.Nanosecond)
	got, ok = cache.Get(context.Background())
	if !ok || got != rotated {
		t.Fatal("bounded stale snapshot rejected early")
	}
	now = now.Add(time.Nanosecond)
	got, ok = cache.Get(context.Background())
	if ok || got != nil {
		t.Fatal("expired stale snapshot served during retry backoff")
	}
	now = now.Add(5 * time.Second)
	got, ok = cache.Get(context.Background())
	if ok || got != nil {
		t.Fatal("expired stale snapshot served after retry")
	}
}

func TestEdgeConfigColdFailureCaching(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer server.Close()
	now := time.Unix(1000, 0)
	cache := newTestEdgeCache(t, server, func() time.Time { return now })
	for i := 0; i < 3; i++ {
		if got, ok := cache.Get(context.Background()); ok || got != nil {
			t.Fatal("cold failure returned snapshot")
		}
	}
	if calls.Load() != 1 {
		t.Fatal("cold failures not cached")
	}
	now = now.Add(5 * time.Second)
	cache.Get(context.Background())
	if calls.Load() != 2 {
		t.Fatal("cold failure not retried")
	}
}

func TestEdgeConfigFetchTimeout(t *testing.T) {
	canceled := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done(); close(canceled) }))
	defer server.Close()
	cache, err := NewEdgeConfigCache(server.URL, "secret", testProjectID, 50*time.Millisecond, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	got, ok := cache.Get(context.Background())
	if ok || got != nil {
		t.Fatal("timeout returned snapshot")
	}
	if time.Since(started) > time.Second {
		t.Fatal("fetch exceeded timeout bound")
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("request context was not canceled")
	}
}
