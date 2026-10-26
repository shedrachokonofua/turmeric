package turmeric

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

const testSessionID = "0199f24c-0000-7000-8000-000000000001"

var testSigningKey = []byte(strings.Repeat("k", 32))

func provisionRouteHandler(t *testing.T, api, ingest string) *Handler {
	t.Helper()
	h := &Handler{API: api, Credential: "secret", Project: testProjectID, Ingest: ingest}
	ctx, cancel := caddy.NewContext(caddy.Context{Context: context.Background()})
	t.Cleanup(cancel)
	if err := h.Provision(ctx); err != nil {
		t.Fatalf("Provision failed: %v", err)
	}
	return h
}

func edgeAPIServer(t *testing.T, doc map[string]any) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(doc)
	}))
	t.Cleanup(server.Close)
	return server
}

func routeRequest(t *testing.T, h *Handler, method, target string, headers map[string]string, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	w := httptest.NewRecorder()
	next := caddyhttp.HandlerFunc(func(http.ResponseWriter, *http.Request) error {
		t.Error("turmeric route reached next")
		return nil
	})
	if err := h.ServeHTTP(w, req, next); err != nil {
		t.Fatalf("ServeHTTP error: %v", err)
	}
	return w
}

func renewBody(sessionID string) string {
	return `{"session_id":"` + sessionID + `"}`
}

func TestRenewMintsVerifiableToken(t *testing.T) {
	h := provisionRouteHandler(t, edgeAPIServer(t, edgeConfigDocument(t, "key-1")).URL, "http://127.0.0.1:1")
	cases := []struct {
		name    string
		headers map[string]string
	}{
		{"cookieless", map[string]string{"Origin": "https://example.com", "X-Auth-Request-User": "alice", "X-Auth-Request-Email": "alice@example.com"}},
		{"full", map[string]string{"Origin": "https://example.com", "Cookie": "turmeric_consent=analytics", "X-Auth-Request-User": "alice"}},
		{"user falls back to email", map[string]string{"Origin": "https://example.com", "X-Auth-Request-Email": "alice@example.com"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := time.Now().Unix()
			w := routeRequest(t, h, http.MethodPost, "https://example.com/_turmeric/renew", tc.headers, renewBody(testSessionID))
			if w.Code != http.StatusOK {
				t.Fatalf("status = %d, body %s", w.Code, w.Body.String())
			}
			if got := w.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q", got)
			}
			if got := w.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q", got)
			}
			var body struct {
				Token     string `json:"token"`
				SessionID string `json:"session_id"`
				Exp       int64  `json:"exp"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatalf("response is not JSON: %v", err)
			}
			keys := func(kid string) ([]byte, error) {
				if kid != "key-1" {
					return nil, ErrUnknownKid
				}
				return testSigningKey, nil
			}
			claims, err := Verify(body.Token, keys, before, "https://example.com")
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			wantUser := "alice"
			if tc.name == "user falls back to email" {
				wantUser = "alice@example.com"
			}
			if claims.User != wantUser || claims.SessionID != testSessionID || claims.Project != "project" || claims.Kid != "key-1" || claims.Origin != "https://example.com" {
				t.Errorf("claims = %+v", claims)
			}
			if claims.Exp-claims.Iat != 60 || body.Exp != claims.Exp || body.SessionID != testSessionID {
				t.Errorf("exp/iat/session wrong: body=%+v claims=%+v", body, claims)
			}
		})
	}
}

func TestRenewErrorResponses(t *testing.T) {
	h := provisionRouteHandler(t, edgeAPIServer(t, edgeConfigDocument(t, "key-1")).URL, "http://127.0.0.1:1")
	good := map[string]string{"Origin": "https://example.com"}
	cases := []struct {
		name    string
		method  string
		target  string
		headers map[string]string
		body    string
		status  int
		code    string
	}{
		{"origin missing", http.MethodPost, "https://example.com/_turmeric/renew", nil, renewBody(testSessionID), 403, "origin_not_allowed"},
		{"origin not allowed", http.MethodPost, "https://example.com/_turmeric/renew", map[string]string{"Origin": "https://evil.test"}, renewBody(testSessionID), 403, "origin_not_allowed"},
		{"origin scheme differs from request", http.MethodPost, "http://example.com/_turmeric/renew", map[string]string{"Origin": "https://example.com"}, renewBody(testSessionID), 403, "origin_not_allowed"},
		{"session id not a uuid", http.MethodPost, "https://example.com/_turmeric/renew", good, renewBody("not-a-session"), 400, "bad_session_id"},
		{"session id uppercase", http.MethodPost, "https://example.com/_turmeric/renew", good, renewBody(strings.ToUpper(testSessionID)), 400, "bad_session_id"},
		{"session id missing", http.MethodPost, "https://example.com/_turmeric/renew", good, `{}`, 400, "bad_session_id"},
		{"body not json", http.MethodPost, "https://example.com/_turmeric/renew", good, `session_id`, 400, "bad_session_id"},
		{"body over one KiB", http.MethodPost, "https://example.com/_turmeric/renew", good, `{"session_id":"` + strings.Repeat("a", 1024) + `"}`, 400, "bad_session_id"},
		{"consent none", http.MethodPost, "https://example.com/_turmeric/renew", map[string]string{"Origin": "https://example.com", "Cookie": "turmeric_consent=none"}, renewBody(testSessionID), 403, "consent_declined"},
		{"consent without analytics", http.MethodPost, "https://example.com/_turmeric/renew", map[string]string{"Origin": "https://example.com", "Cookie": "turmeric_consent=replay,network"}, renewBody(testSessionID), 403, "consent_declined"},
		{"consent empty", http.MethodPost, "https://example.com/_turmeric/renew", map[string]string{"Origin": "https://example.com", "Cookie": "turmeric_consent="}, renewBody(testSessionID), 403, "consent_declined"},
		{"get not allowed", http.MethodGet, "https://example.com/_turmeric/renew", good, "", 405, "method_not_allowed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := routeRequest(t, h, tc.method, tc.target, tc.headers, tc.body)
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d, body %s", w.Code, tc.status, w.Body.String())
			}
			if tc.status == http.StatusMethodNotAllowed && w.Header().Get("Allow") != http.MethodPost {
				t.Errorf("Allow = %q, want POST", w.Header().Get("Allow"))
			}
			var body map[string]string
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body["error"] != tc.code {
				t.Errorf("body = %s, want error %q", w.Body.String(), tc.code)
			}
		})
	}
}

func TestRenewUnavailableWhenEdgeConfigFails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal", http.StatusInternalServerError)
	}))
	h := provisionRouteHandler(t, server.URL, "http://127.0.0.1:1")
	w := routeRequest(t, h, http.MethodPost, "https://example.com/_turmeric/renew", map[string]string{"Origin": "https://example.com"}, renewBody(testSessionID))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body: %s", w.Code, w.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body["error"] != "unavailable" {
		t.Fatalf("unexpected body: %s", w.Body.String())
	}
}

func TestProxyIngestPreservesPathQueryAndStripsHeaders(t *testing.T) {
	var gotPath, gotRawQuery string
	var gotHeaders http.Header
	var gotBody string

	ingest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		gotHeaders = r.Header.Clone()
		b := make([]byte, 1024)
		n, _ := r.Body.Read(b)
		gotBody = string(b[:n])

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(ingest.Close)

	h := provisionRouteHandler(t, "http://127.0.0.1:1", ingest.URL)

	reqHeaders := map[string]string{
		"Origin":               "https://example.com",
		"User-Agent":           "turmeric-browser/1.0",
		"Content-Type":         "application/json",
		"Content-Encoding":     "gzip",
		"CF-IPCountry":         "CH",
		"Cookie":               "session=abc; turmeric_consent=analytics",
		"Authorization":        "Bearer user-token",
		"X-Auth-Request-User":  "alice",
		"X-Auth-Request-Email": "alice@example.com",
	}

	w := routeRequest(t, h, http.MethodPost, "https://example.com/_turmeric/e?t=tok123&release=v1", reqHeaders, `{"events":[]}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d; body = %s", w.Code, w.Body.String())
	}
	if gotPath != "/_turmeric/e" {
		t.Errorf("gotPath = %q, want /_turmeric/e", gotPath)
	}
	if gotRawQuery != "t=tok123&release=v1" {
		t.Errorf("gotRawQuery = %q, want t=tok123&release=v1", gotRawQuery)
	}
	if gotBody != `{"events":[]}` {
		t.Errorf("gotBody = %q", gotBody)
	}

	// Stripped headers
	for _, stripped := range []string{"Cookie", "Authorization", "X-Auth-Request-User", "X-Auth-Request-Email"} {
		if val := gotHeaders.Get(stripped); val != "" {
			t.Errorf("header %s was not stripped: %q", stripped, val)
		}
	}

	// Preserved headers
	for k, want := range map[string]string{
		"Origin":           "https://example.com",
		"User-Agent":       "turmeric-browser/1.0",
		"Content-Type":     "application/json",
		"Content-Encoding": "gzip",
		"Cf-Ipcountry":     "CH",
	} {
		if got := gotHeaders.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}
}

func TestProxyReplayPathPreservesPathAndQuery(t *testing.T) {
	var gotPath, gotRawQuery string
	ingest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ingest.Close)
	h := provisionRouteHandler(t, "http://127.0.0.1:1", ingest.URL)
	w := routeRequest(t, h, http.MethodPost, "https://example.com/_turmeric/r?t=tok&c=gzip", nil, "chunk")
	if w.Code != http.StatusOK || gotPath != "/_turmeric/r" || gotRawQuery != "t=tok&c=gzip" {
		t.Fatalf("status=%d path=%q query=%q", w.Code, gotPath, gotRawQuery)
	}
}

func TestProxyIngestDownReturns502(t *testing.T) {
	// Start a server and immediately close it to get an unreachable address
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	downURL := down.URL
	down.Close()

	h := provisionRouteHandler(t, "http://127.0.0.1:1", downURL)
	w := routeRequest(t, h, http.MethodPost, "https://example.com/_turmeric/e?t=tok", nil, `{"events":[]}`)
	if w.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body: %s", w.Code, w.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body["error"] != "unavailable" {
		t.Fatalf("unexpected body: %s", w.Body.String())
	}
}

func TestProxyNonTurmericPathReachesNext(t *testing.T) {
	h := provisionRouteHandler(t, "http://127.0.0.1:1", "http://127.0.0.1:2")
	req := httptest.NewRequest(http.MethodGet, "https://example.com/other/path?arg=1", nil)
	w := httptest.NewRecorder()
	reached := false
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		reached = true
		w.WriteHeader(http.StatusTeapot)
		return nil
	})

	if err := h.ServeHTTP(w, req, next); err != nil {
		t.Fatalf("ServeHTTP error: %v", err)
	}
	if !reached {
		t.Fatal("non-/_turmeric request did not reach next")
	}
	if w.Code != http.StatusTeapot {
		t.Errorf("status = %d, want 418", w.Code)
	}
}

func TestProxyPanicRecoveredTo502(t *testing.T) {
	// If Handler panics during a /_turmeric/ route, it should be recovered into 502 {"error":"unavailable"}
	h := provisionRouteHandler(t, "http://127.0.0.1:1", "http://127.0.0.1:2")
	// inject a mock or trigger panic
	h.panicInRouteForTest = true

	req := httptest.NewRequest(http.MethodPost, "https://example.com/_turmeric/e", nil)
	w := httptest.NewRecorder()
	next := caddyhttp.HandlerFunc(func(http.ResponseWriter, *http.Request) error {
		t.Fatal("reached next on /_turmeric path")
		return nil
	})

	err := h.ServeHTTP(w, req, next)
	if err != nil {
		t.Fatalf("unexpected ServeHTTP error: %v", err)
	}
	if w.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body = %s", w.Code, w.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body["error"] != "unavailable" {
		t.Fatalf("unexpected body: %s", w.Body.String())
	}
}
