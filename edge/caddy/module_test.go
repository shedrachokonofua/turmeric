package turmeric

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

func TestHandlerProvisionDefaults(t *testing.T) {
	h := &Handler{
		API:        "http://127.0.0.1:8082",
		Credential: "cred",
		Project:    testProjectID,
		Ingest:     "http://127.0.0.1:8081",
	}

	ctx, cancel := caddy.NewContext(caddy.Context{Context: context.Background()})
	defer cancel()

	if err := h.Provision(ctx); err != nil {
		t.Fatalf("Provision failed: %v", err)
	}

	if len(h.IdentityHeaders) != 2 || h.IdentityHeaders[0] != "X-Auth-Request-User" || h.IdentityHeaders[1] != "X-Auth-Request-Email" {
		t.Errorf("expected default identity headers, got %v", h.IdentityHeaders)
	}
	if h.ConsentCookie != "turmeric_consent" {
		t.Errorf("expected default consent cookie 'turmeric_consent', got %q", h.ConsentCookie)
	}
	if time.Duration(h.Timeout) != 2*time.Second {
		t.Errorf("expected default timeout 2s, got %v", h.Timeout)
	}

	if err := h.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
}

func TestHandlerProvisionEnvReplacements(t *testing.T) {
	t.Setenv("TEST_API", "http://api.local:8082")
	t.Setenv("TEST_CRED", "cred-from-env")
	t.Setenv("TEST_INGEST", "https://ingest.local:8081")
	t.Setenv("TEST_RELEASE", "build")

	h := &Handler{
		API:        "{env.TEST_API}",
		Credential: "{env.TEST_CRED}",
		Project:    testProjectID,
		Ingest:     "{env.TEST_INGEST}",
		Release:    "{env.TEST_RELEASE}-{http.request.uri.path}",
	}

	ctx, cancel := caddy.NewContext(caddy.Context{Context: context.Background()})
	defer cancel()

	if err := h.Provision(ctx); err != nil {
		t.Fatalf("Provision failed: %v", err)
	}

	if h.Release != "build-{http.request.uri.path}" {
		t.Errorf("expected environment replacement with request placeholder preserved, got %q", h.Release)
	}
	if h.API != "http://api.local:8082" {
		t.Errorf("expected API replacement, got %q", h.API)
	}
	if h.Credential != "cred-from-env" {
		t.Errorf("expected Credential replacement, got %q", h.Credential)
	}
	if h.Ingest != "https://ingest.local:8081" {
		t.Errorf("expected Ingest replacement, got %q", h.Ingest)
	}
	if err := h.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
}

func TestHandlerValidateErrors(t *testing.T) {
	cases := []struct {
		name string
		h    Handler
	}{
		{"missing api", Handler{Project: testProjectID, Credential: "c", Ingest: "http://ingest"}},
		{"invalid api scheme", Handler{Project: testProjectID, API: "ftp://api", Credential: "c", Ingest: "http://ingest"}},
		{"missing credential", Handler{Project: testProjectID, API: "http://api", Ingest: "http://ingest"}},
		{"missing ingest", Handler{Project: testProjectID, API: "http://api", Credential: "c"}},
		{"invalid ingest scheme", Handler{Project: testProjectID, API: "http://api", Credential: "c", Ingest: "ftp://ingest"}},
		{"missing project", Handler{API: "http://api", Credential: "c", Ingest: "http://ingest"}},
		{"invalid project", Handler{Project: "e2e", API: "http://api", Credential: "c", Ingest: "http://ingest"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.h.Validate(); err == nil {
				t.Errorf("expected error, got nil")
			}
		})
	}
}

func TestHandlerResolveRelease(t *testing.T) {
	h := &Handler{Release: "build-{http.request.uri.path}", ReleaseHeader: "X-Release"}
	for _, path := range []string{"/first", "/second"} {
		req := httptest.NewRequest(http.MethodGet, "http://example.com"+path, nil)
		repl := caddy.NewReplacer()
		repl.Set("http.request.uri.path", path)
		req = req.WithContext(context.WithValue(req.Context(), caddy.ReplacerCtxKey, repl))
		if got := h.resolveRelease(req); got != "build-"+path {
			t.Errorf("release = %q, want %q", got, "build-"+path)
		}
		req.Header.Set("X-Release", "header-release")
		if got := h.resolveRelease(req); got != "header-release" {
			t.Errorf("header release = %q", got)
		}
		req.Header.Set("X-Release", "")
		if got := h.resolveRelease(req); got != "build-"+path {
			t.Errorf("empty header fallback = %q", got)
		}
	}
	if h.Release != "build-{http.request.uri.path}" {
		t.Fatalf("handler release mutated: %q", h.Release)
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com", nil)
	if got := h.resolveRelease(req); got != "build-" {
		t.Errorf("missing replacer fallback = %q", got)
	}
	h.Release = "static"
	if got := h.resolveRelease(req); got != "static" {
		t.Errorf("static fallback = %q", got)
	}
}

func TestHandlerOfflineProvisionAndPassThrough(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("handler contacted an offline service")
	}))
	server.Close()
	h := &Handler{API: server.URL, Ingest: server.URL, Credential: "credential", Project: testProjectID}
	ctx, cancel := caddy.NewContext(caddy.Context{Context: context.Background()})
	defer cancel()
	if err := h.Provision(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.Validate(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "http://example.com/api/e?t=token", nil)
	req.Header.Set("X-Release", "request-release")
	w := httptest.NewRecorder()
	wantErr := errors.New("downstream error")
	next := caddyhttp.HandlerFunc(func(gotW http.ResponseWriter, gotR *http.Request) error {
		if gotW != w || gotR != req {
			t.Error("request or response writer replaced")
		}
		gotW.Header().Set("X-Release", "response-release")
		gotW.WriteHeader(http.StatusAccepted)
		_, _ = gotW.Write([]byte("unchanged"))
		return wantErr
	})
	if err := h.ServeHTTP(w, req, next); err != wantErr {
		t.Errorf("downstream error = %v, want %v", err, wantErr)
	}
	if w.Code != http.StatusAccepted || w.Body.String() != "unchanged" || w.Header().Get("X-Release") != "response-release" {
		t.Errorf("response changed: %v", w.Result())
	}
}

func TestHandlerServeHTTPPassThrough(t *testing.T) {
	h := &Handler{
		API:        "http://127.0.0.1:8082",
		Credential: "cred",
		Project:    testProjectID,
		Ingest:     "http://127.0.0.1:8081",
	}

	req := httptest.NewRequest("GET", "http://example.com/test", nil)
	w := httptest.NewRecorder()

	called := false
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		called = true
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("ok"))
		return err
	})

	err := h.ServeHTTP(w, req, next)
	if err != nil {
		t.Fatalf("ServeHTTP error: %v", err)
	}
	if !called {
		t.Errorf("expected next handler to be called")
	}
	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}
}

func TestConfiguredProjectAuthenticatesConfigFetch(t *testing.T) {
	const project = "56926871-0a0c-4b6f-bbad-714aacb38e21"
	t.Setenv("TURMERIC_TEST_PROJECT", project)
	doc := edgeConfigDocument(t, "db-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Turmeric-Project") != project || r.Header.Get("Authorization") != "Bearer secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		json.NewEncoder(w).Encode(doc)
	}))
	defer server.Close()
	for _, selector := range []string{"project " + project, "project {env.TURMERIC_TEST_PROJECT}"} {
		h := new(Handler)
		if err := h.UnmarshalCaddyfile(caddyfile.NewTestDispenser("turmeric {\napi " + server.URL + "\ncredential secret\ningest " + server.URL + "\n" + selector + "\n}")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := caddy.NewContext(caddy.Context{Context: context.Background()})
		if err := h.Provision(ctx); err != nil {
			cancel()
			t.Fatal(err)
		}
		config, ok := h.edgeConfig.Get(context.Background())
		cancel()
		if !ok || config.SigningKey.Kid != "db-key" || config.Project != "project" {
			t.Fatalf("configured UUID did not load the ClickHouse project configuration: %+v, %v", config, ok)
		}
	}
}
