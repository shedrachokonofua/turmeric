package turmeric

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

func TestHandlerProvisionDefaults(t *testing.T) {
	h := &Handler{
		API:        "http://127.0.0.1:8082",
		Credential: "cred",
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

	h := &Handler{
		API:        "{env.TEST_API}",
		Credential: "{env.TEST_CRED}",
		Ingest:     "{env.TEST_INGEST}",
	}

	ctx, cancel := caddy.NewContext(caddy.Context{Context: context.Background()})
	defer cancel()

	if err := h.Provision(ctx); err != nil {
		t.Fatalf("Provision failed: %v", err)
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
		{"missing api", Handler{Credential: "c", Ingest: "http://ingest"}},
		{"invalid api scheme", Handler{API: "ftp://api", Credential: "c", Ingest: "http://ingest"}},
		{"missing credential", Handler{API: "http://api", Ingest: "http://ingest"}},
		{"missing ingest", Handler{API: "http://api", Credential: "c"}},
		{"invalid ingest scheme", Handler{API: "http://api", Credential: "c", Ingest: "ftp://ingest"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.h.Validate(); err == nil {
				t.Errorf("expected error, got nil")
			}
		})
	}
}

func TestHandlerServeHTTPPassThrough(t *testing.T) {
	h := &Handler{
		API:        "http://127.0.0.1:8082",
		Credential: "cred",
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
