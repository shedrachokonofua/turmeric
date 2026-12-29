package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientAuthETagManagedByAndProblemDecoding(t *testing.T) {
	var seenManagedBy []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tmc_test" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"type":"about:blank","title":"Unauthorized","status":401,"detail":"bad token"}`))
			return
		}
		seenManagedBy = append(seenManagedBy, r.Method+":"+r.Header.Get("X-Turmeric-Managed-By"))
		switch r.URL.Path {
		case "/api/v1/projects/p1":
			if r.Method == http.MethodGet {
				w.Header().Set("ETag", `"p1:1"`)
				_, _ = w.Write([]byte(`{"project":{"id":"p1","slug":"orion"}}`))
				return
			}
			if r.Header.Get("If-Match") != `"p1:1"` {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"type":"about:blank","title":"Precondition Failed","status":412,"detail":"etag mismatch"}`))
				return
			}
			w.Header().Set("ETag", `"p1:2"`)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"p1","slug":"orion"}`))
		case "/api/v1/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "tmc_test", "opentofu")
	var out map[string]any
	etag, err := c.DoJSON(context.Background(), http.MethodPut, "/api/v1/projects/p1", map[string]any{"name": "Orion"}, `"p1:1"`, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if etag != `"p1:2"` || out["slug"] != "orion" {
		t.Fatalf("unexpected response etag=%q out=%v", etag, out)
	}

	if _, err := c.Do(context.Background(), http.MethodGet, "/api/v1/projects/p1", nil, ""); err != nil {
		t.Fatalf("unexpected GET error: %v", err)
	}
	for _, method := range []string{http.MethodPost, http.MethodPatch, http.MethodDelete} {
		if _, err := c.Do(context.Background(), method, "/api/v1/noop", nil, ""); err != nil {
			t.Fatalf("unexpected %s error: %v", method, err)
		}
	}

	wantHeaders := []string{
		"PUT:opentofu",
		"GET:",
		"POST:opentofu",
		"PATCH:opentofu",
		"DELETE:opentofu",
	}
	if len(seenManagedBy) != len(wantHeaders) {
		t.Fatalf("got headers %v, want %v", seenManagedBy, wantHeaders)
	}
	for i, want := range wantHeaders {
		if seenManagedBy[i] != want {
			t.Fatalf("request %d header = %q, want %q", i, seenManagedBy[i], want)
		}
	}

	_, err = c.Do(context.Background(), http.MethodGet, "/api/v1/missing", nil, "")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	_, err = c.Do(context.Background(), http.MethodPut, "/api/v1/projects/p1", map[string]any{}, `"stale"`)
	var prob *Problem
	if !errors.As(err, &prob) || prob.Status != 412 {
		t.Fatalf("expected 412 Problem, got %v", err)
	}
}
