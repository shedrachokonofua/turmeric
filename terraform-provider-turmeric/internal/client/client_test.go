package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientAuthETagAndProblemDecoding(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tmc_test" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"type":"about:blank","title":"Unauthorized","status":401,"detail":"bad token"}`))
			return
		}
		switch r.URL.Path {
		case "/api/v1/projects/p1":
			if r.Header.Get("If-Match") != `"v1"` {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"type":"about:blank","title":"Precondition Failed","status":412,"detail":"etag mismatch"}`))
				return
			}
			w.Header().Set("ETag", `"v2"`)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"p1","slug":"orion"}`))
		case "/api/v1/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "tmc_test", "opentofu")
	var out map[string]any
	etag, err := c.DoJSON(context.Background(), http.MethodPut, "/api/v1/projects/p1", map[string]any{"name": "Orion"}, `"v1"`, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if etag != `"v2"` || out["slug"] != "orion" {
		t.Fatalf("unexpected response etag=%q out=%v", etag, out)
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
