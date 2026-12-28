package turmeric

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp/headers"
)

var testSecurityHeaders = map[string]string{
	"Strict-Transport-Security": "max-age=31536000; includeSubDomains",
	"X-Content-Type-Options":    "nosniff",
	"Referrer-Policy":           "strict-origin-when-cross-origin",
}

// withDefaultHeaders wraps next the way the Caddyfile adapter compiles
// `header { ?Name "value" }`: one handler per default, each requiring its field
// to be absent. Their response writer offers Unwrap but no Flush of its own.
func withDefaultHeaders(next caddyhttp.Handler) caddyhttp.Handler {
	for name, value := range testSecurityHeaders {
		inner := next
		handler := headers.Handler{Response: &headers.RespHeaderOps{
			HeaderOps: &headers.HeaderOps{Set: http.Header{name: {value}}},
			Require:   &caddyhttp.ResponseMatcher{Headers: http.Header{name: nil}},
		}}
		next = caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			return handler.ServeHTTP(w, r, inner)
		})
	}
	return next
}

// Every response must reach the client while the upstream is still open, so
// these cases need a real server: a recorder cannot tell flushed from held.
func TestFlushReachesClientThroughHeaderWrappers(t *testing.T) {
	page := "<!doctype html><html><head><title>t</title></head><body>" + strings.Repeat("x", 2*headWindow)
	var gzipped bytes.Buffer
	zw := gzip.NewWriter(&gzipped)
	_, _ = zw.Write([]byte(page))
	_ = zw.Flush()
	// The trailer is sent only once the client has seen the flushed bytes.
	open := gzipped.Len()
	_ = zw.Close()

	for _, tc := range []struct {
		name        string
		contentType string
		encoding    string
		body        []byte
		// trailer is what the upstream sends after it is released.
		trailer []byte
		// want must all arrive before the upstream finishes.
		want []string
	}{
		{name: "event stream", contentType: "text/event-stream", body: []byte("data: 1\n\n"), want: []string{"d"}},
		{name: "html", contentType: "text/html", body: []byte(page), want: []string{`id="turmeric-config"`, `<script async src="/_turmeric/s/`, "</title>"}},
		{name: "gzip html", contentType: "text/html", encoding: "gzip", body: gzipped.Bytes()[:open], trailer: gzipped.Bytes()[open:], want: []string{`id="turmeric-config"`, `<script async src="/_turmeric/s/`, "</title>"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
			release := make(chan struct{})
			upstream := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
				w.Header().Set("Content-Type", tc.contentType)
				if tc.encoding != "" {
					w.Header().Set("Content-Encoding", tc.encoding)
				}
				if _, err := w.Write(tc.body); err != nil {
					return err
				}
				if err := http.NewResponseController(w).Flush(); err != nil {
					return err
				}
				<-release
				_, err := w.Write(tc.trailer)
				return err
			})
			chain := withDefaultHeaders(caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
				return h.ServeHTTP(w, r, upstream)
			}))
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Host = "example.com" // an origin the test config allows
				r = r.WithContext(context.WithValue(r.Context(), caddy.ReplacerCtxKey, caddy.NewReplacer()))
				if err := chain.ServeHTTP(w, r); err != nil {
					t.Error(err)
				}
			}))
			defer srv.Close()
			defer close(release) // runs before srv.Close, which waits for the handler

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := srv.Client().Do(req)
			if err != nil {
				t.Fatalf("no response while the upstream was open: %v", err)
			}
			defer res.Body.Close()

			var got []byte
			buf := make([]byte, 4096)
			for !containsAll(string(got), tc.want) {
				n, err := res.Body.Read(buf)
				got = append(got, buf[:n]...)
				if err != nil && !containsAll(string(got), tc.want) {
					t.Fatalf("body held while the upstream was open: %v, got %q", err, got)
				}
				if err == io.EOF {
					break
				}
			}
			for name, value := range testSecurityHeaders {
				if res.Header.Get(name) != value {
					t.Errorf("%s = %q, want %q", name, res.Header.Get(name), value)
				}
			}
		})
	}
}

func containsAll(s string, subs []string) bool {
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}
