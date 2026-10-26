package turmeric

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

const testRemoteConfig = `{"autocapture":true,"canvas":false,"console":true,"errors":true,"flush_interval_ms":5000,"frustration":true,"mask_all_text":false,"navigation":true,"network":true,"network_bodies":true,"profiling":false,"replay":true,"sample_rate":1.0,"vitals":true}`

func testInjectionEdgeConfig(t *testing.T, origins ...string) *EdgeConfig {
	t.Helper()
	return testInjectionEdgeConfigWithRemote(t, testRemoteConfig, origins...)
}

func testInjectionEdgeConfigWithRemote(t *testing.T, rawConfig string, origins ...string) *EdgeConfig {
	t.Helper()
	if len(origins) == 0 {
		origins = []string{"http://example.com", "https://example.com"}
	}
	key := []byte(strings.Repeat("k", 32))
	signed, err := SignRemoteConfig(RemoteConfigClaims{
		Kid:     "k1",
		Project: "dev",
		Version: 1,
		Iat:     1792454400,
		Config:  json.RawMessage(rawConfig),
	}, key)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := VerifyRemoteConfig(signed, func(kid string) ([]byte, error) {
		if kid != "k1" {
			return nil, ErrUnknownKid
		}
		return key, nil
	}, "dev")
	if err != nil {
		t.Fatal(err)
	}
	var cfg EdgeConfig
	cfg.Project = "dev"
	cfg.SigningKey.Kid = "k1"
	cfg.SigningKey.Key = key
	cfg.AllowedOrigins = origins
	cfg.TokenTTLSecs = 60
	cfg.Consent.Mode = "opt_in"
	cfg.SDK = &struct {
		Path      string `json:"path"`
		Integrity string `json:"integrity"`
	}{
		Path:      "/_turmeric/s/0123456789abcdef.js",
		Integrity: "sha384-oqVuAfXRKap7fdgcCY5uykM6+R9GqQ8K/uxy9rx7HNQlGYl1kPzQho1wx4JwY8wC",
	}
	cfg.RemoteConfig = claims
	return &cfg
}

func newTestInjectionHandler(t *testing.T, cfg *EdgeConfig) *Handler {
	t.Helper()
	var cache *EdgeConfigCache
	if cfg != nil {
		cache = &EdgeConfigCache{
			config:     cfg,
			freshUntil: time.Now().Add(time.Hour),
			now:        time.Now,
		}
	}
	return &Handler{
		ConsentCookie: "turmeric_consent",
		edgeConfig:    cache,
	}
}

func gzipCompress(t *testing.T, data []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func zlibCompress(t *testing.T, data []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	w := zlib.NewWriter(&b)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func flateCompress(t *testing.T, data []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	w, err := flate.NewWriter(&b, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestInjectOneInsertionAfterSplitAndAttributeHead(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/app", nil)
	rec := httptest.NewRecorder()

	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("ETag", `"original-etag"`)
		// Split write across attributes and closing angle bracket
		if _, err := w.Write([]byte("<!doctype html><html><head lang=\"en\"")); err != nil {
			return err
		}
		if _, err := w.Write([]byte(" data-attr=\">\">")); err != nil {
			return err
		}
		if _, err := w.Write([]byte("<title>Split Test</title></head><body><h1>Hello</h1></body></html>")); err != nil {
			return err
		}
		return nil
	})

	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatalf("ServeHTTP failed: %v", err)
	}

	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", res.StatusCode)
	}
	if got := res.Header.Get("Turmeric-Injected"); got != "v1" {
		t.Fatalf("expected Turmeric-Injected: v1, got %q", got)
	}
	if got := res.Header.Get("ETag"); got != `W/"original-etag"` {
		t.Errorf("expected weakened ETag W/\"original-etag\", got %q", got)
	}
	if got := res.Header.Get("Cache-Control"); got != "private, no-store" {
		t.Errorf("expected Cache-Control: private, no-store, got %q", got)
	}

	body := rec.Body.String()
	// Injection must occur exactly once immediately after <head ... data-attr=">">
	expectedPrefix := "<!doctype html><html><head lang=\"en\" data-attr=\">\">"
	if !strings.HasPrefix(body, expectedPrefix) {
		t.Fatalf("body does not start with expected prefix:\n%s", body)
	}
	afterPrefix := body[len(expectedPrefix):]
	if !strings.HasPrefix(afterPrefix, `<meta name="traceparent" content="00-`) {
		t.Fatalf("expected traceparent meta tag right after head end, got:\n%s", afterPrefix)
	}
	if !strings.Contains(body, `<script type="application/json" id="turmeric-config" data-turmeric="v1">`) {
		t.Fatalf("expected turmeric-config script in body")
	}
	if !strings.Contains(body, `<script async src="/_turmeric/s/0123456789abcdef.js" integrity="sha384-oqVuAfXRKap7fdgcCY5uykM6+R9GqQ8K/uxy9rx7HNQlGYl1kPzQho1wx4JwY8wC" crossorigin="anonymous" data-turmeric="v1"></script>`) {
		t.Fatalf("expected SDK script tag in body")
	}
	if count := strings.Count(body, "data-turmeric=\"v1\""); count != 2 {
		t.Errorf("expected exactly 2 occurrences of data-turmeric=\"v1\" (config + script), got %d", count)
	}
}

func TestInjectIdempotence(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))

	t.Run("AlreadyInjectedHeader", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()
		originalBody := "<!doctype html><html><head><title>App</title></head><body>Original</body></html>"

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Turmeric-Injected", "v1")
			_, err := w.Write([]byte(originalBody))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Body.String() != originalBody {
			t.Fatalf("expected unchanged body, got: %s", rec.Body.String())
		}
	})

	t.Run("MarkerBeforeHead", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()
		originalBody := "<!doctype html><html data-turmeric=\"v1\"><head><title>App</title></head><body>Original</body></html>"

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(originalBody))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected no Turmeric-Injected header")
		}
		if rec.Body.String() != originalBody {
			t.Fatalf("expected unchanged body, got: %s", rec.Body.String())
		}
	})

	t.Run("MarkerAfterHead", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()
		originalBody := "<!doctype html><html><head><script data-turmeric=\"v1\"></script><title>App</title></head><body>Original</body></html>"

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(originalBody))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected no Turmeric-Injected header")
		}
		if rec.Body.String() != originalBody {
			t.Fatalf("expected unchanged body, got: %s", rec.Body.String())
		}
	})
	t.Run("AppAttributeIsNotAMarker", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()
		// data-turmeric-name is an application attribute the SDK reads for
		// autocapture. It shares a prefix with the injected marker and must
		// not suppress injection.
		originalBody := "<!doctype html><html><head><title>Plain</title></head><body><button data-turmeric-name=\"Buy\">Buy</button></body></html>"

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(originalBody))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "v1" {
			t.Fatalf("expected injection despite data-turmeric-name, body: %s", rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "turmeric-config") {
			t.Fatalf("expected injected config, body: %s", rec.Body.String())
		}
	})
}

func TestInjectGzipDeflateRemovedLength(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	rawHTML := "<!doctype html><html><head><title>Gzip</title></head><body>" + strings.Repeat("hello world ", 200) + "</body></html>"

	t.Run("GzipCompressed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/gzip", nil)
		rec := httptest.NewRecorder()
		compressed := gzipCompress(t, []byte(rawHTML))

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(compressed)))
			w.Header().Set("ETag", `"gzip-etag"`)
			_, err := w.Write(compressed)
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		res := rec.Result()
		if res.Header.Get("Content-Encoding") != "" {
			t.Errorf("expected Content-Encoding to be removed, got %q", res.Header.Get("Content-Encoding"))
		}
		if res.Header.Get("Content-Length") != "" {
			t.Errorf("expected Content-Length to be removed, got %q", res.Header.Get("Content-Length"))
		}
		if res.Header.Get("Turmeric-Injected") != "v1" {
			t.Errorf("expected Turmeric-Injected: v1")
		}
		if res.Header.Get("ETag") != `W/"gzip-etag"` {
			t.Errorf("expected weakened ETag, got %q", res.Header.Get("ETag"))
		}
		body := rec.Body.String()
		if !strings.Contains(body, "hello world") || !strings.Contains(body, "turmeric-config") {
			t.Fatalf("body was not decompressed and injected correctly:\n%s", body)
		}
	})

	t.Run("ZlibDeflateCompressed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/deflate-zlib", nil)
		rec := httptest.NewRecorder()
		compressed := zlibCompress(t, []byte(rawHTML))

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Encoding", "deflate")
			w.Header().Set("Content-Length", strconv.Itoa(len(compressed)))
			_, err := w.Write(compressed)
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		res := rec.Result()
		if res.Header.Get("Content-Encoding") != "" {
			t.Errorf("expected Content-Encoding to be removed, got %q", res.Header.Get("Content-Encoding"))
		}
		if res.Header.Get("Turmeric-Injected") != "v1" {
			t.Errorf("expected Turmeric-Injected: v1")
		}
		body := rec.Body.String()
		if !strings.Contains(body, "hello world") || !strings.Contains(body, "turmeric-config") {
			t.Fatalf("body was not decompressed and injected correctly")
		}
	})

	t.Run("RawFlateDeflateCompressed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/deflate-flate", nil)
		rec := httptest.NewRecorder()
		compressed := flateCompress(t, []byte(rawHTML))

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Encoding", "deflate")
			_, err := w.Write(compressed)
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		res := rec.Result()
		if res.Header.Get("Content-Encoding") != "" {
			t.Errorf("expected Content-Encoding to be removed, got %q", res.Header.Get("Content-Encoding"))
		}
		if res.Header.Get("Turmeric-Injected") != "v1" {
			t.Errorf("expected Turmeric-Injected: v1")
		}
		body := rec.Body.String()
		if !strings.Contains(body, "hello world") || !strings.Contains(body, "turmeric-config") {
			t.Fatalf("body was not decompressed and injected correctly")
		}
	})

	t.Run("StreamingGzipPump", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/stream-gzip", nil)
		rec := httptest.NewRecorder()

		// Build a multi-chunk gzip stream
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		if _, err := gw.Write([]byte("<!doctype html><html><head><title>Stream</title></head><body>")); err != nil {
			t.Fatal(err)
		}
		if err := gw.Flush(); err != nil {
			t.Fatal(err)
		}
		chunk1 := make([]byte, buf.Len())
		copy(chunk1, buf.Bytes())
		buf.Reset()

		if _, err := gw.Write([]byte("<p>" + strings.Repeat("data ", 500) + "</p></body></html>")); err != nil {
			t.Fatal(err)
		}
		if err := gw.Close(); err != nil {
			t.Fatal(err)
		}
		chunk2 := make([]byte, buf.Len())
		copy(chunk2, buf.Bytes())

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Encoding", "gzip")
			if _, err := w.Write(chunk1); err != nil {
				return err
			}
			if _, err := w.Write(chunk2); err != nil {
				return err
			}
			return nil
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "turmeric-config") || !strings.Contains(body, "data data") {
			t.Fatalf("streaming pump failed to decode full body:\n%s", body)
		}
	})
}

func TestInjectNegotiationAcceptEncoding(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/negotiate", nil)
	clientAE := "gzip, deflate, br, zstd"
	req.Header.Set("Accept-Encoding", clientAE)
	rec := httptest.NewRecorder()

	var upstreamAE string
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		upstreamAE = r.Header.Get("Accept-Encoding")
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("Content-Encoding", "gzip")
		compressed := gzipCompress(t, []byte("<!doctype html><html><head><title>N</title></head><body>Body</body></html>"))
		_, err := w.Write(compressed)
		return err
	})

	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}

	// Verify upstream only received restricted encoding (gzip, deflate, identity)
	if strings.Contains(upstreamAE, "br") || strings.Contains(upstreamAE, "zstd") {
		t.Errorf("upstream saw unsupported br/zstd encoding: %q", upstreamAE)
	}
	if !strings.Contains(upstreamAE, "gzip") || !strings.Contains(upstreamAE, "deflate") {
		t.Errorf("upstream missing streamable encodings: %q", upstreamAE)
	}

	// Verify original incoming request was NOT mutated
	if req.Header.Get("Accept-Encoding") != clientAE {
		t.Errorf("original request Accept-Encoding mutated: %q", req.Header.Get("Accept-Encoding"))
	}

	// Client receives injected page
	if rec.Header().Get("Turmeric-Injected") != "v1" {
		t.Errorf("expected Turmeric-Injected: v1")
	}
	if !strings.Contains(rec.Body.String(), "turmeric-config") {
		t.Errorf("expected injected body")
	}
}

func TestInjectUnsupportedCodingPassThrough(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/brotli", nil)
	rec := httptest.NewRecorder()
	brotliPayload := []byte{0x1b, 0x13, 0x00, 0x00, 0x24, 0x00, 0x00, 0x00} // dummy bytes

	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("Content-Encoding", "br")
		w.Header().Set("Content-Length", strconv.Itoa(len(brotliPayload)))
		_, err := w.Write(brotliPayload)
		return err
	})

	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}

	res := rec.Result()
	if res.Header.Get("Content-Encoding") != "br" {
		t.Errorf("expected Content-Encoding: br preserved, got %q", res.Header.Get("Content-Encoding"))
	}
	if res.Header.Get("Turmeric-Injected") != "" {
		t.Errorf("expected no Turmeric-Injected header")
	}
	if !bytes.Equal(rec.Body.Bytes(), brotliPayload) {
		t.Errorf("brotli payload was modified")
	}
}

func TestInjectIneligibleResponsesUntouched(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	htmlBody := "<!doctype html><html><head><title>Test</title></head><body>Body</body></html>"

	cases := []struct {
		name       string
		method     string
		status     int
		headerKey  string
		headerVal  string
		body       string
		reqHeaders map[string]string
		origin     string
	}{
		{
			name:   "HEAD",
			method: http.MethodHead,
			status: http.StatusOK,
			body:   "",
		},
		{
			name:   "Status206",
			method: http.MethodGet,
			status: http.StatusPartialContent,
			body:   htmlBody,
		},
		{
			name:   "Status404",
			method: http.MethodGet,
			status: http.StatusNotFound,
			body:   htmlBody,
		},
		{
			name:      "NonHTML_JSON",
			method:    http.MethodGet,
			status:    http.StatusOK,
			headerKey: "Content-Type",
			headerVal: "application/json",
			body:      `{"status":"ok"}`,
		},
		{
			name:      "NonHTML_Text",
			method:    http.MethodGet,
			status:    http.StatusOK,
			headerKey: "Content-Type",
			headerVal: "text/plain",
			body:      "plain text",
		},
		{
			name:       "Upgrade_Header",
			method:     http.MethodGet,
			status:     http.StatusOK,
			reqHeaders: map[string]string{"Upgrade": "websocket"},
			body:       htmlBody,
		},
		{
			name:       "Connection_Upgrade",
			method:     http.MethodGet,
			status:     http.StatusOK,
			reqHeaders: map[string]string{"Connection": "Upgrade"},
			body:       htmlBody,
		},
		{
			name:       "NoTransform_Request",
			method:     http.MethodGet,
			status:     http.StatusOK,
			reqHeaders: map[string]string{"Cache-Control": "no-transform"},
			body:       htmlBody,
		},
		{
			name:      "NoTransform_Response",
			method:    http.MethodGet,
			status:    http.StatusOK,
			headerKey: "Cache-Control",
			headerVal: "public, no-transform",
			body:      htmlBody,
		},
		{
			name:   "Disallowed_Origin",
			method: http.MethodGet,
			status: http.StatusOK,
			origin: "http://disallowed.example.com",
			body:   htmlBody,
		},
		{
			name:   "No_Head_Tag",
			method: http.MethodGet,
			status: http.StatusOK,
			body:   "<!doctype html><html><body><h1>No head tag</h1></body></html>",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			url := "http://example.com/page"
			if tc.origin != "" {
				url = tc.origin + "/page"
			}
			req := httptest.NewRequest(tc.method, url, nil)
			for k, v := range tc.reqHeaders {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()

			next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
				if tc.headerKey != "" {
					w.Header().Set(tc.headerKey, tc.headerVal)
				} else {
					w.Header().Set("Content-Type", "text/html")
				}
				if tc.status != 0 && tc.status != http.StatusOK {
					w.WriteHeader(tc.status)
				}
				if tc.body != "" {
					_, err := w.Write([]byte(tc.body))
					return err
				}
				return nil
			})

			if err := h.ServeHTTP(rec, req, next); err != nil {
				t.Fatal(err)
			}

			if rec.Header().Get("Turmeric-Injected") != "" {
				t.Errorf("expected no injection for ineligible case %s", tc.name)
			}
			if tc.body != "" && rec.Body.String() != tc.body {
				t.Errorf("body modified for case %s: got %q, want %q", tc.name, rec.Body.String(), tc.body)
			}
		})
	}
}

func TestInjectCSPHandling(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	htmlDoc := "<!doctype html><html><head><title>CSP</title></head><body>App</body></html>"

	t.Run("NonceReuse", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Security-Policy", "script-src 'nonce-k7x9y2' 'unsafe-eval'")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "v1" {
			t.Fatalf("expected injection")
		}
		body := rec.Body.String()
		if !strings.Contains(body, `nonce="k7x9y2"`) {
			t.Errorf("SDK script missing reused nonce: %s", body)
		}
	})

	t.Run("RestrictivePolicyHashAppended", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Security-Policy", "script-src https://cdn.example.com")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "v1" {
			t.Fatalf("expected injection")
		}
		csp := rec.Header().Get("Content-Security-Policy")
		if !strings.Contains(csp, "'sha384-oqVuAfXRKap7fdgcCY5uykM6+R9GqQ8K/uxy9rx7HNQlGYl1kPzQho1wx4JwY8wC'") {
			t.Errorf("expected hash appended to restrictive CSP, got %q", csp)
		}
		if !strings.Contains(csp, "https://cdn.example.com") {
			t.Errorf("expected existing script source preserved, got %q", csp)
		}
	})

	t.Run("SelfHostAllowanceUnchanged", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()
		originalCSP := "script-src http://example.com"

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Security-Policy", originalCSP)
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "v1" {
			t.Fatalf("expected injection")
		}
		if rec.Header().Get("Content-Security-Policy") != originalCSP {
			t.Errorf("expected CSP unchanged when host already allowed, got %q", rec.Header().Get("Content-Security-Policy"))
		}
	})

	t.Run("UnsafeInlineWithoutNonceSkipped", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()
		originalCSP := "script-src 'unsafe-inline' https://cdn.example.com"

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Security-Policy", originalCSP)
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected injection skipped to preserve app unsafe-inline execution")
		}
		if rec.Body.String() != htmlDoc {
			t.Errorf("body was modified")
		}
	})

	t.Run("ScriptSrcNoneSkipped", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()
		originalCSP := "script-src 'none'"

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Security-Policy", originalCSP)
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected injection skipped on script-src 'none'")
		}
	})
}

func TestInjectTokenClaimsAndJSONEscaping(t *testing.T) {
	oldTimeNow := timeNow
	timeNow = func() time.Time { return time.Unix(1792454400, 0) }
	defer func() { timeNow = oldTimeNow }()

	cfg := testInjectionEdgeConfig(t)
	h := newTestInjectionHandler(t, cfg)
	h.IdentityHeaders = []string{"X-Empty", "X-User"}
	h.Release = `release<&>` + "\u2028\u2029"
	var minted Claims
	h.mintForTest = func(c Claims, k []byte) (string, error) {
		minted = c
		return Mint(c, k)
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/claims", nil)
	req.AddCookie(&http.Cookie{Name: "turmeric_consent", Value: "analytics"})
	req.Header.Set("X-User", "alice<&>")
	rec := httptest.NewRecorder()
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html")
		_, err := w.Write([]byte("<!doctype html><html><head><title>Claims</title></head><body>App</body></html>"))
		return err
	})
	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}
	if minted.Kid != "k1" || minted.Project != "dev" || minted.Origin != "http://example.com" || minted.User != "alice<&>" {
		t.Errorf("wrong minted identity/origin: %+v", minted)
	}
	if minted.Iat != 1792454400 || minted.Exp != 1792454460 {
		t.Errorf("iat/exp = %d/%d, want 1792454400/1792454460", minted.Iat, minted.Exp)
	}
	body := rec.Body.String()
	for _, escaped := range []string{`alice\u003c\u0026\u003e`, `release\u003c\u0026\u003e\u2028\u2029`} {
		if !strings.Contains(body, escaped) {
			t.Errorf("JSON missing escaped value %q", escaped)
		}
	}
	if strings.Contains(body, "alice<&>") || strings.Contains(body, "release<&>") {
		t.Errorf("unescaped HTML characters in JSON")
	}
}

func TestInjectConsentModes(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	htmlDoc := "<!doctype html><html><head><title>Consent</title></head><body>App</body></html>"

	t.Run("ConsentDeclinedUntouched", func(t *testing.T) {
		for _, cookieVal := range []string{"none", "replay,network"} {
			req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
			req.AddCookie(&http.Cookie{Name: "turmeric_consent", Value: cookieVal})
			rec := httptest.NewRecorder()

			next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
				w.Header().Set("Content-Type", "text/html")
				_, err := w.Write([]byte(htmlDoc))
				return err
			})

			if err := h.ServeHTTP(rec, req, next); err != nil {
				t.Fatal(err)
			}
			if rec.Header().Get("Turmeric-Injected") != "" {
				t.Errorf("expected no injection for declined consent %q", cookieVal)
			}
			if rec.Body.String() != htmlDoc {
				t.Errorf("body was modified for declined consent")
			}
		}
	})

	t.Run("AbsentCookieCookielessMode", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "v1" {
			t.Fatalf("expected injection")
		}
		if cookies := rec.Result().Cookies(); len(cookies) > 0 {
			t.Errorf("expected no Set-Cookie in cookieless mode, got %v", cookies)
		}

		body := rec.Body.String()
		if !strings.Contains(body, `"cookieless":true`) {
			t.Errorf("expected cookieless: true in config JSON")
		}
		if !strings.Contains(body, `"distinct_id":null`) {
			t.Errorf("expected distinct_id: null in config JSON")
		}
		if !strings.Contains(body, `"consent":{"analytics":false,"replay":false,"network":false}`) {
			t.Errorf("expected all false consent categories in cookieless mode")
		}
	})

	t.Run("FullConsentSetsDidAndIdentifiesUser", func(t *testing.T) {
		h.IdentityHeaders = []string{"X-Auth-Request-User"}
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		req.AddCookie(&http.Cookie{Name: "turmeric_consent", Value: "analytics,replay"})
		req.AddCookie(&http.Cookie{Name: "turmeric_sid", Value: "0199f24c-0000-7000-8000-000000000001"})
		req.Header.Set("X-Auth-Request-User", "alice@example.com")
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "v1" {
			t.Fatalf("expected injection")
		}

		// Verify turmeric_did cookie was set
		var didCookie *http.Cookie
		for _, c := range rec.Result().Cookies() {
			if c.Name == "turmeric_did" {
				didCookie = c
				break
			}
		}
		if didCookie == nil {
			t.Fatalf("expected turmeric_did Set-Cookie")
		}
		if didCookie.MaxAge != 34560000 || didCookie.Path != "/" {
			t.Errorf("unexpected cookie parameters: maxAge=%d path=%q", didCookie.MaxAge, didCookie.Path)
		}

		body := rec.Body.String()
		if !strings.Contains(body, `"cookieless":false`) {
			t.Errorf("expected cookieless: false")
		}
		if !strings.Contains(body, `"session_id":"0199f24c-0000-7000-8000-000000000001"`) {
			t.Errorf("expected session_id from turmeric_sid cookie")
		}
		if !strings.Contains(body, `"user":"alice@example.com"`) {
			t.Errorf("expected user alice@example.com in config JSON")
		}
		if !strings.Contains(body, `"consent":{"analytics":true,"replay":true,"network":false}`) {
			t.Errorf("expected consent flags in config JSON")
		}
	})
}

func TestInjectDocumentPolicy(t *testing.T) {
	htmlDoc := "<!doctype html><html><head><title>Policy</title></head><body>App</body></html>"
	for _, tc := range []struct {
		name      string
		cookie    string
		profiling bool
		want      string
	}{
		{"profiling switch off", "analytics", false, ""},
		{"profiling with analytics", "analytics", true, "js-profiling"},
		{"profiling with replay grant", "analytics,replay", true, "js-profiling"},
		{"profiling cookieless", "", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := testRemoteConfig
			if tc.profiling {
				remote = strings.Replace(remote, `"profiling":false`, `"profiling":true`, 1)
			}
			h := newTestInjectionHandler(t, testInjectionEdgeConfigWithRemote(t, remote))
			req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
			if tc.cookie != "" {
				req.AddCookie(&http.Cookie{Name: "turmeric_consent", Value: tc.cookie})
			}
			rec := httptest.NewRecorder()
			next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
				w.Header().Set("Content-Type", "text/html")
				_, err := w.Write([]byte(htmlDoc))
				return err
			})
			if err := h.ServeHTTP(rec, req, next); err != nil {
				t.Fatal(err)
			}
			if got := rec.Header().Get("Document-Policy"); got != tc.want {
				t.Errorf("Document-Policy = %q, want %q", got, tc.want)
			}
			if tc.want != "" && rec.Header().Get("Turmeric-Injected") != "v1" {
				t.Errorf("expected an injected page")
			}
		})
	}
}

func TestAddDocumentPolicyPreservesUpstreamPolicies(t *testing.T) {
	h := http.Header{}
	h.Set("Document-Policy", "sync-xhr")
	addDocumentPolicy(h, "js-profiling")
	addDocumentPolicy(h, "js-profiling")
	if got := h.Get("Document-Policy"); got != "sync-xhr, js-profiling" {
		t.Errorf("Document-Policy = %q", got)
	}
}

func TestInjectBootstrapRemoteConfigIsFlattened(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.AddCookie(&http.Cookie{Name: "turmeric_consent", Value: "analytics"})
	rec := httptest.NewRecorder()
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html")
		_, err := w.Write([]byte("<!doctype html><html><head></head><body>App</body></html>"))
		return err
	})
	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}
	want := `"remote_config":{"autocapture":true,"canvas":false,"console":true,"errors":true,"flush_interval_ms":5000,"frustration":true,"mask_all_text":false,"navigation":true,"network":true,"network_bodies":true,"profiling":false,"replay":true,"sample_rate":1,"vitals":true,"version":1}`
	if !strings.Contains(rec.Body.String(), want) {
		t.Errorf("injected remote_config does not match the flattened contract")
	}
}

func TestInjectRejectsIncompleteRemoteConfig(t *testing.T) {
	incomplete := strings.Replace(testRemoteConfig, `"network_bodies":true,`, "", 1)
	h := newTestInjectionHandler(t, testInjectionEdgeConfigWithRemote(t, incomplete))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.AddCookie(&http.Cookie{Name: "turmeric_consent", Value: "analytics"})
	rec := httptest.NewRecorder()
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html")
		_, err := w.Write([]byte("<!doctype html><html><head></head><body>App</body></html>"))
		return err
	})
	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}
	if rec.Header().Get("Turmeric-Injected") != "" {
		t.Errorf("expected no injection with an incomplete remote config")
	}
}

func TestInjectTraceparentPropagation(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	htmlDoc := "<!doctype html><html><head><title>Trace</title></head><body>Body</body></html>"

	t.Run("IncomingValidPreservedAndReused", func(t *testing.T) {
		incomingTrace := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		req.Header.Set("Traceparent", incomingTrace)
		rec := httptest.NewRecorder()

		var seenUpstreamTrace string
		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			seenUpstreamTrace = r.Header.Get("Traceparent")
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}

		// Incoming traceparent was not modified for upstream request
		if seenUpstreamTrace != incomingTrace {
			t.Errorf("upstream traceparent = %q, want %q", seenUpstreamTrace, incomingTrace)
		}

		body := rec.Body.String()
		// Injected meta tag reuses trace ID 4bf92f3577b34da6a3ce929d0e0e4736 with fresh span
		if !strings.Contains(body, `<meta name="traceparent" content="00-4bf92f3577b34da6a3ce929d0e0e4736-`) {
			t.Errorf("meta tag did not reuse incoming trace ID: %s", body)
		}
		// Injected span must differ from incoming span
		if strings.Contains(body, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-") {
			t.Errorf("meta tag reused incoming span ID instead of generating a fresh span")
		}
	})

	t.Run("GeneratedPropagatedUpstream", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		var seenUpstreamTrace string
		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			seenUpstreamTrace = r.Header.Get("Traceparent")
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}

		if seenUpstreamTrace == "" {
			t.Fatalf("expected generated traceparent propagated upstream")
		}
		if !strings.HasPrefix(seenUpstreamTrace, "00-") || !strings.HasSuffix(seenUpstreamTrace, "-01") {
			t.Fatalf("malformed propagated traceparent: %q", seenUpstreamTrace)
		}

		body := rec.Body.String()
		// The injected meta tag must match the generated trace ID
		parts := strings.Split(seenUpstreamTrace, "-")
		if len(parts) != 4 {
			t.Fatalf("unexpected parts in traceparent: %v", parts)
		}
		expectedMetaPrefix := "<meta name=\"traceparent\" content=\"00-" + parts[1] + "-"
		if !strings.Contains(body, expectedMetaPrefix) {
			t.Errorf("injected meta tag does not match propagated trace ID: %s", body)
		}
	})
}

func TestInjectReleaseResolution(t *testing.T) {
	htmlDoc := "<!doctype html><html><head><title>Rel</title></head><body>Body</body></html>"

	t.Run("ConfiguredRelease", func(t *testing.T) {
		h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
		h.Release = "v1.2.3"
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(rec.Body.String(), `"release":"v1.2.3"`) {
			t.Errorf("expected release v1.2.3, got: %s", rec.Body.String())
		}
	})

	t.Run("UpstreamResponseHeader", func(t *testing.T) {
		h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
		h.ReleaseHeader = "X-App-Release"
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("X-App-Release", "upstream-rel-42")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(rec.Body.String(), `"release":"upstream-rel-42"`) {
			t.Errorf("expected release upstream-rel-42, got: %s", rec.Body.String())
		}
	})

	t.Run("NullReleaseWhenUnset", func(t *testing.T) {
		h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(rec.Body.String(), `"release":null`) {
			t.Errorf("expected release: null, got: %s", rec.Body.String())
		}
	})
}

func TestInjectFailOpenUnavailableAndPanic(t *testing.T) {
	htmlDoc := "<!doctype html><html><head><title>FailOpen</title></head><body>Byte identical</body></html>"

	t.Run("UnavailableEdgeConfig", func(t *testing.T) {
		h := newTestInjectionHandler(t, nil) // no config cache
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Custom-Header", "preserved")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected no injection")
		}
		if rec.Header().Get("Custom-Header") != "preserved" {
			t.Errorf("custom header was lost")
		}
		if rec.Body.String() != htmlDoc {
			t.Errorf("body was modified: got %s, want %s", rec.Body.String(), htmlDoc)
		}
	})

	t.Run("UnavailableAPIByteIdentical", func(t *testing.T) {
		// A cache whose fetch fails and whose negative retry window has not
		// expired returns ok=false: the page must pass through byte-identical.
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer server.Close()
		cache, err := NewEdgeConfigCache(server.URL+"/", "secret", testProjectID, time.Second, server.Client(), nil)
		if err != nil {
			t.Fatal(err)
		}
		h := &Handler{ConsentCookie: "turmeric_consent", edgeConfig: cache}
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected no injection when API unavailable")
		}
		if rec.Body.String() != htmlDoc {
			t.Errorf("body was modified when API unavailable")
		}
	})

	t.Run("MintFailureByteIdentical", func(t *testing.T) {
		h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
		h.mintForTest = func(c Claims, k []byte) (string, error) {
			return "", errors.New("simulated mint key error")
		}
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("X-Original", "preserved")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected no injection on mint failure")
		}
		if rec.Header().Get("X-Original") != "preserved" {
			t.Errorf("header lost on mint failure")
		}
		if rec.Body.String() != htmlDoc {
			t.Errorf("body modified on mint failure")
		}
	})

	t.Run("PrecommitPanicRecoveredByteIdentical", func(t *testing.T) {
		h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
		h.panicInInjectionForTest = true
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		rec := httptest.NewRecorder()

		next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("X-Original", "intact")
			_, err := w.Write([]byte(htmlDoc))
			return err
		})

		if err := h.ServeHTTP(rec, req, next); err != nil {
			t.Fatal(err)
		}
		if rec.Header().Get("Turmeric-Injected") != "" {
			t.Errorf("expected no injection after recovered panic")
		}
		if rec.Header().Get("X-Original") != "intact" {
			t.Errorf("header lost after recovered panic")
		}
		if rec.Body.String() != htmlDoc {
			t.Errorf("body modified after recovered panic")
		}
	})
}

func TestInjectMidstreamDecompressionFailure(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/corrupt", nil)
	rec := httptest.NewRecorder()

	// Chunk 1 compresses a body long enough to pass the 1 KiB idempotence
	// window so commit happens before the corruption arrives; the failure is
	// then genuinely mid-stream, after headers and prefix were sent.
	tail := "<p>" + strings.Repeat("payload ", 400) + "</p></body></html>"
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write([]byte("<!doctype html><html><head><title>Head</title></head><body>" + tail)); err != nil {
		t.Fatal(err)
	}
	if err := gw.Flush(); err != nil {
		t.Fatal(err)
	}
	chunk1 := append([]byte(nil), buf.Bytes()...)
	corruptChunk := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("Content-Encoding", "gzip")
		if _, err := w.Write(chunk1); err != nil {
			return err
		}
		if _, err := w.Write(corruptChunk); err != nil {
			return err
		}
		return nil
	})

	err := h.ServeHTTP(rec, req, next)
	if err == nil {
		t.Fatalf("expected error from midstream decompression corruption, got nil")
	}
	if !strings.Contains(rec.Body.String(), "payload payload") {
		t.Errorf("expected streamed prefix before failure, got: %.200s", rec.Body.String())
	}
}

func TestInjectResponseWriterUnwrapAndFlush(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/unwrap", nil)
	rec := httptest.NewRecorder()

	var unwrapTarget http.ResponseWriter
	// Body long enough to clear the 1 KiB idempotence window so the commit
	// happens during ReadFrom rather than falling to the explicit flush.
	longBody := "<!doctype html><html><head><title>RF</title></head><body>" + strings.Repeat("reader ", 300) + "</body></html>"
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); ok {
			unwrapTarget = u.Unwrap()
		}
		w.Header().Set("Content-Type", "text/html")
		// Test ReadFrom
		reader := strings.NewReader(longBody)
		if rf, ok := w.(io.ReaderFrom); ok {
			if _, err := rf.ReadFrom(reader); err != nil {
				return err
			}
		} else {
			if _, err := io.Copy(w, reader); err != nil {
				return err
			}
		}
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		return nil
	})

	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}

	if unwrapTarget != rec {
		t.Errorf("Unwrap() returned %v, want %v", unwrapTarget, rec)
	}
	if rec.Header().Get("Turmeric-Injected") != "v1" {
		t.Fatalf("expected injection via ReadFrom")
	}
	if !strings.Contains(rec.Body.String(), "turmeric-config") {
		t.Errorf("missing injected script in ReadFrom body: %s", rec.Body.String())
	}
}

// TestInjectFlushBeforeHeadWindow proves a flush that arrives before the
// idempotence window is buffered does not abandon injection. reverse_proxy
// flushes immediately whenever the upstream omits Content-Length, which the
// fixture server does, and that flush used to pass the page through untouched.
func TestInjectFlushBeforeHeadWindow(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.AddCookie(&http.Cookie{Name: "turmeric_consent", Value: "analytics"})
	rec := httptest.NewRecorder()

	// Short on purpose: the 1 KiB idempotence window is not filled, so the
	// decision can only be settled at response end.
	body := "<!doctype html><html><head><title>Short</title></head><body><p>Hi</p></body></html>"
	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if _, err := w.Write([]byte(body)); err != nil {
			return err
		}
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		return nil
	})

	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}
	if rec.Header().Get("Turmeric-Injected") != "v1" {
		t.Fatalf("flush before the head window passed the page through, body: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "turmeric-config") {
		t.Errorf("missing injected script: %s", rec.Body.String())
	}
}

// embeddingReaderFromWriter reproduces the old injectWriter: it embeds caddy's
// ResponseWriterWrapper, so the wrapper's ReadFrom is promoted, and declares
// its own ReadFrom. io.Copy selects the promoted method and skips the outer
// one — the bypass that served fixture/plain uninjected behind reverse_proxy.
type embeddingReaderFromWriter struct {
	*caddyhttp.ResponseWriterWrapper
	ownReadFrom bool
}

func (w *embeddingReaderFromWriter) ReadFrom(src io.Reader) (int64, error) {
	w.ownReadFrom = true
	return io.Copy(struct{ io.Writer }{w}, src)
}

func TestPromotedReadFromBypassesOuterMethod(t *testing.T) {
	rec := httptest.NewRecorder()
	w := &embeddingReaderFromWriter{ResponseWriterWrapper: &caddyhttp.ResponseWriterWrapper{ResponseWriter: rec}}
	if _, err := io.Copy(w, strings.NewReader("body")); err != nil {
		t.Fatal(err)
	}
	if w.ownReadFrom {
		t.Fatal("io.Copy reached the outer ReadFrom; the promoted method no longer wins")
	}
	if rec.Body.String() != "body" {
		t.Fatalf("promoted ReadFrom wrote %q", rec.Body.String())
	}
}

func TestInjectCopyThroughPromotedReaderFrom(t *testing.T) {
	h := newTestInjectionHandler(t, testInjectionEdgeConfig(t))
	req := httptest.NewRequest(http.MethodGet, "http://example.com/proxied", nil)
	rec := httptest.NewRecorder()
	originalBody := "<!doctype html><html><head><title>Plain</title></head><body><button data-turmeric-name=\"Buy\">Buy</button></body></html>"

	next := caddyhttp.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(originalBody)))
		// Write headers and body separately, as reverse_proxy's
		// finalizeResponse does before copyResponse's io.Copy.
		w.WriteHeader(http.StatusOK)
		_, err := io.Copy(w, strings.NewReader(originalBody))
		return err
	})

	if err := h.ServeHTTP(rec, req, next); err != nil {
		t.Fatal(err)
	}
	if rec.Header().Get("Turmeric-Injected") != "v1" {
		t.Fatalf("io.Copy through the promoted ReadFrom skipped injection; body: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "turmeric-config") {
		t.Fatalf("missing injected config: %s", rec.Body.String())
	}
	if rec.Header().Get("Content-Length") != "" {
		t.Errorf("injected response kept Content-Length %q", rec.Header().Get("Content-Length"))
	}
}
