package turmeric

import (
	"net/http"
	"testing"
)

func TestCSP(t *testing.T) {
	origin := "https://example.com"
	integrity := "sha384-xyz123"

	t.Run("no csp headers allowed and unchanged", func(t *testing.T) {
		h := http.Header{}
		dec := PrepareCSP(h, origin, integrity)
		if !dec.Allowed {
			t.Fatal("expected allowed")
		}
		if dec.Nonce != "" {
			t.Errorf("expected empty nonce, got %q", dec.Nonce)
		}
		if dec.ModifiedHeaders != nil {
			t.Errorf("expected no modified headers, got %v", dec.ModifiedHeaders)
		}
	})

	t.Run("self allowance unchanged", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{"default-src 'self'"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if !dec.Allowed {
			t.Fatal("expected allowed")
		}
		if dec.ModifiedHeaders != nil {
			t.Errorf("expected unmodified headers, got %v", dec.ModifiedHeaders)
		}
	})

	t.Run("host allowance unchanged", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{"script-src https://example.com"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if !dec.Allowed {
			t.Fatal("expected allowed")
		}
		if dec.ModifiedHeaders != nil {
			t.Errorf("expected unmodified headers, got %v", dec.ModifiedHeaders)
		}
	})

	t.Run("nonce reuse", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{"script-src 'nonce-secret123'"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if !dec.Allowed {
			t.Fatal("expected allowed")
		}
		if dec.Nonce != "secret123" {
			t.Errorf("expected nonce secret123, got %q", dec.Nonce)
		}
		if dec.ModifiedHeaders != nil {
			t.Errorf("expected unmodified headers because nonce is reused, got %v", dec.ModifiedHeaders)
		}
	})

	t.Run("restrictive policy hash added", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{"script-src https://cdn.example.com"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if !dec.Allowed {
			t.Fatal("expected allowed")
		}
		if dec.Nonce != "" {
			t.Errorf("expected empty nonce, got %q", dec.Nonce)
		}
		if dec.ModifiedHeaders == nil {
			t.Fatal("expected modified headers")
		}
		got := dec.ModifiedHeaders["Content-Security-Policy"][0]
		expected := "script-src https://cdn.example.com 'sha384-xyz123'"
		if got != expected {
			t.Errorf("expected %q, got %q", expected, got)
		}
	})

	t.Run("unsafe-inline with self unchanged and preserved", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{"script-src 'self' 'unsafe-inline'"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if !dec.Allowed {
			t.Fatal("expected allowed")
		}
		if dec.ModifiedHeaders != nil {
			t.Errorf("expected unmodified headers, got %v", dec.ModifiedHeaders)
		}
	})

	t.Run("unsafe-inline without self blocks sdk so injection skipped", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{"script-src 'unsafe-inline'"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if dec.Allowed {
			t.Fatal("expected injection skipped to preserve app inline code")
		}
	})

	t.Run("none skipped", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{"script-src 'none'"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if dec.Allowed {
			t.Fatal("expected injection skipped for 'none'")
		}
	})

	t.Run("multiple policies with report-only and hash", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy":             []string{"default-src 'self'"},
			"Content-Security-Policy-Report-Only": []string{"script-src https://analytics.example.com"},
		}
		dec := PrepareCSP(h, origin, integrity)
		if !dec.Allowed {
			t.Fatal("expected allowed")
		}
		if dec.ModifiedHeaders == nil {
			t.Fatal("expected report-only policy to be modified")
		}
		ro := dec.ModifiedHeaders["Content-Security-Policy-Report-Only"][0]
		expected := "script-src https://analytics.example.com 'sha384-xyz123'"
		if ro != expected {
			t.Errorf("expected %q, got %q", expected, ro)
		}
	})

	t.Run("incompatible nonces skipped", func(t *testing.T) {
		h := http.Header{
			"Content-Security-Policy": []string{
				"script-src 'nonce-first'",
				"script-src 'nonce-second'",
			},
		}
		dec := PrepareCSP(h, origin, integrity)
		if dec.Allowed {
			t.Fatal("expected incompatible nonces to skip injection")
		}
	})
}
