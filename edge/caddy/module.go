package turmeric

import (
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

// Removed package init to let caddyfile.go register the module alongside directives

const (
	defaultConsentCookie = "turmeric_consent"
	defaultTimeout       = 2 * time.Second
)

var defaultIdentityHeaders = []string{"X-Auth-Request-User", "X-Auth-Request-Email"}

// Handler implements the turmeric Caddy HTTP handler module.
type Handler struct {
	API             string         `json:"api,omitempty"`
	Credential      string         `json:"credential,omitempty"`
	Ingest          string         `json:"ingest,omitempty"`
	IdentityHeaders []string       `json:"identity_headers,omitempty"`
	Release         string         `json:"release,omitempty"`
	ReleaseHeader   string         `json:"release_header,omitempty"`
	ConsentCookie   string         `json:"consent_cookie,omitempty"`
	Timeout         caddy.Duration `json:"timeout,omitempty"`
}

// CaddyModule returns the Caddy module information.
func (Handler) CaddyModule() caddy.ModuleInfo {
	return caddy.ModuleInfo{
		ID:  "http.handlers.turmeric",
		New: func() caddy.Module { return new(Handler) },
	}
}

// Provision sets defaults and resolves environment placeholders in configuration.
func (h *Handler) Provision(ctx caddy.Context) error {
	repl := caddy.NewReplacer()
	h.API = repl.ReplaceKnown(h.API, "")
	h.Credential = repl.ReplaceKnown(h.Credential, "")
	h.Ingest = repl.ReplaceKnown(h.Ingest, "")
	h.Release = repl.ReplaceKnown(h.Release, "")
	h.ReleaseHeader = repl.ReplaceKnown(h.ReleaseHeader, "")
	h.ConsentCookie = repl.ReplaceKnown(h.ConsentCookie, "")

	if len(h.IdentityHeaders) == 0 {
		h.IdentityHeaders = make([]string, len(defaultIdentityHeaders))
		copy(h.IdentityHeaders, defaultIdentityHeaders)
	} else {
		for i, hdr := range h.IdentityHeaders {
			h.IdentityHeaders[i] = repl.ReplaceKnown(hdr, "")
		}
	}

	if h.ConsentCookie == "" {
		h.ConsentCookie = defaultConsentCookie
	}

	if time.Duration(h.Timeout) == 0 {
		h.Timeout = caddy.Duration(defaultTimeout)
	}

	return nil
}

// Validate ensures configuration fields are valid.
// Requires valid api/ingest URLs and credential, but never contacts the API or fails on network outage.
func (h *Handler) Validate() error {
	if h.API == "" {
		return fmt.Errorf("api URL is required")
	}
	uAPI, err := url.Parse(h.API)
	if err != nil || (uAPI.Scheme != "http" && uAPI.Scheme != "https") || uAPI.Host == "" {
		return fmt.Errorf("invalid api URL %q: must be http or https with host", h.API)
	}

	if h.Credential == "" {
		return fmt.Errorf("credential is required")
	}

	if h.Ingest == "" {
		return fmt.Errorf("ingest URL is required")
	}
	uIngest, err := url.Parse(h.Ingest)
	if err != nil || (uIngest.Scheme != "http" && uIngest.Scheme != "https") || uIngest.Host == "" {
		return fmt.Errorf("invalid ingest URL %q: must be http or https with host", h.Ingest)
	}

	return nil
}

// ServeHTTP passes through to next handler, resolving release per request if configured.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request, next caddyhttp.Handler) error {
	// Release per request: from ReleaseHeader if set and present in request, otherwise configured Release.
	// In this first slice, ServeHTTP passes to next, preserving fallback when adding behavior later.
	return next.ServeHTTP(w, r)
}

// Interface guards
var (
	_ caddy.Module                = (*Handler)(nil)
	_ caddy.Provisioner           = (*Handler)(nil)
	_ caddy.Validator             = (*Handler)(nil)
	_ caddyhttp.MiddlewareHandler = (*Handler)(nil)
)
