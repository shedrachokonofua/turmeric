package turmeric

import (
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

const (
	defaultConsentCookie = "turmeric_consent"
	defaultTimeout       = 2 * time.Second
	turmericPathPrefix   = "/_turmeric/"
)

var defaultIdentityHeaders = []string{"X-Auth-Request-User", "X-Auth-Request-Email"}

var projectIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Handler implements the turmeric Caddy HTTP handler module.
type Handler struct {
	API             string         `json:"api,omitempty"`
	Credential      string         `json:"credential,omitempty"`
	Project         string         `json:"project,omitempty"`
	Ingest          string         `json:"ingest,omitempty"`
	IdentityHeaders []string       `json:"identity_headers,omitempty"`
	Release         string         `json:"release,omitempty"`
	ReleaseHeader   string         `json:"release_header,omitempty"`
	ConsentCookie   string         `json:"consent_cookie,omitempty"`
	Timeout         caddy.Duration `json:"timeout,omitempty"`

	// edgeConfig is created at provisioning but dials the API only on the first
	// renew, so proxied requests never wait on it.
	edgeConfig *EdgeConfigCache
	proxy      *httputil.ReverseProxy

	// panicInRouteForTest makes serveTurmeric panic so tests can cover panic recovery.
	panicInRouteForTest bool

	// panicInInjectionForTest makes buildInjectionPlan panic so tests can cover panic recovery.
	panicInInjectionForTest bool

	// mintForTest overrides Mint in injection tests.
	mintForTest func(Claims, []byte) (string, error)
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
	h.Project = repl.ReplaceKnown(h.Project, "")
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

	cache, err := NewEdgeConfigCache(h.API, h.Credential, h.Project, time.Duration(h.Timeout), nil, nil)
	if err != nil {
		return fmt.Errorf("edge configuration: %w", err)
	}
	h.edgeConfig = cache

	proxy, err := newIngestProxy(h.Ingest, h.IdentityHeaders)
	if err != nil {
		return err
	}
	h.proxy = proxy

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
	if !projectIDPattern.MatchString(h.Project) {
		return fmt.Errorf("project must be a UUID")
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

func (h *Handler) resolveRelease(r *http.Request) string {
	if release := r.Header.Get(h.ReleaseHeader); release != "" {
		return release
	}
	repl, ok := r.Context().Value(caddy.ReplacerCtxKey).(*caddy.Replacer)
	if !ok || repl == nil {
		repl = caddy.NewReplacer()
	}
	return repl.ReplaceAll(h.Release, "")
}

// ServeHTTP answers every /_turmeric/ request itself and injects the SDK
// into eligible pages, passing all other requests to next unchanged.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request, next caddyhttp.Handler) error {
	if strings.HasPrefix(r.URL.Path, turmericPathPrefix) {
		h.serveTurmeric(w, r)
		return nil
	}
	return h.servePage(w, r, next)
}

var (
	_ caddy.Module                = (*Handler)(nil)
	_ caddy.Provisioner           = (*Handler)(nil)
	_ caddy.Validator             = (*Handler)(nil)
	_ caddyhttp.MiddlewareHandler = (*Handler)(nil)
)
