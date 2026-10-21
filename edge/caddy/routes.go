package turmeric

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"time"

	"github.com/caddyserver/caddy/v2"
	"go.uber.org/zap"
)

const (
	renewPath         = "/_turmeric/renew"
	renewMaxBodyBytes = 1 << 10
)

var sessionIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// serveTurmeric answers /_turmeric/renew itself and proxies every other
// /_turmeric/* request to ingest. Panics become 502 so a bug here cannot crash Caddy.
func (h *Handler) serveTurmeric(w http.ResponseWriter, r *http.Request) {
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}
		// ReverseProxy panics with ErrAbortHandler after a response has started;
		// a 502 cannot be written then, so net/http must see the sentinel to abort the connection.
		if rec == http.ErrAbortHandler {
			panic(rec)
		}
		caddy.Log().Error("turmeric route panicked", zap.String("path", r.URL.Path), zap.Any("panic", rec))
		writeError(w, http.StatusBadGateway, "unavailable")
	}()
	if h.panicInRouteForTest {
		panic("forced panic in turmeric route")
	}
	if r.URL.Path == renewPath {
		h.serveRenew(w, r)
		return
	}
	h.proxy.ServeHTTP(w, r)
}

// serveRenew mints a short-lived token for the session in the body. The request
// runs behind whatever forward_auth precedes the directive, which gates it on
// gated apps.
func (h *Handler) serveRenew(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}

	// The origin is the request's own scheme and host as this server sees them.
	// A forwarded proto header is not trusted, so it is never used here.
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	origin := scheme + "://" + r.Host
	if r.Header.Get("Origin") != origin {
		writeError(w, http.StatusForbidden, "origin_not_allowed")
		return
	}

	config, ok := h.edgeConfig.Get(r.Context())
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "unavailable")
		return
	}
	if !allowedOrigin(config, origin) {
		writeError(w, http.StatusForbidden, "origin_not_allowed")
		return
	}

	sessionID, ok := readSessionID(w, r)
	if !ok {
		return
	}

	consentValue, consentPresent := "", false
	if cookie, err := r.Cookie(h.ConsentCookie); err == nil {
		consentValue, consentPresent = cookie.Value, true
	}
	if Evaluate(consentValue, consentPresent, config.Consent.Mode).Mode == Declined {
		writeError(w, http.StatusForbidden, "consent_declined")
		return
	}

	now := time.Now().Unix()
	exp := now + config.TokenTTLSecs
	token, err := Mint(Claims{
		Kid:       config.SigningKey.Kid,
		Project:   config.Project,
		Origin:    origin,
		SessionID: sessionID,
		User:      h.identityValue(r),
		Iat:       now,
		Exp:       exp,
	}, config.SigningKey.Key)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, renewResponse{Token: token, SessionID: sessionID, Exp: exp})
}

// readSessionID decodes the bounded JSON body and validates its session_id,
// writing bad_session_id itself when either step fails.
func readSessionID(w http.ResponseWriter, r *http.Request) (string, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, renewMaxBodyBytes+1))
	if err != nil || len(body) > renewMaxBodyBytes {
		writeError(w, http.StatusBadRequest, "bad_session_id")
		return "", false
	}
	var payload struct {
		SessionID string `json:"session_id"`
	}
	if json.Unmarshal(body, &payload) != nil || !sessionIDPattern.MatchString(payload.SessionID) {
		writeError(w, http.StatusBadRequest, "bad_session_id")
		return "", false
	}
	return payload.SessionID, true
}

// identityValue returns the first non-empty value among the configured identity headers.
func (h *Handler) identityValue(r *http.Request) string {
	for _, name := range h.IdentityHeaders {
		if value := r.Header.Get(name); value != "" {
			return value
		}
	}
	return ""
}

func allowedOrigin(config *EdgeConfig, origin string) bool {
	for _, allowed := range config.AllowedOrigins {
		if allowed == origin {
			return true
		}
	}
	return false
}

type renewResponse struct {
	Token     string `json:"token"`
	SessionID string `json:"session_id"`
	Exp       int64  `json:"exp"`
}

type errorBody struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, errorBody{Error: code})
}

// newIngestProxy forwards requests to ingest with the same path and raw query.
// The proxy hop is authenticated by the token in the query, so gateway cookies,
// credentials and identity headers are removed. Failures become a retryable 502.
func newIngestProxy(ingest string, identityHeaders []string) (*httputil.ReverseProxy, error) {
	upstream, err := url.Parse(ingest)
	if err != nil || upstream.Host == "" {
		return nil, fmt.Errorf("invalid ingest URL %q", ingest)
	}
	stripped := append([]string{"Cookie", "Authorization"}, identityHeaders...)
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(upstream)
			for _, name := range stripped {
				pr.Out.Header.Del(name)
			}
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			writeError(w, http.StatusBadGateway, "unavailable")
		},
	}, nil
}
