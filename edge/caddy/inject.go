package turmeric

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"html"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const (
	// headScanMax bounds how much coded upstream body is held while the head
	// decision is open; everything past it streams unread. Pages whose head
	// start tag lies deeper are served unmodified.
	headScanMax = 64 << 10
	// plainCapMax bounds the decompressed scan window, capping the expansion
	// a hostile upstream can force on the edge while the decision is open.
	plainCapMax = 256 << 10
	// headWindow is the idempotence lookahead: the marker search window kept
	// after the injection point, per spec/edge.md "HTML injection and CSP".
	headWindow = 1 << 10

	injectedHeaderName  = "Turmeric-Injected"
	injectedHeaderValue = "v1"
	acceptEncodingName  = "Accept-Encoding"
	traceparentName     = "Traceparent"

	sessionCookieName = "turmeric_sid"

	distinctCookieName   = "turmeric_did"
	distinctCookieMaxAge = 34560000
)

// headMarker is the injected attribute, quoted. A prefix such as
// "data-turmeric=" also matches application attributes the SDK reads
// (data-turmeric-name, data-turmeric-ignore), which would skip injection
// on a page that was never injected.
const headMarker = `data-turmeric="`

var traceparentPattern = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$`)

// servePage injects the SDK bootstrap into eligible pages and delegates
// everything else. Eligibility splits in two: request gates run before the
// next handler so unsuitable requests keep streaming untouched, and response
// gates run inside the writer once downstream headers are known, with
// fail-open replay to the exact original bytes on any miss.
func (h *Handler) servePage(w http.ResponseWriter, r *http.Request, next caddyhttp.Handler) error {
	if r.Method != http.MethodGet || isUpgradeRequest(r) || hasNoTransform(r.Header) {
		return next.ServeHTTP(w, r)
	}
	if h.edgeConfig == nil {
		return next.ServeHTTP(w, r)
	}
	config, ok := h.edgeConfig.Get(r.Context())
	if !ok || config.SDK == nil || !allowedOrigin(config, requestOrigin(r)) {
		return next.ServeHTTP(w, r)
	}
	consentValue, consentPresent := consentCookie(r, h.ConsentCookie)
	if Evaluate(consentValue, consentPresent, config.Consent.Mode).Mode == Declined {
		return next.ServeHTTP(w, r)
	}

	// The trace context is resolved before the next handler so a context
	// minted here journeys upstream on the cloned request.
	trace, err := resolveTraceparent(r)
	if err != nil {
		caddy.Log().Warn("turmeric trace context unavailable", zap.String("path", r.URL.Path), zap.Error(err))
		return next.ServeHTTP(w, r)
	}
	req := r.Clone(r.Context())
	// Only the clone sees the restricted encoding and a minted traceparent;
	// the original request is never mutated because the outer encode
	// middleware negotiated with its original Accept-Encoding already.
	req.Header.Set(acceptEncodingName, streamableAcceptEncoding(req.Header.Get(acceptEncodingName)))
	if trace.generated {
		req.Header.Set(traceparentName, trace.headerValue())
	}

	iw := newInjectWriter(w, req, h, config, trace)
	defer iw.discard()
	if err := next.ServeHTTP(iw, req); err != nil {
		// Fail open: emit whatever the original response had staged.
		finishErr := iw.finish()
		if finishErr != nil {
			caddy.Log().Debug("turmeric fail-open replay errored", zap.String("path", r.URL.Path), zap.Error(finishErr))
		}
		return err
	}
	return iw.finish()
}

// requestOrigin returns the request's own scheme and host as this server sees
// them. A forwarded proto header is not trusted, so it is never used.
func requestOrigin(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

func consentCookie(r *http.Request, name string) (value string, present bool) {
	if cookie, err := r.Cookie(name); err == nil {
		return cookie.Value, true
	}
	return "", false
}

// isUpgradeRequest reports whether the request negotiated a protocol upgrade.
func isUpgradeRequest(r *http.Request) bool {
	if r.Header.Get("Upgrade") != "" {
		return true
	}
	for _, token := range strings.Split(r.Header.Get("Connection"), ",") {
		if strings.EqualFold(strings.TrimSpace(token), "Upgrade") {
			return true
		}
	}
	return false
}

func hasNoTransform(h http.Header) bool {
	return strings.Contains(strings.ToLower(h.Get("Cache-Control")), "no-transform")
}

type traceState struct {
	traceID string
	spanID  string
	// generated marks contexts minted by the edge, which must propagate
	// upstream; an incoming valid header stays on the request as-is.
	generated bool
}

func (t traceState) headerValue() string {
	return "00-" + t.traceID + "-" + t.spanID + "-01"
}

func (t traceState) metaTag() string {
	return `<meta name="traceparent" content="` + t.headerValue() + `">`
}

// resolveTraceparent validates a W3C traceparent on the incoming request. A
// valid trace ID is reused with a fresh span; otherwise a context is minted,
// which the caller must propagate upstream with the cloned request.
func resolveTraceparent(r *http.Request) (traceState, error) {
	if traceID, ok := validTraceparent(r.Header.Get(traceparentName)); ok {
		spanID, err := randomHex(8)
		if err != nil {
			return traceState{}, err
		}
		return traceState{traceID: traceID, spanID: spanID}, nil
	}
	traceID, err := randomHex(16)
	if err != nil {
		return traceState{}, err
	}
	spanID, err := randomHex(8)
	if err != nil {
		return traceState{}, err
	}
	return traceState{traceID: traceID, spanID: spanID, generated: true}, nil
}

// validTraceparent extracts the trace ID from a version-permitted,
// lowercase-hex header with nonzero IDs. Flags are ignored; the injected meta
// always advertises the sampled flag.
func validTraceparent(value string) (string, bool) {
	m := traceparentPattern.FindStringSubmatch(value)
	if m == nil || m[1] == "ff" || allZeroHex(m[2]) || allZeroHex(m[3]) {
		return "", false
	}
	return m[2], true
}

func allZeroHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '0' {
			return false
		}
	}
	return true
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	for {
		if _, err := rand.Read(b); err != nil {
			return "", err
		}
		h := hex.EncodeToString(b)
		if !allZeroHex(h) {
			return h, nil
		}
	}
}

// streamableAcceptEncoding restricts the Accept-Encoding sent upstream to the
// codings the injector can decode end to end, always offering identity as a
// fallback. q-values are honored; "*" accepts the decodable set. The client
// keeps negotiating its own coding with the outer encode middleware.
func streamableAcceptEncoding(header string) string {
	accepted := make(map[string]float64)
	wildcard := 0.0
	for _, item := range strings.Split(header, ",") {
		coding, params, _ := strings.Cut(item, ";")
		q := 1.0
		for _, param := range strings.Split(params, ";") {
			name, value, ok := strings.Cut(param, "=")
			if ok && strings.EqualFold(strings.TrimSpace(name), "q") {
				if f, err := strconv.ParseFloat(strings.TrimSpace(value), 64); err == nil {
					q = f
				}
			}
		}
		switch coding = strings.ToLower(strings.TrimSpace(coding)); coding {
		case "":
		case "*":
			wildcard = q
		default:
			accepted[coding] = q
		}
	}
	var out []string
	for _, coding := range []string{"gzip", "deflate"} {
		_, explicit := accepted[coding]
		if (explicit && accepted[coding] > 0) || (!explicit && wildcard > 0) {
			out = append(out, coding)
		}
	}
	if out == nil {
		return "identity"
	}
	return strings.Join(append(out, "identity"), ", ")
}

type decodeKind string

const (
	decodeIdentity decodeKind = "identity"
	decodeGzip     decodeKind = "gzip"
	decodeDeflate  decodeKind = "deflate"
)

// decodeKindFor classifies the response coding. Unknown codings make the
// response ineligible: their bytes pass through unchanged.
func decodeKindFor(h http.Header) (decodeKind, bool) {
	switch coding := strings.ToLower(strings.TrimSpace(h.Get("Content-Encoding"))); coding {
	case "", "identity":
		return decodeIdentity, true
	case "gzip":
		return decodeGzip, true
	case "deflate":
		return decodeDeflate, true
	default:
		return "", false
	}
}

type injectionPlan struct {
	insert []byte // markup placed immediately after the head start tag
	kind   decodeKind
	csp    map[string][]string // rewritten CSP headers to apply at commit
	// profiling enables the Document-Policy header on the injected document.
	profiling bool
	// didCookie set-Cookies a freshly minted distinct ID; it is staged here
	// and only applied when injection actually commits.
	didCookie string
}

// buildInjectionPlan computes everything injection needs before the body
// decision: consent, CSP, token, remote config and the literal markup. It
// returns nil when the page must stay untouched, including on error or panic,
// so every caller fails open without duplicating recovery logic.
func (h *Handler) buildInjectionPlan(r *http.Request, config *EdgeConfig, header http.Header, trace traceState, kind decodeKind) (plan *injectionPlan) {
	defer func() {
		if rec := recover(); rec != nil {
			caddy.Log().Error("turmeric injection setup panicked", zap.String("path", r.URL.Path), zap.Any("panic", rec))
			plan = nil
		}
	}()

	origin := requestOrigin(r)
	consentValue, consentPresent := consentCookie(r, h.ConsentCookie)
	consent := Evaluate(consentValue, consentPresent, config.Consent.Mode)
	if consent.Mode == Declined {
		return nil
	}
	if h.panicInInjectionForTest {
		panic("forced panic in turmeric injection")
	}
	csp := PrepareCSP(header, origin, config.SDK.Integrity)
	if !csp.Allowed {
		caddy.Log().Debug("turmeric injection blocked by CSP", zap.String("path", r.URL.Path))
		return nil
	}

	var sessionID, distinctID, didCookie string
	if consent.Mode == Full {
		sessionID = cookieID(r, sessionCookieName)
		if sessionID == "" {
			sessionID = mintUUIDv7()
		}
		if distinctID = cookieID(r, distinctCookieName); distinctID == "" {
			distinctID = mintUUIDv7()
			didCookie = (&http.Cookie{
				Name:     distinctCookieName,
				Value:    distinctID,
				Path:     "/",
				MaxAge:   distinctCookieMaxAge,
				SameSite: http.SameSiteLaxMode,
				Secure:   r.TLS != nil,
			}).String()
		}
	} else {
		// Cookieless mode reads and writes no identity cookies and keeps the
		// distinct anonymous: the bootstrap carries null.
		sessionID = mintUUIDv7()
	}

	user := h.identityValue(r)
	release := h.resolveReleaseForResponse(r, header)
	now := timeNowUnix()
	mintFn := Mint
	if h.mintForTest != nil {
		mintFn = h.mintForTest
	}
	token, err := mintFn(Claims{
		Kid:       config.SigningKey.Kid,
		Project:   config.Project,
		Origin:    origin,
		SessionID: sessionID,
		User:      user,
		Iat:       now,
		Exp:       now + config.TokenTTLSecs,
	}, config.SigningKey.Key)
	if err != nil {
		caddy.Log().Error("turmeric bootstrap token failed", zap.String("path", r.URL.Path), zap.Error(err))
		return nil
	}
	remote, err := flatRemoteConfig(config.RemoteConfig)
	if err != nil {
		caddy.Log().Debug("turmeric remote config unusable", zap.String("path", r.URL.Path), zap.Error(err))
		return nil
	}
	return &injectionPlan{
		insert:    bootstrapMarkup(trace, token, sessionID, distinctID, user, release, consent, remote, config.SDK.Path, config.SDK.Integrity, csp.Nonce),
		kind:      kind,
		csp:       csp.ModifiedHeaders,
		profiling: consent.Categories.Analytics && remote.Profiling,
		didCookie: didCookie,
	}
}

// resolveReleaseForResponse checks for a release header in the response, falling
// back to the standard Handler.resolveRelease resolution.
func (h *Handler) resolveReleaseForResponse(r *http.Request, respHeader http.Header) string {
	repl, _ := r.Context().Value(caddy.ReplacerCtxKey).(*caddy.Replacer)
	if repl == nil {
		repl = caddy.NewReplacer()
	}
	if release := repl.ReplaceAll(h.Release, ""); release != "" {
		return release
	}
	if h.ReleaseHeader != "" {
		if rel := respHeader.Get(h.ReleaseHeader); rel != "" {
			return rel
		}
	}
	return ""
}

// cookieID returns a cookie value only when it is a valid lowercase UUID.
func cookieID(r *http.Request, name string) string {
	value, _ := consentCookie(r, name)
	if !sessionIDPattern.MatchString(value) {
		return ""
	}
	return value
}

func mintUUIDv7() string {
	id, err := uuid.NewV7()
	if err != nil {
		return ""
	}
	return id.String()
}

// timeNow is swapped by tests to pin token timestamps.
var timeNow = time.Now

func timeNowUnix() int64 { return timeNow().Unix() }

// flatRemoteConfig flattens the verified remote config into the bootstrap
// object required by sdk-config.schema.json: the policy fields plus version,
// in order. Any missing or out-of-bounds policy field invalidates the whole
// bootstrap; unknown fields are tolerated.
func flatRemoteConfig(claims *RemoteConfigClaims) (bootstrapRemoteConfig, error) {
	if claims == nil || len(claims.Config) == 0 {
		return bootstrapRemoteConfig{}, errors.New("remote config is missing")
	}
	var wire struct {
		Autocapture     *bool    `json:"autocapture"`
		Canvas          *bool    `json:"canvas"`
		Console         *bool    `json:"console"`
		Errors          *bool    `json:"errors"`
		FlushIntervalMs *int64   `json:"flush_interval_ms"`
		Frustration     *bool    `json:"frustration"`
		MaskAllText     *bool    `json:"mask_all_text"`
		Navigation      *bool    `json:"navigation"`
		Network         *bool    `json:"network"`
		NetworkBodies   *bool    `json:"network_bodies"`
		Profiling       *bool    `json:"profiling"`
		Replay          *bool    `json:"replay"`
		SampleRate      *float64 `json:"sample_rate"`
		Vitals          *bool    `json:"vitals"`
	}
	if err := json.Unmarshal(claims.Config, &wire); err != nil {
		return bootstrapRemoteConfig{}, err
	}
	if wire.Autocapture == nil || wire.Canvas == nil || wire.Console == nil ||
		wire.Errors == nil || wire.FlushIntervalMs == nil || wire.Frustration == nil ||
		wire.MaskAllText == nil || wire.Navigation == nil || wire.Network == nil ||
		wire.NetworkBodies == nil || wire.Profiling == nil || wire.Replay == nil ||
		wire.SampleRate == nil || wire.Vitals == nil {
		return bootstrapRemoteConfig{}, errors.New("remote config policy incomplete")
	}
	remote := bootstrapRemoteConfig{
		Autocapture:     *wire.Autocapture,
		Canvas:          *wire.Canvas,
		Console:         *wire.Console,
		Errors:          *wire.Errors,
		FlushIntervalMs: *wire.FlushIntervalMs,
		Frustration:     *wire.Frustration,
		MaskAllText:     *wire.MaskAllText,
		Navigation:      *wire.Navigation,
		Network:         *wire.Network,
		NetworkBodies:   *wire.NetworkBodies,
		Profiling:       *wire.Profiling,
		Replay:          *wire.Replay,
		SampleRate:      *wire.SampleRate,
		Vitals:          *wire.Vitals,
		Version:         claims.Version,
	}
	if remote.FlushIntervalMs < 100 || !(remote.SampleRate >= 0 && remote.SampleRate <= 1) {
		return bootstrapRemoteConfig{}, errors.New("remote config policy out of bounds")
	}
	return remote, nil
}

type bootstrapConfig struct {
	V            int                   `json:"v"`
	Token        string                `json:"token"`
	SessionID    string                `json:"session_id"`
	DistinctID   *string               `json:"distinct_id"`
	User         *string               `json:"user"`
	IngestURL    string                `json:"ingest_url"`
	RenewURL     string                `json:"renew_url"`
	Release      *string               `json:"release"`
	Cookieless   bool                  `json:"cookieless"`
	Consent      bootstrapConsent      `json:"consent"`
	RemoteConfig bootstrapRemoteConfig `json:"remote_config"`
}

type bootstrapConsent struct {
	Analytics bool `json:"analytics"`
	Replay    bool `json:"replay"`
	Network   bool `json:"network"`
}

type bootstrapRemoteConfig struct {
	Autocapture     bool    `json:"autocapture"`
	Canvas          bool    `json:"canvas"`
	Console         bool    `json:"console"`
	Errors          bool    `json:"errors"`
	FlushIntervalMs int64   `json:"flush_interval_ms"`
	Frustration     bool    `json:"frustration"`
	MaskAllText     bool    `json:"mask_all_text"`
	Navigation      bool    `json:"navigation"`
	Network         bool    `json:"network"`
	NetworkBodies   bool    `json:"network_bodies"`
	Profiling       bool    `json:"profiling"`
	Replay          bool    `json:"replay"`
	SampleRate      float64 `json:"sample_rate"`
	Vitals          bool    `json:"vitals"`
	Version         uint32  `json:"version"`
}

func stringPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// bootstrapMarkup renders the injected block: the traceparent meta, the JSON
// config script and the async SDK script. The JSON conforms to
// sdk-config.schema.json with fields in the authoritative order; json.Marshal
// escapes <, >, & and U+2028/U+2029, which is exactly the escaping the spec
// requires. The nonce applies to the SDK script only; the JSON script is data,
// not inline executable JavaScript.
func bootstrapMarkup(trace traceState, token, sessionID, distinctID, user, release string, consentState ConsentState, remote bootstrapRemoteConfig, sdkPath, sdkIntegrity, nonce string) []byte {
	cfg := bootstrapConfig{
		V:          1,
		Token:      token,
		SessionID:  sessionID,
		DistinctID: stringPtr(distinctID),
		User:       stringPtr(user),
		IngestURL:  "",
		RenewURL:   renewPath,
		Release:    stringPtr(release),
		Cookieless: consentState.Mode == Cookieless,
		Consent: bootstrapConsent{
			Analytics: consentState.Categories.Analytics,
			Replay:    consentState.Categories.Replay,
			Network:   consentState.Categories.Network,
		},
		RemoteConfig: remote,
	}
	configJSON, err := json.Marshal(cfg)
	if err != nil {
		panic(err)
	}

	var b bytes.Buffer
	b.WriteString(trace.metaTag())
	b.WriteString(`<script type="application/json" id="turmeric-config" data-turmeric="v1">`)
	b.Write(configJSON)
	b.WriteString(`</script><script async src="`)
	b.WriteString(html.EscapeString(sdkPath))
	b.WriteString(`" integrity="`)
	b.WriteString(html.EscapeString(sdkIntegrity))
	b.WriteString(`" crossorigin="anonymous" data-turmeric="v1"`)
	if nonce != "" {
		b.WriteString(` nonce="`)
		b.WriteString(html.EscapeString(nonce))
		b.WriteString(`"`)
	}
	b.WriteString(`></script>`)
	return b.Bytes()
}

type injectMode int

const (
	modePending   injectMode = iota // undecided: buffering ahead of the head decision
	modeStreaming                   // committed with injection: body transformed
	modePass                        // decided: body and headers flow through
)

// injectWriter holds the first response bytes while deciding whether the SDK
// bootstrap can be injected, then either streams them transformed or replays
// them byte-identically. Headers are staged in a private map and copied to
// the underlying writer exactly once, so nothing reaches the wire before the
// decision; the fail-open path therefore replays the original response
// intact, including its original Content-Length and Content-Encoding.
//
// The writer deliberately does not embed caddyhttp.ResponseWriterWrapper.
// That wrapper promotes io.ReaderFrom, and io.Copy — how caddy's reverse_proxy
// moves an upstream body — selects the promoted method over an outer one, so
// the copy would reach the client without ever entering Write or ReadFrom.
type injectWriter struct {
	underlying http.ResponseWriter
	header     http.Header // staged header map, copied to underlying at the decision
	request    *http.Request
	handler    *Handler
	config     *EdgeConfig
	trace      traceState

	mode          injectMode
	status        int
	headerWritten bool
	plan          *injectionPlan

	raw      []byte
	pipeRd   *io.PipeReader
	pipeWr   *io.PipeWriter
	drained  chan struct{}
	drop     int
	pumpErr  error
	pipeOnce sync.Once
	outputMu sync.Mutex // serializes pump writes with explicit flushes
}

func newInjectWriter(w http.ResponseWriter, req *http.Request, h *Handler, config *EdgeConfig, trace traceState) *injectWriter {
	return &injectWriter{
		underlying: w,
		header:     w.Header().Clone(),
		request:    req,
		handler:    h,
		config:     config,
		trace:      trace,
	}
}

func (iw *injectWriter) Header() http.Header { return iw.header }

func (iw *injectWriter) Unwrap() http.ResponseWriter { return iw.underlying }

func (iw *injectWriter) WriteHeader(status int) {
	if status >= 100 && status <= 199 {
		// Informational responses are final-status agnostic; forward them and
		// keep buffering toward the head decision.
		iw.copyHeadersToUnderlying()
		iw.underlying.WriteHeader(status)
		return
	}
	if iw.status != 0 {
		return
	}
	iw.status = status
	iw.decide()
}

func (iw *injectWriter) Write(p []byte) (int, error) {
	if iw.status == 0 && iw.mode == modePending {
		iw.WriteHeader(http.StatusOK)
	}
	switch iw.mode {
	case modePending:
		n := min(len(p), headScanMax-len(iw.raw))
		iw.raw = append(iw.raw, p[:n]...)
		if err := iw.scan(false); err != nil {
			return n, err
		}
		if iw.mode == modePending && len(iw.raw) == headScanMax {
			if err := iw.startPass(); err != nil {
				return n, err
			}
		}
		if n < len(p) {
			written, err := iw.Write(p[n:])
			return n + written, err
		}
		return n, nil
	case modeStreaming:
		if iw.pipeWr != nil {
			// The pump owns the underlying writer once streaming compressed
			// bodies; writes rendezvous through the pipe.
			if _, err := iw.pipeWr.Write(p); err != nil {
				return 0, err
			}
			return len(p), nil
		}
		return iw.underlying.Write(p)
	default:
		return iw.underlying.Write(p)
	}
}

// FlushError flushes only after the decision. reverse_proxy flushes
// immediately when the upstream omits Content-Length, which happens before
// the idempotence window is buffered; flushing then would pass the page
// through untouched. A pending decision stays buffered and is settled by the
// response end instead.
func (iw *injectWriter) FlushError() error {
	if iw.mode == modePending {
		return nil
	}
	iw.outputMu.Lock()
	defer iw.outputMu.Unlock()
	return flushUnderlying(iw.underlying)
}

// Flush satisfies http.Flusher.
func (iw *injectWriter) Flush() { _ = iw.FlushError() }

// ReadFrom routes through Write so the buffering, decoding and injection
// apply to copied response bodies too. io.Copy prefers io.ReaderFrom, and
// caddy's reverse_proxy copies the upstream body that way, so this is the
// path a real proxied page takes. It must not delegate to the underlying
// io.ReaderFrom: that copy would bypass the decision entirely.
func (iw *injectWriter) ReadFrom(src io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{iw}, src)
}

// flushUnderlying pushes written bytes to the client through w and every writer
// it wraps. Outer middleware such as a deferred `header` wrapper exposes only
// Unwrap, so asserting http.Flusher on w alone would silently do nothing. A
// chain with no flusher at all is not an error.
func flushUnderlying(w http.ResponseWriter) error {
	if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

// decide runs the response-side eligibility gates once the status is known.
// A plan arms the writer; every miss switches to pass-through.
func (iw *injectWriter) decide() {
	h := iw.header
	switch {
	case iw.status < 200 || iw.status > 299,
		iw.status == http.StatusPartialContent,
		h.Get(injectedHeaderName) != "",
		hasNoTransform(h),
		h.Get("Upgrade") != "",
		responseConnectionUpgrades(h):
		iw.startPass()
		return
	}
	contentType := h.Get("Content-Type")
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil || mediaType != "text/html" {
		iw.startPass()
		return
	}
	kind, ok := decodeKindFor(h)
	if !ok {
		iw.startPass()
		return
	}
	iw.plan = iw.handler.buildInjectionPlan(iw.request, iw.config, h, iw.trace, kind)
	if iw.plan == nil {
		iw.startPass()
	}
}

func responseConnectionUpgrades(h http.Header) bool {
	for _, token := range strings.Split(h.Get("Connection"), ",") {
		if strings.EqualFold(strings.TrimSpace(token), "Upgrade") {
			return true
		}
	}
	return false
}

// startPass switches to undecorated forwarding. Staged headers are copied so
// the response reaches the client exactly as the handler built it.
func (iw *injectWriter) startPass() error {
	iw.mode = modePass
	iw.copyHeadersToUnderlying()
	var err error
	if iw.status != 0 && !iw.headerWritten {
		iw.headerWritten = true
		iw.underlying.WriteHeader(iw.status)
	}
	if len(iw.raw) > 0 {
		_, err = iw.underlying.Write(iw.raw)
		iw.raw = nil
	}
	return err
}

// scan drives the head decision over the buffered window. It is called after
// every buffered write and once more at response end, where an exhausted
// upstream stream settles the decision either way.
func (iw *injectWriter) scan(final bool) error {
	if iw.mode != modePending || iw.plan == nil {
		return nil
	}
	plain, ended, err := decodeWindow(iw.raw, iw.plan.kind, plainCapMax)
	if err != nil {
		// Undecodable body: the decision is already lost, replay the original.
		return iw.startPass()
	}
	if final {
		if iw.plan.kind != decodeIdentity && !ended {
			return iw.startPass()
		}
		ended = true
	}
	headIdx := findHeadStart(plain)
	if headIdx < 0 {
		if ended || iw.holdExceeded(plain) {
			return iw.startPass()
		}
		return nil
	}
	tagEnd := endOfHeadTag(plain, headIdx)
	if tagEnd < 0 {
		if ended || iw.holdExceeded(plain) {
			return iw.startPass()
		}
		return nil
	}
	if indexFold(plain[:headIdx], headMarker) >= 0 {
		return iw.startPass()
	}
	checkEnd := min(tagEnd+headWindow, len(plain))
	if indexFold(plain[tagEnd:checkEnd], headMarker) >= 0 {
		// Already injected upstream (idempotence marker): replay untouched.
		return iw.startPass()
	}
	if !ended && len(plain) < tagEnd+headWindow {
		if iw.holdExceeded(plain) {
			return iw.startPass()
		}
		return nil
	}
	return iw.commit(plain, tagEnd)
}

// holdExceeded reports whether buffering must stop waiting and replay.
func (iw *injectWriter) holdExceeded(plain []byte) bool {
	if len(iw.raw) > headScanMax {
		return true
	}
	return iw.plan.kind != decodeIdentity && len(plain) >= plainCapMax
}

func (iw *injectWriter) commit(plain []byte, tagEnd int) error {
	iw.mode = modeStreaming
	applyInjectionHeaders(iw.header, iw.plan)
	iw.copyHeadersToUnderlying()
	iw.headerWritten = true
	iw.underlying.WriteHeader(iw.status)
	if _, err := iw.underlying.Write(plain[:tagEnd]); err != nil {
		return err
	}
	if _, err := iw.underlying.Write(iw.plan.insert); err != nil {
		return err
	}
	if _, err := iw.underlying.Write(plain[tagEnd:]); err != nil {
		return err
	}
	if iw.plan.kind != decodeIdentity {
		iw.startPump(len(plain))
	} else {
		iw.raw = nil
	}
	return nil
}

// applyInjectionHeaders rewrites the staged headers for an injected response:
// the body no longer matches the declared length or coding, shared caches must
// not serve the mutated body, and the marker records the injection.
func applyInjectionHeaders(h http.Header, plan *injectionPlan) {
	h.Del("Content-Length")
	h.Del("Content-Encoding")
	if etag := h.Get("Etag"); etag != "" && !strings.HasPrefix(etag, "W/") {
		h.Set("Etag", `W/`+etag)
	}
	h.Set("Cache-Control", "private, no-store")
	if !varyContainsCookie(h) {
		h.Add("Vary", "Cookie")
	}
	h.Set(injectedHeaderName, injectedHeaderValue)
	if plan.profiling {
		addDocumentPolicy(h, "js-profiling")
	}
	for name, values := range plan.csp {
		h[name] = values
	}
	if plan.didCookie != "" {
		h["Set-Cookie"] = append(h.Values("Set-Cookie"), plan.didCookie)
	}
}

// addDocumentPolicy adds one policy to Document-Policy, preserving policies the
// application already set. Multiple policies are comma-separated structured
// field members.
func addDocumentPolicy(h http.Header, policy string) {
	for _, value := range h.Values("Document-Policy") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), policy) {
				return
			}
		}
	}
	values := h.Values("Document-Policy")
	if len(values) == 0 {
		h.Set("Document-Policy", policy)
		return
	}
	h.Set("Document-Policy", strings.Join(values, ", ")+", "+policy)
}

func varyContainsCookie(h http.Header) bool {
	for _, value := range h.Values("Vary") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "Cookie") {
				return true
			}
		}
	}
	return false
}

func (iw *injectWriter) copyHeadersToUnderlying() {
	dst := iw.underlying.Header()
	for name := range dst {
		delete(dst, name)
	}
	for name, values := range iw.header {
		dst[name] = values
	}
}

// startPump launches the decoding goroutine that streams the remainder of the
// response. It re-decodes the whole buffered prefix continuously from byte
// zero — flate streams cannot resume from an arbitrary byte offset — dropping
// the first drop decoded bytes, which commit already emitted, then forwarding
// every further chunk.
func (iw *injectWriter) startPump(plainCommitted int) {
	iw.drop = plainCommitted
	iw.pipeRd, iw.pipeWr = io.Pipe()
	iw.drained = make(chan struct{})
	raw := iw.raw
	iw.raw = nil
	go iw.pump(raw)
}

func (iw *injectWriter) pump(raw []byte) {
	defer close(iw.drained)
	defer iw.pipeRd.Close()
	source := io.MultiReader(bytes.NewReader(raw), iw.pipeRd)
	isZlib := iw.plan.kind == decodeDeflate && isZlibHeader(raw)
	dec, err := newStreamDecoder(source, iw.plan.kind, isZlib)
	if err != nil {
		iw.pumpErr = err
		_ = iw.pipeRd.CloseWithError(err)
		return
	}
	defer dec.Close()
	buf := make([]byte, 32<<10)
	for {
		n, readErr := dec.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if iw.drop > 0 {
				if iw.drop >= n {
					iw.drop -= n
					chunk = nil
				} else {
					chunk = chunk[iw.drop:]
					iw.drop = 0
				}
			}
			if len(chunk) > 0 {
				iw.outputMu.Lock()
				_, werr := iw.underlying.Write(chunk)
				if werr == nil {
					werr = flushUnderlying(iw.underlying)
				}
				iw.outputMu.Unlock()
				if werr != nil {
					iw.pumpErr = werr
					_ = iw.pipeRd.CloseWithError(werr)
					return
				}
			}
		}
		if readErr == io.EOF {
			return
		}
		if readErr != nil {
			iw.pumpErr = readErr
			_ = iw.pipeRd.CloseWithError(readErr)
			return
		}
	}
}

func (iw *injectWriter) closePipe() {
	iw.pipeOnce.Do(func() {
		if iw.pipeWr != nil {
			_ = iw.pipeWr.Close()
		}
	})
}

func (iw *injectWriter) discard() {
	iw.closePipe()
	if iw.drained != nil {
		<-iw.drained
	}
}

// finish settles a still-pending decision and drains the pump. Its error
// tells the caller the response ended truncated, mirroring upstream failure.
func (iw *injectWriter) finish() error {
	var err error
	if iw.mode == modePending {
		err = iw.scan(true)
		if err == nil && iw.mode == modePending {
			err = iw.startPass()
		}
	}
	iw.closePipe()
	if iw.drained != nil {
		<-iw.drained
	}
	return errors.Join(err, iw.pumpErr)
}

// decodeWindow decompresses up to limit bytes from the head of raw. ended
// reports a completed stream within the window. A truncated prefix is not an
// error: later writes may complete it, so it only reports ended=false.
func decodeWindow(raw []byte, kind decodeKind, limit int) (plain []byte, ended bool, err error) {
	if kind == decodeIdentity {
		return raw, false, nil
	}
	if len(raw) == 0 {
		return nil, false, nil
	}
	var dec io.ReadCloser
	switch kind {
	case decodeGzip:
		if len(raw) < 10 {
			return nil, false, nil
		}
		dec, err = gzip.NewReader(bytes.NewReader(raw))
	case decodeDeflate:
		if len(raw) < 2 {
			return nil, false, nil
		}
		if isZlibHeader(raw) {
			dec, err = zlib.NewReader(bytes.NewReader(raw))
		} else {
			dec = flate.NewReader(bytes.NewReader(raw))
		}
	default:
		return nil, false, errors.New("unsupported decode kind")
	}
	if err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer dec.Close()

	plain, readErr := io.ReadAll(io.LimitReader(dec, int64(limit)+1))
	if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
		return nil, false, readErr
	}
	if len(plain) > limit {
		return plain[:limit], false, nil
	}
	if readErr == nil || readErr == io.EOF {
		return plain, true, nil
	}
	return plain, false, nil
}

func isZlibHeader(b []byte) bool {
	if len(b) < 2 {
		return false
	}
	return b[0] == 0x78 && (uint(b[0])<<8|uint(b[1]))%31 == 0
}

func newStreamDecoder(source io.Reader, kind decodeKind, isZlib bool) (io.ReadCloser, error) {
	switch kind {
	case decodeGzip:
		return gzip.NewReader(source)
	case decodeDeflate:
		if isZlib {
			return zlib.NewReader(source)
		}
		return flate.NewReader(source), nil
	default:
		return nil, errors.New("unsupported decode kind")
	}
}

// findHeadStart locates the case-insensitive `<head` start tag, excluding
// longer tag names such as `<header`, which HTML allows.
func findHeadStart(plain []byte) int {
	for idx := 0; idx+5 <= len(plain); idx++ {
		if !asciiFoldEq(plain[idx:idx+5], "<head") {
			continue
		}
		if idx+5 == len(plain) {
			// Tag name might continue into the next chunk (e.g. "<header>").
			return -1
		}
		c := plain[idx+5]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		return idx
	}
	return -1
}

// endOfHeadTag returns the offset just past the `>` closing the start tag,
// honoring quoted attribute values, or -1 while the tag is still open.
func endOfHeadTag(plain []byte, start int) int {
	var quote byte
	for i := start + 5; i < len(plain); i++ {
		c := plain[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		case c == '>':
			return i + 1
		}
	}
	return -1
}

func indexFold(s []byte, sub string) int {
	n := len(sub)
	if n == 0 {
		return 0
	}
	for i := 0; i+n <= len(s); i++ {
		if asciiFoldEq(s[i:i+n], sub) {
			return i
		}
	}
	return -1
}

func asciiFoldEq(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c1 := b[i]
		c2 := s[i]
		if c1 >= 'A' && c1 <= 'Z' {
			c1 += 'a' - 'A'
		}
		if c2 >= 'A' && c2 <= 'Z' {
			c2 += 'a' - 'A'
		}
		if c1 != c2 {
			return false
		}
	}
	return true
}
