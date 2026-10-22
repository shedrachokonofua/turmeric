package turmeric

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/caddyserver/caddy/v2"
	"go.uber.org/zap"
)

// EdgeConfig is a validated snapshot; callers must treat returned snapshots as immutable.
type EdgeConfig struct {
	Project    string `json:"project"`
	SigningKey struct {
		Kid string `json:"kid"`
		Key []byte `json:"-"`
	} `json:"-"`
	AllowedOrigins []string `json:"allowed_origins"`
	TokenTTLSecs   int64    `json:"token_ttl_secs"`
	Consent        struct {
		Mode string `json:"mode"`
	} `json:"consent"`
	SDK *struct {
		Path      string `json:"path"`
		Integrity string `json:"integrity"`
	} `json:"sdk"`
	RemoteConfig *RemoteConfigClaims `json:"-"`
	MaxAgeSecs   int64               `json:"max_age_secs"`
}

// EdgeConfigCache performs no I/O until Get. Wire one cache per gateway into routing
// and injection; Get returns false when no fresh or bounded-stale snapshot exists.
// An injected client and clock may be nil to use the standard defaults.
type EdgeConfigCache struct {
	endpoint, credential            string
	timeout                         time.Duration
	client                          *http.Client
	now                             func() time.Time
	mu                              sync.Mutex
	inflight                        chan struct{}
	config                          *EdgeConfig
	freshUntil, staleUntil, retryAt time.Time
}

// NewEdgeConfigCache accepts an API base URL and bounds every fetch by timeout.
func NewEdgeConfigCache(apiURL, credential string, timeout time.Duration, client *http.Client, now func() time.Time) (*EdgeConfigCache, error) {
	u, err := url.Parse(apiURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || credential == "" || strings.ContainsAny(credential, "\r\n") || timeout <= 0 {
		return nil, errors.New("invalid edge configuration client settings")
	}
	if client == nil {
		client = http.DefaultClient
	}
	if now == nil {
		now = time.Now
	}
	return &EdgeConfigCache{endpoint: strings.TrimRight(apiURL, "/") + "/api/v1/edge/config", credential: credential, timeout: timeout, client: client, now: now}, nil
}

// Get coalesces concurrent fetches, caches failures for five seconds, and serves
// stale snapshots on failure for at most 600 seconds beyond their freshness.
func (c *EdgeConfigCache) Get(ctx context.Context) (*EdgeConfig, bool) {
	for {
		c.mu.Lock()
		now := c.now()
		if c.config != nil && now.Before(c.freshUntil) {
			config := c.config
			c.mu.Unlock()
			return config, true
		}
		if now.Before(c.retryAt) {
			config := c.config
			ok := config != nil && now.Before(c.staleUntil)
			c.mu.Unlock()
			if !ok {
				return nil, false
			}
			return config, true
		}
		if wait := c.inflight; wait != nil {
			c.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, false
			}
		}
		c.inflight = make(chan struct{})
		c.mu.Unlock()
		config, err := c.fetch(ctx)
		c.mu.Lock()
		now = c.now()
		if err == nil {
			sdkPath := ""
			if config.SDK != nil {
				sdkPath = config.SDK.Path
			}
			c.mu.Unlock()
			caddy.Log().Info("DIAG edge config fetched", zap.String("project", config.Project), zap.String("sdk", sdkPath), zap.Int64("ttl", config.TokenTTLSecs), zap.String("consent", config.Consent.Mode), zap.Strings("origins", config.AllowedOrigins))
			c.mu.Lock()
			c.config = config
			c.freshUntil = now.Add(time.Duration(config.MaxAgeSecs) * time.Second)
			c.staleUntil = c.freshUntil.Add(600 * time.Second)
			c.retryAt = time.Time{}
		} else {
			c.mu.Unlock()
			caddy.Log().Info("DIAG edge config fetch failed", zap.String("endpoint", c.endpoint), zap.Error(err))
			c.mu.Lock()
			c.retryAt = now.Add(5 * time.Second)
		}
		close(c.inflight)
		c.inflight = nil
		result := c.config
		ok := result != nil && (err == nil || now.Before(c.staleUntil))
		c.mu.Unlock()
		if !ok {
			return nil, false
		}
		return result, true
	}
}

var sdkPathPattern = regexp.MustCompile(`^/_turmeric/s/[0-9a-f]{16}\.js$`)
var sdkIntegrityPattern = regexp.MustCompile(`^sha384-[A-Za-z0-9+/]{64}$`)

func (c *EdgeConfigCache) fetch(ctx context.Context) (*EdgeConfig, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.credential)
	// Redirects must not forward the edge credential to another endpoint.
	client := *c.client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("edge configuration unavailable: status %d", response.StatusCode)
	}
	const maxBody = 1 << 20
	data, err := io.ReadAll(io.LimitReader(response.Body, maxBody+1))
	if err != nil || len(data) > maxBody {
		return nil, errors.New("invalid edge configuration body")
	}
	return decodeEdgeConfig(data)
}

func decodeEdgeConfig(data []byte) (*EdgeConfig, error) {
	invalid := errors.New("invalid edge configuration")
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil {
		return nil, invalid
	}
	for _, name := range []string{"v", "project", "signing_key", "allowed_origins", "token_ttl_secs", "consent", "sdk", "remote_config", "max_age_secs"} {
		value, ok := fields[name]
		if !ok || (name != "sdk" && strings.TrimSpace(string(value)) == "null") {
			return nil, invalid
		}
	}
	var wire struct {
		V          int `json:"v"`
		SigningKey struct {
			Kid string `json:"kid"`
			Key string `json:"key"`
		} `json:"signing_key"`
		RemoteConfig string `json:"remote_config"`
		*EdgeConfig
	}
	config := new(EdgeConfig)
	wire.EdgeConfig = config
	if json.Unmarshal(data, &wire) != nil || wire.V != 1 || config.Project == "" || wire.SigningKey.Kid == "" || config.TokenTTLSecs <= 0 || config.MaxAgeSecs < 0 || config.MaxAgeSecs > int64((1<<63-1)/int64(time.Second))-600 || config.Consent.Mode != "opt_in" {
		return nil, invalid
	}
	key, err := DecodeKey(wire.SigningKey.Key)
	if err != nil {
		return nil, invalid
	}
	seen := make(map[string]bool)
	for _, origin := range config.AllowedOrigins {
		u, err := url.Parse(origin)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || strings.ContainsAny(origin, "?#") || seen[origin] {
			return nil, invalid
		}
		seen[origin] = true
	}
	if config.SDK != nil && (!sdkPathPattern.MatchString(config.SDK.Path) || !sdkIntegrityPattern.MatchString(config.SDK.Integrity)) {
		return nil, invalid
	}
	claims, err := VerifyRemoteConfig(wire.RemoteConfig, func(kid string) ([]byte, error) {
		if kid != wire.SigningKey.Kid {
			return nil, ErrUnknownKid
		}
		return key, nil
	}, config.Project)
	if err != nil {
		return nil, err
	}
	config.SigningKey.Kid = wire.SigningKey.Kid
	config.SigningKey.Key = key
	config.RemoteConfig = claims
	return config, nil
}
