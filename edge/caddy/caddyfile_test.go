package turmeric

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/caddyserver/caddy/v2/caddyconfig"
	_ "github.com/caddyserver/caddy/v2/caddyconfig/httpcaddyfile"
	_ "github.com/caddyserver/caddy/v2/modules/caddyhttp/encode"
	_ "github.com/caddyserver/caddy/v2/modules/caddyhttp/encode/gzip"
	_ "github.com/caddyserver/caddy/v2/modules/caddyhttp/headers"
	_ "github.com/caddyserver/caddy/v2/modules/caddyhttp/reverseproxy"
	_ "github.com/caddyserver/caddy/v2/modules/caddyhttp/reverseproxy/forwardauth"
)

type serverConfig struct {
	Listen []string `json:"listen"`
	Routes []struct {
		Handle []struct {
			Handler string `json:"handler"`
			Routes  []struct {
				Handle []json.RawMessage `json:"handle"`
			} `json:"routes"`
		} `json:"handle"`
	} `json:"routes"`
}

type handlerMeta struct {
	Handler   string `json:"handler"`
	Upstreams []struct {
		Dial string `json:"dial"`
	} `json:"upstreams"`
	API        string `json:"api"`
	Credential string `json:"credential"`
	Ingest     string `json:"ingest"`
	Project    string `json:"project"`
}

func extractHandlers(srv serverConfig) ([]handlerMeta, error) {
	var list []handlerMeta
	for _, route := range srv.Routes {
		for _, h := range route.Handle {
			if h.Handler == "subroute" {
				for _, subRoute := range h.Routes {
					for _, rawHandle := range subRoute.Handle {
						var meta handlerMeta
						if err := json.Unmarshal(rawHandle, &meta); err != nil {
							return nil, err
						}
						list = append(list, meta)
					}
				}
			}
		}
	}
	return list, nil
}

func TestAdaptE2ECaddyfile(t *testing.T) {
	path := filepath.Join("testdata", "Caddyfile.e2e")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}

	t.Setenv("TURMERIC_E2E_PROJECT_ID", testProjectID)
	t.Setenv("TURMERIC_E2E_EDGE_CREDENTIAL", "test-credential")
	t.Setenv("TURMERIC_E2E_PROJECT_B_ID", testProjectBID)
	t.Setenv("TURMERIC_E2E_PROJECT_B_EDGE_CREDENTIAL", "test-credential-b")

	adapter := caddyconfig.GetAdapter("caddyfile")
	if adapter == nil {
		t.Fatal("caddyfile adapter not found")
	}

	jsonBytes, warnings, err := adapter.Adapt(body, map[string]any{"filename": "Caddyfile.e2e"})
	if err != nil {
		t.Fatalf("failed to adapt %s: %v", path, err)
	}
	if len(warnings) > 0 {
		t.Logf("warnings: %+v", warnings)
	}

	var root struct {
		Apps struct {
			HTTP struct {
				Servers map[string]serverConfig `json:"servers"`
			} `json:"http"`
		} `json:"apps"`
	}
	if err := json.Unmarshal(jsonBytes, &root); err != nil {
		t.Fatalf("failed to unmarshal adapted JSON: %v", err)
	}

	servers := root.Apps.HTTP.Servers

	var srv4174, srv4175, srv4176, srv4177 serverConfig
	for _, srv := range servers {
		for _, l := range srv.Listen {
			if l == ":4174" {
				srv4174 = srv
			} else if l == ":4175" {
				srv4175 = srv
			} else if l == ":4176" {
				srv4176 = srv
			} else if l == ":4177" {
				srv4177 = srv
			}
		}
	}

	if len(srv4174.Listen) == 0 {
		t.Fatal("server for port 4174 not found")
	}
	if len(srv4175.Listen) == 0 {
		t.Fatal("server for port 4175 not found")
	}
	if len(srv4177.Listen) == 0 {
		t.Fatal("server for port 4177 not found")
	}
	// Verify srv4174 middleware order: forward_auth's reverse_proxy -> turmeric -> final upstream reverse_proxy
	handlers4174, err := extractHandlers(srv4174)
	if err != nil {
		t.Fatalf("extracting handlers for 4174: %v", err)
	}
	if len(handlers4174) < 3 {
		t.Fatalf("expected at least 3 handlers in 4174, got %d: %+v", len(handlers4174), handlers4174)
	}

	// First should be forward_auth (reverse_proxy dialing 127.0.0.1:4181)
	if handlers4174[0].Handler != "reverse_proxy" || len(handlers4174[0].Upstreams) == 0 || handlers4174[0].Upstreams[0].Dial != "127.0.0.1:4181" {
		t.Fatalf("expected first handler in 4174 to be forward_auth reverse_proxy dialing 127.0.0.1:4181, got %+v", handlers4174[0])
	}
	// Second should be turmeric
	if handlers4174[1].Handler != "turmeric" {
		t.Fatalf("expected second handler in 4174 to be turmeric, got %+v", handlers4174[1])
	}
	if handlers4174[1].Project != testProjectID || handlers4174[1].Credential != "test-credential" {
		t.Fatalf("4174 did not use the harness identity: %+v", handlers4174[1])
	}
	// Third should be final upstream reverse_proxy dialing 127.0.0.1:4180
	if handlers4174[2].Handler != "reverse_proxy" || len(handlers4174[2].Upstreams) == 0 || handlers4174[2].Upstreams[0].Dial != "127.0.0.1:4180" {
		t.Fatalf("expected third handler in 4174 to be reverse_proxy dialing 127.0.0.1:4180, got %+v", handlers4174[2])
	}

	// The child origin must retain the parent's authentication/injection chain.
	handlers4176, err := extractHandlers(srv4176)
	if err != nil {
		t.Fatalf("extracting handlers for 4176: %v", err)
	}
	if !reflect.DeepEqual(handlers4174, handlers4176) {
		t.Fatalf("child origin middleware differs from parent: %+v", handlers4176)
	}

	// Verify srv4175 middleware order: turmeric -> final upstream reverse_proxy
	handlers4175, err := extractHandlers(srv4175)
	if err != nil {
		t.Fatalf("extracting handlers for 4175: %v", err)
	}
	if len(handlers4175) < 2 {
		t.Fatalf("expected at least 2 handlers in 4175, got %d: %+v", len(handlers4175), handlers4175)
	}
	if handlers4175[0].Handler != "turmeric" {
		t.Fatalf("expected first handler in 4175 to be turmeric, got %+v", handlers4175[0])
	}
	if handlers4175[0].Project != testProjectID || handlers4175[0].Credential != "test-credential" {
		t.Fatalf("4175 did not use the harness identity: %+v", handlers4175[0])
	}
	if handlers4175[1].Handler != "reverse_proxy" || len(handlers4175[1].Upstreams) == 0 || handlers4175[1].Upstreams[0].Dial != "127.0.0.1:4180" {
		t.Fatalf("expected second handler in 4175 to be reverse_proxy dialing 127.0.0.1:4180, got %+v", handlers4175[1])
	}

	// 4177 is a distinct project: same chain, different directive UUID and credential.
	handlers4177, err := extractHandlers(srv4177)
	if err != nil {
		t.Fatalf("extracting handlers for 4177: %v", err)
	}
	if len(handlers4177) < 3 || handlers4177[1].Handler != "turmeric" {
		t.Fatalf("expected the 4174 chain on 4177, got %+v", handlers4177)
	}
	if handlers4177[1].Project != testProjectBID || handlers4177[1].Credential != "test-credential-b" {
		t.Fatalf("4177 did not use project B's identity: %+v", handlers4177[1])
	}
	if handlers4177[1].Project == handlers4174[1].Project || handlers4177[1].Credential == handlers4174[1].Credential {
		t.Fatalf("4177 reused project A's identity: %+v", handlers4177[1])
	}
}

func TestEncodeOrder(t *testing.T) {
	caddyfileInput := `http://127.0.0.1:4174 {
		encode gzip
		turmeric {
			api http://127.0.0.1:8082
			credential e2e-edge-credential-0001
			project 8c7c1e2a-5b3d-4f6e-9a0b-1c2d3e4f5a6b
			ingest http://127.0.0.1:8081
		}
		reverse_proxy 127.0.0.1:4180
	}`

	adapter := caddyconfig.GetAdapter("caddyfile")
	jsonBytes, _, err := adapter.Adapt([]byte(caddyfileInput), map[string]any{"filename": "Caddyfile"})
	if err != nil {
		t.Fatalf("adapt failed: %v", err)
	}

	var root struct {
		Apps struct {
			HTTP struct {
				Servers map[string]serverConfig `json:"servers"`
			} `json:"http"`
		} `json:"apps"`
	}
	if err := json.Unmarshal(jsonBytes, &root); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	var srv serverConfig
	for _, s := range root.Apps.HTTP.Servers {
		srv = s
		break
	}

	handlers, err := extractHandlers(srv)
	if err != nil {
		t.Fatalf("extracting handlers: %v", err)
	}
	if len(handlers) < 3 {
		t.Fatalf("expected at least 3 handlers, got %d: %+v", len(handlers), handlers)
	}

	// Verify order: encode -> turmeric -> reverse_proxy (outer compression wraps transformed output)
	if handlers[0].Handler != "encode" {
		t.Fatalf("expected first handler to be encode, got %s", handlers[0].Handler)
	}
	if handlers[1].Handler != "turmeric" {
		t.Fatalf("expected second handler to be turmeric, got %s", handlers[1].Handler)
	}
	if handlers[2].Handler != "reverse_proxy" {
		t.Fatalf("expected third handler to be reverse_proxy, got %s", handlers[2].Handler)
	}
}

func TestMalformedBlocks(t *testing.T) {
	cases := []struct {
		name        string
		caddyfile   string
		errContains string
	}{
		{
			name: "missing project",
			caddyfile: `http://localhost {
				turmeric {
					api http://localhost:8082
					credential secret
					ingest http://localhost:8081
				}
			}`,
			errContains: "project UUID is required",
		},
		{
			name: "unexpected arg on directive",
			caddyfile: `http://localhost {
				turmeric unexpected {
					api http://localhost:8082
				}
			}`,
			errContains: "wrong argument count",
		},
		{
			name: "unknown subdirective",
			caddyfile: `http://localhost {
				turmeric {
					unknown_sub foo
				}
			}`,
			errContains: "unrecognized turmeric subdirective",
		},
		{
			name: "missing arg for api",
			caddyfile: `http://localhost {
				turmeric {
					api
				}
			}`,
			errContains: "wrong argument count",
		},
		{
			name: "extra arg for api",
			caddyfile: `http://localhost {
				turmeric {
					api http://localhost:8082 extra
				}
			}`,
			errContains: "wrong argument count",
		},
		{
			name: "missing identity_headers args",
			caddyfile: `http://localhost {
				turmeric {
					identity_headers
				}
			}`,
			errContains: "wrong argument count",
		},
		{
			name: "invalid timeout",
			caddyfile: `http://localhost {
				turmeric {
					timeout not-a-duration
				}
			}`,
			errContains: "invalid timeout",
		},
	}

	adapter := caddyconfig.GetAdapter("caddyfile")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := adapter.Adapt([]byte(tc.caddyfile), map[string]any{"filename": "Caddyfile"})
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errContains)
			}
			if !strings.Contains(err.Error(), tc.errContains) {
				t.Fatalf("expected error containing %q, got: %v", tc.errContains, err)
			}
		})
	}
}
