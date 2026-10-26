package turmeric

import (
	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/caddyconfig/httpcaddyfile"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
)

func init() {
	caddy.RegisterModule(Handler{})
	httpcaddyfile.RegisterHandlerDirective("turmeric", parseCaddyfile)
	httpcaddyfile.RegisterDirectiveOrder("turmeric", httpcaddyfile.After, "encode")
}

func parseCaddyfile(h httpcaddyfile.Helper) (caddyhttp.MiddlewareHandler, error) {
	handler := new(Handler)
	if err := handler.UnmarshalCaddyfile(h.Dispenser); err != nil {
		return nil, err
	}
	return handler, nil
}

// UnmarshalCaddyfile sets up the Handler from Caddyfile tokens.
func (h *Handler) UnmarshalCaddyfile(d *caddyfile.Dispenser) error {
	d.Next()

	if d.NextArg() {
		return d.ArgErr()
	}

	for d.NextBlock(0) {
		sub := d.Val()
		switch sub {
		case "api":
			if !d.AllArgs(&h.API) {
				return d.ArgErr()
			}
		case "credential":
			if !d.AllArgs(&h.Credential) {
				return d.ArgErr()
			}
		case "project":
			if !d.AllArgs(&h.Project) {
				return d.ArgErr()
			}
		case "ingest":
			if !d.AllArgs(&h.Ingest) {
				return d.ArgErr()
			}
		case "identity_headers":
			args := d.RemainingArgs()
			if len(args) == 0 {
				return d.ArgErr()
			}
			h.IdentityHeaders = args
		case "release":
			if !d.AllArgs(&h.Release) {
				return d.ArgErr()
			}
		case "release_header":
			if !d.AllArgs(&h.ReleaseHeader) {
				return d.ArgErr()
			}
		case "consent_cookie":
			if !d.AllArgs(&h.ConsentCookie) {
				return d.ArgErr()
			}
		case "timeout":
			var val string
			if !d.AllArgs(&val) {
				return d.ArgErr()
			}
			dur, err := caddy.ParseDuration(val)
			if err != nil {
				return d.Errf("invalid timeout %q: %v", val, err)
			}
			h.Timeout = caddy.Duration(dur)
		default:
			return d.Errf("unrecognized turmeric subdirective %q", sub)
		}
	}

	if h.Project == "" {
		return d.Err("project UUID is required")
	}

	return nil
}

var _ caddyfile.Unmarshaler = (*Handler)(nil)
