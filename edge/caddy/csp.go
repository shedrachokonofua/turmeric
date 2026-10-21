package turmeric

import (
	"net"
	"net/http"
	"net/url"
	"strings"
)

// CSPDecision represents the outcome of evaluating and rewriting CSP policies.
type CSPDecision struct {
	Allowed         bool
	Nonce           string
	ModifiedHeaders map[string][]string // Updated headers if policies were modified
}

type parsedDirective struct {
	Name   string
	Values []string
}

type parsedPolicy struct {
	headerName string
	valIndex   int
	subIndex   int
	raw        string
	directives []parsedDirective

	effectiveIdx int // index into directives of effective directive, or -1 if none
}

type directiveAnalysis struct {
	permitsSameOrigin bool
	hasNone           bool
	hasUnsafeInline   bool
	nonces            []string
	hashes            []string
}

// PrepareCSP processes Content-Security-Policy and Content-Security-Policy-Report-Only headers.
// It checks whether injection is permitted, determines if an applicable nonce can be reused,
// and adds the SRI hash only to restrictive applicable directives that need it.
func PrepareCSP(header http.Header, origin string, integrity string) CSPDecision {
	enforced := header.Values("Content-Security-Policy")
	reportOnly := header.Values("Content-Security-Policy-Report-Only")

	if len(enforced) == 0 && len(reportOnly) == 0 {
		return CSPDecision{Allowed: true}
	}

	var policies []*parsedPolicy

	parseHeaderList := func(headerName string, values []string) {
		for vIdx, val := range values {
			subPolicies := splitPolicies(val)
			for sIdx, sub := range subPolicies {
				pol := parsePolicy(headerName, vIdx, sIdx, sub)
				policies = append(policies, pol)
			}
		}
	}

	parseHeaderList("Content-Security-Policy", enforced)
	parseHeaderList("Content-Security-Policy-Report-Only", reportOnly)

	// Clean integrity string for CSP (quoted)
	sriSource := integrity
	if !strings.HasPrefix(sriSource, "'") {
		sriSource = "'" + sriSource + "'"
	}

	// Step 1: Analyze each policy
	analyses := make([]directiveAnalysis, len(policies))
	var requiredNonceSets [][]string
	var candidateNonces []string

	for i, pol := range policies {
		if pol.effectiveIdx == -1 {
			// No effective script directive; unrestricted by this policy.
			analyses[i] = directiveAnalysis{permitsSameOrigin: true}
			continue
		}

		dir := pol.directives[pol.effectiveIdx]
		pa := analyzeDirective(dir, origin, sriSource)
		analyses[i] = pa

		if pa.hasNone {
			// none => skip injection
			return CSPDecision{Allowed: false}
		}

		if len(pa.nonces) > 0 {
			candidateNonces = append(candidateNonces, pa.nonces...)
			if !pa.permitsSameOrigin {
				requiredNonceSets = append(requiredNonceSets, pa.nonces)
			}
		}
	}

	// Step 2: Determine nonce to reuse if applicable
	var selectedNonce string
	if len(requiredNonceSets) > 0 {
		// Find intersection of all required nonce sets
		common := requiredNonceSets[0]
		for _, set := range requiredNonceSets[1:] {
			var nextCommon []string
			for _, n1 := range common {
				for _, n2 := range set {
					if n1 == n2 {
						nextCommon = append(nextCommon, n1)
						break
					}
				}
			}
			common = nextCommon
			if len(common) == 0 {
				break
			}
		}

		if len(common) == 0 {
			// Incompatible nonces cannot be safely satisfied
			return CSPDecision{Allowed: false}
		}
		selectedNonce = common[0]
	} else if len(candidateNonces) > 0 {
		// No policy strictly requires a nonce, but one or more policies provide applicable nonces.
		// Reuse the first applicable nonce if it doesn't conflict.
		selectedNonce = candidateNonces[0]
	}

	// Step 3: Now re-evaluate which policies are satisfied and which need SRI hash
	modified := false
	for i, pol := range policies {
		if pol.effectiveIdx == -1 {
			continue
		}

		pa := analyses[i]

		// Check if satisfied by same-origin allowance
		if pa.permitsSameOrigin {
			// A policy already permitting the same-origin script through self/matching host/scheme is untouched.
			continue
		}

		// Check if satisfied by selectedNonce
		satisfiedByNonce := false
		if selectedNonce != "" {
			for _, n := range pa.nonces {
				if n == selectedNonce {
					satisfiedByNonce = true
					break
				}
			}
		}

		if satisfiedByNonce {
			// Satisfied by nonce reuse; untouched
			continue
		}

		// Check if already has the SRI hash
		for _, h := range pa.hashes {
			if h == sriSource {
				satisfiedByNonce = true
				break
			}
		}
		if satisfiedByNonce {
			continue
		}

		// If the directive relies on unsafe-inline without existing nonce or hash,
		// adding a hash/nonce source would disable unsafe-inline in CSP3.
		if pa.hasUnsafeInline && len(pa.nonces) == 0 && len(pa.hashes) == 0 {
			return CSPDecision{Allowed: false}
		}

		// Otherwise add the SRI hash to the restrictive applicable directive
		pol.directives[pol.effectiveIdx].Values = append(pol.directives[pol.effectiveIdx].Values, sriSource)
		modified = true
	}

	res := CSPDecision{
		Allowed: true,
		Nonce:   selectedNonce,
	}

	if modified {
		res.ModifiedHeaders = reconstructHeaders(policies, header)
	}

	return res
}

func splitPolicies(headerVal string) []string {
	var policies []string
	var cur strings.Builder
	inQuote := false

	for i := 0; i < len(headerVal); i++ {
		ch := headerVal[i]
		if ch == '\'' {
			inQuote = !inQuote
		}
		if ch == ',' && !inQuote {
			policies = append(policies, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteByte(ch)
	}
	if cur.Len() > 0 {
		policies = append(policies, cur.String())
	}
	return policies
}

func parsePolicy(headerName string, vIdx, sIdx int, raw string) *parsedPolicy {
	pol := &parsedPolicy{
		headerName:   headerName,
		valIndex:     vIdx,
		subIndex:     sIdx,
		raw:          raw,
		effectiveIdx: -1,
	}

	parts := strings.Split(raw, ";")
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) == 0 {
			continue
		}
		name := strings.ToLower(fields[0])
		values := fields[1:]
		pol.directives = append(pol.directives, parsedDirective{
			Name:   name,
			Values: values,
		})
	}

	// Determine effective directive: script-src-elem then script-src then default-src
	findDir := func(name string) int {
		for i, d := range pol.directives {
			if d.Name == name {
				return i
			}
		}
		return -1
	}

	if idx := findDir("script-src-elem"); idx != -1 {
		pol.effectiveIdx = idx
	} else if idx := findDir("script-src"); idx != -1 {
		pol.effectiveIdx = idx
	} else if idx := findDir("default-src"); idx != -1 {
		pol.effectiveIdx = idx
	}

	return pol
}

// analyzeDirective inspects a single parsed directive.
func analyzeDirective(dir parsedDirective, origin string, sriSource string) directiveAnalysis {
	var da directiveAnalysis

	u, _ := url.Parse(origin)
	originScheme := ""
	originHost := ""
	originPort := ""
	if u != nil {
		originScheme = strings.ToLower(u.Scheme)
		originHost = strings.ToLower(u.Hostname())
		originPort = u.Port()
	}

	for _, rawVal := range dir.Values {
		val := strings.ToLower(rawVal)
		if val == "'none'" {
			da.hasNone = true
		} else if val == "'unsafe-inline'" {
			da.hasUnsafeInline = true
		} else if strings.HasPrefix(val, "'nonce-") && strings.HasSuffix(val, "'") && len(val) > 8 {
			// Extract actual case-preserving nonce from rawVal
			nonce := rawVal[7 : len(rawVal)-1]
			da.nonces = append(da.nonces, nonce)
		} else if (strings.HasPrefix(val, "'sha256-") || strings.HasPrefix(val, "'sha384-") || strings.HasPrefix(val, "'sha512-")) && strings.HasSuffix(val, "'") {
			da.hashes = append(da.hashes, rawVal)
		}

		if matchOrigin(val, originScheme, originHost, originPort) {
			da.permitsSameOrigin = true
		}
	}

	return da
}

func matchOrigin(token, originScheme, originHost, originPort string) bool {
	if token == "'*'" || token == "*" {
		return true
	}
	if token == "'self'" {
		return true
	}
	if token == originScheme+":" {
		return true
	}

	// Check URL-like token or host[:port]
	target := token
	tokenScheme := ""
	if strings.Contains(target, "://") {
		parts := strings.SplitN(target, "://", 2)
		tokenScheme = parts[0]
		target = parts[1]
	}
	if tokenScheme != "" && tokenScheme != originScheme {
		return false
	}

	// Remove trailing path or slash if present
	if slashIdx := strings.Index(target, "/"); slashIdx != -1 {
		target = target[:slashIdx]
	}

	tokenHost := target
	tokenPort := ""
	if h, p, err := net.SplitHostPort(target); err == nil {
		tokenHost = h
		tokenPort = p
	}

	if tokenPort != "" && tokenPort != originPort {
		// Port mismatch (unless tokenPort is wildcard)
		if tokenPort != "*" {
			return false
		}
	}

	return matchHostname(tokenHost, originHost)
}

func matchHostname(pattern, host string) bool {
	if pattern == host {
		return true
	}
	if strings.HasPrefix(pattern, "*.") {
		suffix := strings.TrimPrefix(pattern, "*")
		if strings.HasSuffix(host, suffix) && host != strings.TrimPrefix(pattern, "*.") {
			return true
		}
	}
	return false
}

func reconstructHeaders(policies []*parsedPolicy, origHeaders http.Header) map[string][]string {
	res := make(map[string][]string)

	for _, hName := range []string{"Content-Security-Policy", "Content-Security-Policy-Report-Only"} {
		vals := origHeaders.Values(hName)
		if len(vals) == 0 {
			continue
		}
		newVals := make([]string, len(vals))
		copy(newVals, vals)

		for vIdx := range newVals {
			var polStrs []string
			for _, pol := range policies {
				if pol.headerName == hName && pol.valIndex == vIdx {
					var dirParts []string
					for _, d := range pol.directives {
						if len(d.Values) > 0 {
							dirParts = append(dirParts, d.Name+" "+strings.Join(d.Values, " "))
						} else {
							dirParts = append(dirParts, d.Name)
						}
					}
					polStrs = append(polStrs, strings.Join(dirParts, "; "))
				}
			}
			if len(polStrs) > 0 {
				newVals[vIdx] = strings.Join(polStrs, ", ")
			}
		}
		res[hName] = newVals
	}

	return res
}
