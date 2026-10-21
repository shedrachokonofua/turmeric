package turmeric

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"strings"
)

const (
	Prefix       = "tmt1"
	LeewaySecs   = 60
	MinKeyLength = 32
)

var (
	ErrMalformed      = errors.New("token is malformed")
	ErrUnknownKid     = errors.New("unknown signing key id")
	ErrBadSignature   = errors.New("token signature does not match")
	ErrExpired        = errors.New("token has expired")
	ErrNotYetValid    = errors.New("token is not yet valid")
	ErrOriginMismatch = errors.New("token origin is not allowed")
)

// Claims represents the claims carried in a tmt1 token.
// The JSON serialization order matches the authoritative specification:
// kid, project, origin, session_id, user (omitted when empty), iat, exp.
type Claims struct {
	Kid       string `json:"kid"`
	Project   string `json:"project"`
	Origin    string `json:"origin"`
	SessionID string `json:"session_id"`
	User      string `json:"user,omitempty"`
	Iat       int64  `json:"iat"`
	Exp       int64  `json:"exp"`
}

// KeyLookup returns the secret key bytes for the given kid.
type KeyLookup func(kid string) ([]byte, error)

// DecodeKey decodes a base64url signing key and rejects keys shorter than 32 bytes.
func DecodeKey(b64url string) ([]byte, error) {
	key, err := base64.RawURLEncoding.DecodeString(b64url)
	if err != nil {
		return nil, ErrMalformed
	}
	if len(key) < MinKeyLength {
		return nil, ErrMalformed
	}
	return key, nil
}

// Mint serializes claims and computes the HMAC-SHA256 signature over "tmt1.<payload>".
func Mint(claims Claims, key []byte) (string, error) {
	data, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(data)
	signingInput := Prefix + "." + payload
	h := hmac.New(sha256.New, key)
	h.Write([]byte(signingInput))
	sig := base64.RawURLEncoding.EncodeToString(h.Sum(nil))
	return signingInput + "." + sig, nil
}

// Verify validates token in the authoritative order:
// 1. Parse (tmt1 prefix, payload base64url and JSON, signature base64url).
// 2. Kid lookup.
// 3. MAC comparison in constant time over received tmt1.<payload> bytes.
// 4. Time validity with 60s leeway.
// 5. Origin equality (if expectedOrigin is non-empty).
func Verify(token string, keyLookup KeyLookup, nowUnix int64, expectedOrigin string) (*Claims, error) {
	lastDot := strings.LastIndex(token, ".")
	if lastDot == -1 {
		return nil, ErrMalformed
	}
	signingInput := token[:lastDot]
	sigB64 := token[lastDot+1:]

	firstDot := strings.Index(signingInput, ".")
	if firstDot == -1 {
		return nil, ErrMalformed
	}
	prefix := signingInput[:firstDot]
	payloadB64 := signingInput[firstDot+1:]

	if prefix != Prefix || payloadB64 == "" || sigB64 == "" {
		return nil, ErrMalformed
	}

	payload, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return nil, ErrMalformed
	}

	sig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return nil, ErrMalformed
	}

	var claims Claims
	dec := json.NewDecoder(strings.NewReader(string(payload)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&claims); err != nil {
		return nil, ErrMalformed
	}
	if dec.More() {
		return nil, ErrMalformed
	}
	if claims.Kid == "" || claims.Project == "" || claims.Origin == "" || claims.SessionID == "" {
		return nil, ErrMalformed
	}

	key, err := keyLookup(claims.Kid)
	if err != nil || len(key) == 0 {
		return nil, ErrUnknownKid
	}
	if len(key) < MinKeyLength {
		return nil, ErrMalformed
	}

	h := hmac.New(sha256.New, key)
	h.Write([]byte(signingInput))
	expectedSig := h.Sum(nil)

	if subtle.ConstantTimeCompare(sig, expectedSig) != 1 {
		return nil, ErrBadSignature
	}

	var expWithLeeway int64
	if claims.Exp > math.MaxInt64-LeewaySecs {
		expWithLeeway = math.MaxInt64
	} else {
		expWithLeeway = claims.Exp + LeewaySecs
	}
	if nowUnix > expWithLeeway {
		return nil, ErrExpired
	}

	var iatWithLeeway int64
	if claims.Iat < math.MinInt64+LeewaySecs {
		iatWithLeeway = math.MinInt64
	} else {
		iatWithLeeway = claims.Iat - LeewaySecs
	}
	if nowUnix < iatWithLeeway {
		return nil, ErrNotYetValid
	}

	if expectedOrigin != "" && claims.Origin != expectedOrigin {
		return nil, ErrOriginMismatch
	}

	return &claims, nil
}
