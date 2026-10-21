package turmeric

import (
	"bytes"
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
	if strings.ContainsAny(b64url, "\r\n") {
		return nil, ErrMalformed
	}
	key, err := base64.RawURLEncoding.Strict().DecodeString(b64url)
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
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(claims); err != nil {
		return "", err
	}
	// encoding/json escapes JavaScript separators even with HTML escaping disabled;
	// serde_json emits their UTF-8 bytes. Match the reference token bytes.
	serialized := bytes.TrimSuffix(data.Bytes(), []byte("\n"))
	normalized := make([]byte, 0, len(serialized))
	for i := 0; i < len(serialized); i++ {
		if serialized[i] != '\\' || i+1 == len(serialized) {
			normalized = append(normalized, serialized[i])
			continue
		}
		if i+5 < len(serialized) && serialized[i+1] == 'u' &&
			string(serialized[i+2:i+5]) == "202" && (serialized[i+5] == '8' || serialized[i+5] == '9') {
			normalized = append(normalized, 0xe2, 0x80, 0xa8+serialized[i+5]-'8')
			i += 5
			continue
		}
		normalized = append(normalized, serialized[i], serialized[i+1])
		i++
	}
	serialized = normalized
	payload := base64.RawURLEncoding.EncodeToString(serialized)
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

	if strings.ContainsAny(payloadB64+sigB64, "\r\n") {
		return nil, ErrMalformed
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(payloadB64)
	if err != nil {
		return nil, ErrMalformed
	}

	sig, err := base64.RawURLEncoding.Strict().DecodeString(sigB64)
	if err != nil {
		return nil, ErrMalformed
	}

	var claims Claims
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, ErrMalformed
	}
	for name, target := range map[string]any{
		"kid": &claims.Kid, "project": &claims.Project,
		"origin": &claims.Origin, "session_id": &claims.SessionID,
		"iat": &claims.Iat, "exp": &claims.Exp,
	} {
		value, exists := fields[name]
		if !exists || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return nil, ErrMalformed
		}
		if err := json.Unmarshal(value, target); err != nil {
			return nil, ErrMalformed
		}
	}
	if user, exists := fields["user"]; exists {
		if err := json.Unmarshal(user, &claims.User); err != nil {
			return nil, ErrMalformed
		}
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
