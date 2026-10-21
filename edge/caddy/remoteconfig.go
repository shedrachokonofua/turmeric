package turmeric

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

var ErrProjectMismatch = errors.New("remote config project does not match")

// RemoteConfigClaims uses the authoritative kid/project/version/iat/config order.
type RemoteConfigClaims struct {
	Kid     string          `json:"kid"`
	Project string          `json:"project"`
	Version uint32          `json:"version"`
	Iat     int64           `json:"iat"`
	Config  json.RawMessage `json:"config"`
}

// SignRemoteConfig signs compact claims with the caller's key for Kid.
func SignRemoteConfig(claims RemoteConfigClaims, key []byte) (string, error) {
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(claims); err != nil {
		return "", err
	}
	payload := bytes.TrimSuffix(data.Bytes(), []byte("\n"))
	input := "tmc1." + base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

// VerifyRemoteConfig checks parsing, key lookup, received-byte MAC, then project.
// Unknown claims are ignored and no configuration policy or time limit is applied.
func VerifyRemoteConfig(doc string, keyFor KeyLookup, project string) (*RemoteConfigClaims, error) {
	lastDot := strings.LastIndex(doc, ".")
	if lastDot < 0 {
		return nil, ErrMalformed
	}
	input, signature := doc[:lastDot], doc[lastDot+1:]
	if !strings.HasPrefix(input, "tmc1.") || len(input) == len("tmc1.") || signature == "" || strings.ContainsAny(doc, "\r\n") {
		return nil, ErrMalformed
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(input[len("tmc1."):])
	if err != nil {
		return nil, ErrMalformed
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(signature)
	if err != nil {
		return nil, ErrMalformed
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, ErrMalformed
	}
	var claims RemoteConfigClaims
	for name, target := range map[string]any{
		"kid": &claims.Kid, "project": &claims.Project,
		"version": &claims.Version, "iat": &claims.Iat,
	} {
		value, exists := fields[name]
		if !exists || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return nil, ErrMalformed
		}
		if err := json.Unmarshal(value, target); err != nil {
			return nil, ErrMalformed
		}
	}
	if claims.Kid == "" || claims.Project == "" {
		return nil, ErrMalformed
	}
	config, exists := fields["config"]
	if !exists {
		return nil, ErrMalformed
	}
	claims.Config = config
	key, err := keyFor(claims.Kid)
	if err != nil {
		return nil, ErrUnknownKid
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(input))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return nil, ErrBadSignature
	}
	if claims.Project != project {
		return nil, ErrProjectMismatch
	}
	return &claims, nil
}
