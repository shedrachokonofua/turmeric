package turmeric

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type vectorDoc struct {
	Now   int64             `json:"now"`
	Keys  map[string]string `json:"keys"`
	Cases []struct {
		Name   string  `json:"name"`
		Token  string  `json:"token"`
		Origin string  `json:"origin"`
		Expect string  `json:"expect"`
		Claims *Claims `json:"claims,omitempty"`
	} `json:"cases"`
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrMalformed):
		return "malformed"
	case errors.Is(err, ErrUnknownKid):
		return "unknown_kid"
	case errors.Is(err, ErrBadSignature):
		return "bad_signature"
	case errors.Is(err, ErrExpired):
		return "expired"
	case errors.Is(err, ErrNotYetValid):
		return "not_yet_valid"
	case errors.Is(err, ErrOriginMismatch):
		return "origin_mismatch"
	default:
		return "unexpected"
	}
}

func TestTokenVectors(t *testing.T) {
	path := filepath.Join("..", "..", "spec", "token-vectors.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}

	var doc vectorDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("failed to unmarshal vectors: %v", err)
	}

	keys := make(map[string][]byte)
	for kid, b64 := range doc.Keys {
		k, err := DecodeKey(b64)
		if err != nil {
			t.Fatalf("failed to decode vector key %s: %v", kid, err)
		}
		keys[kid] = k
	}

	lookup := func(kid string) ([]byte, error) {
		k, ok := keys[kid]
		if !ok {
			return nil, ErrUnknownKid
		}
		return k, nil
	}

	seenOutcomes := make(map[string]bool)

	for _, tc := range doc.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			claims, err := Verify(tc.Token, lookup, doc.Now, tc.Origin)
			actual := outcome(err)
			seenOutcomes[actual] = true

			if actual != tc.Expect {
				t.Fatalf("case %s: expected outcome %q, got %q (err: %v)", tc.Name, tc.Expect, actual, err)
			}

			if tc.Expect == "ok" {
				if tc.Claims == nil {
					t.Fatalf("case %s: expected claims in test vector, got nil", tc.Name)
				}
				if *claims != *tc.Claims {
					t.Fatalf("case %s: claims mismatch: got %+v, want %+v", tc.Name, *claims, *tc.Claims)
				}

				// Byte-identical minting to Rust reference
				key := keys[tc.Claims.Kid]
				minted, err := Mint(*tc.Claims, key)
				if err != nil {
					t.Fatalf("case %s: Mint failed: %v", tc.Name, err)
				}
				if minted != tc.Token {
					t.Fatalf("case %s: Mint output differed from reference token:\ngot:  %s\nwant: %s", tc.Name, minted, tc.Token)
				}
			}
		})
	}

	expectedOutcomes := []string{"ok", "malformed", "unknown_kid", "bad_signature", "expired", "not_yet_valid", "origin_mismatch"}
	for _, exp := range expectedOutcomes {
		if !seenOutcomes[exp] {
			t.Errorf("token vectors did not cover outcome %q", exp)
		}
	}
}

func signedJSON(payload string, key []byte) string {
	input := Prefix + "." + base64.RawURLEncoding.EncodeToString([]byte(payload))
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestMintSeparatorEscapes(t *testing.T) {
	claims := Claims{
		Kid: "k", Project: "p", Origin: "o", SessionID: "s",
		User: "\u2028\u2029" + `\u2028\u2029` + "\\\u2028\\\u2029" + "\"\n\t",
		Iat:  100, Exp: 200,
	}
	key := []byte(strings.Repeat("k", 32))
	token, err := Mint(claims, key)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
	if err != nil {
		t.Fatal(err)
	}
	reference := `{"kid":"k","project":"p","origin":"o","session_id":"s","user":"` +
		"\u2028\u2029" + `\\u2028\\u2029\\` + "\u2028" + `\\` + "\u2029" +
		`\"\n\t","iat":100,"exp":200}`
	if string(payload) != reference {
		t.Fatalf("minted JSON mismatch:\ngot:  %q\nwant: %q", payload, reference)
	}
	var decoded Claims
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded != claims {
		t.Fatalf("claims mismatch: got %+v, want %+v", decoded, claims)
	}
}

func TestReceivedPayloadMAC(t *testing.T) {
	key := []byte(strings.Repeat("k", 32))
	payload := ` { "exp": 100, "iat": 100, "session_id": "s", "origin": "o", "project": "p", "kid": "k", "extra": true } `
	token := signedJSON(payload, key)
	lookup := func(string) ([]byte, error) { return key, nil }
	if _, err := Verify(token, lookup, 100, "o"); err != nil {
		t.Fatalf("received-byte MAC rejected: %v", err)
	}
	parts := strings.Split(token, ".")
	parts[1] = base64.RawURLEncoding.EncodeToString([]byte(strings.TrimSpace(payload)))
	if _, err := Verify(strings.Join(parts, "."), lookup, 100, "o"); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("changed payload: got %v, want bad signature", err)
	}
}

func TestRequiredClaims(t *testing.T) {
	key := []byte(strings.Repeat("k", 32))
	base := map[string]any{"kid": "", "project": "", "origin": "", "session_id": "", "iat": 0, "exp": 0}
	lookup := func(string) ([]byte, error) { return key, nil }
	for _, name := range []string{"kid", "project", "origin", "session_id", "iat", "exp"} {
		for _, mode := range []string{"missing", "null"} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				fields := make(map[string]any)
				for k, v := range base {
					fields[k] = v
				}
				if mode == "missing" {
					delete(fields, name)
				} else {
					fields[name] = nil
				}
				payload, err := json.Marshal(fields)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := Verify(signedJSON(string(payload), key), lookup, 0, ""); !errors.Is(err, ErrMalformed) {
					t.Fatalf("got %v, want malformed", err)
				}
			})
		}
	}
	for _, user := range []string{"", `,"user":null`, `,"user":""`} {
		payload := `{"kid":"","project":"","origin":"","session_id":"","iat":0,"exp":0,"unknown":{"nested":true}` + user + `}`
		if _, err := Verify(signedJSON(payload, key), lookup, 0, ""); err != nil {
			t.Fatalf("empty strings and optional user %q: %v", user, err)
		}
	}
}

func TestTokenTimeBoundaries(t *testing.T) {
	key := []byte(strings.Repeat("k", 32))
	lookup := func(string) ([]byte, error) { return key, nil }
	for _, tc := range []struct {
		name          string
		iat, exp, now int64
		want          error
	}{
		{"expiry boundary", 100, 100, 160, nil},
		{"expired", 100, 100, 161, ErrExpired},
		{"issued boundary", 100, 100, 40, nil},
		{"not yet valid", 100, 100, 39, ErrNotYetValid},
		{"expiry overflow", 0, math.MaxInt64, math.MaxInt64, nil},
		{"issued underflow", math.MinInt64, 0, math.MinInt64, nil},
		{"expiry at minimum", math.MinInt64, math.MinInt64, math.MinInt64 + 61, ErrExpired},
		{"issued at maximum", math.MaxInt64, math.MaxInt64, math.MaxInt64 - 61, ErrNotYetValid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token, err := Mint(Claims{Iat: tc.iat, Exp: tc.exp}, key)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Verify(token, lookup, tc.now, ""); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestMintUnicodeAndHTML(t *testing.T) {
	key := []byte(strings.Repeat("k", 32))
	claims := Claims{Kid: "k", Project: "\u65e5\u672c", Origin: "<https://example.test?a=1&b=2>", SessionID: "s", User: "\u00e9", Iat: 1, Exp: 2}
	wantJSON := `{"kid":"k","project":"` + "\u65e5\u672c" + `","origin":"<https://example.test?a=1&b=2>","session_id":"s","user":"` + "\u00e9" + `","iat":1,"exp":2}`
	token, err := Mint(claims, key)
	if err != nil {
		t.Fatal(err)
	}
	if want := signedJSON(wantJSON, key); token != want {
		t.Fatalf("mint differs from Rust JSON: got %s, want %s", token, want)
	}
}

func TestStrictBase64URL(t *testing.T) {
	key := []byte(strings.Repeat("k", 32))
	lookup := func(string) ([]byte, error) { return key, nil }
	token, err := Mint(Claims{}, key)
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"\n", "\r", "=", "+", "/"} {
		if _, err := DecodeKey(base64.RawURLEncoding.EncodeToString(key) + suffix); !errors.Is(err, ErrMalformed) {
			t.Errorf("key suffix %q: %v", suffix, err)
		}
		for _, index := range []int{1, 2} {
			parts := strings.Split(token, ".")
			parts[index] += suffix
			if _, err := Verify(strings.Join(parts, "."), lookup, 0, ""); !errors.Is(err, ErrMalformed) {
				t.Errorf("segment %d suffix %q: %v", index, suffix, err)
			}
		}
	}
	canonical := base64.RawURLEncoding.EncodeToString(key)
	noncanonical := canonical[:len(canonical)-1] + "t"
	if _, err := DecodeKey(noncanonical); !errors.Is(err, ErrMalformed) {
		t.Errorf("nonzero trailing bits: %v", err)
	}
}

func TestDecodeKey(t *testing.T) {
	shortKey := "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHg" // 31 bytes
	if _, err := DecodeKey(shortKey); !errors.Is(err, ErrMalformed) {
		t.Fatalf("expected ErrMalformed for short key, got %v", err)
	}

	invalidB64 := "invalid!@#$"
	if _, err := DecodeKey(invalidB64); !errors.Is(err, ErrMalformed) {
		t.Fatalf("expected ErrMalformed for invalid base64, got %v", err)
	}
}
