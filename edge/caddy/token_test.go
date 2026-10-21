package turmeric

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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
