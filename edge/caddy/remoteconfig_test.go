package turmeric

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
)

func TestRemoteConfigVectors(t *testing.T) {
	data, err := os.ReadFile("../../spec/remote-config-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors struct {
		Keys    map[string]string `json:"keys"`
		Project string            `json:"project"`
		Cases   []struct {
			Name   string
			Doc    string
			Expect string
			Claims *RemoteConfigClaims
		}
	}
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	lookup := func(kid string) ([]byte, error) {
		encoded, ok := vectors.Keys[kid]
		if !ok {
			return nil, ErrUnknownKid
		}
		return DecodeKey(encoded)
	}
	outcomes := map[string]error{"ok": nil, "malformed": ErrMalformed, "unknown_kid": ErrUnknownKid, "bad_signature": ErrBadSignature, "project_mismatch": ErrProjectMismatch}
	for _, tc := range vectors.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			claims, err := VerifyRemoteConfig(tc.Doc, lookup, vectors.Project)
			expected, ok := outcomes[tc.Expect]
			if !ok {
				t.Fatalf("unknown outcome %q", tc.Expect)
			}
			if !errors.Is(err, expected) {
				t.Fatalf("got %v, want %v", err, expected)
			}
			if expected != nil {
				if claims != nil {
					t.Fatal("claims returned on error")
				}
				return
			}
			var gotConfig, wantConfig any
			if err := json.Unmarshal(claims.Config, &gotConfig); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(tc.Claims.Config, &wantConfig); err != nil {
				t.Fatal(err)
			}
			if claims.Kid != tc.Claims.Kid || claims.Project != tc.Claims.Project || claims.Version != tc.Claims.Version || claims.Iat != tc.Claims.Iat || !reflect.DeepEqual(gotConfig, wantConfig) {
				t.Fatalf("claims mismatch: %+v", claims)
			}
			if tc.Name == "active_key" {
				key, _ := lookup(claims.Kid)
				signed, err := SignRemoteConfig(*tc.Claims, key)
				if err != nil || signed != tc.Doc {
					t.Fatalf("sign got %q, %v; want %q", signed, err, tc.Doc)
				}
			}
		})
	}
}

func TestRemoteConfigMalformed(t *testing.T) {
	lookup := func(string) ([]byte, error) { t.Fatal("lookup before parsing completed"); return nil, nil }
	payloads := []string{`null`, `[]`, `{}`, `{"kid":null,"project":"dev","version":1,"iat":0,"config":{}}`, `{"kid":"k1","project":"dev","version":-1,"iat":0,"config":{}}`, `{"kid":"k1","project":"dev","version":4294967296,"iat":0,"config":{}}`, `{"kid":"k1","project":"dev","version":1,"iat":null,"config":{}}`, `{"kid":"k1","project":"dev","version":1,"iat":0}`}
	for _, payload := range payloads {
		doc := "tmc1." + base64.RawURLEncoding.EncodeToString([]byte(payload)) + ".AA"
		if _, err := VerifyRemoteConfig(doc, lookup, "dev"); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", payload, err)
		}
	}
	for _, doc := range []string{"", "tmc1.e30=.AA", "tmc1.e30.AB", "tmc1.e3\n0.AA", "tmc1.e30.A\nA"} {
		if _, err := VerifyRemoteConfig(doc, lookup, "dev"); !errors.Is(err, ErrMalformed) {
			t.Errorf("%q: %v", doc, err)
		}
	}
	if _, err := SignRemoteConfig(RemoteConfigClaims{Config: json.RawMessage(`{`)}, nil); err == nil {
		t.Fatal("signed invalid JSON")
	}
}

func TestRemoteConfigVerificationOrder(t *testing.T) {
	claims := RemoteConfigClaims{Kid: "k1", Project: "other", Version: 1, Config: json.RawMessage(`null`)}
	key := []byte("key")
	doc, err := SignRemoteConfig(claims, key)
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(string) ([]byte, error) { return key, nil }
	if _, err := VerifyRemoteConfig(doc, lookup, ""); !errors.Is(err, ErrProjectMismatch) {
		t.Fatalf("project check: %v", err)
	}
	parts := strings.Split(doc, ".")
	parts[2] = base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	if _, err := VerifyRemoteConfig(strings.Join(parts, "."), lookup, "dev"); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("MAC before project: %v", err)
	}
	if _, err := VerifyRemoteConfig(doc, func(string) ([]byte, error) { return nil, ErrUnknownKid }, "dev"); !errors.Is(err, ErrUnknownKid) {
		t.Fatalf("lookup before MAC: %v", err)
	}
}

func TestRemoteConfigEmptyRequiredClaims(t *testing.T) {
	key := []byte("key")
	for _, claims := range []RemoteConfigClaims{
		{Project: "dev", Config: json.RawMessage(`null`)},
		{Kid: "k1", Config: json.RawMessage(`null`)},
	} {
		doc, err := SignRemoteConfig(claims, key)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyRemoteConfig(doc, func(string) ([]byte, error) { return key, nil }, claims.Project); !errors.Is(err, ErrMalformed) {
			t.Fatalf("empty required claim accepted: %v", err)
		}
	}
}
