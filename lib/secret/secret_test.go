package secret

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

var testKey = []byte("0123456789abcdef0123456789abcdef")

func TestSealOpenRoundTrip(t *testing.T) {
	sealed, err := Seal(testKey, "EAAG-token")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sealed, "EAAG-token") || !strings.HasPrefix(sealed, prefix) {
		t.Fatalf("token not sealed: %q", sealed)
	}
	again, _ := Seal(testKey, "EAAG-token")
	if again == sealed {
		t.Fatal("nonce must change between seals")
	}
	plain, err := Open(testKey, sealed)
	if err != nil || plain != "EAAG-token" {
		t.Fatalf("Open = %q, %v", plain, err)
	}
}

func TestOpenRejectsTamperingAndWrongKey(t *testing.T) {
	sealed, _ := Seal(testKey, "EAAG-token")
	raw, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(sealed, prefix))
	raw[len(raw)-1] ^= 1
	tampered := prefix + base64.StdEncoding.EncodeToString(raw)

	otherKey := []byte("fedcba9876543210fedcba9876543210")
	for name, run := range map[string]func() error{
		"tampered":  func() error { _, err := Open(testKey, tampered); return err },
		"wrong key": func() error { _, err := Open(otherKey, sealed); return err },
		"plaintext": func() error { _, err := Open(testKey, "EAAG-token"); return err },
	} {
		if err := run(); !errors.Is(err, ErrInvalidSealed) {
			t.Errorf("%s: err = %v, want ErrInvalidSealed", name, err)
		}
	}
}

func TestParseKey(t *testing.T) {
	if _, err := ParseKey(""); !errors.Is(err, ErrKeyNotConfigured) {
		t.Errorf("empty: %v", err)
	}
	if _, err := ParseKey(base64.StdEncoding.EncodeToString([]byte("short"))); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("short: %v", err)
	}
	key, err := ParseKey(" " + base64.StdEncoding.EncodeToString(testKey) + "\n")
	if err != nil || string(key) != string(testKey) {
		t.Errorf("valid: %v", err)
	}
}
