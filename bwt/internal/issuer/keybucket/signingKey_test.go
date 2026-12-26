package keybucket

import (
	"bytes"
	"crypto/mldsa"
	"errors"
	"testing"
	"uuid"
)

func TestSigningKeyRoundTrip(t *testing.T) {
	val, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatal(err)
	}
	want := signingKey{uuid.New(), val}

	got, err := newSigningKey(want.bytes())
	if err != nil {
		t.Fatal(err)
	}
	if got.id != want.id {
		t.Errorf("id = %v; want %v", got.id, want.id)
	}
	if !got.val.Equal(want.val) {
		t.Error("private key changed")
	}
}

// Entries already in NATS depend on this layout, so it must not change by accident.
func TestSigningKeyLayout(t *testing.T) {
	val, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatal(err)
	}
	key := signingKey{uuid.New(), val}
	value := key.bytes()

	if len(value) != 48 {
		t.Fatalf("len = %d; want 48", len(value))
	}
	if !bytes.Equal(value[:16], key.id[:]) {
		t.Error("the first 16 bytes are not the id")
	}
	if !bytes.Equal(value[16:], val.Bytes()) {
		t.Error("the last 32 bytes are not the key")
	}
}

func TestSigningKeyMalformed(t *testing.T) {
	// Only 48 is valid: 16 is an id with no key, 47 and 49 are one byte off.
	for _, size := range []int{0, 5, 16, 17, 47, 49} {
		key, err := newSigningKey(make([]byte, size))
		if !errors.Is(err, ErrMalformedKey) {
			t.Errorf("%d bytes: err = %v; want ErrMalformedKey", size, err)
		}
		if key != (signingKey{}) {
			t.Errorf("%d bytes: returned a partly filled key", size)
		}
	}
}
