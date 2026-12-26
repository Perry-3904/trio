package issuer_test

import (
	"bytes"
	"crypto/mldsa"
	"encoding/base64"
	"errors"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/mock/gomock"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer"
	"codeberg.org/sneera-p/trio/bwt/internal/issuer/keybucket"
	"codeberg.org/sneera-p/trio/bwt/schema"
	"codeberg.org/sneera-p/trio/bwt/test/mocks"
)

func TestTokenContents(t *testing.T) {
	keys := newKeys(t)
	token := parse(t, keys.issue(t, "user-42"))

	if token.Header.Version != 1 {
		t.Errorf("version = %d; want 1", token.Header.Version)
	}
	if !bytes.Equal(token.Header.KeyId, keys.id[:]) {
		t.Errorf("key id = %x; want %x", token.Header.KeyId, keys.id[:])
	}
	if len(token.Meta.Id) != 16 {
		t.Errorf("token id is %d bytes; want 16", len(token.Meta.Id))
	}
	if token.Body.Subject != "user-42" {
		t.Errorf("subject = %q; want user-42", token.Body.Subject)
	}
}

func TestTokenSignature(t *testing.T) {
	keys := newKeys(t)
	payload, sign := split(t, keys.issue(t, "user"))

	if err := mldsa.Verify(keys.key.PublicKey(), payload, sign, nil); err != nil {
		t.Fatal(err)
	}
}

func TestTokenTimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { // fake clock
		keys := newKeys(t)

		// Check many fractions of a second, because the times are whole seconds.
		for range 20 {
			now := time.Now()
			meta := parse(t, keys.issue(t, "user")).Meta

			if want := uint64(now.Unix()); meta.IssuedAt != want {
				t.Fatalf("issued at %d; want %d", meta.IssuedAt, want)
			}
			if nbf := time.Unix(int64(meta.NotBefore), 0); nbf.After(now) {
				t.Fatalf("token is not valid for another %v", nbf.Sub(now))
			}
			if want := uint64(now.Add(schema.TOKEN_TTL).Unix()); meta.ExpireAt != want {
				t.Fatalf("expires at %d; want %d", meta.ExpireAt, want)
			}
			time.Sleep(99 * time.Millisecond)
		}
	})
}

// Revoking works by token id, so two tokens must never share one.
func TestTokenIdsAreUnique(t *testing.T) {
	keys := newKeys(t)
	seen := make(map[string]bool)
	for range 20 {
		id := string(parse(t, keys.issue(t, "user")).Meta.Id)
		if seen[id] {
			t.Fatalf("token id %x was used twice", id)
		}
		seen[id] = true
	}
}

// A reused builder must not leak one token's contents into the next, or change
// a token that was already issued.
func TestReusedBuilder(t *testing.T) {
	keys := newKeys(t)
	first := keys.issue(t, "alice")
	before := bytes.Clone(first)
	second := keys.issue(t, "bob")

	if !bytes.Equal(first, before) {
		t.Error("issuing the second token changed the first")
	}
	if payload, _ := split(t, second); bytes.Contains(payload, []byte("alice")) {
		t.Error("the second token contains the first one's data")
	}
	if got := parse(t, second).Body.Subject; got != "bob" {
		t.Errorf("subject = %q; want bob", got)
	}
}

// Without a key there must be an error and no token.
func TestKeyFails(t *testing.T) {
	outage := errors.New("outage")

	for name, want := range map[string]error{"No Key Yet": jetstream.ErrKeyNotFound, "Outage": outage} {
		t.Run(name, func(t *testing.T) {
			keys := newKeys(t)
			keys.private.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, want)

			token, err := issuer.IssueToken(t.Context(), &schema.BodyT{}, keys.issuer, keys.builder)
			if token != nil || !errors.Is(err, want) {
				t.Fatalf("IssueToken = %d bytes, %v; want no token, %v", len(token), err, want)
			}
		})
	}
}

// ---- helpers ----

// keys is an issuer whose mock private bucket holds one key.
type keys struct {
	id      uuid.UUID
	key     *mldsa.PrivateKey
	private *mocks.MockKeyValue
	issuer  keybucket.Issuer
	builder *flatbuffers.Builder
}

func newKeys(t *testing.T) *keys {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()

	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	private := mocks.NewMockJetStreamKeyValue(ctrl)
	value := string(id[:]) + string(key.Bytes())
	private.EXPECT().
		Get(gomock.Any(), keybucket.CURRENT_KEY).
		Return(mocks.NewMockJetStreamEntry(ctrl, keybucket.CURRENT_KEY, value, 1), nil).
		AnyTimes()

	return &keys{
		id:      id,
		key:     key,
		private: private,
		issuer:  keybucket.NewNatsIssuer(private, mocks.NewMockJetStreamKeyValue(ctrl), time.Hour),
		builder: flatbuffers.NewBuilder(256),
	}
}

func (k *keys) issue(t *testing.T, subject string) []byte {
	t.Helper()
	token, err := issuer.IssueToken(t.Context(), &schema.BodyT{Subject: subject}, k.issuer, k.builder)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func split(t *testing.T, token []byte) (payload, sign []byte) {
	t.Helper()
	signed, err := base64.RawURLEncoding.DecodeString(string(token))
	if err != nil {
		t.Fatal(err)
	}
	mid := len(signed) - mldsa.MLDSA44SignatureSize
	return signed[:mid], signed[mid:]
}

func parse(t *testing.T, token []byte) *schema.TokenT {
	t.Helper()
	payload, _ := split(t, token)
	return schema.GetRootAsToken(payload, 0).UnPack()
}
