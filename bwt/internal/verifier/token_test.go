package verifier_test

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/mock/gomock"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer"
	issuerbucket "codeberg.org/sneera-p/trio/bwt/internal/issuer/keybucket"
	"codeberg.org/sneera-p/trio/bwt/internal/verifier"
	"codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
	"codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
	"codeberg.org/sneera-p/trio/bwt/schema"
	"codeberg.org/sneera-p/trio/bwt/test/mocks"
)

func TestValidToken(t *testing.T) {
	s := newService(t)
	s.wantValid(t, s.issue(t, "user-42"), "user-42")
}

func TestTokenLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { // fake clock
		s := newService(t)

		// Tokens must work at once, whatever fraction of a second it is.
		for range 20 {
			s.wantValid(t, s.issue(t, "user"), "user")
			time.Sleep(99 * time.Millisecond)
		}

		time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second)))
		token := s.issue(t, "user")
		time.Sleep(schema.TOKEN_TTL - time.Second)
		s.wantValid(t, token, "user")
		time.Sleep(time.Second)
		s.wantRejected(t, token)
	})
}

func TestRevokedToken(t *testing.T) {
	s := newService(t)
	token, other := s.issue(t, "user"), s.issue(t, "user")
	id := uuid.UUID(schema.GetRootAsToken(unbase64(t, token), 0).Meta(nil).IdBytes())
	holdEntry(s.ctrl, s.revoked, id.String(), "revoked")

	s.wantRejected(t, token)
	s.wantValid(t, other, "user")
}

func TestUnknownKey(t *testing.T) {
	s, stranger := newService(t), newService(t)
	s.wantRejected(t, stranger.issue(t, "admin"))
}

// The attacker knows a valid key id, but signs with a key of their own.
func TestForgedSignature(t *testing.T) {
	s, forger := newService(t), newService(t)
	forger.setKey(s.id, forger.key)

	// A forged token must not cause a lookup of its token id.
	s.revoked.EXPECT().Get(gomock.Any(), gomock.Any()).Times(0)
	s.wantRejected(t, forger.issue(t, "admin"))
}

func TestTamperedToken(t *testing.T) {
	s := newService(t)
	signed := unbase64(t, s.issue(t, "user"))
	for i := range signed {
		tampered := bytes.Clone(signed)
		tampered[i] ^= 1
		s.wantRejected(t, rebase64(tampered))
	}
}

// If a lookup fails the answer is unknown: reject, and report the error.
func TestLookupFails(t *testing.T) {
	outage := errors.New("outage")

	t.Run("Key", func(t *testing.T) {
		s := newService(t)
		token := s.issue(t, "user")
		s.public.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, outage)
		s.wantError(t, token, outage)
	})
	t.Run("Revoked", func(t *testing.T) {
		s := newService(t)
		token := s.issue(t, "user")
		s.revoked.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, outage)
		s.wantError(t, token, outage)
	})
}

func TestMalformedToken(t *testing.T) {
	s := newService(t)
	signed := unbase64(t, s.issue(t, "user"))
	header := func(version uint16, keyId []byte) []byte {
		return rebase64(pack(&schema.TokenT{Header: &schema.HeaderT{Version: version, KeyId: keyId}}))
	}

	tokens := map[string][]byte{
		"Empty":         nil,
		"Short":         rebase64([]byte("short")),
		"No Signature":  rebase64(signed[:len(signed)-mldsa.MLDSA44SignatureSize]),
		"Zeros":         rebase64(make([]byte, 4000)),
		"All Ones":      rebase64(bytes.Repeat([]byte{0xff}, 4000)),
		"No Header":     rebase64(pack(&schema.TokenT{})),
		"No Key Id":     header(1, nil),
		"Short Key Id":  header(1, s.id[:15]),
		"Wrong Version": header(2, s.id[:]),
		"Too Big":       s.issue(t, strings.Repeat("x", 8<<10)),
	}
	for name, token := range tokens {
		t.Run(name, func(t *testing.T) { s.wantError(t, token, verifier.ErrMalformedToken) })
	}

	t.Run("Not Base64", func(t *testing.T) { s.wantRejected(t, []byte("!!!!")) })
}

// No input may crash the verifier.
func FuzzVerifyToken(f *testing.F) {
	s := newService(f)
	signed := unbase64(f, s.issue(f, "user"))
	f.Add(signed)
	f.Add(signed[:len(signed)/2])
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, input []byte) {
		if !bytes.Equal(input, signed) {
			s.wantRejected(t, rebase64(input))
		}
	})
}

// ---- helpers ----

// service is an issuer and a verifier that share mock buckets with one key.
type service struct {
	ctrl                     *gomock.Controller
	private, public, revoked *mocks.MockKeyValue
	builder                  *flatbuffers.Builder

	id  uuid.UUID
	key *mldsa.PrivateKey
}

func newService(t testing.TB) *service {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatal(err)
	}

	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	s := &service{
		ctrl:    ctrl,
		private: mocks.NewMockJetStreamKeyValue(ctrl),
		public:  mocks.NewMockJetStreamKeyValue(ctrl),
		revoked: mocks.NewMockJetStreamKeyValue(ctrl),
		builder: flatbuffers.NewBuilder(256),
	}
	s.setKey(uuid.New(), key)
	return s
}

// setKey makes key the only one in both key buckets.
func (s *service) setKey(id uuid.UUID, key *mldsa.PrivateKey) {
	s.id, s.key = id, key
	holdEntry(s.ctrl, s.private, issuerbucket.CURRENT_KEY, string(id[:])+string(key.Bytes()))
	holdEntry(s.ctrl, s.public, id.String(), string(key.PublicKey().Bytes()))
}

// holdEntry makes kv hold one entry and nothing else.
func holdEntry(ctrl *gomock.Controller, kv *mocks.MockKeyValue, key, value string) {
	entry := mocks.NewMockJetStreamEntry(ctrl, key, value, 1)
	kv.EXPECT().
		Get(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, k string) (jetstream.KeyValueEntry, error) {
			if k != key {
				return nil, jetstream.ErrKeyNotFound
			}
			return entry, nil
		}).
		AnyTimes()
}

func (s *service) issue(t testing.TB, subject string) []byte {
	t.Helper()
	keys := issuerbucket.NewNatsIssuer(s.private, s.public, time.Hour)
	token, err := issuer.IssueToken(t.Context(), &schema.BodyT{Subject: subject}, keys, s.builder)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func (s *service) verify(t testing.TB, token []byte) (bool, *schema.Token, error) {
	t.Helper()
	return verifier.VerifyToken(t.Context(), token, keybucket.NewNatsVerifier(s.public), revokebucket.NewNatsVerifier(s.revoked))
}

func (s *service) wantValid(t testing.TB, token []byte, subject string) {
	t.Helper()
	ok, fbt, err := s.verify(t, token)
	if !ok || err != nil {
		t.Fatalf("VerifyToken = %t, %v; want true, nil", ok, err)
	}
	if got := string(fbt.Body(nil).Subject()); got != subject {
		t.Fatalf("subject = %q; want %q", got, subject)
	}
}

// wantRejected doesn't care whether there is an error as well.
func (s *service) wantRejected(t testing.TB, token []byte) {
	t.Helper()
	if ok, body, _ := s.verify(t, token); ok || body != nil {
		t.Fatal("token was accepted")
	}
}

func (s *service) wantError(t testing.TB, token []byte, want error) {
	t.Helper()
	ok, body, err := s.verify(t, token)
	if ok || body != nil || !errors.Is(err, want) {
		t.Fatalf("VerifyToken = %t, %v; want false, %v", ok, err, want)
	}
}

// pack returns token with an empty signature.
func pack(token *schema.TokenT) []byte {
	b := flatbuffers.NewBuilder(256)
	b.Finish(token.Pack(b))
	return append(b.FinishedBytes(), make([]byte, mldsa.MLDSA44SignatureSize)...)
}

func unbase64(t testing.TB, token []byte) []byte {
	t.Helper()
	signed, err := base64.RawURLEncoding.DecodeString(string(token))
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

func rebase64(signed []byte) []byte {
	return base64.RawURLEncoding.AppendEncode(nil, signed)
}
