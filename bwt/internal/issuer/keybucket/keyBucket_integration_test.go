//go:build integration

package keybucket_test

import (
	"crypto/mldsa"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer/keybucket"
	verifierbucket "codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
	"codeberg.org/sneera-p/trio/bwt/test/natstest"
)

// wantCurrentKey is in keyBucket_test.go.

// natsBuckets is one NATS server with both buckets, as the services see them.
type natsBuckets struct {
	srv             *natstest.FakeNatsServer
	private, public jetstream.KeyValue
	verifier        verifierbucket.Verifier // on its own connection
}

func newNatsBuckets(t *testing.T) *natsBuckets {
	t.Helper()
	srv := natstest.NewServer(t)
	return &natsBuckets{
		srv:      srv,
		private:  srv.KeyValue(t, "private"),
		public:   srv.KeyValue(t, "public"),
		verifier: verifierbucket.NewNatsVerifier(srv.KeyValue(t, "public")),
	}
}

// forEachNatsIssuer runs test on both implementations.
func forEachNatsIssuer(t *testing.T, ttl time.Duration, test func(t *testing.T, b *natsBuckets, issuer keybucket.Issuer)) {
	t.Run("NatsIssuer", func(t *testing.T) {
		t.Parallel()
		b := newNatsBuckets(t)
		test(t, b, keybucket.NewNatsIssuer(b.private, b.public, ttl))
	})
	t.Run("NatsCachedIssuer", func(t *testing.T) {
		t.Parallel()
		b := newNatsBuckets(t)
		test(t, b, b.cachedIssuer(t, ttl))
	})
}

func TestNatsRotate(t *testing.T) {
	forEachNatsIssuer(t, time.Hour, func(t *testing.T, b *natsBuckets, issuer keybucket.Issuer) {
		var ids []uuid.UUID
		for range 5 {
			id := natsRotate(t, issuer)
			wantCurrentKey(t, issuer, id)
			wantVerifies(t, issuer, b.verifier)
			ids = append(ids, id)
		}

		// Tokens signed with the earlier keys must keep working.
		for _, id := range ids {
			waitTrusted(t, b.verifier, id, true)
		}

		// The private bucket holds one key, the public one no private keys.
		if keys, err := b.private.Keys(t.Context()); err != nil || len(keys) != 1 {
			t.Fatalf("private bucket: %v, %v; want one entry", keys, err)
		}
		if keys, err := b.public.Keys(t.Context()); err != nil || len(keys) != len(ids) {
			t.Fatalf("public bucket: %d entries, %v; want %d", len(keys), err, len(ids))
		}
	})
}

func TestNatsPublicKeyExpires(t *testing.T) {
	forEachNatsIssuer(t, time.Second, func(t *testing.T, b *natsBuckets, issuer keybucket.Issuer) {
		id := natsRotate(t, issuer)
		waitTrusted(t, b.verifier, id, true)
		waitTrusted(t, b.verifier, id, false)
	})
}

func TestNatsRevoke(t *testing.T) {
	forEachNatsIssuer(t, time.Hour, func(t *testing.T, b *natsBuckets, issuer keybucket.Issuer) {
		var ids []uuid.UUID
		for range 3 {
			ids = append(ids, natsRotate(t, issuer))
		}
		if err := issuer.Revoke(t.Context()); err != nil {
			t.Fatal(err)
		}

		for _, id := range ids {
			waitTrusted(t, b.verifier, id, false)
		}
		wantVerifies(t, issuer, b.verifier) // signing goes on with a new key
	})
}

func TestNatsConcurrentRotate(t *testing.T) {
	forEachNatsIssuer(t, time.Hour, func(t *testing.T, b *natsBuckets, issuer keybucket.Issuer) {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if _, err := issuer.Rotate(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		wantVerifies(t, issuer, b.verifier)
	})
}

// ---- NatsCachedIssuer only ----

// Two auth containers: when one rotates, the other must switch too.
func TestNatsCachedIssuersAgree(t *testing.T) {
	t.Parallel()
	b := newNatsBuckets(t)
	first := b.cachedIssuer(t, time.Hour)
	id := natsRotate(t, first)

	second := b.cachedIssuer(t, time.Hour)
	wantCurrentKey(t, second, id) // loaded before the constructor returned

	for range 5 {
		waitCurrentKey(t, second, natsRotate(t, first))
		waitCurrentKey(t, first, natsRotate(t, second))
	}

	// Rotating at the same time must leave both with the key that is in NATS.
	var wg sync.WaitGroup
	for _, issuer := range []keybucket.Issuer{first, second, first, second} {
		wg.Go(func() {
			if _, err := issuer.Rotate(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()

	id, _, err := keybucket.NewNatsIssuer(b.private, b.public, time.Hour).Key(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	waitCurrentKey(t, first, id)
	waitCurrentKey(t, second, id)
}

// Signing must go on while NATS is down, and follow rotations afterwards.
// Takes about 20 seconds, because the client is slow to notice its lost watch.
func TestNatsCachedIssuerSurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	t.Parallel()
	b := newNatsBuckets(t)
	issuer := b.cachedIssuer(t, time.Hour)
	id := natsRotate(t, issuer)

	b.srv.Stop()
	wantCurrentKey(t, issuer, id)

	b.srv.Start(t)
	waitCurrentKey(t, issuer, natsRotate(t, b.cachedIssuer(t, time.Hour)))
}

// ---- helpers ----

// cachedIssuer returns an issuer on its own connection, like another container.
func (b *natsBuckets) cachedIssuer(t *testing.T, ttl time.Duration) *keybucket.NatsCachedIssuer {
	t.Helper()
	issuer, err := keybucket.NewNatsCachedIssuer(t.Context(), b.srv.KeyValue(t, "private"), b.srv.KeyValue(t, "public"), ttl)
	if err != nil {
		t.Fatal(err)
	}
	return issuer
}

func natsRotate(t *testing.T, issuer keybucket.Issuer) uuid.UUID {
	t.Helper()
	id, err := issuer.Rotate(t.Context())
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	return id
}

// wantVerifies signs with the issuer's current key and verifies with the
// verifier's key of the same id.
func wantVerifies(t *testing.T, issuer keybucket.Issuer, verifier verifierbucket.Verifier) {
	t.Helper()
	message := []byte("message")

	id, private, err := issuer.Key(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	signature, err := private.Sign(nil, message, nil)
	if err != nil {
		t.Fatal(err)
	}
	public, err := verifier.Key(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if err := mldsa.Verify(public, message, signature, nil); err != nil {
		t.Fatal(err)
	}
}

func waitTrusted(t *testing.T, verifier verifierbucket.Verifier, id uuid.UUID, want bool) {
	t.Helper()
	waitUntil(t, func() bool {
		_, err := verifier.Key(t.Context(), id)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("verifier.Key: %v", err)
		}
		return (err == nil) == want
	})
}

func waitCurrentKey(t *testing.T, issuer keybucket.Issuer, want uuid.UUID) {
	t.Helper()
	waitUntil(t, func() bool {
		id, _, err := issuer.Key(t.Context())
		return err == nil && id == want
	})
}

func waitUntil(t *testing.T, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second) // only a NATS restart needs this long
	for !done() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
