package keybucket_test

import (
	"context"
	"crypto/mldsa"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer/keybucket"
	verifierbucket "codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
)

// mockBucketFunc returns an issuer and a verifier that share the same empty
// storage. Public keys expire after ttl.
type mockBucketFunc func(t *testing.T, ttl time.Duration) (keybucket.Issuer, verifierbucket.Verifier)

func TestNatsIssuer(t *testing.T) {
	testKeyBucket(t, mockJetstreamBucket)
}

func TestNatsCachedIssuer(t *testing.T) {
	testKeyBucket(t, func(t *testing.T, ttl time.Duration) (keybucket.Issuer, verifierbucket.Verifier) {
		private, public := mockJetstreamKV(t)
		return newCached(t, private, public, ttl), verifierbucket.NewNatsVerifier(public)
	})
}

func testKeyBucket(t *testing.T, mockBucket mockBucketFunc) {
	t.Run("Empty", func(t *testing.T) {
		bucket, _ := mockBucket(t, time.Hour)
		_, _, err := bucket.Key(t.Context())
		wantNotFound(t, err)
	})

	t.Run("Rotate Replaces Current Key", func(t *testing.T) {
		bucket, verifier := mockBucket(t, time.Hour)

		seen := make(map[uuid.UUID]bool)
		for range 3 {
			id := rotate(t, bucket)
			if seen[id] {
				t.Fatalf("Rotate reused id %v", id)
			}
			seen[id] = true
			wantCurrent(t, bucket, id)
			wantVerifies(t, bucket, verifier)
		}
	})

	t.Run("Rotate Keeps Old Public Keys", func(t *testing.T) {
		bucket, verifier := mockBucket(t, time.Hour)

		var ids []uuid.UUID
		for range 5 {
			ids = append(ids, rotate(t, bucket))
		}
		for _, id := range ids {
			wantTrusted(t, verifier, id)
		}
	})

	t.Run("Public Key Expires", func(t *testing.T) {
		bucket, verifier := mockBucket(t, time.Second) // the shortest NATS allows

		id := rotate(t, bucket)
		wantTrusted(t, verifier, id)
		wantUntrusted(t, verifier, id)
	})

	t.Run("Revoke Removes All Old Keys", func(t *testing.T) {
		bucket, verifier := mockBucket(t, time.Hour)

		var ids []uuid.UUID
		for range 3 {
			ids = append(ids, rotate(t, bucket))
		}
		revoke(t, bucket)

		for _, id := range ids {
			wantUntrusted(t, verifier, id)
		}
		// Signing must go on, with a key that verifiers accept.
		wantVerifies(t, bucket, verifier)
	})

	t.Run("Concurrent Rotate", func(t *testing.T) {
		bucket, verifier := mockBucket(t, time.Hour)

		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if _, err := bucket.Rotate(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		wantVerifies(t, bucket, verifier)
	})

	t.Run("Context Cancelled", func(t *testing.T) {
		bucket, _ := mockBucket(t, time.Hour)
		id := rotate(t, bucket)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := bucket.Rotate(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("Rotate: err = %v; want context.Canceled", err)
		}
		wantCurrent(t, bucket, id)
	})
}

// The private key must never be readable by verifiers.
func TestNatsIssuerKeepsPrivateKeyPrivate(t *testing.T) {
	private, public := mockJetstreamKV(t)
	bucket := keybucket.NewNatsIssuer(private, public, time.Hour)
	id := rotate(t, bucket)

	keys, err := public.Keys(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0] != id.String() {
		t.Fatalf("public bucket has %v; want only %v", keys, id)
	}

	entry, err := public.Get(t.Context(), id.String())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(entry.Value()), mldsa.MLDSA44().PublicKeySize(); got != want {
		t.Fatalf("public entry is %d bytes; want a %d byte public key", got, want)
	}
}

func TestNatsIssuerMalformedKey(t *testing.T) {
	private, public := mockJetstreamKV(t)
	bucket := keybucket.NewNatsIssuer(private, public, time.Hour)

	for _, size := range []int{0, 5, 16} { // 16 is an id with no key
		if _, err := private.Put(t.Context(), keybucket.CURRENT_KEY, make([]byte, size)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := bucket.Key(t.Context()); !errors.Is(err, keybucket.ErrMalformedKey) {
			t.Errorf("%d bytes: err = %v; want ErrMalformedKey", size, err)
		}
	}
}

// A key that exists at startup must be there when the constructor returns.
func TestNatsCachedIssuerLoadsExistingKey(t *testing.T) {
	private, public := mockJetstreamKV(t)
	src := keybucket.NewNatsIssuer(private, public, time.Hour)
	id := rotate(t, src)
	wantCurrent(t, newCached(t, private, public, time.Hour), id)
}

// Another auth container rotates: this one must switch too.
func TestNatsCachedIssuerFollowsOthers(t *testing.T) {
	private, public := mockJetstreamKV(t)
	src := keybucket.NewNatsIssuer(private, public, time.Hour)
	a := newCached(t, private, public, time.Hour)
	b := newCached(t, private, public, time.Hour)

	for range 5 {
		waitCurrent(t, b, rotate(t, a))
		waitCurrent(t, a, rotate(t, b))
	}

	// Rotating at the same time must leave both with the same key.
	var wg sync.WaitGroup
	for _, issuer := range []keybucket.Issuer{a, b, a, b} {
		wg.Go(func() {
			if _, err := issuer.Rotate(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	want, _, err := src.Key(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	waitCurrent(t, a, want)
	waitCurrent(t, b, want)
}

func TestNatsCachedIssuerKeepsKeyOnBadEntry(t *testing.T) {
	private, public := mockJetstreamKV(t)
	src := keybucket.NewNatsIssuer(private, public, time.Hour)
	bucket := newCached(t, private, public, time.Hour)
	id := rotate(t, bucket)

	if _, err := private.Put(t.Context(), keybucket.CURRENT_KEY, []byte("junk")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // let the watcher see it
	wantCurrent(t, bucket, id)

	waitCurrent(t, bucket, rotate(t, src)) // still watching
}

func TestNatsCachedIssuerStartFails(t *testing.T) {
	private, public := mockJetstreamKV(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := keybucket.NewNatsCachedIssuer(ctx, private, public, time.Hour); err == nil {
		t.Fatal("constructor succeeded with a cancelled context")
	}
}

// ---- helpers ----

func newCached(t *testing.T, private, public jetstream.KeyValue, ttl time.Duration) *keybucket.NatsCachedIssuer {
	t.Helper()
	bucket, err := keybucket.NewNatsCachedIssuer(t.Context(), private, public, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

// waitCurrent polls, because another issuer's rotation arrives with a short delay.
func waitCurrent(t *testing.T, issuer keybucket.Issuer, want uuid.UUID) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		id, _, err := issuer.Key(t.Context())
		if err == nil && id == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Key() = %v, %v; want %v", id, err, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func rotate(t *testing.T, issuer keybucket.Issuer) uuid.UUID {
	t.Helper()
	id, err := issuer.Rotate(t.Context())
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	return id
}

func revoke(t *testing.T, issuer keybucket.Issuer) {
	t.Helper()
	if err := issuer.Revoke(t.Context()); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
}

func wantNotFound(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("err = %v; want ErrKeyNotFound", err)
	}
}

func wantCurrent(t *testing.T, issuer keybucket.Issuer, want uuid.UUID) {
	t.Helper()
	if id, _, err := issuer.Key(t.Context()); err != nil || id != want {
		t.Fatalf("Key() = %v, %v; want %v", id, err, want)
	}
}

// waitKey polls until the verifier does or doesn't have the key.
func waitKey(t *testing.T, verifier verifierbucket.Verifier, id uuid.UUID, want bool) *mldsa.PublicKey {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		key, err := verifier.Key(t.Context(), id)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("verifier.Key: %v", err)
		}
		if (err == nil) == want {
			return key
		}
		if time.Now().After(deadline) {
			t.Fatalf("key %v: trusted = %t; want %t", id, !want, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func wantTrusted(t *testing.T, verifier verifierbucket.Verifier, id uuid.UUID) {
	t.Helper()
	waitKey(t, verifier, id, true)
}

func wantUntrusted(t *testing.T, verifier verifierbucket.Verifier, id uuid.UUID) {
	t.Helper()
	waitKey(t, verifier, id, false)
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
	signature, err := private.Sign(nil, message, &mldsa.Options{})
	if err != nil {
		t.Fatal(err)
	}

	public := waitKey(t, verifier, id, true)
	if err := mldsa.Verify(public, message, signature, nil); err != nil {
		t.Fatal(err)
	}
}

// ---- mocks ----

func mockJetstreamBucket(t *testing.T, ttl time.Duration) (keybucket.Issuer, verifierbucket.Verifier) {
	t.Helper()
	private, public := mockJetstreamKV(t)
	return keybucket.NewNatsIssuer(private, public, ttl), verifierbucket.NewNatsVerifier(public)
}

func mockJetstreamKV(t *testing.T) (private, public jetstream.KeyValue) {
	t.Helper()

	srv, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      -1, // any free port
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		t.Fatal(err)
	}

	srv.Start()
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})

	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS server did not start")
	}

	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	public, err = js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:         "public",
		LimitMarkerTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	private, err = js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket: "private",
	})
	if err != nil {
		t.Fatal(err)
	}

	return private, public
}
