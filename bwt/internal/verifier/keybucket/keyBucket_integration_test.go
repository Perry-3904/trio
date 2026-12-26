//go:build integration

package keybucket_test

import (
	"crypto/mldsa"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
	"codeberg.org/sneera-p/trio/bwt/test/natstest"
)

// newKey, wantKey and wantNoKey are in keyBucket_test.go.

// forEachNatsVerifier runs test on both implementations. public is the issuer's
// connection to the same bucket, which is empty.
func forEachNatsVerifier(t *testing.T, test func(t *testing.T, public jetstream.KeyValue, verifier keybucket.Verifier)) {
	t.Run("NatsVerifier", func(t *testing.T) {
		t.Parallel()
		srv := natstest.NewServer(t)
		test(t, srv.KeyValue(t, "public"), keybucket.NewNatsVerifier(srv.KeyValue(t, "public")))
	})
	t.Run("NatsCachedVerifier", func(t *testing.T) {
		t.Parallel()
		srv := natstest.NewServer(t)
		test(t, srv.KeyValue(t, "public"), natsCachedVerifier(t, srv))
	})
}

func TestNatsFindsKeys(t *testing.T) {
	forEachNatsVerifier(t, func(t *testing.T, public jetstream.KeyValue, verifier keybucket.Verifier) {
		wantNoKey(t, verifier, uuid.New())

		keys := make(map[uuid.UUID]*mldsa.PublicKey)
		for range 5 {
			id := uuid.New()
			keys[id] = addKey(t, public, id, time.Hour)
		}
		for id, key := range keys {
			waitKey(t, verifier, id, true)
			wantKey(t, verifier, id, key)
		}
	})
}

func TestNatsKeyRemoved(t *testing.T) {
	forEachNatsVerifier(t, func(t *testing.T, public jetstream.KeyValue, verifier keybucket.Verifier) {
		id, other := uuid.New(), uuid.New()
		addKey(t, public, id, time.Hour)
		otherKey := addKey(t, public, other, time.Hour)
		waitKey(t, verifier, id, true)
		waitKey(t, verifier, other, true)

		if err := public.Purge(t.Context(), id.String()); err != nil {
			t.Fatal(err)
		}
		waitKey(t, verifier, id, false)
		wantKey(t, verifier, other, otherKey)
	})
}

func TestNatsKeyExpires(t *testing.T) {
	forEachNatsVerifier(t, func(t *testing.T, public jetstream.KeyValue, verifier keybucket.Verifier) {
		id := uuid.New()
		addKey(t, public, id, time.Second) // the shortest NATS allows
		waitKey(t, verifier, id, true)
		waitKey(t, verifier, id, false)
	})
}

// ---- NatsCachedVerifier only ----

// Keys that exist at startup must be there as soon as the constructor returns.
func TestNatsCachedVerifierLoadsExisting(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	public := srv.KeyValue(t, "public")
	keys := make(map[uuid.UUID]*mldsa.PublicKey)
	for range 20 {
		id := uuid.New()
		keys[id] = addKey(t, public, id, time.Hour)
	}

	verifier := natsCachedVerifier(t, srv)
	for id, key := range keys {
		wantKey(t, verifier, id, key)
	}
}

// Verifying must go on while NATS is down, and follow changes afterwards.
// Takes about 20 seconds, because the client is slow to notice its lost watch.
func TestNatsCachedVerifierSurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	t.Parallel()
	srv := natstest.NewServer(t)
	kept, removed, added := uuid.New(), uuid.New(), uuid.New()
	keptKey := addKey(t, srv.KeyValue(t, "public"), kept, time.Hour)
	addKey(t, srv.KeyValue(t, "public"), removed, time.Hour)
	verifier := natsCachedVerifier(t, srv)

	srv.Stop()
	wantKey(t, verifier, kept, keptKey)

	srv.Start(t)
	public := srv.KeyValue(t, "public")
	if err := public.Purge(t.Context(), removed.String()); err != nil {
		t.Fatal(err)
	}
	addKey(t, public, added, time.Hour)

	waitKey(t, verifier, added, true)
	wantNoKey(t, verifier, removed)
	wantKey(t, verifier, kept, keptKey)
}

// ---- helpers ----

func natsCachedVerifier(t *testing.T, srv *natstest.FakeNatsServer) *keybucket.NatsCachedVerifier {
	t.Helper()
	verifier, err := keybucket.NewNatsCachedVerifier(t.Context(), srv.KeyValue(t, "public"))
	if err != nil {
		t.Fatal(err)
	}
	return verifier
}

// addKey stores a new public key, as the issuer would.
func addKey(t *testing.T, public jetstream.KeyValue, id uuid.UUID, ttl time.Duration) *mldsa.PublicKey {
	t.Helper()
	key := newKey(t)
	if _, err := public.Create(t.Context(), id.String(), key.Bytes(), jetstream.KeyTTL(ttl)); err != nil {
		t.Fatal(err)
	}
	return key
}

// waitKey polls, because the cached verifier gets changes with a short delay.
func waitKey(t *testing.T, verifier keybucket.Verifier, id uuid.UUID, want bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second) // only a NATS restart needs this long
	for {
		_, err := verifier.Key(t.Context(), id)
		if (err == nil) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Key(%v): err = %v; want found = %t", id, err, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
