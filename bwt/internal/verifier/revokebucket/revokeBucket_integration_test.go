//go:build integration

package revokebucket_test

import (
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
	"codeberg.org/sneera-p/trio/bwt/test/natstest"
)

// wantRevoked is in revokeBucket_test.go.

// forEachNatsVerifier runs test on both implementations. kv is the issuer's
// connection to the same bucket, which is empty.
func forEachNatsVerifier(t *testing.T, test func(t *testing.T, kv jetstream.KeyValue, verifier revokebucket.Verifier)) {
	t.Run("NatsVerifier", func(t *testing.T) {
		t.Parallel()
		srv := natstest.NewServer(t)
		test(t, srv.KeyValue(t, "revoked"), revokebucket.NewNatsVerifier(srv.KeyValue(t, "revoked")))
	})
	t.Run("NatsCachedVerifier", func(t *testing.T) {
		t.Parallel()
		srv := natstest.NewServer(t)
		test(t, srv.KeyValue(t, "revoked"), natsCachedVerifier(t, srv))
	})
}

func TestNatsFindsRevoked(t *testing.T) {
	forEachNatsVerifier(t, func(t *testing.T, kv jetstream.KeyValue, verifier revokebucket.Verifier) {
		ids := make([]uuid.UUID, 5)
		for i := range ids {
			ids[i] = uuid.New()
			wantRevoked(t, verifier, ids[i], false)
			addRevoked(t, kv, ids[i], time.Hour)
		}
		for _, id := range ids {
			waitRevoked(t, verifier, id, true)
		}
		wantRevoked(t, verifier, uuid.New(), false)
	})
}

func TestNatsRevokedExpires(t *testing.T) {
	forEachNatsVerifier(t, func(t *testing.T, kv jetstream.KeyValue, verifier revokebucket.Verifier) {
		id := uuid.New()
		addRevoked(t, kv, id, time.Second) // the shortest NATS allows
		waitRevoked(t, verifier, id, true)
		waitRevoked(t, verifier, id, false)
	})
}

// ---- NatsCachedVerifier only ----

// Tokens revoked before startup must be known when the constructor returns.
func TestNatsCachedVerifierLoadsExisting(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	ids := make([]uuid.UUID, 20)
	kv := srv.KeyValue(t, "revoked")
	for i := range ids {
		ids[i] = uuid.New()
		addRevoked(t, kv, ids[i], time.Hour)
	}

	verifier := natsCachedVerifier(t, srv)
	for _, id := range ids {
		wantRevoked(t, verifier, id, true)
	}
}

// Revoked tokens must stay revoked while NATS is down, and new ones arrive later.
// Takes about 20 seconds, because the client is slow to notice its lost watch.
func TestNatsCachedVerifierSurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	t.Parallel()
	srv := natstest.NewServer(t)
	before, after := uuid.New(), uuid.New()
	addRevoked(t, srv.KeyValue(t, "revoked"), before, time.Hour)
	verifier := natsCachedVerifier(t, srv)

	srv.Stop()
	wantRevoked(t, verifier, before, true)

	srv.Start(t)
	addRevoked(t, srv.KeyValue(t, "revoked"), after, time.Hour)
	waitRevoked(t, verifier, after, true)
	wantRevoked(t, verifier, before, true)
}

// ---- helpers ----

func natsCachedVerifier(t *testing.T, srv *natstest.FakeNatsServer) *revokebucket.NatsCachedVerifier {
	t.Helper()
	verifier, err := revokebucket.NewNatsCachedVerifier(t.Context(), srv.KeyValue(t, "revoked"))
	if err != nil {
		t.Fatal(err)
	}
	return verifier
}

// addRevoked stores a revoked token id, as the issuer would.
func addRevoked(t *testing.T, kv jetstream.KeyValue, id uuid.UUID, ttl time.Duration) {
	t.Helper()
	if _, err := kv.Create(t.Context(), id.String(), []byte("revoked"), jetstream.KeyTTL(ttl)); err != nil {
		t.Fatal(err)
	}
}

// waitRevoked polls, because the cached verifier gets changes with a short delay.
func waitRevoked(t *testing.T, verifier revokebucket.Verifier, id uuid.UUID, want bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second) // only a NATS restart needs this long
	for {
		got, err := verifier.IsRevoked(t.Context(), id)
		if err != nil {
			t.Fatalf("IsRevoked: %v", err)
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("IsRevoked(%v) = %t; want %t", id, got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
