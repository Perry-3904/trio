package revokebucket_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
)

// revokeFunc stores a revoked token id, as the issuer would.
type revokeFunc func(id uuid.UUID)

// mockBucketFunc returns a verifier with empty storage and a way to fill it.
// Entries expire after ttl.
type mockBucketFunc func(t *testing.T, ttl time.Duration) (revokebucket.Verifier, revokeFunc)

func TestNatsVerifier(t *testing.T) {
	testRevokeBucket(t, mockJetstreamBucket)
}

func TestNatsCachedVerifier(t *testing.T) {
	testRevokeBucket(t, func(t *testing.T, ttl time.Duration) (revokebucket.Verifier, revokeFunc) {
		kv := mockJetstreamKV(t)
		return newCached(t, kv), revokeIn(t, kv, ttl)
	})
}

func testRevokeBucket(t *testing.T, mockBucket mockBucketFunc) {
	t.Run("Unknown Token", func(t *testing.T) {
		verifier, _ := mockBucket(t, time.Hour)
		waitRevoked(t, verifier, uuid.New(), false)
	})

	t.Run("Finds Only Revoked Tokens", func(t *testing.T) {
		verifier, revoke := mockBucket(t, time.Hour)

		var ids []uuid.UUID
		for range 5 {
			id := uuid.New()
			revoke(id)
			ids = append(ids, id)
		}
		for _, id := range ids {
			waitRevoked(t, verifier, id, true)
		}
		waitRevoked(t, verifier, uuid.New(), false)
	})

	t.Run("Entry Expires", func(t *testing.T) {
		verifier, revoke := mockBucket(t, time.Second) // the shortest NATS allows
		id := uuid.New()
		revoke(id)
		waitRevoked(t, verifier, id, true)
		waitRevoked(t, verifier, id, false)
	})
}

// An outage must not look like "not revoked".
func TestNatsVerifierReportsFailure(t *testing.T) {
	verifier, _ := mockJetstreamBucket(t, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := verifier.IsRevoked(ctx, uuid.New()); !errors.Is(err, context.Canceled) {
		t.Fatalf("IsRevoked: err = %v; want context.Canceled", err)
	}
}

// Tokens revoked before startup must be known when the constructor returns.
func TestNatsCachedVerifierLoadsExisting(t *testing.T) {
	kv := mockJetstreamKV(t)
	id := uuid.New()
	revokeIn(t, kv, time.Hour)(id)

	if revoked, err := newCached(t, kv).IsRevoked(t.Context(), id); err != nil || !revoked {
		t.Fatalf("IsRevoked = %t, %v; want true", revoked, err)
	}
}

// ---- helpers ----

func newCached(t *testing.T, kv jetstream.KeyValue) *revokebucket.NatsCachedVerifier {
	t.Helper()
	verifier, err := revokebucket.NewNatsCachedVerifier(t.Context(), kv)
	if err != nil {
		t.Fatal(err)
	}
	return verifier
}

// revokeIn returns a revokeFunc that writes to kv.
func revokeIn(t *testing.T, kv jetstream.KeyValue, ttl time.Duration) revokeFunc {
	return func(id uuid.UUID) {
		t.Helper()
		if _, err := kv.Create(t.Context(), id.String(), []byte("revoked"), jetstream.KeyTTL(ttl)); err != nil {
			t.Fatal(err)
		}
	}
}

// waitRevoked polls, so the same tests can cover a cached verifier.
func waitRevoked(t *testing.T, verifier revokebucket.Verifier, id uuid.UUID, want bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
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
		time.Sleep(20 * time.Millisecond)
	}
}

// ---- mocks ----

func mockJetstreamBucket(t *testing.T, ttl time.Duration) (revokebucket.Verifier, revokeFunc) {
	t.Helper()
	kv := mockJetstreamKV(t)
	return revokebucket.NewNatsVerifier(kv), revokeIn(t, kv, ttl)
}

func mockJetstreamKV(t *testing.T) jetstream.KeyValue {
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

	kv, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:         "revoked",
		LimitMarkerTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return kv
}
