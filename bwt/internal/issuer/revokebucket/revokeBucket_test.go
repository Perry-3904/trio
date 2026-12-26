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

	"codeberg.org/sneera-p/trio/bwt/internal/issuer/revokebucket"
	verifierbucket "codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
)

// mockBucketFunc returns an issuer and a verifier that share the same empty
// storage. Entries expire after ttl.
type mockBucketFunc func(t *testing.T, ttl time.Duration) (revokebucket.Issuer, verifierbucket.Verifier)

func TestNatsIssuer(t *testing.T) {
	testRevokeBucket(t, mockJetstreamBucket)
}

func testRevokeBucket(t *testing.T, mockBucket mockBucketFunc) {
	t.Run("Revokes Only That Token", func(t *testing.T) {
		issuer, verifier := mockBucket(t, time.Hour)
		id, other := uuid.New(), uuid.New()
		waitRevoked(t, verifier, id, false)

		revoke(t, issuer, id)
		waitRevoked(t, verifier, id, true)
		waitRevoked(t, verifier, other, false)
	})

	t.Run("Revoke Twice", func(t *testing.T) {
		issuer, verifier := mockBucket(t, time.Hour)
		id := uuid.New()
		revoke(t, issuer, id)
		revoke(t, issuer, id)
		waitRevoked(t, verifier, id, true)
	})

	t.Run("Entry Expires", func(t *testing.T) {
		issuer, verifier := mockBucket(t, time.Second) // the shortest NATS allows
		id := uuid.New()
		revoke(t, issuer, id)
		waitRevoked(t, verifier, id, true)
		waitRevoked(t, verifier, id, false)
	})

	// A failed Revoke must say so: the token is still valid.
	t.Run("Revoke Reports Failure", func(t *testing.T) {
		issuer, verifier := mockBucket(t, time.Hour)
		id := uuid.New()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if err := issuer.Revoke(ctx, id); !errors.Is(err, context.Canceled) {
			t.Errorf("Revoke: err = %v; want context.Canceled", err)
		}
		waitRevoked(t, verifier, id, false)
	})
}

// ---- helpers ----

func revoke(t *testing.T, issuer revokebucket.Issuer, id uuid.UUID) {
	t.Helper()
	if err := issuer.Revoke(t.Context(), id); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
}

// waitRevoked polls, so the same tests can cover a cached verifier.
func waitRevoked(t *testing.T, verifier verifierbucket.Verifier, id uuid.UUID, want bool) {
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

func mockJetstreamBucket(t *testing.T, ttl time.Duration) (revokebucket.Issuer, verifierbucket.Verifier) {
	t.Helper()
	kv := mockJetstreamKV(t)
	return revokebucket.NewNatsIssuer(kv, ttl), verifierbucket.NewNatsVerifier(kv)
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
