//go:build integration

package revokebucket_test

import (
	"testing"
	"time"
	"uuid"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer/revokebucket"
	verifierbucket "codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
	"codeberg.org/sneera-p/trio/bwt/test/natstest"
)

// These use the real verifier, to prove that both sides name entries the same way.

func TestNatsRevoke(t *testing.T) {
	t.Parallel()
	issuer, verifier := newNatsBuckets(t, time.Hour)
	id, other := uuid.New(), uuid.New()
	waitRevoked(t, verifier, id, false)

	for range 2 { // revoking twice is fine
		if err := issuer.Revoke(t.Context(), id); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
	}
	waitRevoked(t, verifier, id, true)
	waitRevoked(t, verifier, other, false)
}

func TestNatsRevokeExpires(t *testing.T) {
	t.Parallel()
	issuer, verifier := newNatsBuckets(t, time.Second) // the shortest NATS allows
	id := uuid.New()

	if err := issuer.Revoke(t.Context(), id); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	waitRevoked(t, verifier, id, true)
	waitRevoked(t, verifier, id, false)
}

// ---- helpers ----

// newNatsBuckets returns both sides, each on its own connection.
func newNatsBuckets(t *testing.T, ttl time.Duration) (revokebucket.Issuer, verifierbucket.Verifier) {
	t.Helper()
	srv := natstest.NewServer(t)
	return revokebucket.NewNatsIssuer(srv.KeyValue(t, "revoked"), ttl),
		verifierbucket.NewNatsVerifier(srv.KeyValue(t, "revoked"))
}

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
		time.Sleep(10 * time.Millisecond)
	}
}
