//go:build integration

// Package test checks the public API as the services use it.
package test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/issuer"
	"codeberg.org/sneera-p/trio/bwt/schema"
	"codeberg.org/sneera-p/trio/bwt/test/natstest"
	"codeberg.org/sneera-p/trio/bwt/verifier"
)

func TestIssueAndVerify(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	iss := newIssuer(t, srv)
	ver := newVerifier(t, srv)

	token := issue(t, iss, "user-42")
	ok, fbt, err := ver.VerifyToken(t.Context(), token)
	if !ok || err != nil {
		t.Fatalf("VerifyToken = %t, %v; want true, nil", ok, err)
	}
	if got := string(fbt.Body(nil).Subject()); got != "user-42" {
		t.Fatalf("subject = %q; want user-42", got)
	}
}

func TestVerifierWithoutIssuer(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	if _, err := verifier.New(t.Context(), srv.Connect(t)); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Fatalf("New: err = %v; want ErrBucketNotFound", err)
	}
}

func TestRevokeToken(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	iss, ver := newIssuer(t, srv), newVerifier(t, srv)
	token, other := issue(t, iss, "user"), issue(t, iss, "user")

	for range 2 { // revoking twice is fine
		if err := iss.RevokeToken(t.Context(), token); err != nil {
			t.Fatal(err)
		}
	}
	waitValid(t, ver, token, false)
	waitValid(t, ver, other, true)
}

// Tokens that we didn't issue must not end up in the bucket.
func TestRevokeForeignToken(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	iss := newIssuer(t, srv)
	foreign := issue(t, newIssuer(t, natstest.NewServer(t)), "user")

	if err := iss.RevokeToken(t.Context(), foreign); err != nil {
		t.Fatalf("RevokeToken: %v", err)
	}
	if err := iss.RevokeToken(t.Context(), []byte("garbage")); err == nil {
		t.Fatal("RevokeToken accepted garbage")
	}

	kv, err := srv.Connect(t).KeyValue(t.Context(), schema.REVOKED_BUCKET)
	if err != nil {
		t.Fatal(err)
	}
	if keys, err := kv.Keys(t.Context()); !errors.Is(err, jetstream.ErrNoKeysFound) {
		t.Fatalf("revoked bucket has %v, %v; want it empty", keys, err)
	}
}

func TestRotateKey(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	iss, ver := newIssuer(t, srv), newVerifier(t, srv)

	before := issue(t, iss, "user")
	if err := iss.RotateKey(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitValid(t, ver, issue(t, iss, "user"), true)
	waitValid(t, ver, before, true)
}

func TestRevokeAll(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	iss, ver := newIssuer(t, srv), newVerifier(t, srv)

	first := issue(t, iss, "user")
	if err := iss.RotateKey(t.Context()); err != nil {
		t.Fatal(err)
	}
	second := issue(t, iss, "user")

	if err := iss.RevokeAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitValid(t, ver, first, false)
	waitValid(t, ver, second, false)
	waitValid(t, ver, issue(t, iss, "user"), true)
}

// Tokens from every auth container must work, and all of them can revoke.
func TestTwoIssuers(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	a, b, ver := newIssuer(t, srv), newIssuer(t, srv), newVerifier(t, srv)
	fromA, fromB := issue(t, a, "user"), issue(t, b, "user")
	waitValid(t, ver, fromA, true)
	waitValid(t, ver, fromB, true)

	if err := b.RevokeToken(t.Context(), fromA); err != nil {
		t.Fatal(err)
	}
	waitValid(t, ver, fromA, false)
	waitValid(t, ver, fromB, true)
}

// After a long downtime the public key has expired, but not the private one.
func TestIssuerRestartsAfterKeyExpired(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	newIssuer(t, srv)
	ver := newVerifier(t, srv)

	public, err := srv.Connect(t).KeyValue(t.Context(), schema.PUBLIC_KEYS_BUCKET)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := public.Keys(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if err := public.Purge(t.Context(), key); err != nil {
			t.Fatal(err)
		}
	}

	waitValid(t, ver, issue(t, newIssuer(t, srv), "user"), true)
}

// Requests share the issuer and verifier. Tokens must not get mixed up.
func TestConcurrentRequests(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	iss, ver := newIssuer(t, srv), newVerifier(t, srv)

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			for n := range 20 {
				want := fmt.Sprintf("user-%d-%d", i, n)
				token, err := iss.IssueToken(t.Context(), &schema.BodyT{Subject: want})
				if err != nil {
					t.Error(err)
					return
				}
				ok, fbt, err := ver.VerifyToken(t.Context(), token)
				if !ok || err != nil {
					t.Errorf("VerifyToken = %t, %v; want true, nil", ok, err)
					return
				}
				if got := string(fbt.Body(nil).Subject()); got != want {
					t.Errorf("subject = %q; want %q", got, want)
				}
			}
		})
	}
	wg.Wait()
}

// ---- helpers ----

// Each issuer and verifier has its own connection, like a container.

func newIssuer(t *testing.T, srv *natstest.FakeNatsServer) *issuer.Issuer {
	t.Helper()
	iss, err := issuer.New(t.Context(), srv.Connect(t), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return iss
}

func newVerifier(t *testing.T, srv *natstest.FakeNatsServer) *verifier.Verifier {
	t.Helper()
	ver, err := verifier.New(t.Context(), srv.Connect(t))
	if err != nil {
		t.Fatal(err)
	}
	return ver
}

func issue(t *testing.T, iss *issuer.Issuer, subject string) []byte {
	t.Helper()
	token, err := iss.IssueToken(t.Context(), &schema.BodyT{Subject: subject})
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// waitValid polls, because the verifier gets changes with a short delay.
func waitValid(t *testing.T, ver *verifier.Verifier, token []byte, want bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ok, _, err := ver.VerifyToken(t.Context(), token)
		if err != nil {
			t.Fatalf("VerifyToken: %v", err)
		}
		if ok == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("token valid = %t; want %t", ok, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
