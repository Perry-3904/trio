package keybucket_test

import (
	"context"
	"crypto/mldsa"
	"errors"
	"net"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
)

// addKeyFunc stores a public key, as the issuer would.
type addKeyFunc func(id uuid.UUID, key *mldsa.PublicKey)

// removeKeyFunc deletes a public key, as the issuer's Revoke would.
type removeKeyFunc func(id uuid.UUID)

type mockBucketFunc func(t *testing.T, ttl time.Duration) (keybucket.Verifier, addKeyFunc, removeKeyFunc)

func TestNatsVerifier(t *testing.T) {
	testKeyBucket(t, mockJetstreamBucket)
}

func TestNatsCachedVerifier(t *testing.T) {
	testKeyBucket(t, func(t *testing.T, ttl time.Duration) (keybucket.Verifier, addKeyFunc, removeKeyFunc) {
		public := mockJetstreamKV(t)
		return newCached(t, public), addKey(t, public, ttl), removeKey(t, public)
	})
}

func testKeyBucket(t *testing.T, mockBucket mockBucketFunc) {
	t.Run("Unknown Key", func(t *testing.T) {
		bucket, add, _ := mockBucket(t, time.Hour)
		add(uuid.New(), newKey(t))
		waitKey(t, bucket, uuid.New(), nil)
	})

	t.Run("Finds Each Key By Id", func(t *testing.T) {
		bucket, add, _ := mockBucket(t, time.Hour)

		keys := make(map[uuid.UUID]*mldsa.PublicKey)
		for range 5 {
			id := uuid.New()
			keys[id] = newKey(t)
			add(id, keys[id])
		}
		for id, key := range keys {
			waitKey(t, bucket, id, key)
		}
	})

	t.Run("Key Expires", func(t *testing.T) {
		bucket, add, _ := mockBucket(t, time.Second) // the shortest NATS allows
		id, key := uuid.New(), newKey(t)
		add(id, key)
		waitKey(t, bucket, id, key)
		waitKey(t, bucket, id, nil)
	})

	t.Run("Key Removed", func(t *testing.T) {
		bucket, add, remove := mockBucket(t, time.Hour)
		id, other := uuid.New(), uuid.New()
		key, otherKey := newKey(t), newKey(t)
		add(id, key)
		add(other, otherKey)
		waitKey(t, bucket, id, key)

		remove(id)
		waitKey(t, bucket, id, nil)
		waitKey(t, bucket, other, otherKey)
	})
}

func TestNatsVerifierContextCancelled(t *testing.T) {
	bucket, _, _ := mockJetstreamBucket(t, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := bucket.Key(ctx, uuid.New()); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v; want context.Canceled", err)
	}
}

// Keys that exist at startup must be there as soon as the constructor returns.
func TestNatsCachedVerifierLoadsExistingKeys(t *testing.T) {
	public := mockJetstreamKV(t)
	add := addKey(t, public, time.Hour)
	var ids []uuid.UUID
	for range 20 {
		id := uuid.New()
		add(id, newKey(t))
		ids = append(ids, id)
	}

	bucket := newCached(t, public)
	for _, id := range ids {
		if _, err := bucket.Key(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNatsCachedVerifierSkipsBadEntries(t *testing.T) {
	public := mockJetstreamKV(t)
	for _, name := range []string{"not-a-uuid", uuid.New().String()} {
		if _, err := public.Put(t.Context(), name, []byte("junk")); err != nil {
			t.Fatal(err)
		}
	}

	bucket := newCached(t, public)
	id, key := uuid.New(), newKey(t)
	addKey(t, public, time.Hour)(id, key)
	waitKey(t, bucket, id, key)
}

func TestNatsCachedVerifierStartFails(t *testing.T) {
	public := mockJetstreamKV(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := keybucket.NewNatsCachedVerifier(ctx, public); err == nil {
		t.Fatal("constructor succeeded with a cancelled context")
	}
}

// The cache must keep serving while NATS is down, and catch up afterwards.
func TestNatsCachedVerifierSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	srv := startServer(t, dir, -1)
	port := srv.Addr().(*net.TCPAddr).Port

	public := createPublic(t, connect(t, srv))
	bucket := newCached(t, public)
	kept, keptKey := uuid.New(), newKey(t)
	revoked, revokedKey := uuid.New(), newKey(t)
	addKey(t, public, time.Hour)(kept, keptKey)
	addKey(t, public, time.Hour)(revoked, revokedKey)
	waitKey(t, bucket, kept, keptKey)
	waitKey(t, bucket, revoked, revokedKey)

	srv.Shutdown()
	srv.WaitForShutdown()
	if _, err := bucket.Key(t.Context(), kept); err != nil {
		t.Fatalf("key lost while NATS is down: %v", err)
	}

	srv = startServer(t, dir, port)
	issuer, err := connect(t, srv).KeyValue(t.Context(), "public")
	if err != nil {
		t.Fatal(err)
	}
	added, addedKey := uuid.New(), newKey(t)
	removeKey(t, issuer)(revoked)
	addKey(t, issuer, time.Hour)(added, addedKey)

	waitKey(t, bucket, added, addedKey)
	waitKey(t, bucket, revoked, nil)
	waitKey(t, bucket, kept, keptKey)
}

// ---- helpers ----

func newKey(t *testing.T) *mldsa.PublicKey {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatal(err)
	}
	return key.PublicKey()
}

func newCached(t *testing.T, public jetstream.KeyValue) *keybucket.NatsCachedVerifier {
	t.Helper()
	bucket, err := keybucket.NewNatsCachedVerifier(t.Context(), public)
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

// waitKey polls until the verifier returns want for id. A nil want means the
// key must not be found.
func waitKey(t *testing.T, verifier keybucket.Verifier, id uuid.UUID, want *mldsa.PublicKey) {
	t.Helper()
	// Long, because after a NATS restart the client takes up to about 20 seconds
	// to notice that its watch is gone. Other tests finish at once.
	deadline := time.Now().Add(45 * time.Second)
	for {
		key, err := verifier.Key(t.Context(), id)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("Key: %v", err)
		}
		if (err == nil) == (want != nil) && (want == nil || key.Equal(want)) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Key(%v): found = %t (err = %v); want found = %t", id, err == nil, err, want != nil)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ---- mocks ----

func mockJetstreamBucket(t *testing.T, ttl time.Duration) (keybucket.Verifier, addKeyFunc, removeKeyFunc) {
	t.Helper()
	public := mockJetstreamKV(t)
	return keybucket.NewNatsVerifier(public), addKey(t, public, ttl), removeKey(t, public)
}

func mockJetstreamKV(t *testing.T) jetstream.KeyValue {
	t.Helper()
	return createPublic(t, connect(t, startServer(t, t.TempDir(), -1)))
}

func addKey(t *testing.T, public jetstream.KeyValue, ttl time.Duration) addKeyFunc {
	return func(id uuid.UUID, key *mldsa.PublicKey) {
		t.Helper()
		if _, err := public.Create(t.Context(), id.String(), key.Bytes(), jetstream.KeyTTL(ttl)); err != nil {
			t.Fatal(err)
		}
	}
}

func removeKey(t *testing.T, public jetstream.KeyValue) removeKeyFunc {
	return func(id uuid.UUID) {
		t.Helper()
		if err := public.Purge(t.Context(), id.String()); err != nil {
			t.Fatal(err)
		}
	}
}

// startServer runs a real NATS server. Port -1 picks any free port.
func startServer(t *testing.T, dir string, port int) *server.Server {
	t.Helper()

	srv, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      port,
		JetStream: true,
		StoreDir:  dir,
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
	return srv
}

func connect(t *testing.T, srv *server.Server) jetstream.JetStream {
	t.Helper()

	nc, err := nats.Connect(srv.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

func createPublic(t *testing.T, js jetstream.JetStream) jetstream.KeyValue {
	t.Helper()

	public, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:         "public",
		LimitMarkerTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return public
}
