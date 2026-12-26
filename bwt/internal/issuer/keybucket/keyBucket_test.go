package keybucket_test

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/mock/gomock"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer/keybucket"
	"codeberg.org/sneera-p/trio/bwt/test/mocks"
)

var errOutage = errors.New("outage")

// forEachIssuer runs test on both implementations. Set up the mocks before
// calling newIssuer, because the cached one reads the key at once.
func forEachIssuer(t *testing.T, test func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer)) {
	t.Run("NatsIssuer", func(t *testing.T) {
		m := newMockBuckets(t)
		test(t, m, func() keybucket.Issuer {
			return keybucket.NewNatsIssuer(m.private, m.public, time.Hour)
		})
	})
	t.Run("NatsCachedIssuer", func(t *testing.T) {
		m := newMockBuckets(t)
		test(t, m, func() keybucket.Issuer { return newCachedIssuer(t, m) })
	})
}

// Nothing overridden: both buckets are empty.
func TestMockKeyMissing(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		if _, _, err := newIssuer().Key(t.Context()); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("Key: err = %v; want ErrKeyNotFound", err)
		}
	})
}

func TestMockRotate(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		m.remember(t)
		issuer := newIssuer()

		for range 2 {
			m.calls = nil
			id, err := issuer.Rotate(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			// Verifiers must know a key before anything is signed with it.
			if want := []string{"public.Create", "private.Put"}; !slices.Equal(m.calls, want) {
				t.Fatalf("calls = %v; want %v", m.calls, want)
			}

			gotID, key, err := issuer.Key(t.Context())
			if err != nil || gotID != id {
				t.Fatalf("Key() = %v, %v; want %v", gotID, err, id)
			}

			// The public bucket must hold the public key, and only that.
			if !bytes.Equal(m.publicKeys[id.String()], key.PublicKey().Bytes()) {
				t.Fatal("the public bucket doesn't hold the public key under its id")
			}
		}
		if len(m.publicKeys) != 2 {
			t.Fatalf("%d public keys after 2 rotations; want 2", len(m.publicKeys))
		}
	})
}

// If the public key can't be published, the current key must not change.
func TestMockRotatePublicFails(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		m.public.EXPECT().Create(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(0), errOutage)
		m.private.EXPECT().Put(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		if id, err := newIssuer().Rotate(t.Context()); !errors.Is(err, errOutage) || id != uuid.Nil() {
			t.Fatalf("Rotate = %v, %v; want no id, %v", id, err, errOutage)
		}
	})
}

// Signing must go on with the old key, and calling Rotate again must work.
func TestMockRotatePrivateFails(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		m.remember(t)
		issuer := newIssuer()
		old, err := issuer.Rotate(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		m.private.EXPECT().Put(gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(0), errOutage)
		if id, err := issuer.Rotate(t.Context()); !errors.Is(err, errOutage) || id != uuid.Nil() {
			t.Fatalf("Rotate = %v, %v; want no id, %v", id, err, errOutage)
		}
		wantCurrentKey(t, issuer, old)

		m.remember(t)
		id, err := issuer.Rotate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		wantCurrentKey(t, issuer, id)
	})
}

func TestMockRevoke(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		m.remember(t)
		issuer := newIssuer()
		for range 3 {
			if _, err := issuer.Rotate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}

		if err := issuer.Revoke(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Only the new key is left, and it is the one used for signing.
		id, _, err := issuer.Key(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := m.publicKeys[id.String()]; !ok || len(m.publicKeys) != 1 {
			t.Fatalf("%d public keys left, current one among them: %t; want only the current one", len(m.publicKeys), ok)
		}
	})
}

// One failed Purge must be reported, but not stop the others.
func TestMockRevokePurgeFails(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		m.remember(t)
		issuer := newIssuer()
		for range 3 {
			if _, err := issuer.Rotate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}

		purged := 0
		m.public.EXPECT().
			Purge(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(context.Context, string, ...jetstream.KVDeleteOpt) error {
				purged++
				if purged == 1 {
					return errOutage
				}
				return nil
			}).
			Times(3)

		if err := issuer.Revoke(t.Context()); !errors.Is(err, errOutage) {
			t.Fatalf("Revoke: err = %v; want %v", err, errOutage)
		}
	})
}

// Without a new key, removing the old ones would lock everybody out.
func TestMockRevokeRotateFails(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		m.public.EXPECT().Create(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(0), errOutage)
		m.public.EXPECT().Purge(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		if err := newIssuer().Revoke(t.Context()); !errors.Is(err, errOutage) {
			t.Fatalf("Revoke: err = %v; want %v", err, errOutage)
		}
	})
}

func TestMockRevokeListFails(t *testing.T) {
	forEachIssuer(t, func(t *testing.T, m *mockBuckets, newIssuer func() keybucket.Issuer) {
		m.public.EXPECT().Keys(gomock.Any()).Return(nil, errOutage)

		if err := newIssuer().Revoke(t.Context()); !errors.Is(err, errOutage) {
			t.Fatalf("Revoke: err = %v; want %v", err, errOutage)
		}
	})
}

// ---- NatsIssuer only ----

func TestMockNatsIssuerKeyFails(t *testing.T) {
	m := newMockBuckets(t)
	issuer := keybucket.NewNatsIssuer(m.private, m.public, time.Hour)

	m.private.EXPECT().Get(gomock.Any(), keybucket.CURRENT_KEY).Return(nil, errOutage)
	if _, _, err := issuer.Key(t.Context()); !errors.Is(err, errOutage) {
		t.Errorf("Key: err = %v; want %v", err, errOutage)
	}

	m.private.EXPECT().Get(gomock.Any(), keybucket.CURRENT_KEY).Return(m.entry("junk", 1), nil)
	if _, _, err := issuer.Key(t.Context()); !errors.Is(err, keybucket.ErrMalformedKey) {
		t.Errorf("Key: err = %v; want ErrMalformedKey", err)
	}
}

// ---- NatsCachedIssuer only ----

func TestMockCachedIssuerStartFails(t *testing.T) {
	m := newMockBuckets(t)
	m.private.EXPECT().Get(gomock.Any(), keybucket.CURRENT_KEY).Return(nil, errOutage)

	if _, err := keybucket.NewNatsCachedIssuer(t.Context(), m.private, m.public, time.Hour); !errors.Is(err, errOutage) {
		t.Fatalf("NewNatsCachedIssuer: err = %v; want %v", err, errOutage)
	}
}

// The key is read from NATS once, then served from memory.
func TestMockCachedIssuerReadsOnce(t *testing.T) {
	m := newMockBuckets(t)
	id, value := newKeyValue(t)
	m.private.EXPECT().Get(gomock.Any(), keybucket.CURRENT_KEY).Return(m.entry(value, 1), nil).Times(1)
	issuer := newCachedIssuer(t, m)

	for range 5 {
		wantCurrentKey(t, issuer, id)
	}
}

// Another container rotates: the new key arrives through the watcher. Garbage
// must not replace it. synctest.Wait returns once the watcher has caught up.
func TestMockCachedIssuerFollowsWatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMockBuckets(t)
		updates := make(chan jetstream.KeyValueEntry, 10)
		m.private.EXPECT().
			Watch(gomock.Any(), keybucket.CURRENT_KEY).
			Return(mocks.NewMockJetStreamWatcher(m.ctrl, updates), nil)
		issuer := newCachedIssuer(t, m)

		id, value := newKeyValue(t)
		updates <- m.entry(value, 1)
		synctest.Wait()
		wantCurrentKey(t, issuer, id)

		updates <- m.entry("junk", 2)
		synctest.Wait()
		wantCurrentKey(t, issuer, id)
	})
}

// The rotation itself worked, so a failed refresh is not an error.
func TestMockCachedIssuerRefreshFails(t *testing.T) {
	m := newMockBuckets(t)
	issuer := newCachedIssuer(t, m)

	m.private.EXPECT().Get(gomock.Any(), keybucket.CURRENT_KEY).Return(nil, errOutage)
	if _, err := issuer.Rotate(t.Context()); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
}

// ---- helpers ----

// mockBuckets is a pair of mock buckets that are empty and always work.
type mockBuckets struct {
	ctrl            *gomock.Controller
	private, public *mocks.MockKeyValue

	// Filled in by remember.
	calls      []string
	publicKeys map[string][]byte
	privateKey *mocks.MockKeyValueEntry
	rev        uint64
}

func newMockBuckets(t *testing.T) *mockBuckets {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	return &mockBuckets{
		ctrl:       ctrl,
		private:    mocks.NewMockJetStreamKeyValue(ctrl),
		public:     mocks.NewMockJetStreamKeyValue(ctrl),
		publicKeys: make(map[string][]byte),
	}
}

// remember makes the mocks keep what is written to them, so that it can be read
// back.
func (m *mockBuckets) remember(t *testing.T) {
	any := gomock.Any()

	m.public.EXPECT().Create(any, any, any, any).
		DoAndReturn(func(_ context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
			if len(opts) != 1 {
				t.Errorf("public key stored with %d options; want 1, its TTL", len(opts))
			}
			m.calls = append(m.calls, "public.Create")
			m.publicKeys[key] = value
			return 1, nil
		}).AnyTimes()

	m.public.EXPECT().Keys(any).
		DoAndReturn(func(context.Context, ...jetstream.WatchOpt) (keys []string, _ error) {
			for key := range m.publicKeys {
				keys = append(keys, key)
			}
			return keys, nil
		}).AnyTimes()

	m.public.EXPECT().Purge(any, any, any).
		DoAndReturn(func(_ context.Context, key string, _ ...jetstream.KVDeleteOpt) error {
			delete(m.publicKeys, key)
			return nil
		}).AnyTimes()

	m.private.EXPECT().Put(any, keybucket.CURRENT_KEY, any).
		DoAndReturn(func(_ context.Context, _ string, value []byte) (uint64, error) {
			m.calls = append(m.calls, "private.Put")
			m.rev++
			m.privateKey = m.entry(string(value), m.rev)
			return m.rev, nil
		}).AnyTimes()

	m.private.EXPECT().Get(any, keybucket.CURRENT_KEY).
		DoAndReturn(func(context.Context, string) (jetstream.KeyValueEntry, error) {
			if m.privateKey == nil {
				return nil, jetstream.ErrKeyNotFound
			}
			return m.privateKey, nil
		}).AnyTimes()
}

// entry returns an entry of the private bucket.
func (m *mockBuckets) entry(value string, rev uint64) *mocks.MockKeyValueEntry {
	return mocks.NewMockJetStreamEntry(m.ctrl, keybucket.CURRENT_KEY, value, rev)
}

func newCachedIssuer(t *testing.T, m *mockBuckets) *keybucket.NatsCachedIssuer {
	t.Helper()
	issuer, err := keybucket.NewNatsCachedIssuer(t.Context(), m.private, m.public, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return issuer
}

// newKeyValue returns a new key as stored in the private bucket: id | key.
func newKeyValue(t *testing.T) (id uuid.UUID, value string) {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatal(err)
	}
	id = uuid.New()
	return id, string(id[:]) + string(key.Bytes())
}

func wantCurrentKey(t *testing.T, issuer keybucket.Issuer, want uuid.UUID) {
	t.Helper()
	if id, _, err := issuer.Key(t.Context()); err != nil || id != want {
		t.Fatalf("Key() = %v, %v; want %v", id, err, want)
	}
}
