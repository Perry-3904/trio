package keybucket_test

import (
	"crypto/mldsa"
	"errors"
	"testing"
	"testing/synctest"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/mock/gomock"

	"codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
	"codeberg.org/sneera-p/trio/bwt/test/mocks"
)

var errOutage = errors.New("outage")

// ---- NatsVerifier ----

func TestMockNatsVerifier(t *testing.T) {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	kv := mocks.NewMockJetStreamKeyValue(ctrl)
	verifier := keybucket.NewNatsVerifier(kv)
	id, key := uuid.New(), newKey(t)

	// Nothing overridden: the bucket is empty.
	wantNoKey(t, verifier, id)

	kv.EXPECT().Get(gomock.Any(), id.String()).Return(mocks.NewMockJetStreamEntry(ctrl, id.String(), string(key.Bytes()), 1), nil)
	wantKey(t, verifier, id, key)

	// An outage must not look like an unknown key.
	kv.EXPECT().Get(gomock.Any(), id.String()).Return(nil, errOutage)
	if _, err := verifier.Key(t.Context(), id); !errors.Is(err, errOutage) || errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("Key: err = %v; want %v", err, errOutage)
	}

	kv.EXPECT().Get(gomock.Any(), id.String()).Return(mocks.NewMockJetStreamEntry(ctrl, id.String(), "junk", 2), nil)
	if key, err := verifier.Key(t.Context(), id); err == nil {
		t.Fatalf("Key() = %v for a malformed entry; want an error", key)
	}
}

// ---- NatsCachedVerifier ----

func TestMockCachedVerifierEmpty(t *testing.T) {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	kv := mocks.NewMockJetStreamKeyValue(ctrl)

	verifier, err := keybucket.NewNatsCachedVerifier(t.Context(), kv)
	if err != nil {
		t.Fatal(err)
	}
	wantNoKey(t, verifier, uuid.New())
}

func TestMockCachedVerifierStartFails(t *testing.T) {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	kv := mocks.NewMockJetStreamKeyValue(ctrl)
	kv.EXPECT().WatchAll(gomock.Any()).Return(nil, errOutage)

	if _, err := keybucket.NewNatsCachedVerifier(t.Context(), kv); !errors.Is(err, errOutage) {
		t.Fatalf("NewNatsCachedVerifier: err = %v; want %v", err, errOutage)
	}
}

// synctest.Wait returns once the watcher has handled everything sent to it.
func TestMockCachedVerifierFollowsWatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
		kv := mocks.NewMockJetStreamKeyValue(ctrl)
		put := func(id uuid.UUID, value string) jetstream.KeyValueEntry {
			return mocks.NewMockJetStreamEntry(ctrl, id.String(), value, 1)
		}
		first, second, bad := uuid.New(), uuid.New(), uuid.New()
		firstKey, secondKey := newKey(t), newKey(t)

		updates := make(chan jetstream.KeyValueEntry, 10)
		updates <- put(first, string(firstKey.Bytes()))
		updates <- put(bad, "junk")
		updates <- nil // everything loaded
		kv.EXPECT().WatchAll(gomock.Any()).Return(mocks.NewMockJetStreamWatcher(ctrl, updates), nil)

		// Keys come from memory, so an unknown id can't be used to flood NATS.
		kv.EXPECT().Get(gomock.Any(), gomock.Any()).Times(0)

		verifier, err := keybucket.NewNatsCachedVerifier(t.Context(), kv)
		if err != nil {
			t.Fatal(err)
		}
		wantKey(t, verifier, first, firstKey)
		wantNoKey(t, verifier, bad)
		wantNoKey(t, verifier, second)

		// The issuer rotates.
		updates <- put(second, string(secondKey.Bytes()))
		synctest.Wait()
		wantKey(t, verifier, first, firstKey)
		wantKey(t, verifier, second, secondKey)

		// The first key expires.
		expired := mocks.NewMockJetStreamEntry(ctrl, first.String(), "", 2)
		expired.EXPECT().Operation().Return(jetstream.KeyValuePurge).AnyTimes()
		updates <- expired
		synctest.Wait()
		wantNoKey(t, verifier, first)
		wantKey(t, verifier, second, secondKey)
	})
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

func wantKey(t *testing.T, verifier keybucket.Verifier, id uuid.UUID, want *mldsa.PublicKey) {
	t.Helper()
	key, err := verifier.Key(t.Context(), id)
	if err != nil {
		t.Fatalf("Key(%v): %v", id, err)
	}
	if !key.Equal(want) {
		t.Fatalf("Key(%v) returned a different key", id)
	}
}

func wantNoKey(t *testing.T, verifier keybucket.Verifier, id uuid.UUID) {
	t.Helper()
	if _, err := verifier.Key(t.Context(), id); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("Key(%v): err = %v; want ErrKeyNotFound", id, err)
	}
}
