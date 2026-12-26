package revokebucket_test

import (
	"errors"
	"testing"
	"testing/synctest"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/mock/gomock"

	"codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
	"codeberg.org/sneera-p/trio/bwt/test/mocks"
)

var errOutage = errors.New("outage")

// ---- NatsVerifier ----

func TestMockNatsVerifier(t *testing.T) {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	kv := mocks.NewMockJetStreamKeyValue(ctrl)
	verifier := revokebucket.NewNatsVerifier(kv)
	id := uuid.New()

	// Nothing overridden: the bucket is empty.
	wantRevoked(t, verifier, id, false)

	kv.EXPECT().Get(gomock.Any(), id.String()).Return(mocks.NewMockJetStreamEntry(ctrl, id.String(), "revoked", 1), nil)
	wantRevoked(t, verifier, id, true)

	// An outage must not look like "not revoked".
	kv.EXPECT().Get(gomock.Any(), id.String()).Return(nil, errOutage)
	if _, err := verifier.IsRevoked(t.Context(), id); !errors.Is(err, errOutage) {
		t.Fatalf("IsRevoked: err = %v; want %v", err, errOutage)
	}
}

// ---- NatsCachedVerifier ----

func TestMockCachedVerifierEmpty(t *testing.T) {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	kv := mocks.NewMockJetStreamKeyValue(ctrl)

	verifier, err := revokebucket.NewNatsCachedVerifier(t.Context(), kv)
	if err != nil {
		t.Fatal(err)
	}
	wantRevoked(t, verifier, uuid.New(), false)
}

// Starting with an empty cache would accept every revoked token.
func TestMockCachedVerifierStartFails(t *testing.T) {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	kv := mocks.NewMockJetStreamKeyValue(ctrl)
	kv.EXPECT().WatchAll(gomock.Any()).Return(nil, errOutage)

	if _, err := revokebucket.NewNatsCachedVerifier(t.Context(), kv); !errors.Is(err, errOutage) {
		t.Fatalf("NewNatsCachedVerifier: err = %v; want %v", err, errOutage)
	}
}

// synctest.Wait returns once the watcher has handled everything sent to it.
func TestMockCachedVerifierFollowsWatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
		kv := mocks.NewMockJetStreamKeyValue(ctrl)
		first, second := uuid.New(), uuid.New()

		updates := make(chan jetstream.KeyValueEntry, 10)
		updates <- mocks.NewMockJetStreamEntry(ctrl, first.String(), "revoked", 1)
		updates <- nil // everything loaded
		kv.EXPECT().WatchAll(gomock.Any()).Return(mocks.NewMockJetStreamWatcher(ctrl, updates), nil)

		// Answers come from memory, not from a request per token.
		kv.EXPECT().Get(gomock.Any(), gomock.Any()).Times(0)

		verifier, err := revokebucket.NewNatsCachedVerifier(t.Context(), kv)
		if err != nil {
			t.Fatal(err)
		}
		wantRevoked(t, verifier, first, true)
		wantRevoked(t, verifier, second, false)

		// Only the id counts, so an empty value is still a revocation.
		updates <- mocks.NewMockJetStreamEntry(ctrl, second.String(), "", 2)
		synctest.Wait()
		wantRevoked(t, verifier, second, true)

		// The first entry expires.
		expired := mocks.NewMockJetStreamEntry(ctrl, first.String(), "", 3)
		expired.EXPECT().Operation().Return(jetstream.KeyValuePurge).AnyTimes()
		updates <- expired
		synctest.Wait()
		wantRevoked(t, verifier, first, false)
		wantRevoked(t, verifier, second, true)
	})
}

// ---- helpers ----

func wantRevoked(t *testing.T, verifier revokebucket.Verifier, id uuid.UUID, want bool) {
	t.Helper()
	if got, err := verifier.IsRevoked(t.Context(), id); err != nil || got != want {
		t.Fatalf("IsRevoked(%v) = %t, %v; want %t", id, got, err, want)
	}
}
