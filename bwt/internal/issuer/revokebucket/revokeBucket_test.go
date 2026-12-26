package revokebucket_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/mock/gomock"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer/revokebucket"
	"codeberg.org/sneera-p/trio/bwt/test/mocks"
)

func TestMockRevoke(t *testing.T) {
	ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
	kv := mocks.NewMockJetStreamKeyValue(ctrl)
	id := uuid.New()

	kv.EXPECT().
		Create(gomock.Any(), id.String(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
			if len(opts) != 1 {
				t.Errorf("stored with %d options; want 1, its TTL", len(opts))
			}
			return 1, nil
		})

	if err := revokebucket.NewNatsIssuer(kv, time.Hour).Revoke(t.Context(), id); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
}

func TestMockRevokeErrors(t *testing.T) {
	outage := errors.New("outage")

	tests := map[string]struct{ nats, want error }{
		"Already Revoked": {jetstream.ErrKeyExists, nil}, // nothing left to do
		"Outage":          {outage, outage},              // the token is still valid
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
			kv := mocks.NewMockJetStreamKeyValue(ctrl)
			kv.EXPECT().Create(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(0), test.nats)

			if err := revokebucket.NewNatsIssuer(kv, time.Hour).Revoke(t.Context(), uuid.New()); !errors.Is(err, test.want) {
				t.Fatalf("Revoke: err = %v; want %v", err, test.want)
			}
		})
	}
}
