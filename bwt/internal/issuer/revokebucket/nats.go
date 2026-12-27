package revokebucket

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
)

/**
 * kv bucket:  one entry per token, named by its tokenId. Each expires on its own.
 */
type NatsIssuer struct {
	kv  jetstream.KeyValue
	ttl time.Duration
}

// NewNatsIssuer needs a bucket created with LimitMarkerTTL set.
// ttl must be at least the token lifetime, or a revoked token becomes valid again.
func NewNatsIssuer(kv jetstream.KeyValue, ttl time.Duration) *NatsIssuer {
	return &NatsIssuer{kv, ttl}
}

// Revoke adds an entry on the kv if one does not exist yet.
// If it fails, the token is still valid.
func (b *NatsIssuer) Revoke(ctx context.Context, tokenId uuid.UUID) error {
	_, err := b.kv.Create(ctx, tokenId.String(), []byte("revoked"), jetstream.KeyTTL(b.ttl))
	if err != nil && !errors.Is(err, jetstream.ErrKeyExists) {
		return err
	}
	return nil
}
