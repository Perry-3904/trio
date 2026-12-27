package revokebucket

import (
	"context"
	"errors"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
)

/**
 * kv bucket:  one entry per token, named by its tokenId. Each expires on its own.
 */
type NatsVerifier struct {
	kv jetstream.KeyValue
}

func NewNatsVerifier(kv jetstream.KeyValue) *NatsVerifier {
	return &NatsVerifier{kv}
}

// IsRevoked reports whether the token was revoked.
// If it returns an error, the answer is unknown, so the caller must reject the token.
func (b *NatsVerifier) IsRevoked(ctx context.Context, tokenId uuid.UUID) (bool, error) {
	_, err := b.kv.Get(ctx, tokenId.String())
	if err != nil {
		if !errors.Is(err, jetstream.ErrKeyNotFound) {
			return false, err
		}
		return false, nil
	}
	return true, nil
}
