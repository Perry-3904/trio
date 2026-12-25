package keybucket

import (
	"context"
	"crypto/mldsa"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
)

/**
 * Public bucket:  one entry per key, named by its id. Each expires on its own.
 */
type NatsVerifier struct {
	public jetstream.KeyValue
}

func NewNatsVerifier(public jetstream.KeyValue) *NatsVerifier {
	return &NatsVerifier{public: public}
}

// Key returns key corresponding to id OR jetstream.ErrKeyNotFound if the key is unknown or expired.
func (b *NatsVerifier) Key(ctx context.Context, id uuid.UUID) (*mldsa.PublicKey, error) {
	entry, err := b.public.Get(ctx, id.String())
	if err != nil {
		return nil, err
	}
	return mldsa.NewPublicKey(mldsa.MLDSA44(), entry.Value())
}
