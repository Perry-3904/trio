package keybucket

import (
	"context"
	"crypto/mldsa"
	"errors"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
)

/**
 * Public bucket:  one entry per key, named by its id. Each expires on its own.
 * Private bucket: a single entry, CURRENT_KEY, replaced on every rotation. Value: id (16 bytes) | key
 */
type NatsIssuer struct {
	private jetstream.KeyValue
	public  jetstream.KeyValue
	ttl     time.Duration
}

// NewNatsIssuer needs a public bucket created with LimitMarkerTTL set.
// ttl must be longer than the rotation interval plus the token lifetime.
func NewNatsIssuer(private, public jetstream.KeyValue, ttl time.Duration) *NatsIssuer {
	return &NatsIssuer{private: private, public: public, ttl: ttl}
}

// Key returns the current key is use, or jetstream.ErrKeyNotFound if none is set.
func (b *NatsIssuer) Key(ctx context.Context) (uuid.UUID, *mldsa.PrivateKey, error) {
	entry, err := b.private.Get(ctx, CURRENT_KEY)
	if err != nil {
		return uuid.Nil(), nil, err
	}

	key, err := newSigningKey(entry.Value())
	if err != nil {
		return uuid.Nil(), nil, err
	}

	return key.id, key.val, nil
}

// Rotate generates a key pair and makes it current.
// If it fails, call it again.
func (b *NatsIssuer) Rotate(ctx context.Context) (uuid.UUID, error) {
	val, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		return uuid.Nil(), err
	}
   
	key := signingKey{
      id: uuid.New(),
      val: val,
   }

	// Public first: verifiers must know a key before anything is signed with it.
	if _, err := b.public.Create(ctx, key.id.String(), key.val.PublicKey().Bytes(), jetstream.KeyTTL(b.ttl)); err != nil {
		return uuid.Nil(), err
	}

	// Private Second
	if _, err := b.private.Put(ctx, CURRENT_KEY, key.bytes()); err != nil {
		return uuid.Nil(), err
	}

	return key.id, nil
}

// Revoke calls Rotate & removes the other public keys in use.
// Its tokens stop verifying too.
func (b *NatsIssuer) Revoke(ctx context.Context) error {
	id, err := b.Rotate(ctx)
	if err != nil {
		return err
	}

	keys, err := b.public.Keys(ctx) // was ListKeysFiltered
	if err != nil {
		return err
	}

	for _, key := range keys {
		if key == id.String() {
			continue
		}
		err = errors.Join(err, b.public.Purge(ctx, key))
	}
	return err
}
