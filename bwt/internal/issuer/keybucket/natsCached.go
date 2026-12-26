package keybucket

import (
	"context"
	"crypto/mldsa"
	"time"
	"uuid"

	"codeberg.org/sneera-p/trio/bwt/internal/natscache"
	"github.com/nats-io/nats.go/jetstream"
)

// NatsCachedIssuer keeps a copy of the current private key in memory.
type NatsCachedIssuer struct {
	src   *NatsIssuer
	cache *natscache.Entry[signingKey]
}

// NewNatsCachedIssuer loads the current key, if any, and keeps it up to
// date until ctx is cancelled, so ctx must live as long as the service. Don't
// pass a request's context or one with a timeout.
func NewNatsCachedIssuer(ctx context.Context, private, public jetstream.KeyValue, ttl time.Duration) (*NatsCachedIssuer, error) {
	cache, err := natscache.NewEntry(ctx, CURRENT_KEY, private, newSigningKey)
	if err != nil {
		return nil, err
	}
   
	return &NatsCachedIssuer{
      src: NewNatsIssuer(private, public, ttl),
      cache: cache,
   }, nil
}

// Key returns the current key, or jetstream.ErrKeyNotFound if none is set.
func (b *NatsCachedIssuer) Key(_ context.Context) (uuid.UUID, *mldsa.PrivateKey, error) {
	key, ok := b.cache.Get()
	if !ok {
		return uuid.Nil(), nil, jetstream.ErrKeyNotFound
	}
	return key.id, key.val, nil
}

// Rotate generates a key pair and makes it current.
// If it fails, call it again.
func (b *NatsCachedIssuer) Rotate(ctx context.Context) (uuid.UUID, error) {
	id, err := b.src.Rotate(ctx)
	if err != nil {
		return uuid.Nil(), err
	}
	b.cache.Refresh(ctx) // if this fails, the watcher will deliver it
	return id, nil
}

// Revoke calls Rotate & removes the other public keys in use.
// If it fails, call it again.
func (b *NatsCachedIssuer) Revoke(ctx context.Context) error {
	err := b.src.Revoke(ctx)
	b.cache.Refresh(ctx) // even on failure: the key may already have been replaced
	return err
}
