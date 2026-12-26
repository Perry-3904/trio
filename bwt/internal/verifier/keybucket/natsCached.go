package keybucket

import (
	"context"
	"crypto/mldsa"
	"uuid"

	"codeberg.org/sneera-p/trio/bwt/internal/natscache"
	"github.com/nats-io/nats.go/jetstream"
)

// NatsCachedVerifier keeps a copy of the public bucket in memory.
// Only the watcher goroutine changes it.
type NatsCachedVerifier struct {
	src   *NatsVerifier
	cache *natscache.Bucket[*mldsa.PublicKey]
}

// NewNatsCachedVerifier returns once every existing key is loaded.
// The cache is kept up to date until ctx is cancelled, so ctx must live as long
// as the service. Don't pass a request's context or one with a timeout.
func NewNatsCachedVerifier(ctx context.Context, public jetstream.KeyValue) (*NatsCachedVerifier, error) {
	cache, err := natscache.NewBucket(ctx, public, parseKeyFromNats)
   if err != nil {
      return nil, err
   }

   return &NatsCachedVerifier{
      src: NewNatsVerifier(public),
      cache: cache,
   }, nil
}

// Key returns jetstream.ErrKeyNotFound if the key is unknown, expired or revoked.
func (b *NatsCachedVerifier) Key(_ context.Context, id uuid.UUID) (*mldsa.PublicKey, error) {
	key, ok := b.cache.Get(id)
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	return key, nil
}
