package revokebucket

import (
	"context"
	"uuid"

	"codeberg.org/sneera-p/trio/bwt/internal/natscache"
	"github.com/nats-io/nats.go/jetstream"
)

// NatsCachedVerifier keeps a local copy of the kv bucket in memory
// Only the watcher goroutine changes it
type NatsCachedVerifier struct {
	cache *natscache.Bucket[struct{}]
}

// NewNatsCachedVerifier returns once every existing revoked entry is loaded.
// The cache is kept up to date until ctx is cancelled, so ctx must live as long
// as the service. Don't pass a request's context or one with a timeout.
func NewNatsCachedVerifier(ctx context.Context, kv jetstream.KeyValue) (*NatsCachedVerifier, error) {
	parse := func([]byte) (struct{}, error) {
		return struct{}{}, nil
	}

	cache, err := natscache.NewBucket(ctx, kv, parse)
	if err != nil {
		return nil, err
	}

	return &NatsCachedVerifier{cache: cache}, nil
}

// IsRevoked returns key exists corresponding to id.
// error is always nil here since it's a map[K]V read
func (b *NatsCachedVerifier) IsRevoked(ctx context.Context, tokenId uuid.UUID) (bool, error) {
	_, ok := b.cache.Get(tokenId)
	return ok, nil
}
