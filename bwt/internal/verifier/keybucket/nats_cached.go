package keybucket

import (
	"context"
	"crypto/mldsa"
	"errors"
	"log/slog"
	"sync"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
)

const WATCHER_RETRY_DELAY = time.Second

var ErrWatcherClosed = errors.New("keybucket: watcher closed")

// NatsCachedVerifier keeps a copy of the public bucket in memory.
// Only the watcher goroutine changes it.
type NatsCachedVerifier struct {
	mutex sync.RWMutex
	src   NatsVerifier
	cache map[uuid.UUID]*mldsa.PublicKey
}

// NewNatsCachedVerifier returns once every existing key is loaded.
// The cache is kept up to date until ctx is cancelled, so ctx must live as long
// as the service. Don't pass a request's context or one with a timeout.
func NewNatsCachedVerifier(ctx context.Context, public jetstream.KeyValue) (*NatsCachedVerifier, error) {
	b := &NatsCachedVerifier{src: *NewNatsVerifier(public)}

	synced := make(chan struct{})
	failed := make(chan error, 1)
	go b.run(ctx, synced, failed)

	select {
	case <-synced:
		return b, nil
	case err := <-failed:
		return nil, err
	}
}

// Key returns jetstream.ErrKeyNotFound if the key is unknown, expired or revoked.
func (b *NatsCachedVerifier) Key(_ context.Context, id uuid.UUID) (*mldsa.PublicKey, error) {
	b.mutex.RLock()
	defer b.mutex.RUnlock()

	key, ok := b.cache[id]
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	return key, nil
}

// run keeps a watch going until ctx is cancelled. It gives up only if the first
// one fails before it has loaded the bucket.
func (b *NatsCachedVerifier) run(ctx context.Context, synced chan struct{}, failed chan<- error) {
	ready := false
	onSync := func() {
		if !ready {
			ready = true
			close(synced)
		}
	}

	for {
		err := b.watch(ctx, onSync)
		if !ready {
			failed <- err
			return
		}
		if ctx.Err() != nil {
			return
		}
		slog.Error("keybucket: watch stopped, cached keys may be stale", "err", err)

		select {
		case <-ctx.Done():
			return
		case <-time.After(WATCHER_RETRY_DELAY):
		}
	}
}

// watch loads the bucket into a new map, swaps it in, then applies changes to it.
// It always returns an error.
func (b *NatsCachedVerifier) watch(ctx context.Context, onSync func()) error {
	w, err := b.src.public.WatchAll(ctx)
	if err != nil {
		return err
	}
	defer w.Stop()

	// A new map, because keys may have been removed while nobody was watching.
	cache := make(map[uuid.UUID]*mldsa.PublicKey)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case entry, ok := <-w.Updates():
			if !ok {
				return ErrWatcherClosed
			}

			// nil means every existing key has been loaded.
			if entry == nil {
				b.mutex.Lock()
				b.cache = cache
				b.mutex.Unlock()
				onSync()
				continue
			}
			b.apply(cache, entry)
		}
	}
}

// apply adds the key if it was a put, or deletes it if it was revoked or expired.
// If the entry is garbage, it logs it and moves on.
func (b *NatsCachedVerifier) apply(cache map[uuid.UUID]*mldsa.PublicKey, entry jetstream.KeyValueEntry) {
	id, err := uuid.Parse(entry.Key())
	if err != nil {
		slog.Warn("keybucket: skipped entry with invalid id", "key", entry.Key(), "err", err)
		return
	}

	if entry.Operation() != jetstream.KeyValuePut {
		b.mutex.Lock()
		delete(cache, id)
		b.mutex.Unlock()
		return
	}

	key, err := mldsa.NewPublicKey(mldsa.MLDSA44(), entry.Value())
	if err != nil {
		slog.Warn("keybucket: skipped malformed public key", "key", entry.Key(), "err", err)
		return
	}

	b.mutex.Lock()
	cache[id] = key
	b.mutex.Unlock()
}
