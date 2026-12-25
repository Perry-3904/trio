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

// NatsCachedIssuer keeps a copy of the current private key in memory.
type NatsCachedIssuer struct {
	mutex sync.RWMutex
	src   *NatsIssuer
	key   struct {
		id  uuid.UUID
		val *mldsa.PrivateKey // nil if there is no current key
		rev uint64            // NATS revision, so an older key never replaces a newer one
	}
}

// NewNatsCachedIssuer loads the current key, if any, and keeps it up to
// date until ctx is cancelled, so ctx must live as long as the service. Don't
// pass a request's context or one with a timeout.
func NewNatsCachedIssuer(ctx context.Context, private, public jetstream.KeyValue, ttl time.Duration) (*NatsCachedIssuer, error) {
	b := &NatsCachedIssuer{src: NewNatsIssuer(private, public, ttl)}

	if err := b.refresh(ctx); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}

	go b.run(ctx)
	return b, nil
}

// Key returns the current key, or jetstream.ErrKeyNotFound if none is set.
func (b *NatsCachedIssuer) Key(_ context.Context) (uuid.UUID, *mldsa.PrivateKey, error) {
	b.mutex.RLock()
	defer b.mutex.RUnlock()

	if b.key.val == nil {
		return uuid.Nil(), nil, jetstream.ErrKeyNotFound
	}
	return b.key.id, b.key.val, nil
}

// Rotate generates a key pair and makes it current.
// If it fails, call it again.
func (b *NatsCachedIssuer) Rotate(ctx context.Context) (uuid.UUID, error) {
	id, err := b.src.Rotate(ctx)
	if err != nil {
		return uuid.Nil(), err
	}
	b.refresh(ctx) // if this fails, the watcher will deliver it
	return id, nil
}

// Revoke calls Rotate & removes the other public keys in use.
// If it fails, call it again.
func (b *NatsCachedIssuer) Revoke(ctx context.Context) error {
	err := b.src.Revoke(ctx)
	b.refresh(ctx) // even on failure: the key may already have been replaced
	return err
}

// refresh loads the current key now instead of waiting for the watcher.
func (b *NatsCachedIssuer) refresh(ctx context.Context) error {
	entry, err := b.src.private.Get(ctx, CURRENT_KEY)
	if err != nil {
		return err
	}
	b.apply(entry)
	return nil
}

// run keeps a watch going until ctx is cancelled.
func (b *NatsCachedIssuer) run(ctx context.Context) {
	for {
		err := b.watch(ctx)
		if ctx.Err() != nil {
			return
		}
		slog.Error("keybucket: watch stopped, cached key may be stale", "err", err)

		select {
		case <-ctx.Done():
			return
		case <-time.After(WATCHER_RETRY_DELAY):
		}
	}
}

// watch loads the current key, then applies changes to it.
// It always returns an error.
func (b *NatsCachedIssuer) watch(ctx context.Context) error {
	w, err := b.src.private.Watch(ctx, CURRENT_KEY)
	if err != nil {
		return err
	}
	defer w.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case entry, ok := <-w.Updates():
			if !ok {
				return ErrWatcherClosed
			}

			// nil only marks the end of the existing entries.
			if entry != nil {
				b.apply(entry)
			}
		}
	}
}

// apply stores the key in entry unless the cached one is newer.
func (b *NatsCachedIssuer) apply(entry jetstream.KeyValueEntry) {
	var id uuid.UUID
	var val *mldsa.PrivateKey

	if entry.Operation() == jetstream.KeyValuePut {
		var err error
		if id, val, err = parseKey(entry.Value()); err != nil {
			slog.Error("keybucket: ignored malformed private key", "err", err)
			return
		}
	}

	b.mutex.Lock()
	defer b.mutex.Unlock()

	if entry.Revision() > b.key.rev {
		b.key.id, b.key.val, b.key.rev = id, val, entry.Revision()
	}
}
