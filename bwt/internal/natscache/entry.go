package natscache

import (
   "context"
   "errors"
   "log/slog"
   "sync"
   "time"

   "github.com/nats-io/nats.go/jetstream"
)

// Entry is a local copy of one entry (key) in a bucket.
// Only the watcher goroutine and Refresh change it.
type Entry[V any] struct {
   mutex sync.RWMutex
   kv    jetstream.KeyValue
   key   string
   data  struct {
      val V
      ok  bool   // false if there is no value
      rev uint64 // NATS revision, so an older value never replaces a newer one
   }
   parse ParseFunc[V]
}

// NewEntry returns once the specified key, if it exists, is loaded.
// parse turns the stored bytes into a V; values it rejects are logged and skipped.
// The cache is kept up to date until ctx is cancelled, so ctx must live as long
// as the service. Don't pass a request's context or one with a timeout.
func NewEntry[V any](ctx context.Context, key string, kv jetstream.KeyValue, parse ParseFunc[V]) (*Entry[V], error) {
   c := &Entry[V]{key: key, kv: kv, parse: parse}

   if err := c.Refresh(ctx); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
      return nil, err
   }

   go c.run(ctx)
   return c, nil
}

// Get returns the value for key and whether it exists.
// The value is shared with the cache, so don't modify it.
func (c *Entry[V]) Get() (V, bool) {
   c.mutex.RLock()
   defer c.mutex.RUnlock()

   return c.data.val, c.data.ok
}

// Refresh loads the key now instead of waiting for the watcher.
// Call it after changing the key, so that Get returns the new value at once.
func (c *Entry[V]) Refresh(ctx context.Context) error {
   entry, err := c.kv.Get(ctx, c.key)
   if err != nil {
      return err
   }
   c.apply(entry)
   return nil
}

// run keeps a watch going until ctx is cancelled.
func (c *Entry[V]) run(ctx context.Context) {
   for {
      err := c.watch(ctx)
      if ctx.Err() != nil {
         return
      }
      slog.Error("Cache Entry: watch stopped, cached value may be stale", "bucket", c.kv.Bucket(), "key", c.key, "err", err)

      select {
      case <-ctx.Done():
         return
      case <-time.After(WATCHER_RETRY_DELAY):
      }
   }
}

// watch loads the specified key entry, then applies changes to it.
// It always returns an error.
func (c *Entry[V]) watch(ctx context.Context) error {
   w, err := c.kv.Watch(ctx, c.key)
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
            c.apply(entry)
         }
      }
   }
}

// apply stores the value in entry unless the cached one is newer.
func (c *Entry[V]) apply(entry jetstream.KeyValueEntry) {
   // Left empty if the key was deleted, which clears the cache below.
   var val V
   var ok bool

   if entry.Operation() == jetstream.KeyValuePut {
      var err error
      if val, err = c.parse(entry.Value()); err != nil {
         slog.Error("Cache Entry: ignored malformed value", "bucket", c.kv.Bucket(), "key", c.key, "err", err)
         return
      }
      ok = true
   }

   c.mutex.Lock()
   defer c.mutex.Unlock()

   if rev := entry.Revision(); rev > c.data.rev {
      c.data.val = val
      c.data.rev = rev
      c.data.ok = ok
   }
}
