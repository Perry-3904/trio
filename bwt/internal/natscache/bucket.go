package natscache

// Package Cache Bucket keeps a NATS KV bucket in memory.
import (
   "context"
   "log/slog"
   "sync"
   "time"
   "uuid"

   "github.com/nats-io/nats.go/jetstream"
)

// Bucket is a local copy of a bucket whose entries are named by UUID.
// Only the watcher goroutine changes it.
type Bucket[V any] struct {
   mutex sync.RWMutex
   kv    jetstream.KeyValue
   data  map[uuid.UUID]V
   parse func([]byte) (V, error)
}

// NewBucket returns once every existing entry is loaded.
// parse turns the stored bytes into a V; entries it rejects are logged and skipped.
// The cache is kept up to date until ctx is cancelled, so ctx must live as long
// as the service. Don't pass a request's context or one with a timeout.
func NewBucket[V any](ctx context.Context, kv jetstream.KeyValue, parse func([]byte) (V, error)) (*Bucket[V], error) {
   c := &Bucket[V]{kv: kv, parse: parse}

   synced := make(chan struct{})
   failed := make(chan error, 1)
   go c.run(ctx, synced, failed)

   select {
   case <-synced:
      return c, nil
   case err := <-failed:
      return nil, err
   }
}

// Get returns the value for id and whether it exists.
func (c *Bucket[V]) Get(id uuid.UUID) (V, bool) {
   c.mutex.RLock()
   defer c.mutex.RUnlock()

   val, ok := c.data[id]
   return val, ok
}

// run keeps a watch going until ctx is cancelled. It gives up only if the first
// one fails before it has loaded the bucket.
func (c *Bucket[V]) run(ctx context.Context, synced chan struct{}, failed chan<- error) {
   ready := false
   onSync := func() {
      if !ready {
         ready = true
         close(synced)
      }
   }

   for {
      err := c.watch(ctx, onSync)
      if !ready {
         failed <- err
         return
      }
      if ctx.Err() != nil {
         return
      }
      slog.Error("Cache Bucket: watch stopped, cache may be stale", "bucket", c.kv.Bucket(), "err", err)

      select {
      case <-ctx.Done():
         return
      case <-time.After(WATCHER_RETRY_DELAY):
      }
   }
}

// watch loads the bucket into a new map, swaps it in, then applies changes to it.
// It always returns an error.
func (c *Bucket[V]) watch(ctx context.Context, onSync func()) error {
   w, err := c.kv.WatchAll(ctx)
   if err != nil {
      return err
   }
   defer w.Stop()

   // A new map, because entries may have been removed while nobody was watching.
   data := make(map[uuid.UUID]V)

   for {
      select {
      case <-ctx.Done():
         return ctx.Err()

      case entry, ok := <-w.Updates():
         if !ok {
            return ErrWatcherClosed
         }

         // nil means every existing entry has been loaded.
         if entry == nil {
            c.mutex.Lock()
            c.data = data
            c.mutex.Unlock()
            onSync()
            continue
         }
         c.apply(data, entry)
      }
   }
}

// apply adds the entry if it was a put, or deletes it if it was removed or expired.
func (c *Bucket[V]) apply(data map[uuid.UUID]V, entry jetstream.KeyValueEntry) {
   id, err := uuid.Parse(entry.Key())
   if err != nil {
      slog.Warn("Cache Bucket: skipped entry with invalid id", "bucket", entry.Bucket(), "key", entry.Key(), "err", err)
      return
   }

   if entry.Operation() != jetstream.KeyValuePut {
      c.mutex.Lock()
      delete(data, id)
      c.mutex.Unlock()
      return
   }

   val, err := c.parse(entry.Value())
   if err != nil {
      slog.Warn("Cache Bucket: skipped malformed entry", "bucket", entry.Bucket(), "key", entry.Key(), "err", err)
      return
   }

   c.mutex.Lock()
   data[id] = val
   c.mutex.Unlock()
}
