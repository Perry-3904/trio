package natscache_test

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/natscache"
)

// Shared helpers (mockJetstreamKV, startServer, connect, createKV, put and
// parseInt) are in entry_test.go.

func TestBucketMissing(t *testing.T) {
	kv := mockJetstreamKV(t)
	bucket := newBucket(t, kv)
	id := uuid.New()
	wantNoID(t, bucket, id)

	// It must still notice the entry being created later.
	put(t, kv, id.String(), "1")
	waitID(t, bucket, id, 1)
}

// Entries that exist at startup must be there when the constructor returns.
func TestBucketLoadsExisting(t *testing.T) {
	kv := mockJetstreamKV(t)
	ids := make([]uuid.UUID, 50)
	for i := range ids {
		ids[i] = uuid.New()
		put(t, kv, ids[i].String(), strconv.Itoa(i))
	}

	bucket := newBucket(t, kv)
	for i, id := range ids {
		wantID(t, bucket, id, i)
	}
}

func TestBucketFollowsChanges(t *testing.T) {
	kv := mockJetstreamKV(t)
	bucket := newBucket(t, kv)
	a, b := uuid.New(), uuid.New()

	put(t, kv, a.String(), "1")
	put(t, kv, b.String(), "2")
	waitID(t, bucket, b, 2)
	wantID(t, bucket, a, 1)

	put(t, kv, a.String(), "3")
	waitID(t, bucket, a, 3)
	wantID(t, bucket, b, 2)
}

func TestBucketRemoved(t *testing.T) {
	remove := map[string]func(ctx context.Context, kv jetstream.KeyValue, key string) error{
		"Delete": func(ctx context.Context, kv jetstream.KeyValue, key string) error { return kv.Delete(ctx, key) },
		"Purge":  func(ctx context.Context, kv jetstream.KeyValue, key string) error { return kv.Purge(ctx, key) },
	}

	for name, remove := range remove {
		t.Run(name, func(t *testing.T) {
			kv := mockJetstreamKV(t)
			id, other := uuid.New(), uuid.New()
			put(t, kv, id.String(), "1")
			put(t, kv, other.String(), "2")
			bucket := newBucket(t, kv)
			wantID(t, bucket, id, 1)

			if err := remove(t.Context(), kv, id.String()); err != nil {
				t.Fatal(err)
			}
			waitNoID(t, bucket, id)
			wantID(t, bucket, other, 2)

			// Removed before startup: must not be loaded either.
			wantNoID(t, newBucket(t, kv), id)
		})
	}
}

func TestBucketExpires(t *testing.T) {
	kv := mockJetstreamKV(t)
	id := uuid.New()
	if _, err := kv.Create(t.Context(), id.String(), []byte("1"), jetstream.KeyTTL(time.Second)); err != nil {
		t.Fatal(err)
	}
	bucket := newBucket(t, kv)
	wantID(t, bucket, id, 1)
	waitNoID(t, bucket, id)
}

func TestBucketSkipsBadEntries(t *testing.T) {
	kv := mockJetstreamKV(t)
	good, bad := uuid.New(), uuid.New()
	put(t, kv, "not-a-uuid", "1")
	put(t, kv, bad.String(), "junk")
	put(t, kv, good.String(), "1")

	// At startup.
	bucket := newBucket(t, kv)
	wantID(t, bucket, good, 1)
	wantNoID(t, bucket, bad)

	// Later: garbage must not replace a good value or stop the watcher.
	next := uuid.New()
	put(t, kv, good.String(), "junk")
	put(t, kv, "also-not-a-uuid", "1")
	put(t, kv, next.String(), "2")
	waitID(t, bucket, next, 2)
	wantID(t, bucket, good, 1)
}

// Finds data races between Get and the watcher; needs -race.
func TestBucketConcurrentGet(t *testing.T) {
	kv := mockJetstreamKV(t)
	bucket := newBucket(t, kv)
	id := uuid.New()

	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
					bucket.Get(id)
				}
			}
		})
	}

	for i := range 200 {
		put(t, kv, id.String(), strconv.Itoa(i))
	}
	waitID(t, bucket, id, 199)
	close(done)
	wg.Wait()
}

func TestBucketStartFails(t *testing.T) {
	kv := mockJetstreamKV(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := natscache.NewBucket(ctx, kv, parseInt); err == nil {
		t.Fatal("constructor succeeded with a cancelled context")
	}
}

func TestBucketStopsWithContext(t *testing.T) {
	kv := mockJetstreamKV(t)
	id := uuid.New()
	put(t, kv, id.String(), "1")

	ctx, cancel := context.WithCancel(t.Context())
	bucket, err := natscache.NewBucket(ctx, kv, parseInt)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	time.Sleep(100 * time.Millisecond) // let the watcher stop

	put(t, kv, id.String(), "2")
	time.Sleep(100 * time.Millisecond)
	wantID(t, bucket, id, 1)
}

// The cache must keep serving while NATS is down, and catch up afterwards.
// Can take about 20 seconds, because the client is slow to notice its lost watch.
func TestBucketSurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}

	dir := t.TempDir()
	srv := startServer(t, dir, -1)
	port := srv.Addr().(*net.TCPAddr).Port

	kv := createKV(t, connect(t, srv))
	kept, removed, added := uuid.New(), uuid.New(), uuid.New()
	put(t, kv, kept.String(), "1")
	put(t, kv, removed.String(), "2")
	bucket := newBucket(t, kv)

	srv.Shutdown()
	srv.WaitForShutdown()
	wantID(t, bucket, kept, 1)

	srv = startServer(t, dir, port)
	other, err := connect(t, srv).KeyValue(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Purge(t.Context(), removed.String()); err != nil {
		t.Fatal(err)
	}
	put(t, other, added.String(), "3")

	waitForID(t, bucket, 45*time.Second, added, 3, true)
	wantNoID(t, bucket, removed)
	wantID(t, bucket, kept, 1)
}

// ---- watch restarts, with a fake watcher ----

// A real watch almost never closes on demand, so these use a fake one.

// An entry removed between two watches is never announced. It must still go.
func TestBucketRewatchDropsRemoved(t *testing.T) {
	kv := newFakeKV(t)
	kept, removed := uuid.New(), uuid.New()

	first := kv.nextWatch()
	first <- fakePut(kept, "1")
	first <- fakePut(removed, "2")
	first <- nil
	bucket := newBucket(t, kv)

	second := kv.nextWatch()
	close(first)
	second <- fakePut(kept, "3")
	waitEmptyChan(t, second)

	// Not fully loaded yet, so the old values must still be served.
	time.Sleep(50 * time.Millisecond)
	wantID(t, bucket, kept, 1)
	wantID(t, bucket, removed, 2)

	second <- nil
	waitNoID(t, bucket, removed)
	wantID(t, bucket, kept, 3)
}

func TestBucketWatchClosedBeforeLoaded(t *testing.T) {
	kv := newFakeKV(t)
	watch := kv.nextWatch()
	watch <- fakePut(uuid.New(), "1")
	close(watch) // no nil: loading never finished

	if _, err := natscache.NewBucket(t.Context(), kv, parseInt); !errors.Is(err, natscache.ErrWatcherClosed) {
		t.Fatalf("err = %v; want ErrWatcherClosed", err)
	}
}

// ---- helpers ----

func newBucket(t *testing.T, kv jetstream.KeyValue) *natscache.Bucket[int] {
	t.Helper()
	bucket, err := natscache.NewBucket(t.Context(), kv, parseInt)
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

// The want helpers check now. The wait helpers poll, because the watcher
// delivers changes with a short delay.

func wantID(t *testing.T, bucket *natscache.Bucket[int], id uuid.UUID, want int) {
	t.Helper()
	if val, ok := bucket.Get(id); !ok || val != want {
		t.Fatalf("Get(%v) = %d, %t; want %d, true", id, val, ok, want)
	}
}

func wantNoID(t *testing.T, bucket *natscache.Bucket[int], id uuid.UUID) {
	t.Helper()
	if val, ok := bucket.Get(id); ok || val != 0 {
		t.Fatalf("Get(%v) = %d, %t; want 0, false", id, val, ok)
	}
}

func waitID(t *testing.T, bucket *natscache.Bucket[int], id uuid.UUID, want int) {
	t.Helper()
	waitForID(t, bucket, 5*time.Second, id, want, true)
}

func waitNoID(t *testing.T, bucket *natscache.Bucket[int], id uuid.UUID) {
	t.Helper()
	waitForID(t, bucket, 5*time.Second, id, 0, false)
}

func waitForID(t *testing.T, bucket *natscache.Bucket[int], timeout time.Duration, id uuid.UUID, want int, wantOK bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		val, ok := bucket.Get(id)
		if val == want && ok == wantOK {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Get(%v) = %d, %t; want %d, %t", id, val, ok, want, wantOK)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ---- fakes ----

// fakeKV hands out watches prepared with nextWatch. Embedding the interface
// supplies the other methods, which panic if called.
type fakeKV struct {
	jetstream.KeyValue
	watches chan chan jetstream.KeyValueEntry
}

func newFakeKV(t *testing.T) *fakeKV {
	t.Helper()
	return &fakeKV{watches: make(chan chan jetstream.KeyValueEntry, 10)}
}

// nextWatch prepares the next watch. Send entries on the channel, nil for "all
// loaded", and close it to end the watch.
func (f *fakeKV) nextWatch() chan jetstream.KeyValueEntry {
	watch := make(chan jetstream.KeyValueEntry, 10)
	f.watches <- watch
	return watch
}

func (f *fakeKV) Bucket() string { return "fake" }

func (f *fakeKV) WatchAll(ctx context.Context, _ ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	select {
	case watch := <-f.watches:
		return &fakeWatcher{updates: watch}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type fakeWatcher struct {
	jetstream.KeyWatcher
	updates chan jetstream.KeyValueEntry
}

func (w *fakeWatcher) Updates() <-chan jetstream.KeyValueEntry { return w.updates }
func (w *fakeWatcher) Stop() error                             { return nil }

type fakeEntry struct {
	jetstream.KeyValueEntry
	key   string
	value string
}

func fakePut(id uuid.UUID, value string) jetstream.KeyValueEntry {
	return &fakeEntry{key: id.String(), value: value}
}

func (e *fakeEntry) Bucket() string                  { return "fake" }
func (e *fakeEntry) Key() string                     { return e.key }
func (e *fakeEntry) Value() []byte                   { return []byte(e.value) }
func (e *fakeEntry) Operation() jetstream.KeyValueOp { return jetstream.KeyValuePut }

// waitEmptyChan waits until the cache has received everything sent so far.
func waitEmptyChan(t *testing.T, watch chan jetstream.KeyValueEntry) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(watch) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("the watch was not restarted")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
