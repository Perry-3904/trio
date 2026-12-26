//go:build integration

package natscache_test

import (
	"strconv"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/natscache"
	"codeberg.org/sneera-p/trio/bwt/test/natstest"
)

// wantNumberAt and wantMissing are in bucket_test.go. natsPut, natsPutTTL and
// waitFor are in entry_integration_test.go.

func TestNatsBucketLoadsExisting(t *testing.T) {
	t.Parallel()
	kv := natstest.NewKeyValue(t)
	ids := make([]uuid.UUID, 100)
	for i := range ids {
		ids[i] = uuid.New()
		natsPut(t, kv, ids[i].String(), strconv.Itoa(i))
	}
	removed := ids[0]
	if err := kv.Purge(t.Context(), removed.String()); err != nil {
		t.Fatal(err)
	}

	bucket := natsBucket(t, kv)
	wantMissing(t, bucket, removed)
	for i, id := range ids[1:] {
		wantNumberAt(t, bucket, id, i+1)
	}
}

// The bucket starts empty, then follows changes made over another connection.
func TestNatsBucketFollowsChanges(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	bucket := natsBucket(t, srv.KeyValue(t, "test"))
	other := srv.KeyValue(t, "test")
	a, b := uuid.New(), uuid.New()
	wantMissing(t, bucket, a)

	natsPut(t, other, a.String(), "1")
	natsPut(t, other, b.String(), "2")
	waitBucket(t, bucket, a, 1, true)
	waitBucket(t, bucket, b, 2, true)

	natsPut(t, other, a.String(), "3")
	waitBucket(t, bucket, a, 3, true)

	if err := other.Delete(t.Context(), a.String()); err != nil {
		t.Fatal(err)
	}
	waitBucket(t, bucket, a, 0, false)
	wantNumberAt(t, bucket, b, 2)

	if err := other.Purge(t.Context(), b.String()); err != nil {
		t.Fatal(err)
	}
	waitBucket(t, bucket, b, 0, false)
}

// Each entry expires on its own.
func TestNatsBucketExpires(t *testing.T) {
	t.Parallel()
	kv := natstest.NewKeyValue(t)
	short, long := uuid.New(), uuid.New()
	natsPutTTL(t, kv, short.String(), "1", time.Second) // the shortest NATS allows
	natsPutTTL(t, kv, long.String(), "2", time.Hour)
	bucket := natsBucket(t, kv)

	wantNumberAt(t, bucket, short, 1)
	waitBucket(t, bucket, short, 0, false)
	wantNumberAt(t, bucket, long, 2)
}

// Finds data races between Get and the watcher; needs -race.
func TestNatsBucketConcurrentGet(t *testing.T) {
	t.Parallel()
	kv := natstest.NewKeyValue(t)
	bucket := natsBucket(t, kv)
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
	defer wg.Wait()
	defer close(done)

	for i := range 200 {
		natsPut(t, kv, id.String(), strconv.Itoa(i))
	}
	waitBucket(t, bucket, id, 199, true)
}

// The bucket must keep serving while NATS is down, and catch up afterwards.
// Takes about 20 seconds, because the client is slow to notice its lost watch.
func TestNatsBucketSurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	t.Parallel()
	srv := natstest.NewServer(t)
	kv := srv.KeyValue(t, "test")
	kept, removed, added := uuid.New(), uuid.New(), uuid.New()
	natsPut(t, kv, kept.String(), "1")
	natsPut(t, kv, removed.String(), "2")
	bucket := natsBucket(t, kv)

	srv.Stop()
	wantNumberAt(t, bucket, kept, 1)
	wantNumberAt(t, bucket, removed, 2)

	srv.Start(t)
	other := srv.KeyValue(t, "test")
	if err := other.Purge(t.Context(), removed.String()); err != nil {
		t.Fatal(err)
	}
	natsPut(t, other, added.String(), "3")

	waitBucket(t, bucket, added, 3, true)
	wantMissing(t, bucket, removed)
	wantNumberAt(t, bucket, kept, 1)
}

// ---- helpers ----

func natsBucket(t *testing.T, kv jetstream.KeyValue) *natscache.Bucket[int] {
	t.Helper()
	bucket, err := natscache.NewBucket(t.Context(), kv, parseNumber)
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

func waitBucket(t *testing.T, bucket *natscache.Bucket[int], id uuid.UUID, want int, wantOK bool) {
	t.Helper()
	waitFor(t, want, wantOK, func() (int, bool) { return bucket.Get(id) })
}
