//go:build integration

package natscache_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/natscache"
	"codeberg.org/sneera-p/trio/bwt/test/natstest"
)

// parseNumber and wantNumber are in entry_test.go.

const natsKey = "current"

func TestNatsEntryLoadsExisting(t *testing.T) {
	t.Parallel()
	kv := natstest.NewKeyValue(t)
	natsPut(t, kv, natsKey, "1")
	natsPut(t, kv, natsKey, "2")

	wantNumber(t, natsEntry(t, kv), 2)
}

// The entry starts empty, then follows changes made over another connection.
func TestNatsEntryFollowsChanges(t *testing.T) {
	t.Parallel()
	srv := natstest.NewServer(t)
	entry := natsEntry(t, srv.KeyValue(t, "test"))
	other := srv.KeyValue(t, "test")

	if val, ok := entry.Get(); ok {
		t.Fatalf("Get() = %d, true on an empty bucket", val)
	}
	for i := range 5 {
		natsPut(t, other, "another-key", "99")
		natsPut(t, other, natsKey, strconv.Itoa(i))
		waitEntry(t, entry, i, true)
	}
}

func TestNatsEntryRemoved(t *testing.T) {
	t.Parallel()
	kv := natstest.NewKeyValue(t)
	natsPut(t, kv, natsKey, "1")
	entry := natsEntry(t, kv)

	if err := kv.Delete(t.Context(), natsKey); err != nil {
		t.Fatal(err)
	}
	waitEntry(t, entry, 0, false)

	natsPut(t, kv, natsKey, "2")
	waitEntry(t, entry, 2, true)

	if err := kv.Purge(t.Context(), natsKey); err != nil {
		t.Fatal(err)
	}
	waitEntry(t, entry, 0, false)
}

func TestNatsEntryExpires(t *testing.T) {
	t.Parallel()
	kv := natstest.NewKeyValue(t)
	natsPutTTL(t, kv, natsKey, "1", time.Second) // the shortest NATS allows
	entry := natsEntry(t, kv)

	wantNumber(t, entry, 1)
	waitEntry(t, entry, 0, false)
}

// After Refresh the new value must be there at once, without waiting.
func TestNatsEntryRefresh(t *testing.T) {
	t.Parallel()
	kv := natstest.NewKeyValue(t)
	entry := natsEntry(t, kv)

	for i := range 100 {
		natsPut(t, kv, natsKey, strconv.Itoa(i))
		if err := entry.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantNumber(t, entry, i)
	}
}

// The watcher and Refresh race here. An older value must never replace a newer one.
func TestNatsEntryNeverGoesBack(t *testing.T) {
	t.Parallel()
	const last = 500
	kv := natstest.NewKeyValue(t)
	natsPut(t, kv, natsKey, "0")
	entry := natsEntry(t, kv)

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for ctx.Err() == nil {
				entry.Refresh(ctx)
			}
		})
	}
	wg.Go(func() {
		for i := 1; i <= last; i++ {
			if _, err := kv.Put(ctx, natsKey, []byte(strconv.Itoa(i))); err != nil {
				if ctx.Err() == nil {
					t.Error(err)
				}
				return
			}
		}
	})
	defer wg.Wait()
	defer cancel()

	deadline := time.Now().Add(20 * time.Second)
	for prev := 0; prev < last; {
		val, ok := entry.Get()
		if !ok || val < prev {
			t.Fatalf("Get() = %d, %t after %d", val, ok, prev)
		}
		if time.Now().After(deadline) {
			t.Fatalf("stuck at %d; want %d", val, last)
		}
		prev = val
	}
}

// The entry must keep serving while NATS is down, and catch up afterwards.
// Takes about 20 seconds, because the client is slow to notice its lost watch.
func TestNatsEntrySurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	t.Parallel()
	srv := natstest.NewServer(t)
	kv := srv.KeyValue(t, "test")
	natsPut(t, kv, natsKey, "1")
	entry := natsEntry(t, kv)

	srv.Stop()
	wantNumber(t, entry, 1)

	srv.Start(t)
	natsPut(t, srv.KeyValue(t, "test"), natsKey, "2")
	waitEntry(t, entry, 2, true)
}

// ---- helpers ----

func natsEntry(t *testing.T, kv jetstream.KeyValue) *natscache.Entry[int] {
	t.Helper()
	entry, err := natscache.NewEntry(t.Context(), natsKey, kv, parseNumber)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func natsPut(t *testing.T, kv jetstream.KeyValue, key, value string) {
	t.Helper()
	if _, err := kv.Put(t.Context(), key, []byte(value)); err != nil {
		t.Fatal(err)
	}
}

func natsPutTTL(t *testing.T, kv jetstream.KeyValue, key, value string, ttl time.Duration) {
	t.Helper()
	if _, err := kv.Create(t.Context(), key, []byte(value), jetstream.KeyTTL(ttl)); err != nil {
		t.Fatal(err)
	}
}

func waitEntry(t *testing.T, entry *natscache.Entry[int], want int, wantOK bool) {
	t.Helper()
	waitFor(t, want, wantOK, entry.Get)
}

// waitFor polls get, because the watcher delivers changes with a short delay.
func waitFor(t *testing.T, want int, wantOK bool, get func() (int, bool)) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second) // only a NATS restart needs this long
	for {
		val, ok := get()
		if val == want && ok == wantOK {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Get() = %d, %t; want %d, %t", val, ok, want, wantOK)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
