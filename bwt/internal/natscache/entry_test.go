package natscache_test

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/natscache"
)

const testKey = "current"

func TestEntryMissing(t *testing.T) {
	kv := mockJetstreamKV(t)
	entry := newEntry(t, kv)
	wantEmpty(t, entry)

	// It must still notice the key being created later.
	put(t, kv, testKey, "1")
	waitValue(t, entry, 1)
}

// A key that exists at startup must be there when the constructor returns.
func TestEntryLoadsExisting(t *testing.T) {
	kv := mockJetstreamKV(t)
	put(t, kv, testKey, "1")
	put(t, kv, testKey, "2")

	wantValue(t, newEntry(t, kv), 2)
}

func TestEntryFollowsChanges(t *testing.T) {
	kv := mockJetstreamKV(t)
	entry := newEntry(t, kv)

	for i := range 5 {
		put(t, kv, testKey, strconv.Itoa(i))
		waitValue(t, entry, i)
	}
}

func TestEntryIgnoresOtherKeys(t *testing.T) {
	kv := mockJetstreamKV(t)
	put(t, kv, testKey, "1")
	entry := newEntry(t, kv)

	put(t, kv, "other", "99")
	put(t, kv, testKey, "2") // arrives after "other", so that one was handled
	waitValue(t, entry, 2)
}

func TestEntryRemoved(t *testing.T) {
	remove := map[string]func(kv jetstream.KeyValue, ctx context.Context) error{
		"Delete": func(kv jetstream.KeyValue, ctx context.Context) error { return kv.Delete(ctx, testKey) },
		"Purge":  func(kv jetstream.KeyValue, ctx context.Context) error { return kv.Purge(ctx, testKey) },
	}

	for name, remove := range remove {
		t.Run(name, func(t *testing.T) {
			kv := mockJetstreamKV(t)
			put(t, kv, testKey, "1")
			entry := newEntry(t, kv)
			wantValue(t, entry, 1)

			if err := remove(kv, t.Context()); err != nil {
				t.Fatal(err)
			}
			waitEmpty(t, entry)

			put(t, kv, testKey, "2")
			waitValue(t, entry, 2)
		})
	}
}

func TestEntryExpires(t *testing.T) {
	kv := mockJetstreamKV(t)
	if _, err := kv.Create(t.Context(), testKey, []byte("1"), jetstream.KeyTTL(time.Second)); err != nil {
		t.Fatal(err)
	}
	entry := newEntry(t, kv)
	wantValue(t, entry, 1)
	waitEmpty(t, entry)
}

func TestEntryMalformedValue(t *testing.T) {
	t.Run("At Startup", func(t *testing.T) {
		kv := mockJetstreamKV(t)
		put(t, kv, testKey, "junk")
		entry := newEntry(t, kv)
		wantEmpty(t, entry)

		put(t, kv, testKey, "1")
		waitValue(t, entry, 1)
	})

	t.Run("Keeps Last Good Value", func(t *testing.T) {
		kv := mockJetstreamKV(t)
		put(t, kv, testKey, "1")
		entry := newEntry(t, kv)

		put(t, kv, testKey, "junk")
		if err := entry.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantValue(t, entry, 1)

		put(t, kv, testKey, "2")
		waitValue(t, entry, 2)
	})
}

// After Refresh the new value must be there at once, without polling.
func TestEntryRefresh(t *testing.T) {
	kv := mockJetstreamKV(t)
	entry := newEntry(t, kv)

	for i := range 100 {
		put(t, kv, testKey, strconv.Itoa(i))
		if err := entry.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantValue(t, entry, i)
	}
}

// The watcher and Refresh race here. An older value must never replace a newer one.
func TestEntryNeverGoesBack(t *testing.T) {
	const last = 500
	kv := mockJetstreamKV(t)
	put(t, kv, testKey, "0")
	entry := newEntry(t, kv)

	for range 4 {
		go func() {
			for t.Context().Err() == nil {
				entry.Refresh(t.Context())
			}
		}()
	}

	written := make(chan struct{})
	go func() {
		defer close(written)
		for i := 1; i <= last; i++ {
			if _, err := kv.Put(t.Context(), testKey, []byte(strconv.Itoa(i))); err != nil {
				t.Error(err)
				return
			}
		}
	}()

	deadline := time.Now().Add(20 * time.Second)
	for prev := 0; prev < last; {
		val, ok := entry.Get()
		if !ok || val < prev {
			t.Fatalf("Get() = %d, %t after %d", val, ok, prev)
		}
		prev = val
		if time.Now().After(deadline) {
			t.Fatalf("stuck at %d; want %d", prev, last)
		}
	}
	<-written // the value can arrive before the last Put has returned
}

func TestEntryStartFails(t *testing.T) {
	kv := mockJetstreamKV(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := natscache.NewEntry(ctx, testKey, kv, parseInt); err == nil {
		t.Fatal("constructor succeeded with a cancelled context")
	}
}

func TestEntryStopsWithContext(t *testing.T) {
	kv := mockJetstreamKV(t)
	put(t, kv, testKey, "1")

	ctx, cancel := context.WithCancel(t.Context())
	entry, err := natscache.NewEntry(ctx, testKey, kv, parseInt)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	time.Sleep(100 * time.Millisecond) // let the watcher stop

	put(t, kv, testKey, "2")
	time.Sleep(100 * time.Millisecond)
	wantValue(t, entry, 1)
}

// The cache must keep serving while NATS is down, and catch up afterwards.
// Takes about 20 seconds, because the client is slow to notice its lost watch.
func TestEntrySurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}

	dir := t.TempDir()
	srv := startServer(t, dir, -1)
	port := srv.Addr().(*net.TCPAddr).Port

	kv := createKV(t, connect(t, srv))
	put(t, kv, testKey, "1")
	entry := newEntry(t, kv)

	srv.Shutdown()
	srv.WaitForShutdown()
	wantValue(t, entry, 1)

	srv = startServer(t, dir, port)
	other, err := connect(t, srv).KeyValue(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	put(t, other, testKey, "2")
	waitFor(t, entry, 45*time.Second, 2, true)
}

// ---- helpers ----

func parseInt(value []byte) (int, error) {
	return strconv.Atoi(string(value))
}

func newEntry(t *testing.T, kv jetstream.KeyValue) *natscache.Entry[int] {
	t.Helper()
	entry, err := natscache.NewEntry(t.Context(), testKey, kv, parseInt)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func put(t *testing.T, kv jetstream.KeyValue, key, value string) {
	t.Helper()
	if _, err := kv.Put(t.Context(), key, []byte(value)); err != nil {
		t.Fatal(err)
	}
}

// The want helpers check now. The wait helpers poll, because the watcher
// delivers changes with a short delay.

func wantValue(t *testing.T, entry *natscache.Entry[int], want int) {
	t.Helper()
	if val, ok := entry.Get(); !ok || val != want {
		t.Fatalf("Get() = %d, %t; want %d, true", val, ok, want)
	}
}

func wantEmpty(t *testing.T, entry *natscache.Entry[int]) {
	t.Helper()
	if val, ok := entry.Get(); ok || val != 0 {
		t.Fatalf("Get() = %d, %t; want 0, false", val, ok)
	}
}

func waitValue(t *testing.T, entry *natscache.Entry[int], want int) {
	t.Helper()
	waitFor(t, entry, 5*time.Second, want, true)
}

func waitEmpty(t *testing.T, entry *natscache.Entry[int]) {
	t.Helper()
	waitFor(t, entry, 5*time.Second, 0, false)
}

func waitFor(t *testing.T, entry *natscache.Entry[int], timeout time.Duration, want int, wantOK bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		val, ok := entry.Get()
		if val == want && ok == wantOK {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Get() = %d, %t; want %d, %t", val, ok, want, wantOK)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ---- mocks ----

func mockJetstreamKV(t *testing.T) jetstream.KeyValue {
	t.Helper()
	return createKV(t, connect(t, startServer(t, t.TempDir(), -1)))
}

// startServer runs a real NATS server. Port -1 picks any free port.
func startServer(t *testing.T, dir string, port int) *server.Server {
	t.Helper()

	srv, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      port,
		JetStream: true,
		StoreDir:  dir,
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		t.Fatal(err)
	}

	srv.Start()
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})

	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS server did not start")
	}
	return srv
}

func connect(t *testing.T, srv *server.Server) jetstream.JetStream {
	t.Helper()

	nc, err := nats.Connect(srv.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

func createKV(t *testing.T, js jetstream.JetStream) jetstream.KeyValue {
	t.Helper()

	kv, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:         "test",
		LimitMarkerTTL: time.Minute, // required for keys to expire
	})
	if err != nil {
		t.Fatal(err)
	}
	return kv
}
