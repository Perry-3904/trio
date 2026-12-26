package natscache_test

import (
   "context"
   "errors"
   "strconv"
   "testing"
   "testing/synctest"
   "time"

   "github.com/nats-io/nats.go/jetstream"
   "go.uber.org/mock/gomock"

   "codeberg.org/sneera-p/trio/bwt/internal/natscache"
   "codeberg.org/sneera-p/trio/bwt/test/mocks"
)

const mockKey = "test-key"

var errOutage = errors.New("outage")

func parseNumber(value []byte) (int, error) {
   return strconv.Atoi(string(value))
}

// Nothing overridden: the bucket is empty and everything works.
func TestMockEntryEmpty(t *testing.T) {
   ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
   kv := mocks.NewMockJetStreamKeyValue(ctrl)

   entry, err := natscache.NewEntry(t.Context(), mockKey, kv, parseNumber)
   if err != nil {
      t.Fatal(err)
   }
   if val, ok := entry.Get(); ok {
      t.Fatalf("Get() = %d, true; want no value", val)
   }
   if err := entry.Refresh(t.Context()); !errors.Is(err, jetstream.ErrKeyNotFound) {
      t.Fatalf("Refresh: err = %v; want ErrKeyNotFound", err)
   }
}

func TestMockEntryStartFails(t *testing.T) {
   ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
   kv := mocks.NewMockJetStreamKeyValue(ctrl)
   kv.EXPECT().Get(gomock.Any(), mockKey).Return(nil, errOutage)

   if _, err := natscache.NewEntry(t.Context(), mockKey, kv, parseNumber); !errors.Is(err, errOutage) {
      t.Fatalf("NewEntry: err = %v; want %v", err, errOutage)
   }
}

// Get works, then fails, then works again.
func TestMockEntryRefresh(t *testing.T) {
   ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
   kv := mocks.NewMockJetStreamKeyValue(ctrl)
   kv.EXPECT().Get(gomock.Any(), mockKey).Return(mocks.NewMockJetStreamEntry(ctrl, mockKey, "1", 1), nil)

   entry, err := natscache.NewEntry(t.Context(), mockKey, kv, parseNumber)
   if err != nil {
      t.Fatal(err)
   }
   wantNumber(t, entry, 1)

   kv.EXPECT().Get(gomock.Any(), mockKey).Return(nil, errOutage)
   if err := entry.Refresh(t.Context()); !errors.Is(err, errOutage) {
      t.Fatalf("Refresh: err = %v; want %v", err, errOutage)
   }
   wantNumber(t, entry, 1) // keeps the last good value

   kv.EXPECT().Get(gomock.Any(), mockKey).Return(mocks.NewMockJetStreamEntry(ctrl, mockKey, "2", 2), nil)
   if err := entry.Refresh(t.Context()); err != nil {
      t.Fatal(err)
   }
   wantNumber(t, entry, 2)
}

// Watch fails 3 times, then works. synctest gives a fake clock, so nothing really
// waits.
func TestMockEntryWatchRecovers(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
      kv := mocks.NewMockJetStreamKeyValue(ctrl)
      kv.EXPECT().Get(gomock.Any(), mockKey).Return(mocks.NewMockJetStreamEntry(ctrl, mockKey, "1", 1), nil)

      updates := make(chan jetstream.KeyValueEntry, 1)
      updates <- mocks.NewMockJetStreamEntry(ctrl, mockKey, "2", 2)
      watcher := mocks.NewMockJetStreamWatcher(ctrl, updates)

      // Watch runs in the background, so set up everything it will do now.
      calls := 0
      kv.EXPECT().
         Watch(gomock.Any(), mockKey).
         DoAndReturn(func(context.Context, string, ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
            calls++
            if calls <= 3 {
               return nil, errOutage
            }
            return watcher, nil
         }).
         Times(4)

      entry, err := natscache.NewEntry(t.Context(), mockKey, kv, parseNumber)
      if err != nil {
         t.Fatal(err)
      }
      synctest.Wait()
      wantNumber(t, entry, 1) // still serving while Watch fails

      time.Sleep(3 * natscache.WATCHER_RETRY_DELAY)
      synctest.Wait()
      wantNumber(t, entry, 2)
   })
}

func wantNumber(t *testing.T, entry *natscache.Entry[int], want int) {
   t.Helper()
   if val, ok := entry.Get(); !ok || val != want {
      t.Fatalf("Get() = %d, %t; want %d, true", val, ok, want)
   }
}
