package natscache_test

import (
   "context"
   "errors"
   "testing"
   "testing/synctest"
   "time"
   "uuid"

   "github.com/nats-io/nats.go/jetstream"
   "go.uber.org/mock/gomock"

   "codeberg.org/sneera-p/trio/bwt/internal/natscache"
   "codeberg.org/sneera-p/trio/bwt/test/mocks"
)

// errOutage and parseNumber are in entry_mock_test.go.

// Nothing overridden: the bucket is empty and everything works.
func TestMockBucketEmpty(t *testing.T) {
   ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
   kv := mocks.NewMockJetStreamKeyValue(ctrl)

   bucket, err := natscache.NewBucket(t.Context(), kv, parseNumber)
   if err != nil {
      t.Fatal(err)
   }
   wantMissing(t, bucket, uuid.New())
}

func TestMockBucketStartFails(t *testing.T) {
   ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
   kv := mocks.NewMockJetStreamKeyValue(ctrl)
   kv.EXPECT().WatchAll(gomock.Any()).Return(nil, errOutage)

   if _, err := natscache.NewBucket(t.Context(), kv, parseNumber); !errors.Is(err, errOutage) {
      t.Fatalf("NewBucket: err = %v; want %v", err, errOutage)
   }
}

// A half-loaded bucket must be an error, not a cache with keys missing.
func TestMockBucketWatchClosesWhileLoading(t *testing.T) {
   ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
   kv := mocks.NewMockJetStreamKeyValue(ctrl)

   updates := make(chan jetstream.KeyValueEntry, 1)
   updates <- mocks.NewMockJetStreamEntry(ctrl, uuid.New().String(), "1", 1)
   close(updates) // no nil: loading never finished
   kv.EXPECT().WatchAll(gomock.Any()).Return(mocks.NewMockJetStreamWatcher(ctrl, updates), nil)

   if _, err := natscache.NewBucket(t.Context(), kv, parseNumber); !errors.Is(err, natscache.ErrWatcherClosed) {
      t.Fatalf("NewBucket: err = %v; want ErrWatcherClosed", err)
   }
}

// synctest.Wait returns once the watcher has handled everything sent to it.
func TestMockBucketFollowsChanges(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
      kv := mocks.NewMockJetStreamKeyValue(ctrl)
      a, b := uuid.New(), uuid.New()

      updates := make(chan jetstream.KeyValueEntry, 10)
      updates <- mocks.NewMockJetStreamEntry(ctrl, a.String(), "1", 1)
      updates <- nil // everything loaded
      kv.EXPECT().WatchAll(gomock.Any()).Return(mocks.NewMockJetStreamWatcher(ctrl, updates), nil)

      bucket, err := natscache.NewBucket(t.Context(), kv, parseNumber)
      if err != nil {
         t.Fatal(err)
      }
      wantNumberAt(t, bucket, a, 1) // loaded before NewBucket returned
      wantMissing(t, bucket, b)

      // Added and changed.
      updates <- mocks.NewMockJetStreamEntry(ctrl, b.String(), "2", 2)
      updates <- mocks.NewMockJetStreamEntry(ctrl, a.String(), "3", 3)
      synctest.Wait()
      wantNumberAt(t, bucket, a, 3)
      wantNumberAt(t, bucket, b, 2)

      // Removed.
      for i, op := range []jetstream.KeyValueOp{jetstream.KeyValueDelete, jetstream.KeyValuePurge} {
         id := []uuid.UUID{a, b}[i]
         removed := mocks.NewMockJetStreamEntry(ctrl, id.String(), "", 4)
         removed.EXPECT().Operation().Return(op).AnyTimes()
         updates <- removed
         synctest.Wait()
         wantMissing(t, bucket, id)
      }
   })
}

// Garbage must not replace a good value or stop the watcher.
func TestMockBucketSkipsBadEntries(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
      kv := mocks.NewMockJetStreamKeyValue(ctrl)
      good, bad, next := uuid.New(), uuid.New(), uuid.New()

      updates := make(chan jetstream.KeyValueEntry, 10)
      updates <- mocks.NewMockJetStreamEntry(ctrl, good.String(), "1", 1)
      updates <- mocks.NewMockJetStreamEntry(ctrl, bad.String(), "junk", 2)
      updates <- mocks.NewMockJetStreamEntry(ctrl, "not-a-uuid", "3", 3)
      updates <- nil
      kv.EXPECT().WatchAll(gomock.Any()).Return(mocks.NewMockJetStreamWatcher(ctrl, updates), nil)

      bucket, err := natscache.NewBucket(t.Context(), kv, parseNumber)
      if err != nil {
         t.Fatal(err)
      }
      wantNumberAt(t, bucket, good, 1)
      wantMissing(t, bucket, bad)

      updates <- mocks.NewMockJetStreamEntry(ctrl, good.String(), "junk", 4)
      updates <- mocks.NewMockJetStreamEntry(ctrl, next.String(), "5", 5)
      synctest.Wait()
      wantNumberAt(t, bucket, good, 1)
      wantNumberAt(t, bucket, next, 5)
   })
}

// The watch closes, fails twice, then works. An entry removed in the meantime is
// never announced, but must still disappear.
func TestMockBucketWatchRecovers(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      ctrl := gomock.NewController(t, gomock.WithOverridableExpectations())
      kv := mocks.NewMockJetStreamKeyValue(ctrl)
      kept, removed := uuid.New(), uuid.New()

      first := make(chan jetstream.KeyValueEntry, 10)
      first <- mocks.NewMockJetStreamEntry(ctrl, kept.String(), "1", 1)
      first <- mocks.NewMockJetStreamEntry(ctrl, removed.String(), "2", 2)
      first <- nil
      firstWatcher := mocks.NewMockJetStreamWatcher(ctrl, first)

      second := make(chan jetstream.KeyValueEntry, 10)
      secondWatcher := mocks.NewMockJetStreamWatcher(ctrl, second)

      // WatchAll runs in the background, so set up everything it will do now.
      calls := 0
      kv.EXPECT().
         WatchAll(gomock.Any()).
         DoAndReturn(func(context.Context, ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
            calls++
            switch calls {
            case 1:
               return firstWatcher, nil
            case 2, 3:
               return nil, errOutage
            default:
               return secondWatcher, nil
            }
         }).
         Times(4)

      bucket, err := natscache.NewBucket(t.Context(), kv, parseNumber)
      if err != nil {
         t.Fatal(err)
      }

      close(first)
      time.Sleep(3 * natscache.WATCHER_RETRY_DELAY)
      second <- mocks.NewMockJetStreamEntry(ctrl, kept.String(), "3", 3)
      synctest.Wait()

      // Not fully loaded again yet, so the old values must still be served.
      wantNumberAt(t, bucket, kept, 1)
      wantNumberAt(t, bucket, removed, 2)

      second <- nil
      synctest.Wait()
      wantNumberAt(t, bucket, kept, 3)
      wantMissing(t, bucket, removed)
   })
}

func wantNumberAt(t *testing.T, bucket *natscache.Bucket[int], id uuid.UUID, want int) {
   t.Helper()
   if val, ok := bucket.Get(id); !ok || val != want {
      t.Fatalf("Get(%v) = %d, %t; want %d, true", id, val, ok, want)
   }
}

func wantMissing(t *testing.T, bucket *natscache.Bucket[int], id uuid.UUID) {
   t.Helper()
   if val, ok := bucket.Get(id); ok {
      t.Fatalf("Get(%v) = %d, true; want no value", id, val)
   }
}
