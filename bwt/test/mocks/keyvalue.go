package mocks

//go:generate mockgen -destination=keyvalue_gen.go -package=mocks github.com/nats-io/nats.go/jetstream KeyValue,KeyWatcher,KeyValueEntry

import (
   "context"

   "github.com/nats-io/nats.go/jetstream"
   "go.uber.org/mock/gomock"
)

// NewMockJetStreamKeyValue returns an empty bucket where everything works.
// Tests change its behaviour with kv.EXPECT(). For that to replace a default,
// create ctrl with gomock.WithOverridableExpectations().
//
// Override Watch and WatchAll before creating the cache: they are called from the
// background, and changing them while that runs is a data race.
func NewMockJetStreamKeyValue(ctrl *gomock.Controller) *MockKeyValue {
   kv := NewMockKeyValue(ctrl)

   kv.EXPECT().
      Bucket().
      Return("mock-bucket").
      AnyTimes()

   kv.EXPECT().
      Get(gomock.Any(), gomock.Any()).
      Return(nil, jetstream.ErrKeyNotFound).
      AnyTimes()

   kv.EXPECT().
      Put(gomock.Any(), gomock.Any(), gomock.Any()).
      Return(uint64(1), nil).
      AnyTimes()

   kv.EXPECT().
      Create(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
      Return(uint64(1), nil).
      AnyTimes()

   kv.EXPECT().
      Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
      Return(uint64(1), nil).
      AnyTimes()

   kv.EXPECT().
      Delete(gomock.Any(), gomock.Any(), gomock.Any()).
      Return(nil).
      AnyTimes()

   kv.EXPECT().
      Purge(gomock.Any(), gomock.Any(), gomock.Any()).
      Return(nil).
      AnyTimes()

   // Watchers run in the background: let them wait until the test ends.
   kv.EXPECT().
      Watch(gomock.Any(), gomock.Any(), gomock.Any()).
      DoAndReturn(func(ctx context.Context, _ string, _ ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
         <-ctx.Done()
         return nil, ctx.Err()
      }).
      AnyTimes()

   // WatchAll reports an empty bucket, because NewBucket waits for that.
   kv.EXPECT().
      WatchAll(gomock.Any(), gomock.Any()).
      DoAndReturn(func(context.Context, ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
         updates := make(chan jetstream.KeyValueEntry, 1)
         updates <- nil
         return NewMockJetStreamWatcher(ctrl, updates), nil
      }).
      AnyTimes()

   return kv
}

// NewMockJetStreamWatcher returns a watcher that delivers updates.
func NewMockJetStreamWatcher(ctrl *gomock.Controller, updates <-chan jetstream.KeyValueEntry) *MockKeyWatcher {
   w := NewMockKeyWatcher(ctrl)
   w.EXPECT().Updates().Return(updates).AnyTimes()
   w.EXPECT().Stop().Return(nil).AnyTimes()
   return w
}

// NewMockJetStreamEntry returns an entry as a Put would store it.
func NewMockJetStreamEntry(ctrl *gomock.Controller, key, value string, rev uint64) *MockKeyValueEntry {
   e := NewMockKeyValueEntry(ctrl)
   e.EXPECT().Bucket().Return("mock-bucket").AnyTimes()
   e.EXPECT().Key().Return(key).AnyTimes()
   e.EXPECT().Value().Return([]byte(value)).AnyTimes()
   e.EXPECT().Revision().Return(rev).AnyTimes()
   e.EXPECT().Operation().Return(jetstream.KeyValuePut).AnyTimes()
   return e
}
