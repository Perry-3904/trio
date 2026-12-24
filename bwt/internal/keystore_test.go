package internal_test

import (
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"codeberg.org/sneera-p/trio/bwt/internal"
)

const testTimeout = time.Minute

// advance moves the fake clock and lets any due timer finish.
func advance(d time.Duration) {
   time.Sleep(d)
   synctest.Wait()
}

func wantKey(t *testing.T, s *internal.KeyStore[int], key string, want int) {
   t.Helper()
   if got, ok := s.Get(key); !ok || got != want {
      t.Fatalf("Get(%q) = %d, %t; want %d, true", key, got, ok, want)
   }
}

func wantNoKey(t *testing.T, s *internal.KeyStore[int], key string) {
   t.Helper()
   if got, ok := s.Get(key); ok {
      t.Fatalf("Get(%q) = %d, true; want no entry", key, got)
   }
}

func wantCurrent(t *testing.T, s *internal.KeyStore[int], wantKey string, wantValue int) {
   t.Helper()
   key, value, ok := s.Current()
   if !ok || key != wantKey || value != wantValue {
      t.Fatalf("Current() = %q, %d, %t; want %q, %d, true", key, value, ok, wantKey, wantValue)
   }
}

func TestEmpty(t *testing.T) {
   s := internal.NewKeyStore[int](testTimeout)

   wantNoKey(t, s, "A")
   if key, _, ok := s.Current(); ok {
      t.Fatalf("Current() = %q on an empty store", key)
   }
   s.Rm("A") // must not panic
}

func TestCurrentKeyNeverExpires(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      s := internal.NewKeyStore[int](testTimeout)
      s.Add("A", 1)

      advance(100 * testTimeout)
      wantKey(t, s, "A", 1)
      wantCurrent(t, s, "A", 1)
   })
}

func TestOldKeyExpiresAfterTimeout(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      s := internal.NewKeyStore[int](testTimeout)
      s.Add("A", 1)
      s.Add("B", 2)
      wantCurrent(t, s, "B", 2)

      advance(testTimeout - time.Nanosecond)
      wantKey(t, s, "A", 1)

      advance(time.Nanosecond)
      wantNoKey(t, s, "A")
      wantKey(t, s, "B", 2)
   })
}

// Regression: the second key never expired once a third had evicted the first.
func TestThirdKeyEvictsOldestAndRetiresSecond(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      s := internal.NewKeyStore[int](testTimeout)
      s.Add("A", 1)
      s.Add("B", 2)
      advance(testTimeout / 2)
      s.Add("C", 3)

      wantNoKey(t, s, "A")
      wantCurrent(t, s, "C", 3)

      // B gets a full timeout, counted from when C replaced it.
      advance(testTimeout - time.Nanosecond)
      wantKey(t, s, "B", 2)

      advance(time.Nanosecond)
      wantNoKey(t, s, "B")
      wantKey(t, s, "C", 3)
   })
}

func TestAddRejectsStoredKey(t *testing.T) {
   s := internal.NewKeyStore[int](testTimeout)
   if !s.Add("A", 1) || !s.Add("B", 2) {
      t.Fatal("Add of a new key returned false")
   }

   if s.Add("A", 10) {
      t.Error("Add replaced the retiring key")
   }
   if s.Add("B", 20) {
      t.Error("Add replaced the current key")
   }
   wantKey(t, s, "A", 1)
   wantCurrent(t, s, "B", 2)
}

func TestKeyCanReturnAfterExpiry(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      s := internal.NewKeyStore[int](testTimeout)
      s.Add("A", 1)
      s.Add("B", 2)
      advance(testTimeout)

      if !s.Add("A", 10) {
         t.Fatal("Add of an expired key returned false")
      }
      wantCurrent(t, s, "A", 10)
      wantKey(t, s, "B", 2)
   })
}

func TestRmRetiringKey(t *testing.T) {
   s := internal.NewKeyStore[int](testTimeout)
   s.Add("A", 1)
   s.Add("B", 2)
   s.Rm("A")

   wantNoKey(t, s, "A")
   wantCurrent(t, s, "B", 2)
}

func TestRmCurrentKey(t *testing.T) {
   synctest.Test(t, func(t *testing.T) {
      s := internal.NewKeyStore[int](testTimeout)
      s.Add("A", 1)
      s.Add("B", 2)
      advance(testTimeout / 2)
      s.Rm("B")

      // The retiring key must not be promoted back to current.
      wantNoKey(t, s, "B")
      if key, _, ok := s.Current(); ok {
         t.Fatalf("Current() = %q after removing the current key", key)
      }

      // A replacement neither drops A early nor extends its life.
      s.Add("C", 3)
      wantCurrent(t, s, "C", 3)
      wantKey(t, s, "A", 1)
      advance(testTimeout / 2)
      wantNoKey(t, s, "A")
      wantKey(t, s, "C", 3)
   })
}

// Finds data races and deadlocks; most useful with -race.
func TestConcurrentUse(t *testing.T) {
   s := internal.NewKeyStore[int](time.Microsecond)

   var wg sync.WaitGroup
   for range 8 {
      wg.Go(func() {
         for i := range 2000 {
            key := strconv.Itoa(i % 5)
            s.Add(key, i)
            s.Get(key)
            s.Current()
            s.Rm(key)
         }
      })
   }
   wg.Wait()
}