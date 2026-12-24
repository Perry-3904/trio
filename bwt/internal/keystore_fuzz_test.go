package internal_test

import (
	"testing"
	"testing/synctest"
	"time"

	"codeberg.org/sneera-p/trio/bwt/internal"
)

// model is a deliberately simple KeyStore: no timers or locks, only a list of
// entries with expiry times.
type model struct {
	entries []modelEntry
}

type modelEntry struct {
	key     string
	value   int
	current bool
	expires time.Time // only meaningful when current is false
}

func (m *model) filter(keep func(modelEntry) bool) {
	var kept []modelEntry
	for _, e := range m.entries {
		if keep(e) {
			kept = append(kept, e)
		}
	}
	m.entries = kept
}

func (m *model) expire(now time.Time) {
	m.filter(func(e modelEntry) bool { return e.current || now.Before(e.expires) })
}

func (m *model) rm(key string) {
	m.filter(func(e modelEntry) bool { return e.key != key })
}

func (m *model) get(key string) (int, bool) {
	for _, e := range m.entries {
		if e.key == key {
			return e.value, true
		}
	}
	return 0, false
}

func (m *model) current() (string, int, bool) {
	for _, e := range m.entries {
		if e.current {
			return e.key, e.value, true
		}
	}
	return "", 0, false
}

func (m *model) add(key string, value int, expires time.Time) bool {
	if _, ok := m.get(key); ok {
		return false
	}
	if _, _, ok := m.current(); ok {
		m.filter(func(e modelEntry) bool { return e.current })
		m.entries[0].current = false
		m.entries[0].expires = expires
	}
	m.entries = append(m.entries, modelEntry{key: key, value: value, current: true})
	return true
}

// FuzzKeyStore runs a random series of operations on a KeyStore and on the
// model, and requires them to agree after every step.
//
// Each byte is one step: the low 2 bits choose the operation, the high 6 bits
// its argument.
func FuzzKeyStore(f *testing.F) {
	const timeout = 60 * time.Second
	keys := []string{"A", "B", "C", "D"}

	add := func(key byte) byte { return key << 2 }
	rm := func(key byte) byte { return key<<2 | 2 }
	wait := func(seconds byte) byte { return seconds<<2 | 3 }

	f.Add([]byte{})
	f.Add([]byte{add(0), add(1), wait(60)})
	f.Add([]byte{add(0), add(1), add(2), wait(60)})
	f.Add([]byte{add(0), add(1), wait(50), rm(1), add(2), wait(10)})
	f.Add([]byte{add(0), add(1), wait(60), add(0), wait(60)})

	f.Fuzz(func(t *testing.T, steps []byte) {
		synctest.Test(t, func(t *testing.T) {
			s := internal.NewKeyStore[int](timeout)
			m := &model{}

			for i, step := range steps {
				arg := step >> 2
				key := keys[int(arg)%len(keys)]

				switch step & 3 {
				case 0, 1:
					got := s.Add(key, i)
					want := m.add(key, i, time.Now().Add(timeout))
					if got != want {
						t.Fatalf("step %d: Add(%q) = %t; want %t", i, key, got, want)
					}
				case 2:
					s.Rm(key)
					m.rm(key)
				case 3:
					time.Sleep(time.Duration(arg) * time.Second)
					synctest.Wait()
					m.expire(time.Now())
				}

				for _, k := range keys {
					got, gotOK := s.Get(k)
					want, wantOK := m.get(k)
					if got != want || gotOK != wantOK {
						t.Fatalf("step %d: Get(%q) = %d, %t; want %d, %t", i, k, got, gotOK, want, wantOK)
					}
				}

				gotKey, got, gotOK := s.Current()
				wantKey, want, wantOK := m.current()
				if gotKey != wantKey || got != want || gotOK != wantOK {
					t.Fatalf("step %d: Current() = %q, %d, %t; want %q, %d, %t",
						i, gotKey, got, gotOK, wantKey, want, wantOK)
				}
			}
		})
	})
}
