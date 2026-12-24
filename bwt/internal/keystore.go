package internal

import (
	"sync"
	"time"
)

type keyEntry[T any] struct {
	key   string
	value T
}

type KeyStore[T any] struct {
	mu       sync.RWMutex
	timeout  time.Duration
	previous *keyEntry[T]
	current  *keyEntry[T]
	timer    *time.Timer
}

func NewKeyStore[T any](timeout time.Duration) *KeyStore[T] {
	return &KeyStore[T]{
		timeout: timeout,
	}
}

func (store *KeyStore[T]) find(key string) *keyEntry[T] {
	if store.current != nil && store.current.key == key {
		return store.current
	}
	if store.previous != nil && store.previous.key == key {
		return store.previous
	}
	return nil
}

func (store *KeyStore[T]) Get(key string) (T, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()

	if e := store.find(key); e != nil {
		return e.value, true
	}
	var zero T
	return zero, false
}

func (store *KeyStore[T]) Current() (string, T, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()

	if store.current == nil {
		var zero T
		return "", zero, false
	}
	return store.current.key, store.current.value, true
}

func (store *KeyStore[T]) Add(key string, value T) bool {
	store.mu.Lock()
	defer store.mu.Unlock()

	if store.find(key) != nil {
		return false
	}

	if old := store.current; old != nil {
		if store.timer != nil {
			store.timer.Stop()
		}

		store.previous = old
		store.timer = time.AfterFunc(store.timeout, func() {
			store.mu.Lock()
			defer store.mu.Unlock()

			// Pointer comparison: a late timer can't remove a newer entry.
			if store.previous == old {
				store.previous = nil
			}
		})
	}

	store.current = &keyEntry[T]{key, value}
	return true
}

func (store *KeyStore[T]) Rm(key string) {
	store.mu.Lock()
	defer store.mu.Unlock()

	if store.current != nil && store.current.key == key {
		store.current = nil
	}
	if store.previous != nil && store.previous.key == key {
		store.previous = nil
	}
}
