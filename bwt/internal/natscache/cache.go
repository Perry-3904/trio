package natscache

import (
	"errors"
	"time"
)

type ParseFunc[T any] func([]byte) (T, error)

const WATCHER_RETRY_DELAY = time.Second

var ErrWatcherClosed = errors.New("Cache Bucket: watcher closed")
