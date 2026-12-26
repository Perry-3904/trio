package keybucket

import (
	"context"
	"crypto/mldsa"
	"errors"
	"time"
	"uuid"
)

type Verifier interface {
	Key(ctx context.Context, id uuid.UUID) (*mldsa.PublicKey, error)
}

const (
	WATCHER_RETRY_DELAY = time.Second
)

var (
	ErrMalformedKey  = errors.New("Verifier Key Bucket: malformed key entry")
	ErrWatcherClosed = errors.New("Verifier Key Bucket: watcher closed")
)

// Compile-time checks that the structs satisfy the interfaces.
var (
	_ Verifier = (*NatsVerifier)(nil)
	_ Verifier = (*NatsCachedVerifier)(nil)
)
