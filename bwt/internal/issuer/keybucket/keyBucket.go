package keybucket

import (
	"context"
	"crypto/mldsa"
	"errors"
	"time"
	"uuid"
)

type Issuer interface {
	Key(ctx context.Context) (uuid.UUID, *mldsa.PrivateKey, error)
	Rotate(ctx context.Context) (uuid.UUID, error)
	Revoke(ctx context.Context) error
}

const (
	CURRENT_KEY         = "current-key"
	WATCHER_RETRY_DELAY = time.Second
)

var (
	ErrMalformedKey  = errors.New("Issuer Key Bucket: malformed key entry")
	ErrWatcherClosed = errors.New("Issuer Key Bucket: watcher closed")
)

// Compile-time checks that the structs satisfy the interfaces.
var (
	_ Issuer = (*NatsIssuer)(nil)
	_ Issuer = (*NatsCachedIssuer)(nil)
)
