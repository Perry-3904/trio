package keybucket

import (
	"context"
	"crypto/mldsa"
	"uuid"
)

type Issuer interface {
	Key(ctx context.Context) (uuid.UUID, *mldsa.PrivateKey, error)
	Rotate(ctx context.Context) (uuid.UUID, error)
	Revoke(ctx context.Context) error
}

const CURRENT_KEY = "current-key"

// Compile-time checks that the structs satisfy the interfaces.
var (
	_ Issuer = (*NatsIssuer)(nil)
	_ Issuer = (*NatsCachedIssuer)(nil)
)
