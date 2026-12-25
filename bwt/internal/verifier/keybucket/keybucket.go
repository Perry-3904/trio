package keybucket

import (
	"context"
	"crypto/mldsa"
	"uuid"
)

type Verifier interface {
	Key(ctx context.Context, id uuid.UUID) (*mldsa.PublicKey, error)
}

// Compile-time checks that the structs satisfy the interfaces.
var (
	_ Verifier = (*NatsVerifier)(nil)
	_ Verifier = (*NatsCachedVerifier)(nil)
)
