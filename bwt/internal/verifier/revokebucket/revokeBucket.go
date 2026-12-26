package revokebucket

import (
	"context"
	"uuid"
)

type Verifier interface {
	IsRevoked(ctx context.Context, tokenId uuid.UUID) (bool, error)
}

// Compile-time checks that the structs satisfy the interfaces.
var (
	_ Verifier = (*NatsVerifier)(nil)
	_ Verifier = (*NatsCachedVerifier)(nil)
)
