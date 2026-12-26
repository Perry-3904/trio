package revokebucket

import (
	"context"
	"uuid"
)

type Issuer interface {
	Revoke(ctx context.Context, tokenId uuid.UUID) error
}

// Compile-time checks that the structs satisfy the interfaces.
var (
	_ Issuer = (*NatsIssuer)(nil)
)
