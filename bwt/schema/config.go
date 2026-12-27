package schema

import "time"

const (
	PRIVATE_KEYS_BUCKET = "bwt-private-keys" // only the issuer may access this one
	PUBLIC_KEYS_BUCKET  = "bwt-public-keys"
	REVOKED_BUCKET      = "bwt-revoked"
	TOKEN_TTL           = 15 * time.Minute
)
