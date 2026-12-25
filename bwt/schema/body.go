package schema

import "codeberg.org/sneera-p/trio/bwt/internal/schema/token"

//go:generate flatc --go --gen-object-api -o ../internal token.fbs

// make schema.BodyT public as it's used by end users
type TokenBody = token.TokenT
