package keybucket

import (
	"crypto/mldsa"
	"errors"
	"slices"
	"uuid"
)

// signingKey keeps the id and key together, so they always match.
type signingKey struct {
	id  uuid.UUID
	val *mldsa.PrivateKey
}

var ErrMalformedKey = errors.New("Issuer Key Bucket: malformed key entry")

// newSigningKey splits a private bucket entry: id (16 bytes) | key
func newSigningKey(value []byte) (signingKey, error) {
	var id uuid.UUID
	if len(value) <= len(id) {
		return signingKey{}, ErrMalformedKey
	}

	n := copy(id[:], value)
	val, err := mldsa.NewPrivateKey(mldsa.MLDSA44(), value[n:])
	if err != nil {
		return signingKey{}, errors.Join(ErrMalformedKey, err)
	}
	return signingKey{id, val}, nil
}

func (s signingKey) bytes() []byte {
	return slices.Concat(s.id[:], s.val.Bytes())
}
