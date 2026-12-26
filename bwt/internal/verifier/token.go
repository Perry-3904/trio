package verifier

import (
	"context"
	"crypto/mldsa"
	"encoding/base64"
	"errors"
	"log/slog"
	"time"
	"uuid"

	"codeberg.org/sneera-p/trio/bwt/schema"
	"codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
	"codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
	"github.com/nats-io/nats.go/jetstream"
)

const maxTokenSize = 8 << 10

var ErrMalformedToken = errors.New("BWT: malformed token")

// VerifyToken returns true and the destructured token only if the token is valid.
// An error means the token was malformed or couldn't be checked. Reject it too.
func VerifyToken(ctx context.Context, token []byte, keys keybucket.Verifier, revoked revokebucket.Verifier) (bool, *schema.Token, error) {
   if len(token) > maxTokenSize {
      return false, nil, ErrMalformedToken
   }

   signed, err := decode(token)
   if err != nil {
      return false, nil, err
   }

   payload, sign, err := design(signed)
   if err != nil {
      return false, nil, err
   }

   // Only the key id may be read before the signature is verified.
   keyId, err := readKeyId(payload)
   if err != nil {
      return false, nil, err
   }

   key, err := keys.Key(ctx, keyId)
   if errors.Is(err, jetstream.ErrKeyNotFound) {
      slog.Info("BWT: token key not found")
      return false, nil, nil
   }
   if err != nil {
      return false, nil, err
   }

   if !verifySignature(payload, sign, key) {
      slog.Info("BWT: token signature invalid")
      return false, nil, nil
   }

   // From here on, the payload is known to come from the issuer.
   fbt := detokenize(payload)

   meta := fbt.Meta(nil)
   if !verifyMeta(meta) {
      slog.Info("BWT: token expired")
      return false, nil, nil
   }

   isRevoked, err := revoked.IsRevoked(ctx, uuid.UUID(meta.IdBytes()))
   if err != nil {
      return false, nil, err
   }
   if isRevoked {
      slog.Info("BWT: token revoked")
      return false, nil, nil
   }

   return true, fbt, nil
}

func decode(token []byte) ([]byte, error) {
	enc := base64.RawURLEncoding.Strict()
	signed := make([]byte, enc.DecodedLen(len(token)))
	_, err := enc.Decode(signed, token)
	return signed, err
}

func detokenize(payload []byte) *schema.Token {
	return schema.GetRootAsToken(payload, 0)
}

func design(signed []byte) (payload, sign []byte, err error) {
	mid := len(signed) - mldsa.MLDSA44SignatureSize
	if mid <= 0 {
		return nil, nil, ErrMalformedToken
	}
	return signed[:mid], signed[mid:], nil
}

func verifySignature(payload, sign []byte, key *mldsa.PublicKey) bool {
	err := mldsa.Verify(key, payload, sign, nil)
	if err != nil {
		return false
	}
	return true
}

func verifyMeta(meta *schema.Meta) bool {
	now := time.Now()
	nbf := time.Unix(int64(meta.NotBefore()), 0)
	exp := time.Unix(int64(meta.ExpireAt()), 0)
	return now.Before(exp) && !now.Before(nbf)
}

// readKeyId reads the key id from a payload that nobody has verified yet.
func readKeyId(payload []byte) (id uuid.UUID, err error) {
	// The FlatBuffers library panics on invalid input.
	defer func() {
		if recover() != nil {
			id, err = uuid.Nil(), ErrMalformedToken
		}
	}()

	header := detokenize(payload).Header(nil)
	if header == nil || header.Version() != 1 || len(header.KeyIdBytes()) != len(id) {
		return uuid.Nil(), ErrMalformedToken
	}
	return uuid.UUID(header.KeyIdBytes()), nil
}
