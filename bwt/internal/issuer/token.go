package issuer

import (
	"context"
	"crypto/mldsa"
	"encoding/base64"
	"slices"
	"time"
	"uuid"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer/keybucket"
	"codeberg.org/sneera-p/trio/bwt/schema"
	flatbuffers "github.com/google/flatbuffers/go"
)

func IssueToken(ctx context.Context, body *schema.BodyT, keys keybucket.Issuer, builder *flatbuffers.Builder) ([]byte, error) {
	keyId, key, err := keys.Key(ctx)
	if err != nil {
		return nil, err
	}

	payload := tokenize(body, keyId, builder)

	signed, err := sign(payload, key)
	if err != nil {
		return nil, err
	}

	return encode(signed), nil
}

func tokenize(body *schema.BodyT, keyId uuid.UUID, builder *flatbuffers.Builder) []byte {
	id := uuid.New()
	now := time.Now()
	payload := &schema.TokenT{
		Header: &schema.HeaderT{
			Version: 1,
			KeyId:   keyId[:],
		},
		Meta: &schema.MetaT{
			Id:        id[:],
			IssuedAt:  uint64(now.Unix()),
			NotBefore: uint64(now.Unix()),
			ExpireAt:  uint64(now.Add(schema.TOKEN_TTL).Unix()),
		},
		Body: body,
	}

	builder.Reset()
	builder.Finish(payload.Pack(builder))
	return builder.FinishedBytes()
}

func sign(payload []byte, key *mldsa.PrivateKey) ([]byte, error) {
	sign, err := key.Sign(nil, payload, nil)
	if err != nil {
		return nil, err
	}
	return slices.Concat(payload, sign), nil
}

func encode(signed []byte) (token []byte) {
	enc := base64.RawURLEncoding.Strict()
	token = make([]byte, enc.EncodedLen(len(signed)))
	enc.Encode(token, signed)
	return
}
