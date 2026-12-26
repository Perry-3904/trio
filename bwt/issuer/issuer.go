// Package issuer creates and revokes tokens. It holds the private key, so only
// the auth service should import it.
//
//	iss, err := issuer.New(ctx, js, 48*time.Hour)
//	token, err := iss.IssueToken(r.Context(), &schema.BodyT{Subject: "user-42"})
package issuer

import (
	"context"
	"encoding/base64"
	"sync"
	"time"
	"uuid"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/nats-io/nats.go/jetstream"

	"codeberg.org/sneera-p/trio/bwt/internal/issuer"
	"codeberg.org/sneera-p/trio/bwt/internal/issuer/keybucket"
	"codeberg.org/sneera-p/trio/bwt/internal/issuer/revokebucket"
	"codeberg.org/sneera-p/trio/bwt/internal/verifier"
	verifierkeys "codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
	verifierrevoked "codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
	"codeberg.org/sneera-p/trio/bwt/schema"
)

// Issuer is safe for concurrent use.
type Issuer struct {
	keys     keybucket.Issuer
	revoked  revokebucket.Issuer
	builders sync.Pool

	// For checking a token before revoking it.
	publicKeys verifierkeys.Verifier
	wasRevoked verifierrevoked.Verifier
}

// New creates the NATS buckets if needed and rotates the key, so there is always
// a fresh one. Several issuers may run at the same time.
//
// ctx controls the background watcher: the Issuer works until ctx is cancelled.
// Pass the service's context, not a request's or one with a timeout.
//
// keyTTL is how long verifiers accept a key, counted from its rotation. It must
// be longer than the time between two calls of RotateKey plus the token lifetime
// of 15 minutes, or valid tokens are rejected.
func New(ctx context.Context, js jetstream.JetStream, keyTTL time.Duration) (*Issuer, error) {
	private, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: schema.PRIVATE_KEYS_BUCKET,
	})
	if err != nil {
		return nil, err
	}

	public, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:         schema.PUBLIC_KEYS_BUCKET,
		LimitMarkerTTL: time.Hour, // required for entries to expire
	})
	if err != nil {
		return nil, err
	}

	revoked, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:         schema.REVOKED_BUCKET,
		LimitMarkerTTL: time.Hour,
	})
	if err != nil {
		return nil, err
	}

	keys, err := keybucket.NewNatsCachedIssuer(ctx, private, public, keyTTL)
	if err != nil {
		return nil, err
	}

	// Not only for the first start: after a long downtime, the stored private key
	// is still there, but its public key may have expired.
	if _, err := keys.Rotate(ctx); err != nil {
		return nil, err
	}

	return &Issuer{
		keys: keys,
		// A minute longer than any token, so that a revoked one never comes back.
		revoked:    revokebucket.NewNatsIssuer(revoked, schema.TOKEN_TTL+time.Minute),
		builders:   sync.Pool{New: func() any { return flatbuffers.NewBuilder(256) }},
		publicKeys: verifierkeys.NewNatsVerifier(public),
		wasRevoked: verifierrevoked.NewNatsVerifier(revoked),
	}, nil
}

// IssueToken returns a signed token that is valid for 15 minutes.
func (i *Issuer) IssueToken(ctx context.Context, body *schema.BodyT) ([]byte, error) {
	builder := i.builders.Get().(*flatbuffers.Builder)
	defer i.builders.Put(builder)

	return issuer.IssueToken(ctx, body, i.keys, builder)
}

// RevokeToken makes verifiers reject this token, as for a logout. It does nothing
// if the token is already invalid. If it fails, the token is still valid.
func (i *Issuer) RevokeToken(ctx context.Context, token []byte) error {
	// Otherwise anyone could fill the bucket with made-up tokens.
	ok, _, err := verifier.VerifyToken(ctx, token, i.publicKeys, i.wasRevoked)
	if err != nil || !ok {
		return err
	}

	signed, err := base64.RawURLEncoding.DecodeString(string(token))
	if err != nil {
		return err
	}
	id := uuid.UUID(schema.GetRootAsToken(signed, 0).Meta(nil).IdBytes())
	return i.revoked.Revoke(ctx, id)
}

// RotateKey starts signing with a new key. Tokens that were already issued stay
// valid. Call it regularly, see New. If it fails, call it again.
func (i *Issuer) RotateKey(ctx context.Context) error {
	_, err := i.keys.Rotate(ctx)
	return err
}

// RevokeAll rotates the key and makes verifiers reject every token issued before.
// It is for a leaked key, and logs everybody out. If it fails, call it again.
func (i *Issuer) RevokeAll(ctx context.Context) error {
	return i.keys.Revoke(ctx)
}
