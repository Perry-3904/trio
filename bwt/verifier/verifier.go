// Package verifier checks tokens. It can't create them, and needs no access to
// the private key bucket.
//
//	ver, err := verifier.New(ctx, js)
//	ok, body, err := ver.VerifyToken(r.Context(), token)
package verifier

import (
   "context"

   "github.com/nats-io/nats.go/jetstream"

   "codeberg.org/sneera-p/trio/bwt/internal/verifier"
   "codeberg.org/sneera-p/trio/bwt/internal/verifier/keybucket"
   "codeberg.org/sneera-p/trio/bwt/internal/verifier/revokebucket"
   "codeberg.org/sneera-p/trio/bwt/schema"
)

// Verifier is safe for concurrent use.
type Verifier struct {
   keys    keybucket.Verifier
   revoked revokebucket.Verifier
}

// New returns once all public keys and revoked tokens are loaded. It returns
// jetstream.ErrBucketNotFound if no Issuer has ever been started.
//
// ctx controls the background watchers: after it is cancelled, the Verifier no
// longer learns about new keys or revoked tokens. Pass the service's context, not
// a request's or one with a timeout.
//
// Connect with nats.MaxReconnects(-1), or the same happens after an outage of
// about two minutes.
func New(ctx context.Context, js jetstream.JetStream) (*Verifier, error) {
   public, err := js.KeyValue(ctx, schema.PUBLIC_KEYS_BUCKET)
   if err != nil {
      return nil, err
   }

   revoked, err := js.KeyValue(ctx, schema.REVOKED_BUCKET)
   if err != nil {
      return nil, err
   }

   keys, err := keybucket.NewNatsCachedVerifier(ctx, public)
   if err != nil {
      return nil, err
   }

   revokedTokens, err := revokebucket.NewNatsCachedVerifier(ctx, revoked)
   if err != nil {
      return nil, err
   }

   return &Verifier{keys: keys, revoked: revokedTokens}, nil
}

// VerifyToken returns true and the body only if the token is valid. An error
// means that it is malformed or couldn't be checked. Reject it then, too.
//
// It answers from memory. A token that was just revoked can still pass for a
// moment, or longer while NATS is unreachable.
//
// It doesn't look at the body: check the issuer and audience yourself.
func (v *Verifier) VerifyToken(ctx context.Context, token []byte) (bool, *schema.Token, error) {
   return verifier.VerifyToken(ctx, token, v.keys, v.revoked)
}
