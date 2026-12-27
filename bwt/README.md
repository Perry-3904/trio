# BWT - Binary Web Token

Like JWT, but 
- encoded with [Google's FlatBuffers](https://flatbuffers.dev/) instead of JSON, 
- signed with [ML-DSA-44](https://csrc.nist.gov/pubs/fips/204/final), a post-quantum signature.

The package has 2 parts, which share their keys over NATS
- Issuer:   creates and revokes tokens, using the private key bucket
- Verifier: checks tokens, using the public key bucket

## Usage

```mermaid
flowchart LR
   subgraph AuthService["Auth Service"]
      direction TB
      A((Core)) <--> Issuer[/BWT Issuer/]
   end
   subgraph GameService["Game Service"]
      direction TB
      Verifier[/BWT Verifier/] <-->B((Core))
   end
   Issuer <--> NATS[(NATS JetStream)]
   NATS --> Verifier
```

Auth service:

```go
iss, err := issuer.New(ctx, jetstream, 48*time.Hour)
token, err := iss.IssueToken(ctx, &schema.BodyT{Subject: "user-42"})
```

```go
go func() {
   ticker := time.NewTicker(12 * time.Hour)
   defer ticker.Stop()

   for {
      select {
      case <-ctx.Done():
         return
      case <-ticker.C:
         if err := iss.RotateKey(ctx); err != nil {
            slog.Error("key rotation failed", "err", err)
         }
      }
   }
}()
```

Any other service:

```go
ver, err := verifier.New(ctx, jetstream)
ok, body, err := ver.VerifyToken(ctx, token)
if err != nil || !ok {
   // reject
}
```

## Rules

- **Tokens are signed, not encrypted.** Anyone can read the body, so put no secrets in it.
- **Only the issuer may access the private key bucket**, and only the issuer may write to the others. Enforce this with NATS permissions.
- **Call `RotateKey` regularly.** `keyTTL` must be longer than the time between rotations plus the token lifetime.
- **Start an issuer first.** It creates the buckets.
- **The context given to `New` must live as long as the service.** Don't pass a request's context or one with a timeout.
- **Connect with `nats.MaxReconnects(-1)`**, or the caches stop updating after a long outage.
- **Revocation is not instant.** Verifiers answer from memory, and can miss a revocation while NATS is unreachable.
- **Give NATS persistent storage.** Without it, recreating the server loses every key.
- **Tokens are about 3.4 KB**, so they may not fit in a cookie.

## Types

There are only a few public types
1. [issuer.Issuer](./issuer/issuer.go) and [verifier.Verifier](./verifier/verifier.go), which start the watchers
2. [FlatBuffers schema](./schema/token.fbs)
3. [Config constants](./schema/config.go) (`schema.TOKEN_TTL`, `schema.REVOKED_BUCKET`)

**issuer.Issuer**

Reads and writes the `Private Key`, `Public Key` and `Revoke Token` buckets

```go
New(ctx context.Context, js jetstream.JetStream, keyTTL time.Duration) (*Issuer, error)
IssueToken(ctx context.Context, body *schema.BodyT) ([]byte, error)
RevokeToken(ctx context.Context, token []byte) error   // one token, as for a logout
RotateKey(ctx context.Context) error                   // earlier tokens stay valid
RevokeAll(ctx context.Context) error                   // for a leaked key: logs everybody out
```

**verifier.Verifier**

Only **reads** the `Public Key` and `Revoke Token` buckets

```go
New(ctx context.Context, js jetstream.JetStream) (*Verifier, error)
VerifyToken(ctx context.Context, token []byte) (bool, *schema.Body, error)
```

| Result | Meaning |
|---|---|
| `true, body, nil` | valid |
| `false, nil, nil` | checked and rejected: expired, revoked or forged |
| `false, nil, err` | malformed, or it couldn't be checked |

## Requirements

- Go 1.27 or later (`crypto/mldsa`, `uuid`)
- NATS Server 2.11 or later with JetStream (keys that expire on their own)

## Development

The package has a **nix dev-shell**, defined in [flake.nix](./flake.nix). It opens bash by default

```bash
nix develop
nix develop -c bash   # or any other shell (sh, zsh, fish)
```

```bash
go generate ./...                      # after changing token.fbs
go test -race ./...                    # unit tests
go test -race -tags integration ./...  # also tests against a real NATS server, 
                                       # started by the tests
```
