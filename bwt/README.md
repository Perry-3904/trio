# BWT - Binary Web Token

Similar to JWT, but uses (Google's flatbuffers)[https://flatbuffers.dev/] and (ML-DSA-44)[https://quantumsequrity.com/blog/ml-dsa-44-deep-dive] instead of traditional JSON schema and Ed25519 signing

The package has 2 Core functions
- Token Generator with Private Key Bucket (on NATS)
- Token Verifier with Public Key Bucket (on NATS)

## Types

*coming soon*

## Getting Started

The package has a **nix dev-shell**, to use it type the following command

```bash
nix develop
```

optionaly one can provide what kind of `SHELL` to use

```bash
nix develop -c bash
```
```bash
nix develop -c zsh
```
```bash
nix develop -c fish
```

