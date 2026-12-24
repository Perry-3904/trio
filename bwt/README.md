# BWT - Binary Web Token

Similar to JWT, but uses (Google's flatbuffers)[https://flatbuffers.dev/] and (ML-DSA-44)[https://quantumsequrity.com/blog/ml-dsa-44-deep-dive] instead of traditional JSON schema and Ed25519 signing

The package has 2 build modes
- Create - create & sign BWTs (only needs private key)
- Verify - verify BWTs (only needs public key)

## Types

```go
type KeyBucket struct { ... }
```

The KeyBucket struct holds 2 Signing keys (private or public) in a stack like manner, it also defers a goroutine to delete the old key after a specified timeout when a new key in Added (`deleteTimeout`). Make sure it does not mix public keys and private keys, one bucket for each

## Functions

```go
func NewKeyBucket(deleteTimeout time.Duration) (KeyBucket, error)
func KeyBucket.Add() error
func KeyBucket.Rm() error

//go:build create
func Create(payload *Token, bucket *KeyBucket) ([]bytes, error)

//go:build verify
func Verify(token []bytes, bucket *KeyBucket) (bool, error)
```

## Getting Started

The package has a default *nix dev-shell*, and uses *direnv* to load it on `cd bwt`.
But to get it working, one must first tell direnv to trust the folders .envrc

### **1. Install direnv**

**apt** (Ubuntu, Mint, Debian):
```bash
sudo apt install direnv -y
```

**dnf** (Fedora, RedHat):
```bash
sudo dnf install direnv
```

**pacman** (Arch, Manjaro, CatchyOS):
```bash
sudo pacman -Sy direnv
```

### **2. Hook direnv into your shell**

First, check which shell you're using:

```bash
echo $SHELL
```

Then add the appropriate hook to your shell configuration.

**Bash** (`~/.bashrc`):
```bash
eval "$(direnv hook bash)"
```

**Zsh** (`~/.zshrc`):
```bash
eval "$(direnv hook zsh)"
```

**Fish** (`~/.config/fish/config.fish`):
```fish
direnv hook fish | source
```

Restart your terminal (or source the appropriate configuration file).

## **3. Authorize your** `.envrc`

Run:

```bash
cd /path/to/trio/bwt
direnv allow
```

