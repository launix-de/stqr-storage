Portable Ed25519 implementation from [orlp/ed25519](https://github.com/orlp/ed25519),
vendored for kernel-side challenge signing. License is in `LICENSE`.

Local changes: `fixedint.h`, `ed25519.h`, and `sha512.h` use kernel types and
headers when built as a module. Only keypair and signing code is linked.
