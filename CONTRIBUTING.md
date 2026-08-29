# Contributing to otel-lean

`otel-lean` is pre-release software. Public API, compatibility, and migration
consequences should be explicit in every change.

Security-sensitive reports belong in the private channel described in
[SECURITY.md](SECURITY.md), not a public issue.

## Development

Install Bazelisk, or Bazel 8.5.0 as selected by `.bazelversion`, and Nix.
For editor support, install the Lean toolchain named by `lean-toolchain`.
Bazel obtains its own Nix-backed Lean toolchain through `rules_lean`.

Run the authoritative checks from the repository root:

```sh
bazel build //...
bazel test //...
```

Lake provides useful local feedback but does not replace Bazel validation:

```sh
lake build otel_test
```

Keep API, SDK, and exporter dependencies layered; add focused tests for all
untrusted-input boundaries; and update the README and changelog with public or
observable changes.

Contributions are licensed under the [Apache License 2.0](LICENSE).
