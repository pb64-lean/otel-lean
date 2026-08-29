# Repository guidance

`otel-lean` is a Lean 4 OpenTelemetry library built and tested with Bazel.
Keep changes suitable for a public Apache-2.0 project: avoid machine-specific
paths, private service references, credentials, and undocumented dependencies.

## Layout and dependencies

- `lean/OpenTelemetry.lean` is the public import facade.
- Future implementation modules belong under `lean/OpenTelemetry/`.
- Tests belong under `lean/Test/` or next to the source they exercise.
- Keep the dependency direction layered: API and context must not depend on an
  SDK or exporter; SDK components may depend on the API; exporters may depend
  on the SDK and transport packages.
- Each Lean source directory should own its `BUILD.bazel`. Parent packages
  depend on child targets instead of compiling a child's sources directly.

## Builds

Bazel is authoritative. Lake provides the editor model and a developer build.
Before handing off a change, run:

```sh
bazel build //...
bazel test //...
lake build otel_test
```

After an intentional module or toolchain dependency change, refresh and verify
the lockfile explicitly:

```sh
bazel mod graph --lockfile_mode=update
bazel mod graph --lockfile_mode=error
```

Do not commit Bazel output trees, `.lake/`, editor state, or generated files
unless a declared target intentionally owns them.
