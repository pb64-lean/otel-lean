# otel-lean

OpenTelemetry APIs, SDK components, and OTLP exporters for Lean 4.

The project is in pre-release development. Version `0.1.0` is a development
coordinate, not a compatibility promise. The initial repository contains the
standalone build and package foundation; telemetry APIs are not implemented
yet.

## Intended architecture

The library will be developed in independently consumable layers:

- immutable context, resources, attributes, and W3C propagation;
- a lightweight tracing and logging API with a no-op implementation;
- SDK sampling, processing, bounded batching, and lifecycle management;
- OTLP exporters, beginning with protobuf over gRPC; and
- optional instrumentation for the pb64 Lean networking and database stack.

API and context modules will not depend on SDK or exporter implementations.
Exporters will remain optional so instrumentation libraries do not force a
transport or runtime policy on applications.

## Build

Bazel is authoritative:

```sh
bazel build //...
bazel test //...
```

Lake provides an editor project model and compatibility build:

```sh
lake build otel_test
```

The public Lean import is `OpenTelemetry`, and the public Bazel library label
is `//:otel`.

## License

Apache License 2.0. See [LICENSE](LICENSE).
