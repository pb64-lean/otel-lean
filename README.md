# otel-lean

OpenTelemetry APIs, SDK components, and OTLP exporters for Lean 4.

The project is in pre-release development. Version `0.1.0` is a development
coordinate, not a compatibility promise. The implementation provides a
transport-independent logs API and batch processor, a proved bounded state
machine, a complete OTLP logs codec, and an optional gRPC exporter.

It also provides explicit immutable W3C context, sampled spans, bounded
counter/gauge/histogram aggregation, OTLP traces/metrics, Prometheus exposition,
and application operation/pool instrumentation. See [the signals guide](docs/signals.md)
for contracts, composition examples, and optional ecosystem bridges.

Metric instrument and series limits are proved for the provider's production
state transitions. See [metric cardinality](docs/metric-cardinality.md) for the
theorem contract and verification targets.

## Architecture

The library is split into independently consumable layers:

- `OpenTelemetry.Attributes` defines resources, attributes, and every recursive
  OTLP `AnyValue` case without a protobuf dependency;
- `OpenTelemetry.Logs` defines log events, all 25 severity values,
  instrumentation scopes, and a minimal failure-isolatable logger;
- `OpenTelemetry.SDK.Logs.Batch` is the pure, proved batching and ownership
  state machine;
- `OpenTelemetry.SDK.Logs.BatchProcessor` owns clocks, scheduling, encoding,
  retries, flushing, and shutdown behind injected effect boundaries;
- `OpenTelemetry.Export.Otlp.Logs` validates and deterministically encodes OTLP
  protobuf requests; and
- `OpenTelemetry.Export.Otlp.Grpc.Logs` binds the processor to a dedicated
  managed gRPC channel.

API and context modules do not depend on SDK or exporter implementations.
Exporters remain optional so instrumentation libraries do not force a
transport or runtime policy on applications.

## Delivery contract

`OpenTelemetry.SDK.Logs.Batch` is a pure state machine with bounded,
non-blocking admission; recursion refusal for exporter diagnostics; one
immutable in-flight request; retry classification and attempt limits; truthful
partial-success accounting; force-flush cutoffs; and draining/closed lifecycle
states. Its theorems are checked by an exact Bazel assurance target.

The batching policy accepts up to 2,048 pending records, exports batches
of at most 512, and makes at most five attempts against one ten-second
batch-wide deadline. Local backoff uses 20% jitter around 1,000, 1,500, 2,250,
and 3,375 milliseconds. A valid OTLP/gRPC `RetryInfo` delay sets the earliest
send time for both retries and later batches. The processor tracks that time
in monotonic nanoseconds and rounds only the remaining wait up to whole
milliseconds. If the delay leaves no time for another attempt, the processor
settles the current batch as outcome unknown.
Later batches stay queued until that time, even during a force flush.
A partial-success response settles the whole immutable request without replay.
Delivery after an ambiguous transport failure is at-least-once and may
produce duplicates.

If a worker fails, `forceFlush` returns `.workerStopped` for any cutoff still
outstanding at failure. During shutdown the worker can wait up to 30 seconds
per collector delay. A longer remaining delay fails the drain. Cleanup counts
the unsent records as unknown and close reports `.workerFailed`.

Concurrent calls to `BatchProcessor.close` join the same cleanup attempt.
After `.backendClosePending`, call `close` again to resume the same channel
generation. Admission stays closed. Terminal cleanup results are cached.

Admission accepts zero timestamps and empty optional fields. The OTLP boundary
rejects empty or duplicate attribute keys (including recursive bodies),
malformed or all-zero nonempty trace/span IDs, and nonzero reserved flag bits
before performing network I/O.

## Imports and Bazel targets

The default `OpenTelemetry` import and `//:otel` target include the API and
transport-neutral SDK only. Optional exporter layers are explicit:

```lean
import OpenTelemetry.Export.Otlp.Logs
import OpenTelemetry.Export.Otlp.Grpc.Logs
```

```text
//:otlp_logs
//:otlp_grpc_logs
```

## Build

Bazel is the authoritative build and uses Lean 4.35.0 from the shared
`rules_lean` Nix toolchain.

```sh
bazel build //...
bazel test //...
```

Dependencies resolve from the immutable archives in `MODULE.bazel`. The
committed lockfile corresponds to those pins. The optional OTLP targets use
`grpc-lean` v0.2.0 to generate Lean message structures, wire codecs, and
service methods from the pinned OpenTelemetry protobuf schemas. The gRPC
exporters also use the pinned `googleapis` schemas for rich status details
and retry classification.
Test local dependency overrides in an isolated integration root with its own
lockfile.

Lake uses the same Lean release for the editor and transport-neutral build.

```sh
lake build otel_test
```

`lake build otel_test` intentionally exercises the transport-neutral facade;
Bazel is required for protobuf generation and the optional gRPC exporter.

## Performance

The SDK uses a proved FIFO with constant-time admission and cached counts.
The native benchmark suite separates queue operations, processor cycles,
checked OTLP request construction, and protobuf serialization. See the
[benchmark report and reproduction instructions](lean/Benchmark/README.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
