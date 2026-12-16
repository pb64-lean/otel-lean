# Context, traces, metrics, and instrumentation

The public API modules `OpenTelemetry.Context`, `Trace`, and `Metrics` are
independent of SDKs and exporters. `Context` is an immutable explicit argument,
not global/thread-local state. It crosses tasks safely and correlates log
events without imposing an execution runtime.

## Propagation

`Context.extract`/`inject` handle case-insensitive HTTP/gRPC carrier names,
duplicate traceparent rejection, lower-case nonzero identifiers, strict v00
lengths, future-version prefix parsing, W3C tracestate grammar/uniqueness and
32-entry/512-byte limits. A missing, malformed, or duplicate traceparent leaves
the base context intact. Invalid tracestate is discarded without discarding a
valid parent. Extraction leaves future-version suffixes uninterpreted.
Injection writes version `00` with only the sampled flag set when applicable,
replaces propagation fields and retains unrelated metadata.
`SpanContext.create?` is the checked identifier boundary.

## Tracing

`SDK.Trace.Provider.create config runtime exporter` provides a scoped `tracer`.
`Runtime.system` uses OS random bytes and Unix nanoseconds; clocks and entropy
are injectable. Sampling supports always-on/off, deterministic trace-ID
thresholds, and parent-based decisions. The default is parent-based always-on.
Non-recording spans still propagate their new context.

Span mutation is serialized. Concurrent calls to `span.finish` wait for the
active attempt. If its clock throws, the caller sees the error and a waiting
caller can retry. After a successful finish, `← span.isRecording` returns
`false` and repeated finishes skip the clock. Backwards clock movement cannot
produce a negative duration, and OK status cannot be overwritten by ERROR.
Span, event, and link attributes share the same key limit and drop accounting.
Updating an existing key replaces its value even at the limit. Nested key-value
lists, including those in arrays, discard empty keys and keep the last value
for each key. Only direct attributes count toward the limit. The default
queue holds 2048 spans including in-flight data. Each flush exports at most 512.
No clock, user callback, exporter or network operation runs under the state lock.

`flush` sends one immutable batch and rejects overlapping/reentrant flushes
with an explicit busy error. Retryable failure retains the batch for a later
flush; permanent failure and partial success settle it without replay. Stats
separate exported, rejected, dropped, and failed attempts. Delivery after an
ambiguous transport failure is at-least-once and can duplicate spans.
`shutdown` fences admission and drains accepted spans; failure is visible and
retained retryable work can be retried with another shutdown call.

Applications own periodic flush scheduling and exporter/channel shutdown.
There is deliberately no hidden background thread or unbounded retry loop.
End outstanding application spans before provider shutdown. `Tracer.inSpan`
and operation wrappers isolate telemetry failures from application outcomes.

## Metrics

`SDK.Metrics.Provider` supplies synchronous counter, gauge and explicit-boundary
histogram instruments. Collection captures the cumulative state before reading
the clock. Counter and histogram intervals share an endpoint no earlier than
the latest captured sample or the previous endpoint. Shutdown closes admission
before reading the clock, so a clock failure leaves the provider closed.
Gauges keep the observation with the latest timestamp. The last write wins
ties. OTLP omits a histogram's sum once the series has recorded any negative
value. Atomic cumulative snapshots retain
observations across failed exports. Registration rejects conflicting
names/descriptors/scopes. Names use the portable ASCII letter/alphanumeric/
underscore subset, excluding generated histogram suffixes; this avoids lossy
Prometheus normalization collisions. Labels are canonicalized, unique, bounded
string pairs. The SDK rejects empty keys or values, keys beginning with `__`,
and the reserved `otel_metric_overflow` and `le` keys. Prometheus text export
also skips points with empty or reserved labels in caller-built snapshots,
while preserving the SDK's overflow series.

Defaults cap instruments at 128, series at 2000 per instrument (including one
reserved `otel_metric_overflow=true` series), labels at 16, values at 256 bytes,
and explicit buckets at 128. Overflow retains observations instead of silently
dropping them. Nonfinite numbers, negative counter increments, arithmetic
overflow, invalid labels, and closed-provider writes return `false` and increment
rejection statistics. Histogram buckets are internally non-cumulative; the
Prometheus exporter converts them to cumulative buckets including +Inf.

The SDK supports cumulative synchronous instruments,
not asynchronous callbacks, exponential histograms, exemplars, delta readers,
or a claim of complete OpenTelemetry SDK conformance.

## Real exports and consumers

```lean
import OpenTelemetry.Export.Otlp.Grpc.Signals
```

`Client.ofManagedChannel` borrows a real managed gRPC channel.
`client.traceExporter` plugs into the trace provider;
`client.exportMetrics snapshot` sends cumulative metrics. Calls use generated
OTLP methods and deterministic protobufs, a default 10-second local cancellation
deadline that also covers lazy connection setup, and an always-joined timer.
A failed timer cannot replace a completed RPC result. Once the exporter has
decoded a response, a deadline or cancellation during channel finalization
cannot turn it into a retry. OTLP trace encoding rejects empty span and event
names before dispatch.
The application retains channel credentials/TLS configuration and close ownership.
Collector-controlled error descriptions are never retained in exporter results.
The exporters share the [OTLP/gRPC retry policy](https://opentelemetry.io/docs/specs/otlp/#failures).
An export timeout retains the trace batch for retry. A peer `CANCELLED` status
also permits retry. Explicit local cancellation is terminal. `RESOURCE_EXHAUSTED`
permits retry only when the matching `google.rpc.Status` contains a decodable
`google.rpc.RetryInfo` detail. Partial success and permanent failures settle the batch.

For `RESOURCE_EXHAUSTED` and `UNAVAILABLE`, a valid
[`RetryInfo` delay](https://opentelemetry.io/docs/specs/otlp/#otlpgrpc-throttling)
sets the earliest replay time. The longest valid delay wins even if another
`RetryInfo` payload is malformed. The next trace flush or shutdown waits only
for the outstanding delay. The wait and all RPCs in that operation share the
exporter's timeout. If the wait cannot fit, the operation returns an error
and retains the batch for a later call. A one-shot metrics export returns
the delay in its retryable outcome for the caller to schedule.

`Export.Prometheus.encode snapshot` returns text exposition for an application's
HTTP handler; it never opens a hidden listener. Optional Bazel entry points are
`//:otlp_signals`, `//:otlp_grpc_signals`, and `//:prometheus`.

`Instrumentation.Operations` wraps actual application operations, emits duration
histograms/counters, and offers gRPC client/server carrier propagation,
PostgreSQL query spans, and typed-error variants. Supply bounded operation
names, never raw SQL, URLs, IDs, tokens or payload contents.
`PoolMetrics.observe` accepts absolute pool statistics; `PoolMetrics.acquire`
measures a real acquisition without assuming release ownership.
If the start clock fails, operation and acquisition wrappers skip the duration
sample. Operation completion counts still reflect the outcome.

Run `bazel run //lean/Example:service` for a complete transport-neutral consumer.
Use `bazel test //...` for deterministic race/fault/codec tests and the real
authenticated TLS loopback that exports all three OTLP signals.

The optional `lean-logger/integrations/otel` adapter connects structured log
events and appenders to the logs API.

## Specification references

- [W3C Trace Context](https://www.w3.org/TR/trace-context/)
- [OpenTelemetry tracing SDK](https://opentelemetry.io/docs/specs/otel/trace/sdk/)
- [OpenTelemetry metrics SDK](https://opentelemetry.io/docs/specs/otel/metrics/sdk/)
- [Pinned OTLP schemas, v1.8.0](https://github.com/open-telemetry/opentelemetry-proto/tree/v1.8.0)
