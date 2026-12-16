# Metric cardinality

Every metric provider snapshot has at most `maxInstruments` instruments.
Each instrument has at most `maxSeries` points: at most `maxSeries - 1`
ordinary label sets and one `otel_metric_overflow="true"` series.
The limits must be positive. With `maxSeries = 1`, every accepted observation
uses the overflow series.

Existing ordinary series remain addressable after overflow begins. New label
sets share the overflow point. Rejected observations leave points unchanged;
collection and shutdown retain cumulative data and series order.

`OpenTelemetry.SDK.Metrics.Aggregation.reachable_limits` proves these bounds
for every state reachable through creation, registration, recording, rejection,
collection, and shutdown. The provider executes those pure transitions under
its mutex. State construction requires erased proofs of instrument and series
bounds. Collection and shutdown capture the array under the mutex, then update
the end times of cumulative points outside the mutex. Gauges retain their sample
times. `Cardinality.atCollectionTime` proves this transformation preserves the
instrument and series bounds.

The proof covers cardinality and overflow identity. Floating-point arithmetic,
clock behavior, and the native mutex implementation are outside its scope.

```sh
bazel test //lean/OpenTelemetry/SDK/Metrics:cardinality_assurance
bazel test //lean/OpenTelemetry/SDK/Metrics/Test:cardinality_test
```

The exact assurance target checks the principal theorem types and axiom closure.
Executable tests cover boundary limits, overflow routing, rejection, stable
ordering, cumulative snapshots, shutdown, and concurrent distinct label sets.
