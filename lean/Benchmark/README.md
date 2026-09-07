# Logs performance

The September 2026 optimization targets bounded, inexpensive application
admission and improved codec scaling. The acceptance criteria selected after
the baseline were:

- Below 1 microsecond per record for queue fills and manual processor cycles
  at 32, 512, and 2,048 records, excluding encoding and transport.
- At least 10x improvement in a 2,048-record queue fill.
- At least 2x faster checked request construction for 128-attribute records
  and for a batch with 512 distinct scope names.
- No material regression (greater than 5%) in ordinary 8-attribute batch
  encoding; preserve exact bytes, error precedence, FIFO, and ownership rules.

These are local CPU performance targets, not collector throughput or a
cross-machine service-level guarantee.

## Results

All targets were met. Medians below are microseconds per operation (one batch
or queue fill, except `drop`, which is one rejected record). Speedup is
baseline divided by optimized; values below 1 are slower.

| Workload | Baseline µs | Optimized µs | Speedup |
| --- | ---: | ---: | ---: |
| Encode minimal record | 11.081 | 10.385 | 1.07x |
| Encode one 8-attribute record | 23.423 | 24.297 | 0.96x |
| Encode 32 records | 622.467 | 605.815 | 1.03x |
| Encode 512 records | 9,904.999 | 9,860.817 | 1.00x |
| Construct 512-record request | 1,196.438 | 883.172 | 1.35x |
| Serialize prebuilt 512-record request | 8,763.255 | 8,927.463 | 0.98x |
| Encode 512 records × 128 attributes | 142,958.251 | 117,172.884 | 1.22x |
| Construct request, 128 attributes/record | 38,829.389 | 12,714.783 | 3.05x |
| Encode 512 records with 512 scopes | 12,340.546 | 11,281.547 | 1.09x |
| Construct request, 512 scopes | 2,904.542 | 1,348.516 | 2.15x |
| Kernel fill, 32 records | 10.828 | 4.208 | 2.57x |
| Kernel fill, 512 records | 2,504.090 | 67.709 | 36.98x |
| Kernel fill, 2,048 records | 47,826.525 | 274.585 | 174.18x |
| Saturated drop | 9.069 | 0.133 | 68.39x |
| Processor cycle, 32 records, stub encoder | 19.670 | 14.314 | 1.37x |
| Processor cycle, 512 records, stub encoder | 5,507.441 | 234.792 | 23.46x |
| Processor cycle, 2,048 records, stub encoder | 61,974.946 | 712.458 | 86.99x |
| Processor cycle, 512 records, OTLP encoder | 13,057.604 | 9,790.111 | 1.33x |

Queue fill cost stays at 0.132–0.134 µs/record across all three sizes, and
processor cycles with the stub encoder average 0.348–0.459 µs/record. The
typical 512-record OTLP processor cycle handles about 52,300 records/second
under this immediate-backend workload, up from about 39,200. The codec alone
handles about 51,900 records/second. Small differences between codec and
processor measurements reflect sampling and allocation context; these are
separate measurements, not additive phase timings.

Ordinary encoding is effectively unchanged: the one-record case is 3.7%
slower, 32 records 2.7% faster, and 512 records 0.4% faster. The unchanged
wire-only path shifts by 1.9%, illustrating the limit of small timing
differences on this host. Optimized IQRs include 274.1–275.9 µs for the full
queue fill, 12.55–12.79 ms for wide request construction, and 9.53–9.88 ms
for ordinary full-batch encoding. The raw file retains the variation in all
cases, including the noisier 32-record processor cycle.

## Method

`//lean/Benchmark:logs_benchmark` is a native Lean executable. The pinned
`rules_lean` compiles extracted C with `-O3`, including under Bazel's default
`fastbuild` configuration. Both binaries use the same fixture and loop source;
the baseline library is commit `533f4937a67296214184fa0adf39ebdb801959eb`.

The recorded run uses an AMD Ryzen 9 7950X, Linux x86-64, Lean
`nightly-2026-04-25`, one pinned logical CPU (4), and normal frequency boost.
The runner shuffles baseline/optimized order with a fixed seed for each of
seven samples, using equal iteration counts and 10% warmup for each variant.
Calibration targets 200 ms for the faster variant, capped at an estimated
1 second for the slower variant; large speedups consequently have shorter
optimized samples. Raw times, quartiles, wire fingerprints, checksums, and
executable SHA-256 identities are in [results/2026-09-07.json](results/2026-09-07.json).
No builds or other benchmark jobs ran concurrently with the recorded run.

Fixtures are constructed before timing: INFO records with two resource
attributes, one scope attribute, eight string record attributes (128 in the
wide case), a 128-byte body, timestamps, valid trace/span IDs, and an event
name. Scope names alternate modulo the requested count. The minimal case has
no record attributes and an empty body but retains the other fields.

- `kernel` times filling a fresh state, admission decisions, count checks,
  and state disposal. Each operation represents the named number of records.
- `drop` times one drop against a prefilled 2,048-record queue.
- `request` times validation and generated protobuf value construction, plus
  an output digest that visits each record.
- `wire` times deterministic protobuf serialization of a prebuilt request.
- `encode` times checked request construction and serialization together.
- `runtime` times production mutex admission, manual worker claim/settlement,
  immediate successful backend dispatch, and a final snapshot. It uses a
  three-byte stub encoder and a fixed clock.
- `runtime-encode` uses the same manual processor with real OTLP encoding.

Runtime creation/close, fixture creation, wire fingerprinting, and warmup are
outside timing. Every timed iteration crosses an IO/noinline boundary; the
generated C was checked to retain the call within the loop. Timed encoding
consumes byte length and sampled bytes, while a complete wire fingerprint is
checked outside timing. Variants must produce identical fingerprints and
checksums. Runtime cycles also verify successful admission and complete
acknowledgment. The suite excludes network, TLS, collector response time,
background worker scheduling, and multi-producer contention. It reports wall
time, not hardware counters or allocated bytes.

## Changes and remaining work

Admission previously measured and appended a list on each emit. A two-list
FIFO now admits in constant time and caches pending and in-flight counts.
Lean proofs connect enqueue/take/drop and the cached counts to their list
specification; interleaved fill/drain/refill tests check record identities,
saturation, accounting, and retained immutable states.

The worker now validates a captured request generation and prefix size when
claiming encoded bytes. Every prefix removal advances that generation, while
emits only append. This removes payload traversal under the mutex and fixes
NaN values preventing a claim through nonreflexive floating-point equality.
Tests cover partial/full appends and stale generations with equal replacement
records.

The codec uses an allocation-free pair scan for at most eight attributes and
a hash set for wider collections. The hash-set state is consumed before its
early-return branch so native reference counting can update buckets without
copying them on every insertion. Trace/span zero checks scan the byte array
directly. Scope groups retain first-seen output order in an array, with a hash
index selecting candidates and full scope equality deciding a match. The
index deliberately excludes recursive attributes to preserve signed-zero and
NaN behavior. Distinct coarse scope keys have expected-linear lookup; scopes
differing only in attributes can still cause quadratic comparisons, bounded
by 512 records. Hash collisions also retain a worst-case linear candidate
search. Differential tests compare exact bytes and exact errors with a frozen
reference implementation across valid, invalid, nested, floating-point, and
generated cases.

Generated protobuf serialization is the principal remaining cost for ordinary
logs. Further codec work should profile allocations and byte building in that
shared dependency. Live gRPC throughput, wake latency, contention, and slow
collector backpressure require a separate deployment-shaped benchmark. The
record-count bounds do not bound arbitrary attribute/body bytes or nesting.

## Reproduce

Current implementation only (Python 3 standard library; `--cpu` is optional
and Linux-specific):

```sh
bazel build //lean/Benchmark:logs_benchmark
python3 lean/Benchmark/run.py \
  --binary optimized=bazel-bin/lean/Benchmark/logs_benchmark \
  --output /tmp/otel-current.json --cpu 4
```

To reconstruct the baseline using the same benchmark harness, run from the
repository root with a clean, buildable current source tree:

```sh
otel_bench_dir=$(mktemp -d)
git worktree add --detach "$otel_bench_dir/baseline-src" 533f493
cp -R lean/Benchmark "$otel_bench_dir/baseline-src/lean/Benchmark"
(cd "$otel_bench_dir/baseline-src" && bazel build //lean/Benchmark:logs_benchmark)
cp "$otel_bench_dir/baseline-src/bazel-bin/lean/Benchmark/logs_benchmark" \
  "$otel_bench_dir/baseline"
bazel build //lean/Benchmark:logs_benchmark
python3 lean/Benchmark/run.py \
  --binary "baseline=$otel_bench_dir/baseline" \
  --binary optimized=bazel-bin/lean/Benchmark/logs_benchmark \
  --output "$otel_bench_dir/comparison.json" --cpu 4
```

Use repeated `--workload NAME` options to select cases, or invoke the executable
directly as `MODE RECORDS ATTRS SCOPES ITERATIONS WARMUP BODY_BYTES`. Keep codec
requests at 1–512 records, queue/runtime fills at 1–2,048, scope counts positive,
and measured iterations positive. Performance numbers are observational;
correctness tests, rather than machine-dependent timing limits, run in CI.
