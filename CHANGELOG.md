# Changelog

All notable changes will be documented in this file. The project has not yet
made a stable release; the `0.1.0` Bazel module and Lake package versions are
development coordinates.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed

- `Trace.Span.isRecording` now returns `IO Bool`. Read it with
  `← span.isRecording` to observe when a span has finished.
- Custom log batch schedulers now supply `monotonicNanoseconds` in place of
  `monotonicMilliseconds`. Sleep and wake durations remain in milliseconds.
- Bazel and Lake now build with Lean 4.35.0. The OTLP exporters use
  `grpc-lean` v0.2.0's generated Lean structures and deterministic codecs
  for logs, traces, and metrics.

### Added

- Bazel and Lake library targets with an `OpenTelemetry` import facade.
- Transport-independent resources, recursive OTLP values, log records, all
  severity numbers, instrumentation scopes, and failure-isolatable loggers.
- A proved bounded logs state machine with nonblocking admission, immutable
  retries, partial-success accounting, force flush, and exact close ownership.
- A transport-neutral asynchronous batch processor with deterministic effect
  seams and retained cleanup custody for ambiguous failures.
- A complete deterministic OTLP logs protobuf codec and optional managed-channel
  gRPC exporter.
- Pure kernel, processor, codec, and exporter-focused test suites.
- A reproducible native performance suite with raw measurements and
  differential codec and FIFO regression coverage.
- A two-list FIFO with proved cached sizes and constant-time admission/drop.
- OTLP encoding uses a small-collection scan or hash set for duplicate keys,
  allocation-free trace/span zero checks, and an ordered scope index.
- Batch claims validated by request generation and prefix size, without
  traversing event payloads or materializing records while waiting.
- NaN-safe handling of bodies and attributes during batch claiming and export.
