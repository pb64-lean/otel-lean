# Changelog

All notable changes will be documented in this file. The project has not yet
made a stable release; the `0.1.0` Bazel module and Lake package versions are
development coordinates.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Standalone Bazel and Lake library scaffolding with an `OpenTelemetry` import
  facade and smoke test.
- Transport-independent resources, recursive OTLP values, log records, all
  severity numbers, instrumentation scopes, and failure-isolatable loggers.
- A proved bounded logs state machine with nonblocking admission, immutable
  retries, partial-success accounting, force flush, and exact close ownership.
- A transport-neutral asynchronous batch processor with deterministic effect
  seams and retained cleanup custody for ambiguous failures.
- A complete deterministic OTLP logs protobuf codec and optional managed-channel
  gRPC exporter.
- Pure kernel, processor, codec, and exporter-focused test suites.
- A reproducible native performance suite with raw before/after samples and
  differential codec and FIFO regression coverage.

### Changed

- The production logs implementation formerly embedded in `lean-peira-core`
  is now owned by this standalone package; Peira supplies only its application
  context adapter.
- Pending records use a two-list FIFO with proved cached sizes, removing
  queue-length-dependent admission and drop costs.
- OTLP encoding uses a small-collection scan or hash set for duplicate keys,
  allocation-free trace/span zero checks, and an ordered scope index.
- Batch claims use request generation and prefix size instead of comparing
  event payloads; waiting for a batch no longer materializes its records.

### Fixed

- NaN values in bodies or attributes no longer prevent a batch from being
  claimed and exported.
