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

### Changed

- The production logs implementation formerly embedded in `lean-peira-core`
  is now owned by this standalone package; Peira supplies only its application
  context adapter.
