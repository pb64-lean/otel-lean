import Lake
open Lake DSL

/-!
Lake provides the editor project model and a developer build. Bazel remains
the authoritative release and test build.
-/

package «otel-lean» where
  version := v!"0.1.0"
  description := "OpenTelemetry for Lean 4"
  keywords := #["opentelemetry", "observability", "telemetry", "bazel"]
  homepage := "https://github.com/pb64-lean/otel-lean"
  license := "Apache-2.0"

@[default_target]
lean_lib «OpenTelemetry» where
  srcDir := "lean"
  roots := #[`OpenTelemetry]

lean_exe «otel_test» where
  srcDir := "lean"
  root := `Test.Main

lean_exe «otel_signals_test» where
  srcDir := "lean"
  root := `Test.Signals

lean_exe «otel_metrics_test» where
  srcDir := "lean"
  root := `OpenTelemetry.SDK.Metrics.Test.Main

lean_exe «otel_service_example» where
  srcDir := "lean"
  root := `Example.Service
