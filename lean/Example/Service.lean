import OpenTelemetry
import OpenTelemetry.Export.Prometheus

open OpenTelemetry

def main : IO Unit := do
  let resource : Resource := { attributes := #[.string "service.name" "example-service"] }
  let tracing ← SDK.Trace.Provider.create { resource } SDK.Trace.Runtime.system {
    exportBatch := fun _ spans => do
      IO.println s!"exported {spans.size} spans"
      return .success
  }
  let metrics ← SDK.Metrics.Provider.create { resource } SDK.Trace.Runtime.system.nowUnixNano
  let ops ← Instrumentation.Operations.create
    (tracing.tracer { name := "example" }) (metrics.meter { name := "example" })
  let result : Except String Nat ← ops.runExcept "postgresql" "load_widget" .client {} fun context => do
    -- Pass this exact context to downstream calls; never store it globally.
    IO.println s!"outbound trace headers: {context.inject.size}"
    return .ok 42
  if !result.isOk then throw (IO.userError "operation failed")
  IO.print (Export.Prometheus.encode (← metrics.shutdown))
  match ← tracing.shutdown with
  | .ok () => pure ()
  | .error detail => throw (IO.userError detail)
