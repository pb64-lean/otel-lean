import OpenTelemetry

open OpenTelemetry
open OpenTelemetry.Logs
open OpenTelemetry.SDK.Logs.Batch

private def expect (condition : Bool) (message : String) : IO Unit :=
  unless condition do throw (IO.userError message)

private def fixtureEvent : OpenTelemetry.Logs.Event := {
  scope := { name := "Test.Main" }
  severityNumber := .info
  body := some (.string "otel-lean smoke test")
}

private def testKernelAdmission : IO Unit := do
  let transition := step State.initial (.emit .application fixtureEvent)
  match transition.decision with
  | .accepted _ =>
      expect (transition.state.admittedCount == 1)
        "accepted record was not accounted"
      expect (transition.state.pendingCount == 1)
        "accepted record was not queued"
  | _ => throw (IO.userError "valid event was not accepted")

private def testFailureIsolation : IO Unit := do
  let logger : Logger := ⟨fun _ => throw (IO.userError "collector failed")⟩
  logger.failureIsolated.emit fixtureEvent

private def testStartClockFailure : IO Unit := do
  let records ← IO.mkRef (#[] : Array (String × Float))
  let meter : Metrics.Meter := {
    instrument := fun descriptor => pure {
      record := fun value _ => do
        records.modify (·.push (descriptor.name, value))
        return true
    }
  }
  let tracing ← SDK.Trace.Provider.create {} { nowUnixNano := pure 100 }
    { exportBatch := fun _ _ => pure .success }
  let available ← IO.mkRef false
  let clock : IO Nat := do
    if ← available.get then return 7_200_000
    throw (IO.userError "start time unavailable")
  let ops ← Instrumentation.Operations.create tracing.tracer meter clock
  ops.run "test" "work" .internal {} fun _ => available.set true
  available.set false
  let result : Except String Unit ← ops.runExcept "test" "work" .internal {} fun _ => do
    available.set true
    return .error "failed"
  expect (!result.isOk) "instrumentation changed typed failure"
  available.set false
  let pool ← Instrumentation.PoolMetrics.create meter
  pool.acquire "test" (available.set true) clock
  expect ((← records.get) == Array.replicate 2 ("service_operations", 1))
    "failed start clocks must preserve completion counts and skip duration samples"
  records.set #[]
  let now ← IO.mkRef 0
  let ops := { ops with monotonicMilliseconds := now.get }
  ops.run "test" "work" .internal {} fun _ => now.set 1_000
  pool.acquire "test" (now.set 3_000) now.get
  expect ((← records.get) == #[("service_operations", 1),
    ("service_operation_duration_seconds", 1), ("db_pool_wait_seconds", 2)])
    "duration recording must accept a valid zero start time"

def main : IO Unit := do
  expect (OpenTelemetry.packageVersion == "0.1.0")
    "unexpected otel-lean package version"
  testKernelAdmission
  testFailureIsolation
  testStartClockFailure
