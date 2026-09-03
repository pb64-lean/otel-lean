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

def main : IO Unit := do
  expect (OpenTelemetry.packageVersion == "0.1.0")
    "unexpected otel-lean package version"
  testKernelAdmission
  testFailureIsolation
