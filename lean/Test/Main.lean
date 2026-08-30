import OpenTelemetry

open OpenTelemetry
open OpenTelemetry.Logs
open OpenTelemetry.SDK.Logs.Batch

private def expect (condition : Bool) (message : String) : IO Unit :=
  unless condition do
    throw (IO.userError message)

private def event (body : String) : Event := {
  scope := { name := "Test.Main" }
  body := .string body
}

private def acceptedState (transition : Transition) : IO State := do
  match transition.decision with
  | .accepted _ => pure transition.state
  | _ => throw (IO.userError "expected admission")

private def dispatchedBatch (transition : Transition) : IO Batch := do
  match transition.decision with
  | .dispatch batch => pure batch
  | _ => throw (IO.userError "expected dispatch")

private def testBoundedAdmission : IO Unit := do
  let first ← acceptedState (emit {} .application (event "one") 1)
  let refused := emit first .application (event "two") 1
  expect (refused.decision == .refused .queueFull)
    "full queue did not refuse admission"
  expect (refused.state.resident == 1) "full queue exceeded capacity"
  expect (refused.state.accounting.dropped == 1)
    "queue refusal was not accounted"
  let recursive := emit first .exporterDiagnostic (event "recursive") 2
  expect (recursive.decision == .refused .exporterRecursion)
    "exporter recursion entered its own queue"

private def testImmutableRetryAndPartialSuccess : IO Unit := do
  let first ← acceptedState (emit {} .application (event "one"))
  let admitted ← acceptedState (emit first .application (event "two"))
  let bytes := ByteArray.mk #[0xaa, 0xbb]
  let claimed := startBatch admitted bytes
  let batch ← dispatchedBatch claimed
  expect (batch.records.size == 2) "batch did not claim the pending prefix"
  let retry := deliver claimed.state batch.id (.status .unavailable)
  let retried := match retry.decision with
    | .retry retried => retried
    | _ => batch
  match retry.decision with
  | .retry _ => pure ()
  | _ => throw (IO.userError "retryable status settled the batch")
  expect (retried.bytes == bytes && retried.attempt == 2)
    "retry changed immutable bytes or attempt accounting"
  let settled := deliver retry.state batch.id (.partialSuccess 1)
  expect (settled.state.accounting.acknowledged == 1)
    "partial success acknowledgement count"
  expect (settled.state.accounting.rejected == 1)
    "partial success rejection count"
  expect (settled.state.accounting.admitted ==
    settled.state.resident + settled.state.cleared)
    "record custody was not conserved"

private def testFlushAndClose : IO Unit := do
  let admitted ← acceptedState (emit {} .application (event "close"))
  let flush := forceFlush admitted
  expect (flush.decision == .flush 1) "flush cutoff did not snapshot admission"
  expect (!flushComplete admitted 1) "flush completed before settlement"
  let batch ← dispatchedBatch (startBatch admitted ByteArray.empty)
  let settled := deliver (startBatch admitted ByteArray.empty).state batch.id .success
  expect (flushComplete settled.state 1) "flush did not complete after settlement"
  let draining := beginClose settled.state
  expect (draining.decision == .closeStarted) "close did not begin draining"
  let closed := finishClose draining.state
  expect (closed.decision == .closeCompleted) "empty drain did not close"
  expect ((emit closed.state .application (event "late")).decision ==
    .refused .notAccepting) "closed state accepted a log"

private def testFailureIsolation : IO Unit := do
  let logger : Logger := ⟨fun _ => throw (IO.userError "collector failed")⟩
  logger.failureIsolated.emit (event "application survives")

def main : IO Unit := do
  expect (OpenTelemetry.packageVersion == "0.1.0")
    "unexpected otel-lean package version"
  testBoundedAdmission
  testImmutableRetryAndPartialSuccess
  testFlushAndClose
  testFailureIsolation
