import Lean.Elab.Tactic.Decide
import OpenTelemetry.SDK.Logs.Batch

namespace OpenTelemetry.SDK.Logs.KernelTest

open OpenTelemetry.SDK.Logs.Batch

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def event (index : Nat := 0) (body : String := "record") : LogEvent := {
  timeUnixNano := UInt64.ofNat (index + 1)
  observedTimeUnixNano := UInt64.ofNat (index + 2)
  severityNumber := .info
  scope := { name := "OpenTelemetry.SDK.Logs.KernelTest" }
  body := some (.string body)
}

private def emitMany (state : State) (count : Nat) : State :=
  (List.range count).foldl (fun current index =>
    (step current (.emit .application (event index))).state) state

private def sent (transition : Transition) (detail : String) : IO Dispatch :=
  match transition.decision with
  | .send dispatch => pure dispatch
  | _ => fail s!"{detail}: batch was not dispatched"

private def retried (transition : Transition) (detail : String) : IO Dispatch :=
  match transition.decision with
  | .retry dispatch => pure dispatch
  | _ => fail s!"{detail}: request was not retried"

private def flushTicket (transition : Transition) : IO FlushTicket :=
  match transition.decision with
  | .flush ticket => pure ticket
  | _ => fail "force flush did not return a ticket"

private def testQueueBatchAndRetry : IO Unit := do
  let full := emitMany State.initial queueCapacity
  expectEq full.pendingCount queueCapacity "pending queue capacity"
  expectEq full.residentCount queueCapacity "resident count before dispatch"
  let dropped := step full (.emit .application (event queueCapacity))
  match dropped.decision with
  | .dropped => pure ()
  | _ => fail "full queue did not drop the new record"
  expectEq dropped.state.pendingCount queueCapacity "drop changed pending queue"
  expectEq dropped.state.accounting.dropped 1 "drop accounting"
  expectEq dropped.state.admittedCount queueCapacity "drop changed admitted count"
  expectEq dropped.state.offeredCount (queueCapacity + 1) "offer conservation"

  let requestBytes := "immutable-otlp-request".toUTF8
  let started := step dropped.state (.startBatch requestBytes)
  let first ← sent started "initial export"
  expectEq first.attempt 1 "initial attempt number"
  expect first.retryDelay.isNone "initial attempt unexpectedly had retry delay"
  expectEq first.recordCount maximumBatchSize "maximum worker batch"
  expectEq started.state.pendingCount (queueCapacity - maximumBatchSize)
    "worker did not drain exactly one batch"
  expectEq started.state.inFlightSize maximumBatchSize "in-flight batch size"
  expectEq started.state.drainedCount maximumBatchSize "drained accounting"

  -- The pending queue can refill independently while the worker owns 512.
  let refilled := emitMany started.state maximumBatchSize
  expectEq refilled.pendingCount queueCapacity "pending queue did not refill"
  expectEq refilled.residentCount (queueCapacity + maximumBatchSize)
    "maximum live record bound"
  let refillDrop := step refilled (.emit .application (event 99_999))
  match refillDrop.decision with
  | .dropped => pure ()
  | _ => fail "refilled pending queue did not drop-new"

  let retry2State := step refillDrop.state
    (.delivery first.requestId (.status .unavailable))
  let retry2 ← retried retry2State "attempt two"
  expectEq retry2.bytes.data first.bytes.data "retry changed request bytes"
  expectEq retry2.deadline first.deadline "retry reset overall deadline"
  expectEq retry2.attempt 2 "retry attempt two"
  let some delay2 := retry2.retryDelay | fail "retry two had no delay"
  expectEq delay2.nominalMilliseconds 1000 "retry two nominal delay"
  expectEq delay2.lowerInclusiveMilliseconds 800 "retry two lower jitter bound"
  expectEq delay2.upperExclusiveMilliseconds 1200 "retry two upper jitter bound"

  let retry3State := step retry2State.state
    (.delivery retry2.requestId (.status .cancelled))
  let retry3 ← retried retry3State "attempt three"
  let some delay3 := retry3.retryDelay | fail "retry three had no delay"
  expectEq delay3.nominalMilliseconds 1500 "retry three nominal delay"
  expectEq retry3.deadline first.deadline "attempt three reset deadline"

  let retry4State := step retry3State.state
    (.delivery retry3.requestId (.status .dataLoss))
  let retry4 ← retried retry4State "attempt four"
  let some delay4 := retry4.retryDelay | fail "retry four had no delay"
  expectEq delay4.nominalMilliseconds 2250 "retry four nominal delay"

  let retry5State := step retry4State.state
    (.delivery retry4.requestId (.status .resourceExhaustedWithRetryInfo))
  let retry5 ← retried retry5State "attempt five"
  let some delay5 := retry5.retryDelay | fail "retry five had no delay"
  expectEq retry5.attempt maximumAttempts "maximum attempt"
  expectEq delay5.nominalMilliseconds 3375 "retry five nominal delay"
  expect (delay5.nominalMilliseconds ≤ retryCapMilliseconds)
    "retry delay exceeded cap"

  let exhausted := step retry5State.state
    (.delivery retry5.requestId (.status .aborted))
  match exhausted.decision with
  | .settled (.failed count) => expectEq count maximumBatchSize "failed batch count"
  | _ => fail "exhausted retry was not terminal failed"
  expect exhausted.state.inFlight?.isNone "exhausted request was retained"
  expectEq exhausted.state.accounting.failed maximumBatchSize
    "failed settlement accounting"
  expectEq exhausted.state.drainedCount maximumBatchSize
    "retry changed drained accounting"

private def testPartialSuccessAndFlushCutoff : IO Unit := do
  let queued := emitMany State.initial 2
  let flush := step queued .forceFlush
  let ticket ← flushTicket flush
  expect (!flushComplete flush.state ticket) "unattempted flush completed"

  let started := step flush.state (.startBatch "two-record-request".toUTF8)
  let dispatch ← sent started "flush batch"
  let withNewer := (step started.state
    (.emit .application (event 10 "after-cutoff"))).state
  expectEq withNewer.pendingCount 1 "newer record was not queued"
  let partialSettlement := step withNewer
    (.delivery dispatch.requestId (.partialSuccess 1))
  match partialSettlement.decision with
  | .settled (.partiallyAcknowledged acknowledged rejected) =>
      expectEq (acknowledged, rejected) (1, 1) "partial-success accounting"
  | _ => fail "partial success retried or used the wrong settlement"
  expectEq partialSettlement.state.accounting.acknowledged 1
    "partial acknowledged count"
  expectEq partialSettlement.state.accounting.rejected 1 "partial rejected count"
  expectEq partialSettlement.state.pendingCount 1
    "newer record blocked flush semantics"
  expect (flushComplete partialSettlement.state ticket)
    "cleared snapshot did not complete with newer pending record"

private def testUnknownAndNonretryable : IO Unit := do
  let queued := emitMany State.initial 1
  let started := step queued (.startBatch "deadline-request".toUTF8)
  let dispatch ← sent started "deadline batch"
  let timeout := step started.state
    (.delivery dispatch.requestId .overallDeadlineExpired)
  match timeout.decision with
  | .settled (.unknown 1) => pure ()
  | _ => fail "overall deadline did not clear outcome-unknown"
  expectEq timeout.state.accounting.unknown 1 "unknown accounting"

  let queuedAgain := emitMany timeout.state 1
  let startedAgain := step queuedAgain (.startBatch "permission-request".toUTF8)
  let dispatchAgain ← sent startedAgain "nonretryable batch"
  let denied := step startedAgain.state
    (.delivery dispatchAgain.requestId (.status .permissionDenied))
  match denied.decision with
  | .settled (.failed 1) => pure ()
  | _ => fail "nonretryable status did not clear failed"
  let oversized := step startedAgain.state
    (.delivery dispatchAgain.requestId (.status .resourceExhausted))
  match oversized.decision with
  | .settled (.failed 1) => pure ()
  | _ => fail "resource exhaustion without RetryInfo was retried"

private def testDiagnosticsRenderingAndClose : IO Unit := do
  let secretA := event 0 "credential-material-A"
  let secretB := { secretA with body := some (.string "credential-material-B") }
  let stateA := (step State.initial (.emit .application secretA)).state
  let stateB := (step State.initial (.emit .application secretB)).state
  expectEq stateA.renderable stateB.renderable
    "renderable state depends on record body"

  let diagnostic := step stateA (.emit .exporterDiagnostic secretA)
  match diagnostic.decision with
  | .rejected .recursiveDiagnostic => pure ()
  | _ => fail "exporter diagnostic entered the exporter"
  expectEq diagnostic.state.renderable stateA.renderable
    "recursive diagnostic changed accounting"

  -- OTLP permits absent timestamps and an empty instrumentation scope name.
  let zeroTimeEvent := {
    secretA with
      timeUnixNano := 0
      observedTimeUnixNano := 0
  }
  let zeroTime := step State.initial (.emit .application zeroTimeEvent)
  match zeroTime.decision with
  | .accepted _ => pure ()
  | _ => fail "zero OTLP timestamps were not admitted"
  expectEq zeroTime.state.admittedCount 1
    "zero timestamps changed admission accounting"

  let emptyScope := step State.initial (.emit .application {
    secretA with scope := {}
  })
  match emptyScope.decision with
  | .accepted _ => pure ()
  | _ => fail "empty OTLP instrumentation scope was not admitted"
  expectEq emptyScope.state.admittedCount 1
    "empty scope changed admission accounting"

  let closing := step State.initial .beginClose
  let cutoff ← match closing.decision with
    | .closeClaimed ticket => pure ticket
    | _ => fail "close did not claim ownership"
  expectEq closing.state.phase .draining "close did not stop admission"
  match (step closing.state (.emit .application secretA)).decision with
  | .rejected .notAccepting => pure ()
  | _ => fail "draining exporter admitted a record"
  match (step closing.state .forceFlush).decision with
  | .rejected .notAccepting => pure ()
  | _ => fail "draining exporter admitted a new force-flush generation"
  match (step closing.state .beginClose).decision with
  | .closeJoined ticket => expectEq ticket cutoff "repeated close cutoff"
  | _ => fail "repeated close did not join"

  let some worker := closing.state.worker? | fail "draining lost worker owner"
  let some channel := closing.state.channel? | fail "draining lost channel owner"
  match (step closing.state (.channelClosed channel)).decision with
  | .rejected .ownerBusy => pure ()
  | _ => fail "channel settled before worker"
  let workerDone := step closing.state (.workerStopped worker)
  match workerDone.decision with
  | .workerReleased => pure ()
  | _ => fail "worker owner did not settle"
  let channelDone := step workerDone.state (.channelClosed channel)
  match channelDone.decision with
  | .channelReleased => pure ()
  | _ => fail "channel owner did not settle"
  let closed := step channelDone.state .finishClose
  match closed.decision with
  | .closeCompleted => pure ()
  | _ => fail "clean close did not complete"
  expectEq closed.state.phase .closed "terminal phase"
  expect closed.state.worker?.isNone "closed state retained worker"
  expect closed.state.channel?.isNone "closed state retained channel"
  expectEq closed.state.residentCount 0 "closed state retained records"
  match (step closed.state .beginClose).decision with
  | .closeCompleted => pure ()
  | _ => fail "closed state was not idempotent"
  match (step closed.state (.emit .application secretA)).decision with
  | .rejected .notAccepting => pure ()
  | _ => fail "closed state admitted a record"

private structure QueueModel where
  pending : List (Nat × Nat) := []
  admitted : Nat := 0
  offered : Nat := 0
  dropped : Nat := 0

private def checkQueueModel (state : State) (model : QueueModel) : IO Unit := do
  expectEq state.pendingCount model.pending.length "FIFO pending count"
  expectEq state.admittedCount model.admitted "FIFO admitted count"
  expectEq state.offeredCount model.offered "FIFO offered count"
  expectEq state.accounting.dropped model.dropped "FIFO drop count"
  expectEq (state.pendingBatch.map (·.timeUnixNano.toNat))
    ((model.pending.take maximumBatchSize).map Prod.snd) "FIFO pending prefix"

private def admitAgainstModel (initial : State) (reference : QueueModel) (count : Nat) :
    IO (State × QueueModel) := do
  let mut state := initial
  let mut model := reference
  for _ in [:count] do
    let next := step state (.emit .application (event model.offered))
    if model.pending.length < queueCapacity then
      match next.decision with
      | .accepted recordId => expectEq recordId.value model.admitted "FIFO record ID"
      | _ => fail "FIFO model expected admission"
      model := { model with
        pending := model.pending ++ [(model.admitted, model.offered + 1)]
        admitted := model.admitted + 1
        offered := model.offered + 1 }
    else
      match next.decision with
      | .dropped => pure ()
      | _ => fail "FIFO model expected drop-new"
      model := { model with offered := model.offered + 1, dropped := model.dropped + 1 }
    state := next.state
  checkQueueModel state model
  pure (state, model)

private def checkFlightModel (state : State) (expected : List (Nat × Nat)) : IO Unit := do
  let some flight := state.inFlight? | fail "FIFO model lost in-flight batch"
  expectEq (flight.request.batch.records.map fun record =>
    (record.id.value, record.event.timeUnixNano.toNat)) expected "FIFO dispatched prefix"
  expectEq flight.request.batch.size expected.length "FIFO cached batch size"

/-- Exercise both queue lists, partial crossovers, saturation, and retained states. -/
private def testFifoRefinement : IO Unit := do
  let mut state := State.initial
  let mut model : QueueModel := {}
  for count in [1, 511, 513, 2048, 37, 512, 2049, 7, 1025, 3, 511, 4096] do
    (state, model) ← admitAgainstModel state model count
    let retained := state
    let expected := model.pending.take maximumBatchSize
    let started := step state (.startBatch "fifo".toUTF8)
    let dispatch ← sent started "FIFO model export"
    state := started.state
    model := { model with pending := model.pending.drop maximumBatchSize }
    checkFlightModel state expected
    checkQueueModel state model
    -- Enqueue into the reverse list while an older front and request are live.
    (state, model) ← admitAgainstModel state model (count % 5 * 101 + 1)
    checkFlightModel state expected
    expectEq (retained.pendingBatch.map (·.timeUnixNano.toNat))
      (expected.map Prod.snd) "FIFO retained state was mutated"
    state := (step state (.delivery dispatch.requestId .success)).state
    checkQueueModel state model
  while !model.pending.isEmpty do
    let expected := model.pending.take maximumBatchSize
    let started := step state (.startBatch "fifo-drain".toUTF8)
    let dispatch ← sent started "FIFO model final drain"
    checkFlightModel started.state expected
    state := (step started.state (.delivery dispatch.requestId .success)).state
    model := { model with pending := model.pending.drop maximumBatchSize }
    checkQueueModel state model
  expectEq state.residentCount 0 "FIFO final drain left records"
  expectEq state.accounting.acknowledged model.admitted "FIFO settlement conservation"

example : queueCapacity = 2048 := by decide
example : maximumBatchSize = 512 := by decide
example : maximumAttempts = 5 := by decide
example (state : State) : state.pendingCount ≤ queueCapacity :=
  state.pending_bounded
example (state : State) :
    state.residentCount ≤ queueCapacity + maximumBatchSize :=
  state.resident_bounded

def run : IO Unit := do
  testQueueBatchAndRetry
  testPartialSuccessAndFlushCutoff
  testUnknownAndNonretryable
  testDiagnosticsRenderingAndClose
  testFifoRefinement
  IO.println "OpenTelemetry log batching kernel tests passed"

end OpenTelemetry.SDK.Logs.KernelTest

def main : IO Unit :=
  OpenTelemetry.SDK.Logs.KernelTest.run
