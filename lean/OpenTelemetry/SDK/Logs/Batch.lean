import OpenTelemetry.Logs
import Std.Tactic

/-!
# Bounded log batching kernel

This pure state machine is extracted from the production kernel in
`lean-peira-core`. It makes queue custody, immutable retries, force-flush
cutoffs, and close accounting explicit while leaving clocks, encoding, and
transport to an effectful adapter.
-/

namespace OpenTelemetry.SDK.Logs.Batch

open OpenTelemetry.Logs

def defaultQueueCapacity : Nat := 2048
def defaultMaximumBatchSize : Nat := 512
def defaultMaximumAttempts : Nat := 5

inductive Source where | application | exporterDiagnostic
deriving BEq, DecidableEq, Repr

inductive Phase where | accepting | draining | closed
deriving BEq, DecidableEq, Repr

inductive RejectReason where | exporterRecursion | queueFull | notAccepting
deriving BEq, DecidableEq, Repr

inductive StatusCode where
  | cancelled | unknown | invalidArgument | deadlineExceeded | notFound
  | alreadyExists | permissionDenied | resourceExhausted | failedPrecondition
  | aborted | outOfRange | unimplemented | internal | unavailable
  | dataLoss | unauthenticated
deriving BEq, DecidableEq, Repr

def StatusCode.retryable : StatusCode → Bool
  | .cancelled | .unknown | .deadlineExceeded | .resourceExhausted
  | .aborted | .internal | .unavailable | .dataLoss => true
  | _ => false

inductive ExportOutcome where
  | success
  | partialSuccess (rejected : Nat)
  | status (code : StatusCode)
  | overallDeadlineExpired
  | exception
deriving BEq, DecidableEq, Repr

structure Batch where
  id : Nat
  records : Array Event
  bytes : ByteArray
  attempt : Nat := 1
deriving BEq

structure Accounting where
  admitted : Nat := 0
  dropped : Nat := 0
  acknowledged : Nat := 0
  rejected : Nat := 0
  failed : Nat := 0
  unknown : Nat := 0
deriving BEq

structure State where
  phase : Phase := .accepting
  pending : Array Event := #[]
  inFlight : Option Batch := none
  nextBatchId : Nat := 0
  accounting : Accounting := {}
deriving BEq

def State.resident (state : State) : Nat :=
  state.pending.size + (state.inFlight.map fun batch => batch.records.size).getD 0

def State.cleared (state : State) : Nat :=
  state.accounting.acknowledged + state.accounting.rejected +
    state.accounting.failed + state.accounting.unknown

def State.conserved (state : State) : Prop :=
  state.accounting.admitted = state.resident + state.cleared

inductive Decision where
  | accepted (sequence : Nat)
  | refused (reason : RejectReason)
  | dispatch (batch : Batch)
  | retry (batch : Batch)
  | settled
  | flush (cutoff : Nat)
  | closeStarted
  | closeCompleted
  | noAction
deriving BEq

structure Transition where
  state : State
  decision : Decision
deriving BEq

def emit (state : State) (source : Source) (event : Event)
    (capacity : Nat := defaultQueueCapacity) : Transition :=
  if source == .exporterDiagnostic then
    ⟨state, .refused .exporterRecursion⟩
  else if state.phase != .accepting then
    ⟨state, .refused .notAccepting⟩
  else if capacity ≤ state.resident then
    let accounting := { state.accounting with
      dropped := state.accounting.dropped + 1 }
    ⟨{ state with accounting },
      .refused .queueFull⟩
  else
    let sequence := state.accounting.admitted
    let accounting := { state.accounting with admitted := sequence + 1 }
    ⟨{ state with
        pending := state.pending.push event
        accounting }, .accepted sequence⟩

/-- Claim one pending prefix only when no immutable request is in flight. -/
def startBatch (state : State) (bytes : ByteArray)
    (maximum : Nat := defaultMaximumBatchSize) : Transition :=
  if state.inFlight.isSome || state.pending.isEmpty || maximum == 0 then
    ⟨state, .noAction⟩
  else
    let count := min maximum state.pending.size
    let records := state.pending.extract 0 count
    let batch : Batch := { id := state.nextBatchId, records, bytes }
    ⟨{ state with pending := state.pending.extract count state.pending.size
                  inFlight := some batch
                  nextBatchId := state.nextBatchId + 1 }, .dispatch batch⟩

private def settle (state : State)
    (acknowledged rejected failed unknown : Nat) : Transition :=
  let accounting := { state.accounting with
    acknowledged := state.accounting.acknowledged + acknowledged
    rejected := state.accounting.rejected + rejected
    failed := state.accounting.failed + failed
    unknown := state.accounting.unknown + unknown }
  ⟨{ state with inFlight := none, accounting }, .settled⟩

/-- Settle or retry only the currently owned immutable batch. -/
def deliver (state : State) (batchId : Nat) (outcome : ExportOutcome)
    (maximumAttempts : Nat := defaultMaximumAttempts) : Transition :=
  match state.inFlight with
  | none => ⟨state, .noAction⟩
  | some batch =>
      if batch.id != batchId then ⟨state, .noAction⟩ else
      match outcome with
      | .success => settle state batch.records.size 0 0 0
      | .partialSuccess rejected =>
          let rejected := min rejected batch.records.size
          settle state (batch.records.size - rejected) rejected 0 0
      | .status code =>
          if code.retryable && batch.attempt < maximumAttempts then
            let retried := { batch with attempt := batch.attempt + 1 }
            ⟨{ state with inFlight := some retried }, .retry retried⟩
          else settle state 0 0 batch.records.size 0
      | .overallDeadlineExpired | .exception =>
          settle state 0 0 0 batch.records.size

def forceFlush (state : State) : Transition :=
  if state.phase == .accepting then
    ⟨state, .flush state.accounting.admitted⟩
  else ⟨state, .refused .notAccepting⟩

def flushComplete (state : State) (cutoff : Nat) : Bool :=
  cutoff ≤ state.cleared

def beginClose (state : State) : Transition :=
  if state.phase == .accepting then
    ⟨{ state with phase := .draining }, .closeStarted⟩
  else ⟨state, .noAction⟩

def finishClose (state : State) : Transition :=
  if state.phase == .draining && state.resident == 0 then
    ⟨{ state with phase := .closed }, .closeCompleted⟩
  else ⟨state, .noAction⟩

theorem initial_conserved : ({} : State).conserved := by rfl

theorem emit_resident_bounded (state : State) (source : Source) (event : Event)
    (capacity : Nat) (h : state.resident ≤ capacity) :
    (emit state source event capacity).state.resident ≤ capacity := by
  simp only [emit]
  split <;> simp_all [State.resident]
  split <;> simp_all
  split <;> simp_all
  omega

end OpenTelemetry.SDK.Logs.Batch
