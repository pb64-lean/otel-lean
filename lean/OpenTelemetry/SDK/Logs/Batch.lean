module

public import OpenTelemetry.Logs
meta import Std.Tactic

public section

/-!
# Bounded OpenTelemetry log-export ownership

This module is the effect-free synchronization kernel for the OpenTelemetry
logs SDK. Clocks, protobuf encoding, transports, threads, and channel teardown
remain in effectful adapters. The adapter gives the kernel an already-encoded
request body and interprets only the exact request, deadline, worker, and
channel capabilities returned here.

The model fixes the initial SDK contract:

* admission is nonblocking and drops the new record when the pending queue has
  2048 records; the independently owned worker batch may hold another 512;
* one worker owns at most one immutable, pre-encoded request of at most 512
  records;
* five attempts include the initial attempt and reuse one overall deadline;
* OTLP partial success clears the whole request and never retries;
* exhausted retries and nonretryable status clear as failed, while an overall
  deadline or exporter exception clears as outcome-unknown;
* force-flush tickets snapshot admitted records and complete only after that
  prefix has been attempted and cleared; and
* close first stops admission, then requires the queue, request, worker, and
  channel owners to settle before publishing the absorbing closed state.

Admission deliberately performs no OTLP field validation. Zero timestamps and
empty optional fields are valid OTLP inputs; an exporter is responsible for
rejecting malformed nonempty wire identifiers. Authorization is also absent:
credentials belong to the effectful transport owner, not to kernel state.
-/

namespace OpenTelemetry.SDK.Logs.Batch

abbrev LogEvent := OpenTelemetry.Logs.Event

def queueCapacity : Nat := 2048
def maximumBatchSize : Nat := 512
def maximumAttempts : Nat := 5
def retryBaseMilliseconds : Nat := 1000
def retryCapMilliseconds : Nat := 5000

/-- Compatibility names from the preliminary standalone kernel. -/
abbrev defaultQueueCapacity : Nat := queueCapacity
abbrev defaultMaximumBatchSize : Nat := maximumBatchSize
abbrev defaultMaximumAttempts : Nat := maximumAttempts

theorem batch_fits_queue : maximumBatchSize ≤ queueCapacity := by decide
theorem attempts_are_positive : 0 < maximumAttempts := by decide

/-! ## Exact request and resource identities -/

structure RecordId where
  private mk ::
  value : Nat
deriving BEq, DecidableEq, Repr

structure RequestId where
  private mk ::
  value : Nat
deriving BEq, DecidableEq, Repr

structure DeadlineId where
  private mk ::
  value : Nat
deriving BEq, DecidableEq, Repr

structure FlushGeneration where
  private mk ::
  value : Nat
deriving BEq, DecidableEq, Repr

structure WorkerOwner where
  private mk ::
  value : Nat
deriving BEq, DecidableEq, Repr

structure ChannelOwner where
  private mk ::
  value : Nat
deriving BEq, DecidableEq, Repr

structure Record where
  id : RecordId
  event : LogEvent
deriving BEq

/-- A nonempty batch whose size is bounded by the production exporter limit. -/
structure Batch where
  private mk ::
  records : List Record
  private cachedSize : Nat
  private sizeExact : cachedSize = records.length
  private nonempty : records ≠ []
  private bounded : records.length ≤ maximumBatchSize

namespace Batch

private def ofList? (records : List Record) : Option Batch :=
  if nonempty : records ≠ [] then
    if bounded : records.length ≤ maximumBatchSize then
      some (.mk records records.length rfl nonempty bounded)
    else none
  else none

def size (batch : Batch) : Nat := batch.cachedSize

@[simp] theorem size_eq_length (batch : Batch) :
    batch.size = batch.records.length := batch.sizeExact

theorem size_positive (batch : Batch) : 0 < batch.size := by
  simp only [size_eq_length, List.length_pos_iff]
  exact batch.nonempty

theorem size_bounded (batch : Batch) : batch.size ≤ maximumBatchSize := by
  simpa only [size_eq_length] using batch.bounded

private theorem records_of_ofList?
    (records : List Record) (batch : Batch)
    (created : ofList? records = some batch) :
    batch.records = records := by
  unfold ofList? at created
  split at created
  · split at created
    · injection created with equality
      cases equality
      rfl
    · simp_all
  · simp_all

end Batch

structure EncodedRequest where
  id : RequestId
  deadline : DeadlineId
  batch : Batch
  bytes : ByteArray

/-- An attempt number in `[1, maximumAttempts]`. -/
structure Attempt where
  private mk ::
  value : Nat
  private positive : 0 < value
  private bounded : value ≤ maximumAttempts
deriving BEq, DecidableEq, Repr

namespace Attempt

def initial : Attempt := .mk 1 (by decide) (by decide)

def retry? (attempt : Attempt) : Option Attempt :=
  if available : attempt.value < maximumAttempts then
    some (.mk (attempt.value + 1) (by omega) (by omega))
  else none

theorem is_positive (attempt : Attempt) : 0 < attempt.value := attempt.positive
theorem is_bounded (attempt : Attempt) : attempt.value ≤ maximumAttempts :=
  attempt.bounded

end Attempt

/-- Nominal retry schedule: 1000, 1500, 2250, 3375 ms for attempts 2--5. -/
def nominalDelayMilliseconds (nextAttempt : Nat) : Nat :=
  if nextAttempt ≤ 2 then retryBaseMilliseconds
  else if nextAttempt = 3 then 1500
  else if nextAttempt = 4 then 2250
  else if nextAttempt = 5 then 3375
  else retryCapMilliseconds

theorem nominal_delay_is_capped (nextAttempt : Nat) :
    nominalDelayMilliseconds nextAttempt ≤ retryCapMilliseconds := by
  unfold nominalDelayMilliseconds retryBaseMilliseconds retryCapMilliseconds
  split <;> try omega
  split <;> try omega
  split <;> try omega
  split <;> omega

/-- Runtime jitter must choose milliseconds in `[0.8 * nominal, 1.2 * nominal)`. -/
structure RetryDelay where
  private mk ::
  nominalMilliseconds : Nat
  lowerInclusiveMilliseconds : Nat
  upperExclusiveMilliseconds : Nat
  private nominalBound : nominalMilliseconds ≤ retryCapMilliseconds
  private lowerExact : lowerInclusiveMilliseconds = nominalMilliseconds * 8 / 10
  private upperExact : upperExclusiveMilliseconds = nominalMilliseconds * 12 / 10
deriving BEq, DecidableEq, Repr

namespace RetryDelay

def forAttempt (attempt : Attempt) : RetryDelay :=
  let nominal := nominalDelayMilliseconds attempt.value
  .mk nominal (nominal * 8 / 10) (nominal * 12 / 10)
    (nominal_delay_is_capped attempt.value) rfl rfl

theorem nominal_is_capped (delay : RetryDelay) :
    delay.nominalMilliseconds ≤ retryCapMilliseconds := delay.nominalBound

theorem is_jitter_window (delay : RetryDelay) :
    delay.lowerInclusiveMilliseconds = delay.nominalMilliseconds * 8 / 10 ∧
      delay.upperExclusiveMilliseconds = delay.nominalMilliseconds * 12 / 10 :=
  ⟨delay.lowerExact, delay.upperExact⟩

end RetryDelay

structure InFlight where
  request : EncodedRequest
  attempt : Attempt

namespace InFlight

def retry? (flight : InFlight) : Option InFlight := do
  let attempt ← flight.attempt.retry?
  pure { request := flight.request, attempt }

theorem retry_request_immutable
    (flight retried : InFlight) (retry : flight.retry? = some retried) :
    retried.request = flight.request := by
  unfold retry? at retry
  cases available : flight.attempt.retry? with
  | none => simp [available] at retry
  | some attempt =>
      simp [available] at retry
      subst retried
      rfl

theorem retry_bytes_unchanged
    (flight retried : InFlight) (retry : flight.retry? = some retried) :
    retried.request.bytes = flight.request.bytes := by
  rw [retry_request_immutable flight retried retry]

theorem retry_deadline_unchanged
    (flight retried : InFlight) (retry : flight.retry? = some retried) :
    retried.request.deadline = flight.request.deadline := by
  rw [retry_request_immutable flight retried retry]

theorem attempt_bounded (flight : InFlight) :
    flight.attempt.value ≤ maximumAttempts := flight.attempt.is_bounded

end InFlight

private def inFlightCount : Option InFlight → Nat
  | none => 0
  | some flight => flight.request.batch.size

/-- A FIFO with constant-time admission and proof-checked cached lengths. -/
private structure PendingQueue where
  front : List Record
  back : List Record
  frontSize : Nat
  backSize : Nat
  frontExact : front.length = frontSize
  backExact : back.length = backSize

namespace PendingQueue

private def empty : PendingQueue := ⟨[], [], 0, 0, rfl, rfl⟩

private def toList (queue : PendingQueue) : List Record :=
  queue.front ++ queue.back.reverse

private def size (queue : PendingQueue) : Nat := queue.frontSize + queue.backSize

private theorem length_toList (queue : PendingQueue) : queue.toList.length = queue.size := by
  simp [toList, size, queue.frontExact, queue.backExact]

private def enqueue (queue : PendingQueue) (record : Record) : PendingQueue :=
  ⟨queue.front, record :: queue.back, queue.frontSize, queue.backSize + 1,
    queue.frontExact, by simp [queue.backExact]⟩

private theorem toList_enqueue (queue : PendingQueue) (record : Record) :
    (queue.enqueue record).toList = queue.toList ++ [record] := by
  simp [enqueue, toList, List.append_assoc]

private def take (queue : PendingQueue) (count : Nat) : List Record :=
  if count ≤ queue.frontSize then
    queue.front.take count
  else
    queue.front ++ queue.back.reverse.take (count - queue.frontSize)

private theorem take_eq (queue : PendingQueue) (count : Nat) :
    queue.take count = queue.toList.take count := by
  unfold take toList
  split
  · rename_i inside
    exact (List.take_append_of_le_length (queue.frontExact ▸ inside)).symm
  · rename_i crosses
    have frontLength := queue.frontExact
    rw [List.take_append,
      List.take_of_length_le (l := queue.front) (by omega), queue.frontExact]

private def drop (queue : PendingQueue) (count : Nat) : PendingQueue :=
  if count ≤ queue.frontSize then
    ⟨queue.front.drop count, queue.back, queue.frontSize - count, queue.backSize,
      by simp [queue.frontExact], queue.backExact⟩
  else
    ⟨queue.back.reverse.drop (count - queue.frontSize), [],
      queue.backSize - (count - queue.frontSize), 0,
      by simp [queue.backExact], rfl⟩

private theorem toList_drop (queue : PendingQueue) (count : Nat) :
    (queue.drop count).toList = queue.toList.drop count := by
  unfold drop
  split
  · rename_i inside
    simpa only [toList] using
      (List.drop_append_of_le_length (queue.frontExact ▸ inside)).symm
  · rename_i crosses
    simp only [toList, List.reverse_nil, List.append_nil]
    have frontLength := queue.frontExact
    rw [List.drop_append, List.drop_eq_nil_of_le (as := queue.front) (by omega), List.nil_append,
      queue.frontExact]

private theorem size_drop (queue : PendingQueue) (count : Nat) :
    (queue.drop count).size = queue.size - count := by
  rw [← length_toList, toList_drop, List.length_drop, length_toList]

private theorem eq_empty_of_size_zero (queue : PendingQueue) (zero : queue.size = 0) :
    queue = empty := by
  rcases queue with ⟨front, back, frontSize, backSize, frontExact, backExact⟩
  simp only [size] at zero
  have frontZero : frontSize = 0 := by omega
  have backZero : backSize = 0 := by omega
  have frontNil : front = [] := List.length_eq_zero_iff.mp (by omega)
  have backNil : back = [] := List.length_eq_zero_iff.mp (by omega)
  subst front back
  subst frontSize backSize
  rfl

end PendingQueue

/-- Resident records are pending plus the exact request being attempted. -/
structure Buffer where
  private mk ::
  private queue : PendingQueue
  inFlight : Option InFlight
  private bounded : queue.size ≤ queueCapacity

namespace Buffer

def empty : Buffer := .mk .empty none (by decide)

/-- FIFO observation; admission and counters do not materialize this list. -/
def pending (buffer : Buffer) : List Record := buffer.queue.toList

def residentCount (buffer : Buffer) : Nat :=
  buffer.queue.size + inFlightCount buffer.inFlight

def pendingCount (buffer : Buffer) : Nat := buffer.queue.size

theorem pending_length (buffer : Buffer) :
    buffer.pending.length = buffer.pendingCount := buffer.queue.length_toList

private def batchRecords (buffer : Buffer) : List Record :=
  buffer.queue.take maximumBatchSize

private theorem batchRecords_eq (buffer : Buffer) :
    buffer.batchRecords = buffer.pending.take maximumBatchSize :=
  buffer.queue.take_eq maximumBatchSize

def inFlightSize (buffer : Buffer) : Nat := inFlightCount buffer.inFlight

theorem resident_bounded (buffer : Buffer) :
    buffer.residentCount ≤ queueCapacity + maximumBatchSize := by
  simp only [residentCount]
  cases present : buffer.inFlight with
  | none =>
      simp [inFlightCount]
      exact Nat.le_add_right_of_le buffer.bounded
  | some flight =>
      simp only [inFlightCount]
      have pendingBound := buffer.bounded
      have batchBound := flight.request.batch.size_bounded
      omega

theorem pending_bounded (buffer : Buffer) :
    buffer.pendingCount ≤ queueCapacity := buffer.bounded

private def enqueue (buffer : Buffer) (record : Record) : Option Buffer :=
  if capacity : buffer.pendingCount < queueCapacity then
    some (.mk (buffer.queue.enqueue record) buffer.inFlight (by
      have bounded := Nat.succ_le_of_lt capacity
      simp only [pendingCount, PendingQueue.size] at bounded
      simp only [PendingQueue.enqueue, PendingQueue.size]
      omega))
  else none

private def startFlight (buffer : Buffer) (flight : InFlight) : Buffer :=
  .mk (buffer.queue.drop maximumBatchSize) (some flight) (by
    rw [PendingQueue.size_drop]
    exact Nat.le_trans (Nat.sub_le ..) buffer.bounded)

private def replaceFlight (buffer : Buffer) (flight : InFlight) : Buffer :=
  .mk buffer.queue (some flight) buffer.bounded

private def clearFlight (buffer : Buffer) : Buffer :=
  .mk buffer.queue none buffer.bounded

private theorem enqueue_preserves_fifo
    (buffer next : Buffer) (record : Record)
    (enqueued : buffer.enqueue record = some next) :
    next.pending = buffer.pending ++ [record] := by
  unfold enqueue at enqueued
  split at enqueued
  · injection enqueued with equality
    subst next
    exact PendingQueue.toList_enqueue buffer.queue record
  · simp_all

private theorem start_flight_drops_exact_prefix (buffer : Buffer) (flight : InFlight) :
    (buffer.startFlight flight).pending = buffer.pending.drop maximumBatchSize :=
  PendingQueue.toList_drop buffer.queue maximumBatchSize

private theorem enqueue_preserves_inflight_and_adds_one
    (buffer next : Buffer) (record : Record)
    (enqueued : buffer.enqueue record = some next) :
    next.inFlight = buffer.inFlight ∧
      next.residentCount = buffer.residentCount + 1 := by
  unfold enqueue at enqueued
  split at enqueued
  · injection enqueued with equality
    subst next
    simp [residentCount, PendingQueue.enqueue, PendingQueue.size] <;> omega
  · simp_all

private theorem start_flight_preserves_resident
    (buffer : Buffer) (flight : InFlight)
    (idle : buffer.inFlight = none)
    (records : flight.request.batch.records =
      buffer.pending.take maximumBatchSize) :
    (buffer.startFlight flight).residentCount = buffer.residentCount := by
  simp only [startFlight, residentCount, inFlightCount, idle, records,
    Batch.size_eq_length, List.length_take, PendingQueue.size_drop]
  have length := buffer.pending_length
  simp only [pendingCount] at length
  omega

private theorem retry_flight_preserves_resident
    (buffer : Buffer) (flight retried : InFlight)
    (present : buffer.inFlight = some flight)
    (retry : flight.retry? = some retried) :
    (buffer.replaceFlight retried).residentCount = buffer.residentCount := by
  have immutable := InFlight.retry_request_immutable flight retried retry
  simp [replaceFlight, residentCount, inFlightCount, present, immutable]

private theorem clear_flight_exact
    (buffer : Buffer) (flight : InFlight)
    (present : buffer.inFlight = some flight) :
    (buffer.clearFlight).residentCount + flight.request.batch.size =
      buffer.residentCount := by
  simp [clearFlight, residentCount, inFlightCount, present]

private theorem enqueue_none_iff_full (buffer : Buffer) (record : Record) :
    buffer.enqueue record = none ↔ buffer.pendingCount = queueCapacity := by
  unfold enqueue
  split
  · rename_i available
    constructor
    · intro impossible
      contradiction
    · intro full
      omega
  · rename_i full
    constructor
    · intro _
      have bounded := buffer.pending_bounded
      omega
    · intro _
      rfl

end Buffer

/-! ## Lifecycle, accounting, status, and decisions -/

structure FlushTicket where
  private mk ::
  generation : FlushGeneration
  cutoff : Nat
deriving BEq, DecidableEq, Repr

structure Draining where
  cutoff : FlushTicket
  worker : Option WorkerOwner
  channel : Option ChannelOwner
deriving BEq, DecidableEq, Repr

inductive Lifecycle where
  | open (worker : WorkerOwner) (channel : ChannelOwner)
  | draining (state : Draining)
  | closed
deriving BEq, DecidableEq, Repr

inductive Phase where
  | open
  | draining
  | closed
deriving BEq, DecidableEq, Repr

namespace Lifecycle

def phase : Lifecycle → Phase
  | .open .. => .open
  | .draining .. => .draining
  | .closed => .closed

def worker? : Lifecycle → Option WorkerOwner
  | .open worker _ => some worker
  | .draining ownerState => ownerState.worker
  | .closed => none

def channel? : Lifecycle → Option ChannelOwner
  | .open _ channel => some channel
  | .draining ownerState => ownerState.channel
  | .closed => none

end Lifecycle

structure Accounting where
  acknowledged : Nat := 0
  rejected : Nat := 0
  failed : Nat := 0
  unknown : Nat := 0
  dropped : Nat := 0
deriving BEq, DecidableEq, Repr

namespace Accounting

def cleared (accounting : Accounting) : Nat :=
  accounting.acknowledged + accounting.rejected +
    accounting.failed + accounting.unknown

def Monotone (before after : Accounting) : Prop :=
  before.acknowledged ≤ after.acknowledged ∧
    before.rejected ≤ after.rejected ∧
    before.failed ≤ after.failed ∧
    before.unknown ≤ after.unknown ∧
    before.dropped ≤ after.dropped

end Accounting

inductive StatusCode where
  | ok
  | cancelled
  | unknown
  | invalidArgument
  | deadlineExceeded
  | notFound
  | alreadyExists
  | permissionDenied
  | resourceExhausted
  /-- The server supplied a typed RetryInfo detail for RESOURCE_EXHAUSTED. -/
  | resourceExhaustedWithRetryInfo
  | failedPrecondition
  | aborted
  | outOfRange
  | unimplemented
  | internal
  | unavailable
  | dataLoss
  | unauthenticated
deriving BEq, DecidableEq, Repr

def StatusCode.retryable : StatusCode → Bool
  | .cancelled
  | .deadlineExceeded
  | .resourceExhaustedWithRetryInfo
  | .aborted
  | .outOfRange
  | .unavailable
  | .dataLoss => true
  | _ => false

inductive ExportOutcome where
  | success
  | partialSuccess (rejected : Nat)
  | status (code : StatusCode)
  | overallDeadlineExpired
  | exception
deriving BEq, DecidableEq, Repr

inductive Settlement where
  | acknowledged (count : Nat)
  | partiallyAcknowledged (acknowledged rejected : Nat)
  | failed (count : Nat)
  | unknown (count : Nat)
deriving BEq, DecidableEq, Repr

/-- Dispatch intentionally has no `Repr`; encoded request bodies are not logs. -/
structure Dispatch where
  requestId : RequestId
  deadline : DeadlineId
  attempt : Nat
  recordCount : Nat
  bytes : ByteArray
  retryDelay : Option RetryDelay
deriving BEq, DecidableEq

private def InFlight.dispatch
    (flight : InFlight) (retryDelay : Option RetryDelay := none) : Dispatch := {
  requestId := flight.request.id
  deadline := flight.request.deadline
  attempt := flight.attempt.value
  recordCount := flight.request.batch.size
  bytes := flight.request.bytes
  retryDelay
}

inductive RejectReason where
  | notAccepting
  | requestBusy
  | queueEmpty
  | workerSettled
  | staleRequest
  | ownerBusy
  | wrongOwner
  | notDraining
  | cleanupPending
  | invalidState
  | recursiveDiagnostic
deriving BEq, DecidableEq, Repr

inductive Decision where
  | none
  | accepted (recordId : RecordId)
  | dropped
  | send (dispatch : Dispatch)
  | retry (dispatch : Dispatch)
  | settled (settlement : Settlement)
  | flush (ticket : FlushTicket)
  | closeClaimed (ticket : FlushTicket)
  | closeJoined (ticket : FlushTicket)
  | closeCompleted
  | workerReleased
  | channelReleased
  | rejected (reason : RejectReason)

structure State where
  private mk ::
  lifecycle : Lifecycle
  private buffer : Buffer
  nextRequest : Nat
  nextFlushGeneration : Nat
  accounting : Accounting

namespace State

def initial : State :=
  .mk (.open (.mk 0) (.mk 0)) .empty 0 0 {}

def phase (state : State) : Phase := state.lifecycle.phase
def pendingCount (state : State) : Nat := state.buffer.pendingCount
def residentCount (state : State) : Nat := state.buffer.residentCount
def inFlightSize (state : State) : Nat := state.buffer.inFlightSize
def inFlight? (state : State) : Option InFlight := state.buffer.inFlight
def worker? (state : State) : Option WorkerOwner := state.lifecycle.worker?
def channel? (state : State) : Option ChannelOwner := state.lifecycle.channel?

/--
Authoritative FIFO prefix the runtime snapshots under its state mutex and
encodes outside it. The worker revalidates its request generation and prefix
size before applying `startBatch` with those exact request bytes.
-/
def pendingBatch (state : State) : List LogEvent :=
  state.buffer.batchRecords.map (·.event)

theorem pending_batch_bounded (state : State) :
    state.pendingBatch.length ≤ maximumBatchSize := by
  simp [pendingBatch, Buffer.batchRecords_eq, List.length_take, Nat.min_le_left]

def clearedCount (state : State) : Nat := state.accounting.cleared

/-- Total records admitted into the bounded owner, including settled records. -/
def admittedCount (state : State) : Nat :=
  state.clearedCount + state.residentCount

/-- Records removed from the pending queue for at least one attempt. -/
def drainedCount (state : State) : Nat :=
  state.clearedCount + state.inFlightSize

def offeredCount (state : State) : Nat :=
  state.admittedCount + state.accounting.dropped

theorem resident_bounded (state : State) :
    state.residentCount ≤ queueCapacity + maximumBatchSize :=
  state.buffer.resident_bounded

theorem pending_bounded (state : State) :
    state.pendingCount ≤ queueCapacity := state.buffer.pending_bounded

theorem admitted_conservation (state : State) :
    state.admittedCount = state.clearedCount + state.residentCount := by rfl

theorem drained_conservation (state : State) :
    state.drainedCount = state.clearedCount + state.inFlightSize := by rfl

theorem admitted_is_drained_plus_pending (state : State) :
    state.admittedCount = state.drainedCount + state.pendingCount := by
  simp only [admittedCount, drainedCount, clearedCount, residentCount,
    inFlightSize,
    pendingCount, Buffer.residentCount, Buffer.inFlightSize,
    Buffer.pendingCount]
  omega

theorem offered_conservation (state : State) :
    state.offeredCount = state.admittedCount + state.accounting.dropped := by rfl

theorem inflight_batch_bounded
    (state : State) (flight : InFlight)
    (_present : state.inFlight? = some flight) :
    flight.request.batch.size ≤ maximumBatchSize := by
  exact flight.request.batch.size_bounded

theorem closed_has_no_live_ownership
    (state : State) (closed : state.phase = .closed) :
    state.worker? = none ∧ state.channel? = none := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;> simp_all [phase, worker?, channel?, Lifecycle.phase,
    Lifecycle.worker?, Lifecycle.channel?]

end State

/-!
`RenderableState` has only enums, counters, and ownership booleans.  In
particular its type contains neither text nor bytes, so neither context values,
encoded protobufs, nor authorization material can enter diagnostics.
-/
structure RenderableRequest where
  id : Nat
  attempt : Nat
  recordCount : Nat
deriving BEq, DecidableEq, Repr

structure RenderableState where
  phase : Phase
  pending : Nat
  resident : Nat
  admitted : Nat
  drained : Nat
  acknowledged : Nat
  rejected : Nat
  failed : Nat
  unknown : Nat
  dropped : Nat
  inFlight : Option RenderableRequest
  workerOwned : Bool
  channelOwned : Bool
deriving BEq, DecidableEq, Repr

def State.renderable (state : State) : RenderableState := {
  phase := state.phase
  pending := state.pendingCount
  resident := state.residentCount
  admitted := state.admittedCount
  drained := state.drainedCount
  acknowledged := state.accounting.acknowledged
  rejected := state.accounting.rejected
  failed := state.accounting.failed
  unknown := state.accounting.unknown
  dropped := state.accounting.dropped
  inFlight := state.inFlight?.map fun flight => {
    id := flight.request.id.value
    attempt := flight.attempt.value
    recordCount := flight.request.batch.size
  }
  workerOwned := state.worker?.isSome
  channelOwned := state.channel?.isSome
}

inductive EmissionSource where
  | application
  | exporterDiagnostic
deriving BEq, DecidableEq, Repr

inductive Event where
  | emit (source : EmissionSource) (event : LogEvent)
  | startBatch (encodedRequest : ByteArray)
  | delivery (requestId : RequestId) (outcome : ExportOutcome)
  | forceFlush
  | beginClose
  | workerStopped (owner : WorkerOwner)
  | channelClosed (owner : ChannelOwner)
  | finishClose

structure Transition where
  state : State
  decision : Decision

private def unchanged (state : State) (decision : Decision := .none) : Transition :=
  { state, decision }

private def withBuffer (state : State) (buffer : Buffer) : State :=
  .mk state.lifecycle buffer state.nextRequest state.nextFlushGeneration
    state.accounting

private def withLifecycle (state : State) (lifecycle : Lifecycle) : State :=
  .mk lifecycle state.buffer state.nextRequest state.nextFlushGeneration
    state.accounting

private def emit
    (state : State) (source : EmissionSource)
    (event : LogEvent) : Transition :=
  match source with
  | .exporterDiagnostic => unchanged state (.rejected .recursiveDiagnostic)
  | .application =>
      match state.lifecycle with
      | .open .. =>
          let recordId := RecordId.mk state.admittedCount
          let record : Record := { id := recordId, event }
          match state.buffer.enqueue record with
          | some buffer =>
              { state := withBuffer state buffer, decision := .accepted recordId }
          | none =>
              let accounting := {
                state.accounting with dropped := state.accounting.dropped + 1
              }
              { state := .mk state.lifecycle state.buffer state.nextRequest
                  state.nextFlushGeneration accounting
                decision := .dropped }
      | .draining .. | .closed => unchanged state (.rejected .notAccepting)

private theorem emit_admitted_is_monotone
    (state : State) (source : EmissionSource) (event : LogEvent) :
    state.admittedCount ≤ (emit state source event).state.admittedCount := by
  cases source with
  | exporterDiagnostic => exact Nat.le_refl _
  | application =>
      cases lifecycleEq : state.lifecycle with
      | draining draining => simp [emit, lifecycleEq, unchanged]
      | closed => simp [emit, lifecycleEq, unchanged]
      | «open» worker channel =>
          simp only [emit, lifecycleEq]
          let record : Record := {
            id := .mk state.admittedCount
            event
          }
          change state.admittedCount ≤
            (match state.buffer.enqueue record with
              | some buffer =>
                  ({ state := withBuffer state buffer
                     decision := .accepted record.id } : Transition)
              | none =>
                  ({ state := .mk (.open worker channel) state.buffer
                       state.nextRequest state.nextFlushGeneration
                       { state.accounting with
                         dropped := state.accounting.dropped + 1 }
                     decision := .dropped } : Transition)).state.admittedCount
          cases enqueued : state.buffer.enqueue record with
          | none =>
              simp [State.admittedCount, State.clearedCount,
                State.residentCount, Accounting.cleared]
          | some next =>
              have growth := Buffer.enqueue_preserves_inflight_and_adds_one
                state.buffer next record enqueued
              simp only [withBuffer, State.admittedCount,
                State.clearedCount, State.residentCount]
              omega

private def startBatch (state : State) (bytes : ByteArray) : Transition :=
  if state.worker?.isNone then
    unchanged state (.rejected .workerSettled)
  else match state.buffer.inFlight with
    | some _ => unchanged state (.rejected .requestBusy)
    | none =>
        if state.pendingCount == 0 then
          unchanged state (.rejected .queueEmpty)
        else
          let records := state.buffer.batchRecords
          match Batch.ofList? records with
          | none => unchanged state (.rejected .invalidState)
          | some batch =>
              let request : EncodedRequest := {
                id := .mk state.nextRequest
                deadline := .mk state.nextRequest
                batch
                bytes
              }
              let flight : InFlight := { request, attempt := .initial }
              let buffer := state.buffer.startFlight flight
              { state := .mk state.lifecycle buffer (state.nextRequest + 1)
                  state.nextFlushGeneration state.accounting
                decision := .send flight.dispatch }

private def settledAccounting
    (accounting : Accounting) (size : Nat) (outcome : ExportOutcome) :
    Accounting × Settlement :=
  match outcome with
  | .success | .status .ok =>
      ({ accounting with acknowledged := accounting.acknowledged + size },
        .acknowledged size)
  | .partialSuccess reportedRejected =>
      let rejected := min reportedRejected size
      let acknowledged := size - rejected
      ({ accounting with
          acknowledged := accounting.acknowledged + acknowledged
          rejected := accounting.rejected + rejected },
        .partiallyAcknowledged acknowledged rejected)
  | .status _ =>
      ({ accounting with failed := accounting.failed + size }, .failed size)
  | .overallDeadlineExpired | .exception =>
      ({ accounting with unknown := accounting.unknown + size }, .unknown size)

private theorem settlement_clears_exact_batch
    (accounting : Accounting) (size : Nat) (outcome : ExportOutcome) :
    (settledAccounting accounting size outcome).1.cleared =
      accounting.cleared + size := by
  cases outcome with
  | success | overallDeadlineExpired | exception =>
      simp [settledAccounting, Accounting.cleared]
      omega
  | partialSuccess reported =>
      have bounded : min reported size ≤ size := Nat.min_le_right _ _
      simp [settledAccounting, Accounting.cleared]
      omega
  | status code =>
      cases code <;> simp [settledAccounting, Accounting.cleared] <;> omega

private theorem settlement_counters_are_monotone
    (accounting : Accounting) (size : Nat) (outcome : ExportOutcome) :
    accounting.Monotone (settledAccounting accounting size outcome).1 := by
  cases outcome with
  | success | overallDeadlineExpired | exception =>
      simp [settledAccounting, Accounting.Monotone]
  | partialSuccess reported =>
      simp [settledAccounting, Accounting.Monotone]
  | status code =>
      cases code <;> simp [settledAccounting, Accounting.Monotone]

private theorem partial_success_accounts_for_exact_batch
    (accounting : Accounting) (size reported : Nat) :
    (settledAccounting accounting size (.partialSuccess reported)).2 =
      .partiallyAcknowledged (size - min reported size) (min reported size) ∧
    (size - min reported size) + min reported size = size := by
  constructor
  · rfl
  · have bounded : min reported size ≤ size := Nat.min_le_right _ _
    omega

private def clearFlight
    (state : State) (flight : InFlight) (outcome : ExportOutcome) : Transition :=
  let buffer := state.buffer.clearFlight
  let (accounting, settlement) :=
    settledAccounting state.accounting flight.request.batch.size outcome
  { state := .mk state.lifecycle buffer state.nextRequest
      state.nextFlushGeneration accounting
    decision := .settled settlement }

private def delivery
    (state : State) (requestId : RequestId) (outcome : ExportOutcome) :
    Transition :=
  match state.buffer.inFlight with
  | none => unchanged state (.rejected .staleRequest)
  | some flight =>
      if flight.request.id != requestId then
        unchanged state (.rejected .staleRequest)
      else match outcome with
        | .status code =>
            if code == .ok then
              clearFlight state flight outcome
            else if code.retryable then
              match flight.retry? with
              | some retried =>
                  let buffer := state.buffer.replaceFlight retried
                  { state := withBuffer state buffer
                    decision := .retry <|
                      retried.dispatch (some (.forAttempt retried.attempt)) }
              | none => clearFlight state flight outcome
            else
              clearFlight state flight outcome
        | .success | .partialSuccess _
        | .overallDeadlineExpired | .exception =>
            clearFlight state flight outcome

private theorem clear_flight_preserves_admitted
    (state : State) (flight : InFlight) (outcome : ExportOutcome)
    (present : state.buffer.inFlight = some flight) :
    (clearFlight state flight outcome).state.admittedCount =
      state.admittedCount := by
  have cleared := settlement_clears_exact_batch state.accounting
    flight.request.batch.size outcome
  have resident := Buffer.clear_flight_exact state.buffer flight present
  simp only [clearFlight, State.admittedCount, State.clearedCount,
    State.residentCount]
  omega

private theorem start_batch_preserves_admitted
    (state : State) (bytes : ByteArray) :
    (startBatch state bytes).state.admittedCount = state.admittedCount := by
  unfold startBatch
  repeat' split
  all_goals simp_all [unchanged]
  all_goals
    cases created : Batch.ofList?
        state.buffer.batchRecords with
    | none => rfl
    | some batch =>
        have batchRecords := Batch.records_of_ofList? _ batch created
        simp only [State.admittedCount, State.clearedCount,
          State.residentCount, Buffer.startFlight, Buffer.residentCount,
          inFlightCount, Batch.size_eq_length, batchRecords,
          Buffer.batchRecords_eq, List.length_take, PendingQueue.size_drop]
        have length := state.buffer.pending_length
        simp only [Buffer.pendingCount] at length
        simp_all
        omega

private theorem delivery_preserves_admitted
    (state : State) (requestId : RequestId) (outcome : ExportOutcome) :
    (delivery state requestId outcome).state.admittedCount =
      state.admittedCount := by
  unfold delivery
  cases present : state.buffer.inFlight with
  | none => rfl
  | some flight =>
      by_cases stale : (flight.request.id != requestId) = true
      · simp [stale, unchanged]
      · simp only [stale, Bool.false_eq_true, ↓reduceIte]
        cases outcome with
        | success =>
            exact clear_flight_preserves_admitted state flight .success present
        | partialSuccess rejected =>
            exact clear_flight_preserves_admitted state flight
              (.partialSuccess rejected) present
        | overallDeadlineExpired =>
            exact clear_flight_preserves_admitted state flight
              .overallDeadlineExpired present
        | exception =>
            exact clear_flight_preserves_admitted state flight .exception present
        | status code =>
            by_cases ok : (code == .ok) = true
            · simp only [ok, ↓reduceIte]
              exact clear_flight_preserves_admitted state flight
                (.status code) present
            · simp only [ok, Bool.false_eq_true, ↓reduceIte]
              by_cases retryable : code.retryable = true
              · simp only [retryable, ↓reduceIte]
                cases retry : flight.retry? with
                | none =>
                    exact clear_flight_preserves_admitted state flight
                      (.status code) present
                | some retried =>
                    have resident := Buffer.retry_flight_preserves_resident
                      state.buffer flight retried present retry
                    simp only [withBuffer, State.admittedCount,
                      State.clearedCount, State.residentCount]
                    omega
              · simp only [retryable, Bool.false_eq_true, ↓reduceIte]
                exact clear_flight_preserves_admitted state flight
                  (.status code) present

private def freshFlushTicket (state : State) : FlushTicket :=
  .mk (.mk state.nextFlushGeneration) state.admittedCount

private def forceFlush (state : State) : Transition :=
  match state.lifecycle with
  | .draining .. | .closed => unchanged state (.rejected .notAccepting)
  | .open .. =>
      let ticket := freshFlushTicket state
      { state := .mk state.lifecycle state.buffer state.nextRequest
          (state.nextFlushGeneration + 1) state.accounting
        decision := .flush ticket }

private def beginClose (state : State) : Transition :=
  match state.lifecycle with
  | .open worker channel =>
      let ticket := freshFlushTicket state
      { state := .mk (.draining {
            cutoff := ticket
            worker := some worker
            channel := some channel
          })
          state.buffer state.nextRequest (state.nextFlushGeneration + 1)
          state.accounting
        decision := .closeClaimed ticket }
  | .draining draining => unchanged state (.closeJoined draining.cutoff)
  | .closed => unchanged state .closeCompleted

private def workerStopped (state : State) (owner : WorkerOwner) : Transition :=
  match state.lifecycle with
  | .draining draining =>
      if state.residentCount != 0 then
        unchanged state (.rejected .ownerBusy)
      else match draining.worker with
        | none => unchanged state .workerReleased
        | some actual =>
            if actual != owner then unchanged state (.rejected .wrongOwner)
            else
              let lifecycle := Lifecycle.draining { draining with worker := none }
              { state := withLifecycle state lifecycle
                decision := .workerReleased }
  | .open .. | .closed => unchanged state (.rejected .notDraining)

private def channelClosed (state : State) (owner : ChannelOwner) : Transition :=
  match state.lifecycle with
  | .draining draining =>
      if state.residentCount != 0 || draining.worker.isSome then
        unchanged state (.rejected .ownerBusy)
      else match draining.channel with
        | none => unchanged state .channelReleased
        | some actual =>
            if actual != owner then unchanged state (.rejected .wrongOwner)
            else
              let lifecycle := Lifecycle.draining { draining with channel := none }
              { state := withLifecycle state lifecycle
                decision := .channelReleased }
  | .open .. | .closed => unchanged state (.rejected .notDraining)

private def finishClose (state : State) : Transition :=
  match state.lifecycle with
  | .closed => unchanged state .closeCompleted
  | .open .. => unchanged state (.rejected .notDraining)
  | .draining draining =>
      if state.residentCount == 0 && draining.worker.isNone &&
          draining.channel.isNone then
        { state := .mk .closed .empty state.nextRequest
            state.nextFlushGeneration state.accounting
          decision := .closeCompleted }
      else unchanged state (.rejected .cleanupPending)

private theorem force_flush_preserves_admitted (state : State) :
    (forceFlush state).state.admittedCount = state.admittedCount := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;> rfl

private theorem begin_close_preserves_admitted (state : State) :
    (beginClose state).state.admittedCount = state.admittedCount := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;> rfl

private theorem worker_stopped_preserves_admitted
    (state : State) (owner : WorkerOwner) :
    (workerStopped state owner).state.admittedCount = state.admittedCount := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;> simp only [workerStopped]
  all_goals repeat' split
  all_goals rfl

private theorem channel_closed_preserves_admitted
    (state : State) (owner : ChannelOwner) :
    (channelClosed state owner).state.admittedCount = state.admittedCount := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;> simp only [channelClosed]
  all_goals repeat' split
  all_goals rfl

private theorem finish_close_preserves_admitted (state : State) :
    (finishClose state).state.admittedCount = state.admittedCount := by
  unfold finishClose
  repeat' split
  all_goals simp_all [unchanged, State.admittedCount, State.clearedCount,
    State.residentCount, Buffer.empty, Buffer.residentCount,
    inFlightCount, PendingQueue.empty, PendingQueue.size]

def step (state : State) : Event → Transition
  | .emit source event => emit state source event
  | .startBatch encoded => startBatch state encoded
  | .delivery requestId outcome => delivery state requestId outcome
  | .forceFlush => forceFlush state
  | .beginClose => beginClose state
  | .workerStopped owner => workerStopped state owner
  | .channelClosed owner => channelClosed state owner
  | .finishClose => finishClose state

def flushComplete (state : State) (ticket : FlushTicket) : Bool :=
  ticket.generation.value < state.nextFlushGeneration &&
    ticket.cutoff ≤ state.clearedCount

theorem flush_complete_requires_cleared_cutoff
    (state : State) (ticket : FlushTicket)
    (complete : flushComplete state ticket = true) :
    ticket.cutoff ≤ state.clearedCount := by
  simp only [flushComplete, Bool.and_eq_true, decide_eq_true_eq] at complete
  exact complete.2

theorem retryable_status_set_is_exact :
    StatusCode.retryable .cancelled = true ∧
    StatusCode.retryable .deadlineExceeded = true ∧
    StatusCode.retryable .resourceExhausted = false ∧
    StatusCode.retryable .resourceExhaustedWithRetryInfo = true ∧
    StatusCode.retryable .aborted = true ∧
    StatusCode.retryable .outOfRange = true ∧
    StatusCode.retryable .unavailable = true ∧
    StatusCode.retryable .dataLoss = true := by decide

theorem retryable_status_iff (code : StatusCode) :
    code.retryable = true ↔
      code = .cancelled ∨ code = .deadlineExceeded ∨
      code = .resourceExhaustedWithRetryInfo ∨ code = .aborted ∨
      code = .outOfRange ∨ code = .unavailable ∨ code = .dataLoss := by
  cases code <;> simp [StatusCode.retryable]

theorem force_flush_snapshots_admitted
    (state next : State) (ticket : FlushTicket)
    (issued : step state .forceFlush =
      { state := next, decision := .flush ticket }) :
    ticket.cutoff = state.admittedCount := by
  change forceFlush state = { state := next, decision := .flush ticket } at issued
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle with
  | «open» worker channel =>
      injection issued with _ ticketEquality
      cases ticketEquality
      rfl
  | draining draining =>
      simp [forceFlush, unchanged] at issued
  | closed =>
      simp [forceFlush, unchanged] at issued
  all_goals cases issued.2
  all_goals rfl

theorem partial_success_never_retries
    (state : State) (requestId : RequestId) (rejected : Nat) (dispatch : Dispatch) :
    (step state (.delivery requestId (.partialSuccess rejected))).decision ≠
      .retry dispatch := by
  change (delivery state requestId (.partialSuccess rejected)).decision ≠
    .retry dispatch
  cases present : state.buffer.inFlight with
  | none => simp [delivery, present, unchanged]
  | some flight =>
      simp only [delivery, present]
      split
      · simp [unchanged]
      · unfold clearFlight
        split <;> simp

theorem begin_close_stops_admission
    (state : State) (ticket : FlushTicket)
    (claimed : (step state .beginClose).decision = .closeClaimed ticket) :
    (step state .beginClose).state.phase = .draining ∧
      ∀ event,
        (step (step state .beginClose).state
          (.emit .application event)).decision =
          .rejected .notAccepting := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;>
    simp_all [step, beginClose, State.phase, Lifecycle.phase, emit, unchanged]

theorem begin_close_stops_force_flush
    (state : State) (ticket : FlushTicket)
    (claimed : (step state .beginClose).decision = .closeClaimed ticket) :
    (step (step state .beginClose).state .forceFlush).decision =
      .rejected .notAccepting := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;>
    simp_all [step, beginClose, forceFlush, unchanged]

theorem exporter_diagnostic_is_never_enqueued
    (state : State) (event : LogEvent) :
    step state (.emit .exporterDiagnostic event) =
      { state, decision := .rejected .recursiveDiagnostic } := by rfl

theorem step_accounting_is_monotone (state : State) (event : Event) :
    state.accounting.Monotone (step state event).state.accounting := by
  cases event <;> simp only [step]
  all_goals simp only [emit, startBatch, delivery, forceFlush, beginClose,
    workerStopped, channelClosed, finishClose, clearFlight,
    Buffer.startFlight, Buffer.replaceFlight, Buffer.clearFlight]
  all_goals repeat' split
  all_goals first
    | exact settlement_counters_are_monotone _ _ _
    | simp_all [unchanged, withBuffer, withLifecycle, Accounting.Monotone]

theorem step_allocators_are_monotone (state : State) (event : Event) :
    state.nextRequest ≤ (step state event).state.nextRequest ∧
      state.nextFlushGeneration ≤
        (step state event).state.nextFlushGeneration := by
  cases event <;> simp only [step]
  all_goals simp only [emit, startBatch, delivery, forceFlush, beginClose,
    workerStopped, channelClosed, finishClose, clearFlight]
  all_goals repeat' split
  all_goals simp_all [unchanged, withBuffer, withLifecycle]

theorem step_admitted_is_monotone (state : State) (event : Event) :
    state.admittedCount ≤ (step state event).state.admittedCount := by
  cases event with
  | emit source logEvent =>
      simpa only [step] using emit_admitted_is_monotone state source logEvent
  | startBatch bytes =>
      simpa only [step, start_batch_preserves_admitted] using
        Nat.le_refl state.admittedCount
  | delivery requestId outcome =>
      simpa only [step, delivery_preserves_admitted] using
        Nat.le_refl state.admittedCount
  | forceFlush =>
      simpa only [step, force_flush_preserves_admitted] using
        Nat.le_refl state.admittedCount
  | beginClose =>
      simpa only [step, begin_close_preserves_admitted] using
        Nat.le_refl state.admittedCount
  | workerStopped owner =>
      simpa only [step, worker_stopped_preserves_admitted] using
        Nat.le_refl state.admittedCount
  | channelClosed owner =>
      simpa only [step, channel_closed_preserves_admitted] using
        Nat.le_refl state.admittedCount
  | finishClose =>
      simpa only [step, finish_close_preserves_admitted] using
        Nat.le_refl state.admittedCount

theorem step_offered_is_monotone (state : State) (event : Event) :
    state.offeredCount ≤ (step state event).state.offeredCount := by
  have admitted := step_admitted_is_monotone state event
  have accounting := step_accounting_is_monotone state event
  unfold State.offeredCount
  exact Nat.add_le_add admitted accounting.2.2.2.2

theorem closed_absorbs_admission_and_close
    (state : State) (closed : state.phase = .closed) (event : LogEvent) :
    step state (.emit .application event) =
        { state, decision := .rejected .notAccepting } ∧
      step state .beginClose = { state, decision := .closeCompleted } := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;>
    simp_all [State.phase, Lifecycle.phase, step, emit, beginClose, unchanged]

/--
The clean terminal state produced by `finishClose` is absorbing for every
event.  The resident premise intentionally rules out an internally malformed
`closed` value that still carries pending or in-flight ownership.
-/
theorem clean_closed_absorbs_every_step
    (state : State) (closed : state.phase = .closed)
    (clean : state.residentCount = 0) (event : Event) :
    (step state event).state = state := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;> simp_all [State.phase, Lifecycle.phase]
  rcases buffer with ⟨queue, inFlight, bounded⟩
  simp only [State.residentCount, Buffer.residentCount] at clean
  cases inFlight with
  | some flight =>
      simp only [inFlightCount] at clean
      have positive := flight.request.batch.size_positive
      omega
  | none =>
      simp only [inFlightCount, Nat.add_zero] at clean
      have queueEmpty := PendingQueue.eq_empty_of_size_zero queue clean
      subst queue
      cases event with
      | emit source logEvent => cases source <;> rfl
      | startBatch bytes => rfl
      | delivery requestId outcome => rfl
      | forceFlush => rfl
      | beginClose => rfl
      | workerStopped owner => rfl
      | channelClosed owner => rfl
      | finishClose => rfl

theorem repeated_close_joins_same_cutoff
    (state : State) (draining : state.phase = .draining) :
    ∃ ticket, (step state .beginClose).decision = .closeJoined ticket := by
  rcases state with ⟨lifecycle, buffer, nextRequest, nextFlush, accounting⟩
  cases lifecycle <;>
    simp_all [State.phase, Lifecycle.phase, step, beginClose, unchanged]

theorem finish_close_is_clean
    (state closed : State)
    (sourceDraining : state.phase = .draining)
    (finished : step state .finishClose =
      { state := closed, decision := .closeCompleted }) :
    closed.phase = .closed ∧ closed.residentCount = 0 ∧
      closed.worker? = none ∧ closed.channel? = none := by
  change finishClose state =
    { state := closed, decision := .closeCompleted } at finished
  unfold finishClose at finished
  split at finished
  · simp_all [State.phase, Lifecycle.phase]
  · simp_all [State.phase, Lifecycle.phase]
  · split at finished
    · injection finished with stateEquality
      subst closed
      simp [State.phase, State.residentCount, State.worker?, State.channel?,
        Buffer.empty, Buffer.residentCount, inFlightCount, Lifecycle.phase,
        Lifecycle.worker?, Lifecycle.channel?, PendingQueue.empty, PendingQueue.size]
    · simp [unchanged] at finished

end OpenTelemetry.SDK.Logs.Batch
