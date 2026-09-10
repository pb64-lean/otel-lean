module

public import OpenTelemetry.Internal.CancellationToken
public import OpenTelemetry.SDK.Logs.Batch
public import Std.Async.Timer
public import Std.Sync.Mutex

public section

/-!
# Transport-neutral batched log processor

This adapter is the only effectful owner around `Batch.State`. Application
emission performs one bounded mutex transition and never waits for encoding or
the network. The worker snapshots the authoritative pending prefix, encodes it
outside the mutex, rechecks that the prefix is unchanged, and then transfers
exactly those records to one immutable dispatch retained through every retry.

Encoding and transport are injected. `Backend.send` receives the exact
immutable bytes and the remaining duration of one ten-second, monotonic,
batch-wide deadline. Its implementation must bound all work by that duration.

Shutdown is fail closed. The first closer stops admission and joins the exact
worker. Unexpected worker or scheduler failure moves the model to draining,
settles every owned record as outcome-unknown, and releases the worker owner.
The backend close boundary is invoked exactly once. A non-clean lower result
stays retained in this runtime, and every later close joins the same fixed
result.
-/

namespace OpenTelemetry.SDK.Logs.BatchProcessor

open OpenTelemetry.SDK.Logs.Batch

abbrev LogEvent := OpenTelemetry.Logs.Event

def exportDeadlineMilliseconds : Nat := 10_000
def workerWakeMilliseconds : Nat := 1_000
def defaultFlushTimeoutMilliseconds : Nat := 30_000

theorem export_deadline_is_ten_seconds :
    exportDeadlineMilliseconds = 10 * 1_000 := by decide

theorem worker_wake_is_one_second :
    workerWakeMilliseconds = 1_000 := by decide

/-! ## Effect boundaries -/

/-- Convert one exact batch into the immutable transport request bytes. -/
structure Encoder where
  encode : List LogEvent → Except Unit ByteArray

/--
The exact transport capability. `close` is consumed logically on its first
invocation even when it raises or returns an error. The runtime never invokes
the backend again after a non-clean result; any still-running lower close or
unpublished lower driver custody remains enclosed by this exact capability.
-/
structure Backend where
  send : ByteArray → Nat → IO ExportOutcome
  close : IO (Except Unit Unit)

/-- Clock, delay, jitter, and deterministic allocation-failure seams. -/
structure Scheduler where
  monotonicMilliseconds : IO Nat
  sleepMilliseconds : Nat → IO Unit
  /-- `true` means the timer expired; `false` means the sticky wake won. -/
  waitForWake : Std.CancellationToken → Nat → IO Bool
  chooseRetryDelay : RetryDelay → IO Nat
  /-- Failure seam after the backend owner exists but before runtime allocation. -/
  beforeRuntimeAllocation : IO Unit := pure ()
  beforeWorkerTask : IO Unit := pure ()
  beforeCloseTask : IO Unit := pure ()
  /-- Publication failure must never make the caller duplicate a spawned close. -/
  beforeCloseTaskPublication : IO Unit := pure ()

namespace Scheduler

private def randomSeed : IO Nat := do
  let bytes ← IO.getRandomBytes 8
  pure <| bytes.toList.foldl
    (fun value byte => value * 256 + byte.toNat) 0

private def randomDelay (window : RetryDelay) : IO Nat := do
  let lower := window.lowerInclusiveMilliseconds
  let width := window.upperExclusiveMilliseconds - lower
  if width == 0 then
    pure lower
  else
    try
      pure (lower + ((← randomSeed) % width))
    catch _ =>
      -- Entropy failure must not strand an owned batch. The lower edge is in
      -- the specified jitter interval and preserves the bounded retry plan.
      pure lower

private def productionWaitForWake
    (wake : Std.CancellationToken) (milliseconds : Nat) : IO Bool := do
  let sleeper ← (Std.Async.Sleep.mk
    (Std.Time.Millisecond.Offset.ofNat milliseconds)).block
  (Std.Async.Selectable.one #[
    .case wake.selector fun _ => pure false,
    .case sleeper.selector fun _ => pure true
  ]).block

def production : Scheduler := {
  monotonicMilliseconds := IO.monoMsNow
  sleepMilliseconds := fun milliseconds =>
    IO.sleep (UInt32.ofNat milliseconds)
  waitForWake := productionWaitForWake
  chooseRetryDelay := randomDelay
}

end Scheduler

/-! ## Exact runtime ownership -/

private structure Shared where
  kernel : Std.Mutex State
  backend : Backend
  scheduler : Scheduler
  encoder : Encoder
  /-- Sticky batching/flush/close wake generation. -/
  wake : IO.Ref Std.CancellationToken
  /-- Open time of the pending partial-batch scheduling window. -/
  batchOpenedAt : IO.Ref (Option Nat)
  /-- Greatest admitted cutoff whose uncleared prefix must bypass batching. -/
  forceCutoff : IO.Ref (Option Nat)
  /-- Sticky evidence that the worker terminated abnormally. -/
  workerFailed : IO.Ref Bool

private abbrev WorkerTask := Task (Except IO.Error Unit)

inductive CloseError where
  | workerFailed
  | backendCloseFailed
  | supervisorInvariant
deriving BEq, DecidableEq

namespace CloseError

def render : CloseError → String
  | .workerFailed => "OpenTelemetry log worker cleanup failed"
  | .backendCloseFailed => "OpenTelemetry log backend cleanup failed"
  | .supervisorInvariant => "OpenTelemetry log supervisor invariant failed"

end CloseError

instance : ToString CloseError := ⟨CloseError.render⟩

instance : Repr CloseError where
  reprPrec error _ := Std.Format.text error.render

structure Runtime where
  private mk ::
  private shared : Shared
  /-- `none` is used only by allocation-failure and deterministic seams. -/
  private worker : Option WorkerTask
  /-- Published before allocating the detached close owner. -/
  private closeClaimed : Std.Mutex Bool
  /-- Immutable joined result of the detached close owner. -/
  private closeCompletion : IO.Promise (Option (Except CloseError Unit))
  /-- Exact detached owner retained for its whole scheduled lifetime. -/
  private closeTask : IO.Promise WorkerTask

inductive OpenError where
  | runtimeAllocation
  | workerTask
deriving BEq, DecidableEq, Repr

/--
Opaque retained cleanup custody. An ambiguous backend has already had its one
close effect attempted; retaining it proves non-erasure but never authorizes a
retry. A retained runtime joins its cached close result.
-/
private inductive RetainedOwnerKind where
  | runtime (owner : Runtime)
  | ambiguousBackend (owner : Backend)

structure RetainedOwner where
  private mk ::
  private kind : RetainedOwnerKind

structure OpenFailure where
  error : OpenError
  /-- Exact backend owner retained only when allocation rollback was uncertain. -/
  private retained : Option RetainedOwner

namespace OpenFailure

def retainedOwner? (failure : OpenFailure) : Option RetainedOwner :=
  failure.retained

def hasRetainedOwner (failure : OpenFailure) : Bool :=
  failure.retained.isSome

end OpenFailure

/-- Never traverse or render the retained runtime/backend owner. -/
instance : Repr OpenFailure where
  reprPrec failure _ := repr failure.error

/-! ## Atomic kernel interpretation -/

private structure EncodingSnapshot where
  records : List LogEvent
  /-- Every successful prefix removal advances this monotone allocator. -/
  requestGeneration : Nat
  recordCount : Nat
  observedAt : Nat

private inductive Work where
  | wait (wake : Std.CancellationToken) (remainingMilliseconds : Nat)
  | encode (batch : EncodingSnapshot)
  | progress
  | dispatch (value : Dispatch)
  | stopped

/-- Extend the forced prefix monotonically. Caller holds `shared.kernel`. -/
private def extendForceCutoff (shared : Shared) (cutoff : Nat) : IO Unit := do
  let greatest := match ← shared.forceCutoff.get with
    | none => cutoff
    | some previous => max previous cutoff
  shared.forceCutoff.set (some greatest)

private def beginDrainingWithFailure
    (shared : Shared) (workerFailed : Bool) : IO Unit :=
  shared.kernel.atomically do
    let state ← get
    let transition := step state .beginClose
    set transition.state
    if workerFailed then
      shared.workerFailed.set true
    extendForceCutoff shared transition.state.admittedCount
    discard <| OpenTelemetry.Internal.CancellationToken.cancel
      (← shared.wake.get)

private def beginDraining (shared : Shared) : IO Unit :=
  beginDrainingWithFailure shared false

private def beginFailedDraining (shared : Shared) : IO Unit :=
  beginDrainingWithFailure shared true

/-- Select a due authoritative prefix without running encoder work in-lock. -/
private def nextWork (shared : Shared) : IO Work :=
  shared.kernel.atomically do
    let state ← get
    match state.inFlight? with
    | some flight =>
        -- No normal cycle re-enters with an in-flight request. If an owner did
        -- exit between transitions, make the already-owned request explicit.
        let transition := step state
          (.delivery flight.request.id .exception)
        set transition.state
        pure .progress
    | none =>
        let pendingCount := state.pendingCount
        if pendingCount == 0 then
          shared.batchOpenedAt.set none
          match state.phase with
          | .open =>
              pure (.wait (← shared.wake.get) workerWakeMilliseconds)
          | .closed => pure .stopped
          | .draining =>
              match state.worker? with
              | none => pure .stopped
              | some owner =>
                  let transition := step state (.workerStopped owner)
                  set transition.state
                  match transition.decision with
                  | .workerReleased => pure .stopped
                  | _ => pure .progress
        else
          let forcePartial := match ← shared.forceCutoff.get with
            | none => false
            | some cutoff => decide (state.clearedCount < cutoff)
          let immediate := state.phase == Phase.draining ||
            maximumBatchSize ≤ pendingCount || forcePartial
          let now ← shared.scheduler.monotonicMilliseconds
          let due ← if immediate then
            pure true
          else
            match ← shared.batchOpenedAt.get with
            | none =>
                shared.batchOpenedAt.set (some now)
                pure false
            | some openedAt =>
                pure (decide (workerWakeMilliseconds ≤ now - openedAt))
          if !due then
            let openedAt := (← shared.batchOpenedAt.get).getD now
            pure (.wait (← shared.wake.get)
              (workerWakeMilliseconds - (now - openedAt)))
          else
            pure (.encode {
              records := state.pendingBatch
              requestGeneration := state.nextRequest
              recordCount := min maximumBatchSize pendingCount
              observedAt := now
            })

/--
Encode outside the admission mutex, then claim only if the authoritative prefix
has the same identity and size. Every pending prefix removal advances
`nextRequest`; concurrent admissions can only append. Checking that generation
and the bounded prefix count therefore identifies the exact records without
traversing their contents (whose floating-point values need not equal themselves).
Concurrent emit appends may enlarge a partial prefix; that case
simply discards the speculative bytes and retries, while a full 512-prefix is
stable. Encoder failure claims the exact stable prefix and settles it unknown.
-/
private def encodeAndClaim
    (shared : Shared) (batch : EncodingSnapshot) : IO Work := do
  let encoded := shared.encoder.encode batch.records
  shared.kernel.atomically do
    let state ← get
    if state.inFlight?.isSome || state.nextRequest != batch.requestGeneration ||
        min maximumBatchSize state.pendingCount != batch.recordCount then
      pure .progress
    else
      let nextWake ← Std.CancellationToken.new
      let bytes := match encoded with
        | .ok bytes => bytes
        | .error () => ByteArray.empty
      let claimed := step state (.startBatch bytes)
      match encoded, claimed.decision with
      | .ok _, .send dispatch =>
          set claimed.state
          shared.wake.set nextWake
          if claimed.state.pendingCount == 0 then
            shared.batchOpenedAt.set none
          else
            shared.batchOpenedAt.set (some batch.observedAt)
          pure (.dispatch dispatch)
      | .error (), .send dispatch =>
          let settled := step claimed.state
            (.delivery dispatch.requestId .exception)
          set settled.state
          shared.wake.set nextWake
          if settled.state.pendingCount == 0 then
            shared.batchOpenedAt.set none
          else
            shared.batchOpenedAt.set (some batch.observedAt)
          pure .progress
      | _, _ => pure .progress

private def deliver
    (shared : Shared) (dispatch : Dispatch) (outcome : ExportOutcome) :
    IO Decision :=
  shared.kernel.atomically do
    let state ← get
    let transition := step state (.delivery dispatch.requestId outcome)
    set transition.state
    pure transition.decision

private def safeNow (shared : Shared) : IO (Option Nat) :=
  try
    pure (some (← shared.scheduler.monotonicMilliseconds))
  catch _ =>
    pure none

private def safeExport
    (shared : Shared) (dispatch : Dispatch) (remaining : Nat) :
    IO ExportOutcome :=
  try
    shared.backend.send dispatch.bytes remaining
  catch _ =>
    pure .exception

private def retryDelay
    (shared : Shared) (window : RetryDelay) : IO Nat := do
  let selected ← try
    shared.scheduler.chooseRetryDelay window
  catch _ =>
    pure window.lowerInclusiveMilliseconds
  if window.lowerInclusiveMilliseconds ≤ selected &&
      selected < window.upperExclusiveMilliseconds then
    pure selected
  else
    -- An injected chooser cannot escape the core-certified jitter interval.
    pure window.lowerInclusiveMilliseconds

private partial def runDispatchUntilSettled
    (shared : Shared) (dispatch : Dispatch) (absoluteDeadline : Nat) :
    IO Unit := do
  let some now ← safeNow shared
    | discard <| deliver shared dispatch .exception
  if absoluteDeadline ≤ now then
    discard <| deliver shared dispatch .overallDeadlineExpired
  else
    let outcome ← safeExport shared dispatch (absoluteDeadline - now)
    let some completedAt ← safeNow shared
      | discard <| deliver shared dispatch .exception
    let effective :=
      if absoluteDeadline ≤ completedAt then
        ExportOutcome.overallDeadlineExpired
      else
        outcome
    match ← deliver shared dispatch effective with
    | .retry retried =>
        match retried.retryDelay with
        | none => discard <| deliver shared retried .exception
        | some window =>
            let delay ← retryDelay shared window
            let some beforeSleep ← safeNow shared
              | discard <| deliver shared retried .exception
            if absoluteDeadline ≤ beforeSleep then
              discard <| deliver shared retried .overallDeadlineExpired
            else
              let remaining := absoluteDeadline - beforeSleep
              let boundedDelay := min delay remaining
              let slept ← try
                shared.scheduler.sleepMilliseconds boundedDelay
                pure true
              catch _ =>
                pure false
              if !slept then
                discard <| deliver shared retried .exception
              else if remaining ≤ delay then
                discard <| deliver shared retried .overallDeadlineExpired
              else
                runDispatchUntilSettled shared retried absoluteDeadline
    | _ => pure ()

private def processDispatch (shared : Shared) (dispatch : Dispatch) : IO Unit := do
  let some startedAt ← safeNow shared
    | discard <| deliver shared dispatch .exception
  runDispatchUntilSettled shared dispatch
    (startedAt + exportDeadlineMilliseconds)

private partial def workerLoop (shared : Shared) : IO Unit := do
  match ← nextWork shared with
  | .stopped => pure ()
  | .progress => workerLoop shared
  | .encode batch =>
      match ← encodeAndClaim shared batch with
      | .dispatch dispatch => processDispatch shared dispatch
      | _ => pure ()
      workerLoop shared
  | .dispatch dispatch =>
      processDispatch shared dispatch
      workerLoop shared
  | .wait wake remaining =>
      discard <| shared.scheduler.waitForWake wake remaining
      -- A sticky generation is single-use. Persistent queue/flush/close state
      -- makes rotation after either winner lossless.
      shared.kernel.atomically do
        shared.wake.set (← Std.CancellationToken.new)
      workerLoop shared

/-- One emergency transition; returns true while more owned work may remain. -/
private def emergencyStep (shared : Shared) : IO Bool :=
  shared.kernel.atomically do
    let state ← get
    match state.inFlight? with
    | some flight =>
        let transition := step state (.delivery flight.request.id .exception)
        set transition.state
        pure true
    | none =>
        if state.pendingCount != 0 then
          let claimed := step state (.startBatch ByteArray.empty)
          match claimed.decision with
          | .send dispatch =>
              let settled := step claimed.state
                (.delivery dispatch.requestId .exception)
              set settled.state
          | _ => set claimed.state
          pure true
        else
          match state.worker? with
          | none => pure false
          | some owner =>
              let released := step state (.workerStopped owner)
              set released.state
              pure false

private partial def emergencyDrain (shared : Shared) : IO Unit := do
  if ← emergencyStep shared then
    emergencyDrain shared

private def workerOwner (shared : Shared) : IO Unit := do
  try
    workerLoop shared
  catch _ =>
    -- Scheduler/task failures are fatal to this processor, not to process
    -- shutdown. Latch the terminal reason before accounting every exact owner
    -- so later close cannot misreport emergency cleanup as a clean stop.
    beginFailedDraining shared
    emergencyDrain shared

/-! ## Public runtime operations -/

private def createUnstarted
    (encoder : Encoder)
    (backend : Backend)
    (scheduler : Scheduler) : IO Runtime := do
  let wake ← Std.CancellationToken.new
  let shared : Shared := {
    kernel := ← Std.Mutex.new State.initial
    backend
    scheduler
    encoder
    wake := ← IO.mkRef wake
    batchOpenedAt := ← IO.mkRef none
    forceCutoff := ← IO.mkRef none
    workerFailed := ← IO.mkRef false
  }
  pure (.mk shared none (← Std.Mutex.new false) (← IO.Promise.new)
    (← IO.Promise.new))

def emit
    (runtime : Runtime) (source : EmissionSource) (event : LogEvent) :
    IO Decision := do
  -- Capture before admission so no clock or encoding effect runs while holding
  -- the bounded queue mutex. Production `monoMsNow` is a nonblocking read.
  let observedAt ← try
    pure (some (← runtime.shared.scheduler.monotonicMilliseconds))
  catch _ =>
    pure none
  runtime.shared.kernel.atomically do
    let state ← get
    let transition := step state (.emit source event)
    set transition.state
    match transition.decision with
    | .accepted _ =>
        if state.pendingCount == 0 then
          runtime.shared.batchOpenedAt.set observedAt
        if state.pendingCount == 0 ||
            maximumBatchSize ≤ transition.state.pendingCount then
          discard <| OpenTelemetry.Internal.CancellationToken.cancel
            (← runtime.shared.wake.get)
    | _ => pure ()
    pure transition.decision

def emitApplication (runtime : Runtime) (event : LogEvent) : IO Decision :=
  emit runtime .application event

/-- Exporter diagnostics are structurally refused before queue admission. -/
def emitExporterDiagnostic (runtime : Runtime) (event : LogEvent) : IO Decision :=
  emit runtime .exporterDiagnostic event

/-- A failure-isolated application logger backed by this runtime. -/
def logger (runtime : Runtime) : OpenTelemetry.Logs.Logger :=
  OpenTelemetry.Logs.Logger.failureIsolated ⟨fun event => do
    discard <| emitApplication runtime event⟩

def snapshot (runtime : Runtime) : IO RenderableState :=
  runtime.shared.kernel.atomically do
    pure (State.renderable (← get))

private def closeBackend (runtime : Runtime) : IO (Except CloseError Unit) := do
  let result : Except Unit Unit ← try
    runtime.shared.backend.close
  catch _ =>
    pure (Except.error ())
  match result with
  | Except.error () => pure (Except.error .backendCloseFailed)
  | Except.ok () =>
      runtime.shared.kernel.atomically do
        let state ← get
        match state.channel? with
        | none => pure (Except.ok ())
        | some owner =>
            let transition := step state (.channelClosed owner)
            set transition.state
            match transition.decision with
            | .channelReleased => pure (Except.ok ())
            | _ => pure (Except.error .supervisorInvariant)

private def finishClosed (runtime : Runtime) : IO (Except CloseError Unit) :=
  runtime.shared.kernel.atomically do
    let state ← get
    let transition := step state .finishClose
    set transition.state
    match transition.decision with
    | .closeCompleted =>
        if transition.state.phase == Phase.closed then
          pure (Except.ok ())
        else
          pure (Except.error .supervisorInvariant)
    | _ => pure (Except.error .supervisorInvariant)

private def performClose (runtime : Runtime) : IO (Except CloseError Unit) := do
  beginDraining runtime.shared
  match runtime.worker with
  | some worker =>
      match ← IO.wait worker with
      | .ok () => pure ()
      | .error _ =>
          -- The task wrapper normally catches everything. Retain a second,
          -- synchronous cleanup path for a task-runtime failure, and preserve
          -- that terminal classification for every joined closer.
          beginFailedDraining runtime.shared
          emergencyDrain runtime.shared
  | none =>
      -- Allocation rollback and deterministic tests retain the worker owner in
      -- the kernel, so this caller becomes its exact synchronous owner.
      workerOwner runtime.shared
  let state ← snapshot runtime
  if state.resident != 0 || state.workerOwned then
    pure (.error .workerFailed)
  else
    match ← closeBackend runtime with
    | .error error => pure (.error error)
    | .ok () =>
        match ← finishClosed runtime with
        | .error error => pure (.error error)
        | .ok () =>
            if ← runtime.shared.workerFailed.get then
              pure (.error .workerFailed)
            else
              pure (.ok ())

private def runCloseOwner (runtime : Runtime) : IO Unit := do
  let result ← try
    performClose runtime
  catch _ =>
    pure (.error .supervisorInvariant)
  runtime.closeCompletion.resolve (some result)

private def awaitClose (runtime : Runtime) : IO (Except CloseError Unit) := do
  let some (some result) ← IO.wait runtime.closeCompletion.result?
    | pure (.error .supervisorInvariant)
  pure result

/--
Idempotent joined close. The claim is published before task allocation, and a
dedicated owner publishes one immutable completion. If task allocation fails,
the claiming caller becomes the synchronous fallback owner; no caller
cancellation can abandon a successfully spawned cleanup task.
-/
def close (runtime : Runtime) : IO (Except CloseError Unit) := do
  let claimed ← runtime.closeClaimed.atomically do
    if ← get then
      pure false
    else
      set true
      pure true
  if claimed then
    let spawned : Except IO.Error (WorkerTask × Std.CancellationToken) ← try
      runtime.shared.scheduler.beforeCloseTask
      let published ← Std.CancellationToken.new
      let owner ← IO.asTask (do
        -- Cleanup cannot begin until its exact scheduled task is retained by
        -- the runtime, even if the deterministic publication seam pauses.
        let waiter ← published.wait
        waiter.block
        runCloseOwner runtime) Task.Priority.dedicated
      pure (Except.ok (owner, published))
    catch error =>
      pure (Except.error error)
    match spawned with
    | .ok (owner, published) =>
        -- The failure seam is observational: it cannot erase the exact owner
        -- or authorize a duplicate inline close.
        try
          runtime.shared.scheduler.beforeCloseTaskPublication
        catch _ =>
          pure ()
        -- Promise resolution is the nonthrowing custody transfer. Release the
        -- gate only after the exact task handle is structurally retained.
        runtime.closeTask.resolve owner
        discard <| OpenTelemetry.Internal.CancellationToken.cancel
          published .shutdown
    | .error _ => runCloseOwner runtime
  awaitClose runtime

def openWith
    (encoder : Encoder)
    (backend : Backend)
    (scheduler : Scheduler := Scheduler.production) :
    IO (Except OpenFailure Runtime) := do
  let allocated : Except IO.Error Runtime ← try
    scheduler.beforeRuntimeAllocation
    pure (Except.ok (← createUnstarted encoder backend scheduler))
  catch error => pure (Except.error error)
  match allocated with
  | .error _ =>
      let cleanup : Except Unit Unit ← try
        backend.close
      catch _ =>
        pure (.error ())
      pure (.error {
        error := .runtimeAllocation
        retained := if cleanup.isOk then none
          else some (.mk (.ambiguousBackend backend))
      })
  | .ok unstarted =>
      let spawned : Except IO.Error WorkerTask ← try
        scheduler.beforeWorkerTask
        pure (Except.ok (← IO.asTask (workerOwner unstarted.shared)
          Task.Priority.dedicated))
      catch error =>
        pure (Except.error error)
      match spawned with
      | .ok worker =>
          pure (.ok { unstarted with worker := some worker })
      | .error _ =>
          let cleanup : Except CloseError Unit ← try
            close unstarted
          catch _ =>
            pure (.error .supervisorInvariant)
          pure (.error {
            error := .workerTask
            retained := if cleanup.isOk then none
              else some (.mk (.runtime unstarted))
          })

namespace RetainedOwner

/-- Join a retained runtime; never retry a backend close with unknown outcome. -/
def close (retained : RetainedOwner) : IO (Except CloseError Unit) :=
  match retained.kind with
  | .runtime owner => BatchProcessor.close owner
  | .ambiguousBackend _ => pure (.error .backendCloseFailed)

end RetainedOwner

instance : Repr RetainedOwner where
  reprPrec _ _ := Std.Format.text "<retained OpenTelemetry cleanup owner>"

/-! ## Truthful force flush -/

structure FlushReport where
  /-- Every record through this admission cutoff was attempted and cleared. -/
  cutoff : Nat
  /-- Process-wide cumulative cleared count observed at completion. -/
  cleared : Nat
  /-- The following settlement counters are cumulative, not cutoff-local. -/
  acknowledged : Nat
  rejected : Nat
  failed : Nat
  unknown : Nat
deriving BEq, DecidableEq, Repr

inductive FlushError where
  | notAccepting
  | workerStopped
  | timedOut
  | clockFailed
  | schedulerFailed
deriving BEq, DecidableEq, Repr

private def requestFlush (runtime : Runtime) : IO (Except FlushError FlushTicket) :=
  runtime.shared.kernel.atomically do
    let state ← get
    let transition := step state .forceFlush
    set transition.state
    match transition.decision with
    | .flush ticket =>
        extendForceCutoff runtime.shared ticket.cutoff
        discard <| OpenTelemetry.Internal.CancellationToken.cancel
          (← runtime.shared.wake.get)
        pure (.ok ticket)
    | _ => pure (.error .notAccepting)

private partial def awaitFlush
    (runtime : Runtime) (ticket : FlushTicket) (absoluteDeadline : Nat) :
    IO (Except FlushError FlushReport) := do
  let observation : Except FlushError (Option FlushReport) ←
      runtime.shared.kernel.atomically do
    let state ← get
    let now? ← try
      pure (some (← runtime.shared.scheduler.monotonicMilliseconds))
    catch _ =>
      pure none
    let some now := now?
      | pure (.error .clockFailed)
    if absoluteDeadline ≤ now then
      pure (.error .timedOut)
    else if OpenTelemetry.SDK.Logs.Batch.flushComplete state ticket then
      let rendered := state.renderable
      pure (.ok (some {
        cutoff := ticket.cutoff
        cleared := state.clearedCount
        acknowledged := rendered.acknowledged
        rejected := rendered.rejected
        failed := rendered.failed
        unknown := rendered.unknown
      }))
    else if state.worker?.isNone || state.phase == Phase.closed then
      pure (.error .workerStopped)
    else
      pure (.ok none)
  match observation with
  | .error error => pure (.error error)
  | .ok (some report) => pure (.ok report)
  | .ok none =>
      let slept ← try
        runtime.shared.scheduler.sleepMilliseconds 1
        pure true
      catch _ =>
        pure false
      if slept then
        awaitFlush runtime ticket absoluteDeadline
      else
        pure (.error .schedulerFailed)

/--
Wait until the snapshotted prefix has been attempted and cleared. This report
never claims collector acceptance: rejected, failed, and unknown settlements
are all truthful flush completion.
-/
def forceFlushWithTimeout
    (runtime : Runtime) (timeoutMilliseconds : Nat) :
    IO (Except FlushError FlushReport) := do
  if timeoutMilliseconds == 0 then
    pure (.error .timedOut)
  else
    let some startedAt ← safeNow runtime.shared
      | pure (.error .clockFailed)
    match ← requestFlush runtime with
    | .error error => pure (.error error)
    | .ok ticket =>
        awaitFlush runtime ticket (startedAt + timeoutMilliseconds)

/-- Upstream-compatible positive default timeout: thirty seconds. -/
def forceFlush (runtime : Runtime) : IO (Except FlushError FlushReport) :=
  forceFlushWithTimeout runtime defaultFlushTimeoutMilliseconds

/-! ## Deterministic runtime surface -/

namespace TestSupport

/-- Create the exact production state without racing a background task. -/
def createManual
    (encoder : Encoder)
    (backend : Backend)
    (scheduler : Scheduler) : IO Runtime :=
  createUnstarted encoder backend scheduler

private def pumpSelectedOne (runtime : Runtime) : IO Bool := do
  match ← nextWork runtime.shared with
  | .encode batch =>
      match ← encodeAndClaim runtime.shared batch with
      | .dispatch dispatch =>
          processDispatch runtime.shared dispatch
          pure true
      | _ => pure true
  | .dispatch dispatch =>
      processDispatch runtime.shared dispatch
      pure true
  | .progress => pure true
  | .wait .. | .stopped => pure false

/-- An opaque snapshot bound to its exact runtime for deterministic race tests. -/
structure PreparedBatch where
  private mk ::
  private runtime : Runtime
  private batch : EncodingSnapshot

/-- Pause a naturally due batch between selection and out-of-lock encoding. -/
def prepareScheduledBatch (runtime : Runtime) : IO (Option PreparedBatch) := do
  match ← nextWork runtime.shared with
  | .encode batch => pure (some (.mk runtime batch))
  | _ => pure none

/-- Encode and attempt the prepared claim; true means a request was dispatched. -/
def completePreparedBatch (prepared : PreparedBatch) : IO Bool := do
  match ← encodeAndClaim prepared.runtime.shared prepared.batch with
  | .dispatch dispatch =>
      processDispatch prepared.runtime.shared dispatch
      pure true
  | _ => pure false

/-- Process one naturally due batch without changing its scheduling state. -/
def pumpScheduledOne (runtime : Runtime) : IO Bool :=
  pumpSelectedOne runtime

/-- Force and process at most one batch, including every retry for that batch. -/
def pumpOne (runtime : Runtime) : IO Bool := do
  runtime.shared.kernel.atomically do
    extendForceCutoff runtime.shared (← get).admittedCount
  pumpSelectedOne runtime

def requestFlush (runtime : Runtime) : IO (Except FlushError FlushTicket) :=
  BatchProcessor.requestFlush runtime

def flushComplete (runtime : Runtime) (ticket : FlushTicket) : IO Bool :=
  runtime.shared.kernel.atomically do
    pure (OpenTelemetry.SDK.Logs.Batch.flushComplete (← get) ticket)

def awaitFlushUntil
    (runtime : Runtime) (ticket : FlushTicket) (absoluteDeadline : Nat) :
    IO (Except FlushError FlushReport) :=
  BatchProcessor.awaitFlush runtime ticket absoluteDeadline

/-- Whether the runtime retains the exact detached close-task owner. -/
def hasRetainedCloseTask (runtime : Runtime) : IO Bool :=
  runtime.closeTask.isResolved

end TestSupport

end OpenTelemetry.SDK.Logs.BatchProcessor
