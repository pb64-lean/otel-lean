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
Concurrent closers join one bounded observation. Only an explicitly pending
backend close permits another observation of the same cleanup generation.
Terminal results and ambiguous failures stay cached.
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

/-- The collector's delay applies to all subsequent sends on this backend.
Only the kernel can authorize retrying the current batch. -/
structure SendResult where
  outcome : ExportOutcome
  retryDelayNs? : Option Nat := none

inductive BackendCloseError where
  /-- The same close generation can safely be driven or observed again. -/
  | pending
  /-- Terminal failure or unknown custody. Never repeat the effect. -/
  | failed

/-- A thrown close is ambiguous and is cached like `.failed`. -/
structure Backend where
  send : ByteArray → Nat → IO SendResult
  close : IO (Except BackendCloseError Unit)

/-- Clock, delay, jitter, and deterministic allocation-failure seams. -/
structure Scheduler where
  monotonicNanoseconds : IO Nat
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
  monotonicNanoseconds := IO.monoNanosNow
  sleepMilliseconds := fun milliseconds =>
    IO.sleep (UInt32.ofNat milliseconds)
  waitForWake := productionWaitForWake
  chooseRetryDelay := randomDelay
}

end Scheduler

/-! ## Exact runtime ownership -/

private def nanos (milliseconds : Nat) : Nat := milliseconds * 1_000_000

private def ceilMilliseconds (remainingNanos : Nat) : Nat :=
  (remainingNanos + 999_999) / 1_000_000

private inductive Throttle where
  | untilNs (time : Nat)
  /-- If the clock failed at receipt, start the delay when it recovers. -/
  | afterNs (delay : Nat)

private structure Shared where
  kernel : Std.Mutex State
  backend : Backend
  scheduler : Scheduler
  encoder : Encoder
  /-- Sticky batching/flush/close wake generation. -/
  wake : IO.Ref Std.CancellationToken
  /-- Open time of the pending partial-batch scheduling window. -/
  batchOpenedAtNs : IO.Ref (Option Nat)
  /-- Greatest admitted cutoff whose uncleared prefix must bypass batching. -/
  forceCutoff : IO.Ref (Option Nat)
  /-- Worker-owned lower bound on the next send, independent of batch identity. -/
  throttle : IO.Ref Throttle
  /-- Prefix cleared before the worker failed and emergency settlement began. -/
  clearedBeforeFailure : IO.Ref (Option Nat)

private abbrev WorkerTask := Task (Except IO.Error Unit)

inductive CloseError where
  | workerFailed
  | backendClosePending
  | backendCloseFailed
  | supervisorInvariant
deriving BEq, DecidableEq

namespace CloseError

def render : CloseError → String
  | .workerFailed => "OpenTelemetry log worker cleanup failed"
  | .backendClosePending => "OpenTelemetry log backend cleanup is still pending"
  | .backendCloseFailed => "OpenTelemetry log backend cleanup failed"
  | .supervisorInvariant => "OpenTelemetry log supervisor invariant failed"

end CloseError

instance : ToString CloseError := ⟨CloseError.render⟩

instance : Repr CloseError where
  reprPrec error _ := Std.Format.text error.render

/-- Each bounded observation retains its own task and immutable joined result. -/
private structure CloseAttempt where
  completion : IO.Promise (Except CloseError Unit)
  task : IO.Promise WorkerTask

private abbrev CloseState := Std.Mutex (Option CloseAttempt)

structure Runtime where
  private mk ::
  private shared : Shared
  /-- `none` is used only by allocation-failure and deterministic seams. -/
  private worker : Option WorkerTask
  private closeState : CloseState

inductive OpenError where
  | runtimeAllocation
  | workerTask
deriving BEq, DecidableEq, Repr

/-- Retain the exact close capability and its observation state across rollback. -/
private inductive RetainedOwnerKind where
  | runtime (owner : Runtime)
  | backend (owner : Backend) (state : CloseState)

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
  observedAtNs : Nat

private inductive Work where
  | wait (wake : Std.CancellationToken) (remainingMilliseconds : Nat)
  | drainWait (remainingMilliseconds : Nat)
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
    if workerFailed && (← shared.clearedBeforeFailure.get).isNone then
      shared.clearedBeforeFailure.set (some state.clearedCount)
    extendForceCutoff shared transition.state.admittedCount
    discard <| OpenTelemetry.Internal.CancellationToken.cancel
      (← shared.wake.get)

private def beginDraining (shared : Shared) : IO Unit :=
  beginDrainingWithFailure shared false

private def beginFailedDraining (shared : Shared) : IO Unit :=
  beginDrainingWithFailure shared true

private def earliestSendNs (shared : Shared) (now : Nat) : IO Nat := do
  match ← shared.throttle.get with
  | .untilNs time => return time
  | .afterNs delay =>
      shared.throttle.set (.untilNs (now + delay))
      return now + delay

/-- Sample the injected clock outside the queue lock, only for pending work. -/
private def nextWork (shared : Shared) : IO Work := do
  let needsClock ← shared.kernel.atomically do
    let state ← get
    pure (state.inFlight?.isNone && state.pendingCount != 0)
  let now? ← if needsClock then
    some <$> shared.scheduler.monotonicNanoseconds
  else
    pure none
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
          shared.batchOpenedAtNs.set none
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
          -- A first admission racing the probe needs a fresh clock sample.
          let some now := now? | pure .progress
          -- Keep the next prefix queued, even on a flush wake. Its export
          -- budget starts only when the collector permits a new dispatch.
          let remainingNs := (← earliestSendNs shared now) - now
          if remainingNs > 0 then
            let waitMs := ceilMilliseconds remainingNs
            if state.phase == .draining then return .drainWait waitMs
            return .wait (← shared.wake.get) (min waitMs workerWakeMilliseconds)
          unless immediate do
            let openedAt ← shared.batchOpenedAtNs.get
            if openedAt.isNone then shared.batchOpenedAtNs.set (some now)
            let due := openedAt.getD now + nanos workerWakeMilliseconds
            if now < due then
              return .wait (← shared.wake.get) (ceilMilliseconds (due - now))
          pure (.encode {
            records := state.pendingBatch
            requestGeneration := state.nextRequest
            recordCount := min maximumBatchSize pendingCount
            observedAtNs := now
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
            shared.batchOpenedAtNs.set none
          else
            shared.batchOpenedAtNs.set (some batch.observedAtNs)
          pure (.dispatch dispatch)
      | .error (), .send dispatch =>
          let settled := step claimed.state
            (.delivery dispatch.requestId .exception)
          set settled.state
          shared.wake.set nextWake
          if settled.state.pendingCount == 0 then
            shared.batchOpenedAtNs.set none
          else
            shared.batchOpenedAtNs.set (some batch.observedAtNs)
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

private def safeNowNs (shared : Shared) : IO (Option Nat) :=
  try
    pure (some (← shared.scheduler.monotonicNanoseconds))
  catch _ =>
    pure none

private def safeExport
    (shared : Shared) (dispatch : Dispatch) (remaining : Nat) :
    IO SendResult :=
  try
    shared.backend.send dispatch.bytes remaining
  catch _ =>
    pure { outcome := .exception }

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
    (shared : Shared) (dispatch : Dispatch) (absoluteDeadlineNs : Nat)
    (retryAtNs : Nat := 0) : IO Unit := do
  let some now ← safeNowNs shared
    | discard <| deliver shared dispatch .exception
  -- The transport accepts whole milliseconds and must fit in the budget.
  let remainingMs := (absoluteDeadlineNs - now) / 1_000_000
  if now < retryAtNs || now < (← earliestSendNs shared now) then
    -- An early wake or a broken clock must not authorize premature replay.
    discard <| deliver shared dispatch .exception
  else if remainingMs == 0 then
    discard <| deliver shared dispatch .overallDeadlineExpired
  else
    let result ← safeExport shared dispatch remainingMs
    let completedAt? ← safeNowNs shared
    -- Remember the hint before settlement, even on the last attempt or a
    -- late response. Keep both the receipt instant and the delay exact.
    let hint := result.retryDelayNs?.getD 0
    if hint > 0 then
      shared.throttle.set (match completedAt? with
        | some now => .untilNs (now + hint)
        | none => .afterNs hint)
    let some completedAt := completedAt?
      | discard <| deliver shared dispatch .exception
    let effective :=
      if absoluteDeadlineNs ≤ completedAt then
        ExportOutcome.overallDeadlineExpired
      else
        result.outcome
    match ← deliver shared dispatch effective with
    | .retry retried =>
        match retried.retryDelay with
        | none => discard <| deliver shared retried .exception
        | some window =>
            let backoff ← retryDelay shared window
            let some beforeSleep ← safeNowNs shared
              | discard <| deliver shared retried .exception
            let retryAtNs := max (beforeSleep + nanos backoff) (completedAt + hint)
            let delay := ceilMilliseconds (retryAtNs - beforeSleep)
            if absoluteDeadlineNs ≤ beforeSleep + nanos delay then
              discard <| deliver shared retried .overallDeadlineExpired
            else
              let slept ← try
                shared.scheduler.sleepMilliseconds delay
                pure true
              catch _ =>
                pure false
              if !slept then
                discard <| deliver shared retried .exception
              else
                runDispatchUntilSettled shared retried absoluteDeadlineNs retryAtNs
    | _ => pure ()

private def processDispatch (shared : Shared) (dispatch : Dispatch) : IO Unit := do
  let some startedAt ← safeNowNs shared
    | discard <| deliver shared dispatch .exception
  runDispatchUntilSettled shared dispatch
    (startedAt + nanos exportDeadlineMilliseconds)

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
  | .drainWait remaining =>
      -- Admission is closed. No wake can authorize an earlier send, and a
      -- peer-controlled Duration must not strand cleanup indefinitely.
      if remaining > defaultFlushTimeoutMilliseconds then
        throw (IO.userError "collector delay exceeds the shutdown wait budget")
      shared.scheduler.sleepMilliseconds remaining
      let now ← shared.scheduler.monotonicNanoseconds
      if now < (← earliestSendNs shared now) then
        throw (IO.userError "shutdown wait ended before the collector delay")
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
    batchOpenedAtNs := ← IO.mkRef none
    forceCutoff := ← IO.mkRef none
    throttle := ← IO.mkRef (.untilNs 0)
    clearedBeforeFailure := ← IO.mkRef none
  }
  pure (.mk shared none (← Std.Mutex.new none))

def emit
    (runtime : Runtime) (source : EmissionSource) (event : LogEvent) :
    IO Decision := do
  -- Capture before admission so no clock or encoding effect runs while holding
  -- the bounded queue mutex. Production `monoNanosNow` is a nonblocking read.
  let observedAtNs ← try
    pure (some (← runtime.shared.scheduler.monotonicNanoseconds))
  catch _ =>
    pure none
  runtime.shared.kernel.atomically do
    let state ← get
    let transition := step state (.emit source event)
    set transition.state
    match transition.decision with
    | .accepted _ =>
        if state.pendingCount == 0 then
          runtime.shared.batchOpenedAtNs.set observedAtNs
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

private def closeBackend (backend : Backend) : IO (Except CloseError Unit) := do
  try
    match ← backend.close with
    | .ok () => return .ok ()
    | .error .pending => return .error .backendClosePending
    | .error .failed => return .error .backendCloseFailed
  catch _ =>
    return .error .backendCloseFailed

private def finishClosed (runtime : Runtime) : IO (Except CloseError Unit) :=
  runtime.shared.kernel.atomically do
    let state ← get
    let some owner := state.channel? | return .error .supervisorInvariant
    let released := step state (.channelClosed owner)
    let .channelReleased := released.decision | return .error .supervisorInvariant
    let transition := step released.state .finishClose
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
    match ← closeBackend runtime.shared.backend with
    | .error error => pure (.error error)
    | .ok () =>
        match ← finishClosed runtime with
        | .error error => pure (.error error)
        | .ok () =>
            if (← runtime.shared.clearedBeforeFailure.get).isSome then
              pure (.error .workerFailed)
            else
              pure (.ok ())

private def runCloseOwner (state : CloseState) (attempt : CloseAttempt)
    (action : IO (Except CloseError Unit)) : IO Unit := do
  let result ← try
    action
  catch _ =>
    pure (.error .supervisorInvariant)
  state.atomically do
    -- Existing waiters still hold this exact attempt. Only a later caller
    -- may claim another observation, and only on explicit pending evidence.
    if let .error .backendClosePending := result then set (none : Option CloseAttempt)
    attempt.completion.resolve result

/--
Idempotent joined close. The claim is published before task allocation, and a
dedicated owner publishes one immutable completion. If task allocation fails,
the claiming caller becomes the synchronous fallback owner; no caller
cancellation can abandon a successfully spawned cleanup task.
-/
private def observeClose (state : CloseState) (scheduler : Scheduler)
    (action : IO (Except CloseError Unit)) : IO (Except CloseError Unit) := do
  let (attempt, claimed) ← state.atomically do
    if let some current ← get then return (current, false)
    let attempt : CloseAttempt := ⟨← IO.Promise.new, ← IO.Promise.new⟩
    set (some attempt)
    return (attempt, true)
  if claimed then
    let spawned : Except IO.Error (WorkerTask × Std.CancellationToken) ← try
      scheduler.beforeCloseTask
      let published ← Std.CancellationToken.new
      let owner ← IO.asTask (do
        -- Cleanup cannot begin until its exact scheduled task is retained by
        -- the runtime, even if the deterministic publication seam pauses.
        let waiter ← published.wait
        waiter.block
        runCloseOwner state attempt action) Task.Priority.dedicated
      pure (Except.ok (owner, published))
    catch error =>
      pure (Except.error error)
    match spawned with
    | .ok (owner, published) =>
        -- The failure seam is observational: it cannot erase the exact owner
        -- or authorize a duplicate inline close.
        try
          scheduler.beforeCloseTaskPublication
        catch _ =>
          pure ()
        -- Promise resolution is the nonthrowing custody transfer. Release the
        -- gate only after the exact task handle is structurally retained.
        attempt.task.resolve owner
        discard <| OpenTelemetry.Internal.CancellationToken.cancel
          published .shutdown
    | .error _ => runCloseOwner state attempt action
  let some result ← IO.wait attempt.completion.result?
    | return .error .supervisorInvariant
  return result

/-- Join cleanup or resume a pending observation of the same close generation. -/
def close (runtime : Runtime) : IO (Except CloseError Unit) :=
  observeClose runtime.closeState runtime.shared.scheduler (performClose runtime)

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
      let state ← Std.Mutex.new none
      let cleanup ← observeClose state scheduler (closeBackend backend)
      pure (.error {
        error := .runtimeAllocation
        retained := if cleanup.isOk then none
          else some (.mk (.backend backend state))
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
  | .backend backend state => observeClose state .production (closeBackend backend)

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
    if (← runtime.shared.clearedBeforeFailure.get).isSome then return .error .workerStopped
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
    (runtime : Runtime) (ticket : FlushTicket) (absoluteDeadlineNs : Nat) :
    IO (Except FlushError FlushReport) := do
  let observation : Except FlushError (Option FlushReport) ←
      runtime.shared.kernel.atomically do
    let state ← get
    -- Emergency cleanup clears unattempted records. Only tickets that had
    -- already completed before the failure can still report success.
    if (← runtime.shared.clearedBeforeFailure.get).any (· < ticket.cutoff) then
      return .error .workerStopped
    if OpenTelemetry.SDK.Logs.Batch.flushComplete state ticket then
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
  if let .error error := observation then return .error error
  -- Deadline wins even if completion became visible while acquiring the lock.
  let some now ← safeNowNs runtime.shared | return .error .clockFailed
  if absoluteDeadlineNs ≤ now then return .error .timedOut
  if let .ok (some report) := observation then return .ok report
  try
    runtime.shared.scheduler.sleepMilliseconds 1
  catch _ =>
    return .error .schedulerFailed
  awaitFlush runtime ticket absoluteDeadlineNs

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
    let some startedAt ← safeNowNs runtime.shared
      | pure (.error .clockFailed)
    match ← requestFlush runtime with
    | .error error => pure (.error error)
    | .ok ticket =>
        awaitFlush runtime ticket (startedAt + nanos timeoutMilliseconds)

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
  | .wait .. | .drainWait .. | .stopped => pure false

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
  BatchProcessor.awaitFlush runtime ticket (nanos absoluteDeadline)

/-- Whether the runtime retains the exact detached close-task owner. -/
def hasRetainedCloseTask (runtime : Runtime) : IO Bool :=
  runtime.closeState.atomically do
    let some attempt ← get | return false
    attempt.task.isResolved

end TestSupport

end OpenTelemetry.SDK.Logs.BatchProcessor
