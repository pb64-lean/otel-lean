import OpenTelemetry.SDK.Logs.BatchProcessor

namespace OpenTelemetry.SDK.Logs.Test.BatchProcessor

open OpenTelemetry.SDK.Logs.Batch
open OpenTelemetry.SDK.Logs.BatchProcessor

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectAccepted (decision : Decision) (detail : String) : IO Unit :=
  match decision with
  | .accepted _ => pure ()
  | _ => fail detail

private def expectCloseOk
    (result : Except CloseError Unit) (detail : String) : IO Unit :=
  match result with
  | .ok () => pure ()
  | .error error => fail s!"{detail}: {error}"

private def expectCloseError
    (result : Except CloseError Unit) (expected : CloseError)
    (detail : String) : IO Unit :=
  match result with
  | .error actual => expectEq actual expected detail
  | .ok () => fail s!"{detail}: expected {expected}, got success"

private def fixtureEvent
    (message : String := "runtime-secret-body") : OpenTelemetry.Logs.Event := {
  timeUnixNano := 1
  observedTimeUnixNano := 2
  severityNumber := .info
  scope := { name := "OpenTelemetry.SDK.Logs.Test.BatchProcessor" }
  body := some (.string message)
}

private structure ManualScheduler where
  now : IO.Ref Nat
  clockCalls : IO.Ref Nat
  failClockAt : IO.Ref (Option Nat)
  failSleep : IO.Ref Bool
  failChoose : IO.Ref Bool
  chosen : IO.Ref (Option Nat)
  delays : IO.Ref (Array Nat)

private def ManualScheduler.create (startedAt : Nat := 0) : IO ManualScheduler := do
  pure {
    now := ← IO.mkRef startedAt
    clockCalls := ← IO.mkRef 0
    failClockAt := ← IO.mkRef none
    failSleep := ← IO.mkRef false
    failChoose := ← IO.mkRef false
    chosen := ← IO.mkRef none
    delays := ← IO.mkRef #[]
  }

private def ManualScheduler.read (scheduler : ManualScheduler) : IO Nat := do
  let call := (← scheduler.clockCalls.get) + 1
  scheduler.clockCalls.set call
  if (← scheduler.failClockAt.get) == some call then
    throw (IO.userError s!"injected-secret-clock-{call}")
  pure (← scheduler.now.get)

private def ManualScheduler.sleep
    (scheduler : ManualScheduler) (milliseconds : Nat) : IO Unit := do
  scheduler.delays.modify (·.push milliseconds)
  if ← scheduler.failSleep.get then
    throw (IO.userError "injected-secret-sleeper")
  scheduler.now.modify (· + milliseconds)

private def ManualScheduler.choose
    (scheduler : ManualScheduler) (window : RetryDelay) : IO Nat := do
  if ← scheduler.failChoose.get then
    throw (IO.userError "injected-secret-jitter")
  let chosen ← scheduler.chosen.get
  pure (chosen.getD window.lowerInclusiveMilliseconds)

private def ManualScheduler.effects
    (scheduler : ManualScheduler)
    (beforeRuntimeAllocation : IO Unit := pure ())
    (beforeWorkerTask : IO Unit := pure ())
    (beforeCloseTask : IO Unit := pure ())
    (beforeCloseTaskPublication : IO Unit := pure ()) : Scheduler := {
  monotonicNanoseconds := do return (← scheduler.read) * 1_000_000
  sleepMilliseconds := scheduler.sleep
  waitForWake := fun _ milliseconds => do
    scheduler.sleep milliseconds
    pure true
  chooseRetryDelay := scheduler.choose
  beforeRuntimeAllocation
  beforeWorkerTask
  beforeCloseTask
  beforeCloseTaskPublication
}

private structure AttemptObservation where
  bytes : ByteArray
  remaining : Nat
deriving BEq

private instance : Repr AttemptObservation where
  reprPrec observation _ :=
    repr (observation.bytes.size, observation.remaining)

private structure BackendRecorder where
  outcomes : IO.Ref (List ExportOutcome)
  attempts : IO.Ref (Array AttemptObservation)
  closeCalls : IO.Ref Nat
  failClose : IO.Ref Bool

private def BackendRecorder.create
    (outcomes : List ExportOutcome := [.success]) : IO BackendRecorder := do
  pure {
    outcomes := ← IO.mkRef outcomes
    attempts := ← IO.mkRef #[]
    closeCalls := ← IO.mkRef 0
    failClose := ← IO.mkRef false
  }

private def BackendRecorder.next (recorder : BackendRecorder) : IO ExportOutcome := do
  match ← recorder.outcomes.get with
  | [] => pure .success
  | outcome :: rest =>
      recorder.outcomes.set rest
      pure outcome

private def BackendRecorder.backend (recorder : BackendRecorder) : Backend := {
  send := fun bytes remaining => do
    recorder.attempts.modify (·.push { bytes, remaining })
    return { outcome := ← recorder.next }
  close := do
    recorder.closeCalls.modify (· + 1)
    if ← recorder.failClose.get then pure (.error .failed) else pure (.ok ())
}

private def deterministicBytes : ByteArray :=
  ByteArray.mk #[0xaa, 0xbb, 0xcc]

private def deterministicEncoder : Encoder :=
  ⟨fun _ => .ok deterministicBytes⟩

private def manualRuntime
    (recorder : BackendRecorder) (scheduler : ManualScheduler)
    (encoder : Encoder := deterministicEncoder) : IO Runtime :=
  TestSupport.createManual encoder recorder.backend scheduler.effects

private def testImmutableRetryAndTruthfulFlush : IO Unit := do
  let scheduler ← ManualScheduler.create 100
  let recorder ← BackendRecorder.create [
    .status .unavailable,
    .status .outOfRange,
    .partialSuccess 1
  ]
  let runtime ← manualRuntime recorder scheduler
  expectAccepted (← BatchProcessor.emitApplication
    runtime (fixtureEvent))
    "valid application event was not accepted"
  let ticket ← match ← TestSupport.requestFlush runtime with
    | .ok ticket => pure ticket
    | .error error => fail s!"flush ticket failed: {repr error}"
  expect (← TestSupport.pumpOne runtime) "worker did not process queued batch"
  expect (← TestSupport.flushComplete runtime ticket)
    "flush completed before exact cutoff cleared"
  let attempts ← recorder.attempts.get
  expectEq attempts.size 3 "retry attempt count"
  for attempt in attempts do
    expect (attempt.bytes == deterministicBytes) "retry mutated request bytes"
  expectEq (attempts.map (·.remaining)) #[10_000, 9_200, 8_000]
    "one absolute deadline was not reused"
  expectEq (← scheduler.delays.get) #[800, 1_200]
    "retry backoff/jitter schedule"
  let snapshot ← BatchProcessor.snapshot runtime
  expectEq snapshot.acknowledged 0 "partial success acknowledgement count"
  expectEq snapshot.rejected 1 "partial success rejection count"
  let report ← match ← BatchProcessor.forceFlushWithTimeout
      runtime 30 with
    | .ok report => pure report
    | .error error => fail s!"truthful force flush failed: {repr error}"
  expectEq report.rejected 1 "flush hid rejected records"
  expectCloseOk (← BatchProcessor.close runtime)
    "retry runtime close"

private def testForceFlushSpansResidualBatch : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  let runtime ← TestSupport.createManual deterministicEncoder recorder.backend scheduler.effects
  for index in List.range 600 do
    expectAccepted
      (← BatchProcessor.emitApplication runtime
        (fixtureEvent s!"residual-{index}"))
      s!"residual event {index} was rejected"
  let ticket ← match ← TestSupport.requestFlush runtime with
    | .ok ticket => pure ticket
    | .error error => fail s!"residual flush request failed: {repr error}"
  expect (← TestSupport.pumpScheduledOne runtime)
    "forced full batch was not scheduled"
  expectEq (← recorder.attempts.get).size 1
    "first forced batch attempt count"
  expect (!(← TestSupport.flushComplete runtime ticket))
    "flush completed before its residual record"
  for index in List.range 500 do
    expectAccepted
      (← BatchProcessor.emitApplication runtime
        (fixtureEvent s!"post-cutoff-{index}"))
      s!"post-cutoff event {index} was rejected"
  expect (← TestSupport.pumpScheduledOne runtime)
    "forced residual batch lost its immediate scheduling state"
  expectEq (← recorder.attempts.get).size 2
    "residual forced batch attempt count"
  expect (← TestSupport.flushComplete runtime ticket)
    "flush did not cover its >512-record cutoff"
  expect (!(← TestSupport.pumpScheduledOne runtime))
    "force-flush leaked into the post-cutoff partial batch"
  expectEq (← recorder.attempts.get).size 2
    "post-cutoff partial batch bypassed its batching window"
  expectCloseOk (← BatchProcessor.close runtime)
    "residual flush runtime close"

private def testEmptyFlushDoesNotForceFutureAdmission : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  let runtime ← TestSupport.createManual deterministicEncoder recorder.backend scheduler.effects
  match ← BatchProcessor.forceFlushWithTimeout runtime 10 with
  | .error error => fail s!"empty flush failed: {repr error}"
  | .ok report => expectEq report.cutoff 0 "empty flush cutoff"
  expectAccepted
    (← BatchProcessor.emitApplication runtime fixtureEvent)
    "post-empty-flush event was rejected"
  expect (!(← TestSupport.pumpScheduledOne runtime))
    "empty flush forced a future admission"
  expectEq (← recorder.attempts.get).size 0
    "future admission skipped its batching window after empty flush"
  expectCloseOk (← BatchProcessor.close runtime)
    "empty flush runtime close"

private def testEncoderFailureSettlesUnknown : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  let runtime ← manualRuntime recorder scheduler ⟨fun _ => .error ()⟩
  expectAccepted (← BatchProcessor.emitApplication
    runtime (fixtureEvent))
    "encoder-failure event admission"
  discard <| TestSupport.pumpOne runtime
  let snapshot ← BatchProcessor.snapshot runtime
  expectEq snapshot.pending 0 "encoder failure left pending record"
  expectEq snapshot.resident 0 "encoder failure left resident record"
  expectEq snapshot.unknown 1 "encoder failure was not outcome-unknown"
  expectEq (← recorder.attempts.get).size 0
    "encoder failure reached backend"
  expectCloseOk (← BatchProcessor.close runtime)
    "encoder-failure close"

private def testNaNValuesDoNotPreventClaim : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  let runtime ← manualRuntime recorder scheduler
  let nan : Float := 0.0 / 0.0
  expect (!(nan == nan)) "NaN fixture unexpectedly compares equal to itself"
  let event := { fixtureEvent with
    body := some (.double nan)
    attributes := #[.array "nested" #[.double nan]]
    scope := { name := "NaN", attributes := #[.double "value" nan] }
  }
  expectAccepted (← BatchProcessor.emitApplication runtime event)
    "NaN event admission"
  discard <| TestSupport.pumpOne runtime
  let snapshot ← BatchProcessor.snapshot runtime
  expectEq snapshot.pending 0 "NaN prevented the exact pending prefix claim"
  expectEq snapshot.acknowledged 1 "NaN event did not reach the backend"
  expectEq (← recorder.attempts.get).size 1 "NaN event attempt count"
  expectCloseOk (← BatchProcessor.close runtime) "NaN runtime close"

private def prepareScheduledBatch (runtime : Runtime) :
    IO TestSupport.PreparedBatch := do
  let some prepared ← TestSupport.prepareScheduledBatch runtime
    | fail "due batch was not selected for encoding"
  pure prepared

/-- Model interleavings during out-of-lock encoding without timing races. -/
private def testPreparedBatchTracksExactPrefix : IO Unit := do
  let countEncoder : Encoder := ⟨fun events => .ok (toString events.length).toUTF8⟩

  let partialScheduler ← ManualScheduler.create
  let partialRecorder ← BackendRecorder.create
  let partialRuntime ← manualRuntime partialRecorder partialScheduler countEncoder
  discard <| BatchProcessor.emitApplication partialRuntime (fixtureEvent "first")
  partialScheduler.now.set workerWakeMilliseconds
  let preparedPartial ← prepareScheduledBatch partialRuntime
  discard <| BatchProcessor.emitApplication partialRuntime (fixtureEvent "second")
  expect (!(← TestSupport.completePreparedBatch preparedPartial))
    "partial append claimed bytes that omitted the appended record"
  expectEq (← BatchProcessor.snapshot partialRuntime).pending 2
    "rejected partial claim removed pending records"
  expectEq (← partialRecorder.attempts.get).size 0
    "rejected partial claim reached the backend"
  discard <| TestSupport.pumpOne partialRuntime
  expect ((← partialRecorder.attempts.get).map (·.bytes) == #["2".toUTF8])
    "partial append retry encoded the wrong prefix"
  expectCloseOk (← BatchProcessor.close partialRuntime) "partial append close"

  let fullScheduler ← ManualScheduler.create
  let fullRecorder ← BackendRecorder.create
  let fullRuntime ← manualRuntime fullRecorder fullScheduler countEncoder
  for index in List.range maximumBatchSize do
    discard <| BatchProcessor.emitApplication fullRuntime (fixtureEvent (toString index))
  let full ← prepareScheduledBatch fullRuntime
  discard <| BatchProcessor.emitApplication fullRuntime (fixtureEvent "tail")
  expect (← TestSupport.completePreparedBatch full)
    "append after a full prefix invalidated unchanged request bytes"
  let fullSnapshot ← BatchProcessor.snapshot fullRuntime
  expectEq fullSnapshot.pending 1 "full claim consumed the appended tail"
  expectEq fullSnapshot.acknowledged maximumBatchSize "full prefix settlement"
  expect ((← fullRecorder.attempts.get).map (·.bytes) == #["512".toUTF8])
    "full append changed the encoded prefix"
  expectCloseOk (← BatchProcessor.close fullRuntime) "full append close"

  let replacementScheduler ← ManualScheduler.create
  let replacementRecorder ← BackendRecorder.create
  let replacementRuntime ← manualRuntime replacementRecorder replacementScheduler countEncoder
  discard <| BatchProcessor.emitApplication replacementRuntime fixtureEvent
  replacementScheduler.now.set workerWakeMilliseconds
  let previous ← prepareScheduledBatch replacementRuntime
  discard <| TestSupport.pumpOne replacementRuntime
  -- Equal record contents and batch size must not make an old snapshot name a
  -- newly admitted record after another worker/test pump removed its prefix.
  discard <| BatchProcessor.emitApplication replacementRuntime fixtureEvent
  expect (!(← TestSupport.completePreparedBatch previous))
    "stale request generation claimed an equal replacement event"
  let replacementSnapshot ← BatchProcessor.snapshot replacementRuntime
  expectEq replacementSnapshot.pending 1 "stale generation removed replacement"
  expectEq replacementSnapshot.acknowledged 1 "stale generation settled twice"
  expectEq (← replacementRecorder.attempts.get).size 1
    "stale generation dispatched speculative bytes"
  expectCloseOk (← BatchProcessor.close replacementRuntime) "replacement close"

private def testReentrantClock : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  let inspect ← IO.mkRef (pure () : IO Unit)
  let runtime ← TestSupport.createManual deterministicEncoder recorder.backend
    { scheduler.effects with monotonicNanoseconds := do
        (← inspect.get)
        return (← scheduler.read) * 1_000_000 }
  expectAccepted (← BatchProcessor.emitApplication runtime fixtureEvent)
    "reentrant clock event admission"
  let ticket ← match ← TestSupport.requestFlush runtime with
    | .ok ticket => pure ticket
    | .error error => fail s!"reentrant clock flush request failed: {repr error}"
  let observed ← IO.mkRef (#[] : Array Nat)
  inspect.set do
    let state ← BatchProcessor.snapshot runtime
    observed.modify (·.push state.pending)
  expect (← TestSupport.pumpScheduledOne runtime) "reentrant clock batch selection"
  expectEq (← observed.get)[0]? (some 1) "clock missed the pending batch"
  observed.set #[]
  match ← TestSupport.awaitFlushUntil runtime ticket 10 with
  | .ok report => expectEq report.acknowledged 1 "reentrant clock acknowledgement"
  | .error error => fail s!"reentrant clock flush failed: {repr error}"
  expectEq (← observed.get) #[0] "flush clock missed the settled batch"
  inspect.set (pure ())
  expectCloseOk (← BatchProcessor.close runtime) "reentrant clock close"

private def testClockBackendAndSleepFailures : IO Unit := do
  let clockScheduler ← ManualScheduler.create
  -- First admission stamps the batching window and pump observes due work;
  -- fail the dispatch-wide deadline capture itself.
  clockScheduler.failClockAt.set (some 3)
  let clockRecorder ← BackendRecorder.create
  let clockRuntime ← manualRuntime clockRecorder clockScheduler
  discard <| BatchProcessor.emitApplication
    clockRuntime fixtureEvent
  discard <| TestSupport.pumpOne clockRuntime
  expectEq (← BatchProcessor.snapshot clockRuntime).unknown 1
    "clock failure settlement"
  expectCloseOk (← BatchProcessor.close clockRuntime)
    "clock failure close"

  let raisingScheduler ← ManualScheduler.create
  let raisingCalls ← IO.mkRef 0
  let raisingBackend : Backend := {
    send := fun _ _ => do
      raisingCalls.modify (· + 1)
      throw (IO.userError "injected-secret-backend")
    close := pure (.ok ())
  }
  let raisingRuntime ← TestSupport.createManual deterministicEncoder raisingBackend raisingScheduler.effects
  discard <| BatchProcessor.emitApplication
    raisingRuntime fixtureEvent
  discard <| TestSupport.pumpOne raisingRuntime
  expectEq (← BatchProcessor.snapshot raisingRuntime).unknown 1
    "backend raise settlement"
  expectEq (← raisingCalls.get) 1 "backend raise attempt count"
  expectCloseOk (← BatchProcessor.close raisingRuntime)
    "backend raise close"

  let sleepScheduler ← ManualScheduler.create
  sleepScheduler.failSleep.set true
  let sleepRecorder ← BackendRecorder.create [.status .unavailable]
  let sleepRuntime ← manualRuntime sleepRecorder sleepScheduler
  discard <| BatchProcessor.emitApplication
    sleepRuntime fixtureEvent
  discard <| TestSupport.pumpOne sleepRuntime
  expectEq (← BatchProcessor.snapshot sleepRuntime).unknown 1
    "retry sleeper failure settlement"
  expectCloseOk (← BatchProcessor.close sleepRuntime)
    "retry sleeper failure close"

  let chooserScheduler ← ManualScheduler.create
  chooserScheduler.failChoose.set true
  let chooserRecorder ← BackendRecorder.create [.status .unavailable, .success]
  let chooserRuntime ← manualRuntime chooserRecorder chooserScheduler
  discard <| BatchProcessor.emitApplication
    chooserRuntime fixtureEvent
  discard <| TestSupport.pumpOne chooserRuntime
  expectEq (← chooserScheduler.delays.get) #[800]
    "chooser failure did not use safe lower jitter edge"
  expectEq (← BatchProcessor.snapshot chooserRuntime).acknowledged 1
    "chooser failure prevented retry settlement"
  expectCloseOk (← BatchProcessor.close chooserRuntime)
    "chooser failure close"

private def testOverDeadlineBackendCannotWin : IO Unit := do
  let scheduler ← ManualScheduler.create
  let calls ← IO.mkRef 0
  let backend : Backend := {
    send := fun _ _ => do
      calls.modify (· + 1)
      scheduler.now.modify (· + 10_001)
      pure { outcome := .success }
    close := pure (.ok ())
  }
  let runtime ← TestSupport.createManual deterministicEncoder backend scheduler.effects
  discard <| BatchProcessor.emitApplication runtime fixtureEvent
  discard <| TestSupport.pumpOne runtime
  let snapshot ← BatchProcessor.snapshot runtime
  expectEq snapshot.acknowledged 0 "late success crossed absolute deadline"
  expectEq snapshot.unknown 1 "late success was not marked unknown"
  expectEq (← calls.get) 1 "late backend attempt count"
  expectCloseOk (← BatchProcessor.close runtime)
    "late backend close"

private def testThrottleDuringClose : IO Unit := do
  for excessive in #[false, true] do
    let scheduler ← ManualScheduler.create
    let calls ← IO.mkRef (#[] : Array Nat)
    let backend : Backend := {
      send := fun _ _ => do
        let now ← scheduler.now.get
        calls.modify (·.push now)
        if (← calls.get).size > 1 then return { outcome := .success }
        -- A receipt-time clock failure must not erase the delay.
        scheduler.failClockAt.set (some ((← scheduler.clockCalls.get) + 1))
        let ns := if excessive then 30_000_000_001 else 30_000_000_000
        return { outcome := .status .unavailable, retryDelayNs? := some ns }
      close := pure (.ok ())
    }
    let runtime ← TestSupport.createManual deterministicEncoder backend scheduler.effects
    expectAccepted (← BatchProcessor.emitApplication runtime fixtureEvent) "first throttle record"
    expect (← TestSupport.pumpOne runtime) "throttled request not sent"
    scheduler.now.set 100
    expectAccepted (← BatchProcessor.emitApplication runtime fixtureEvent) "second throttle record"
    let .ok ticket ← TestSupport.requestFlush runtime | fail "throttled flush rejected"
    expect (!(← TestSupport.pumpOne runtime)) "clock recovery erased the throttle"
    let result ← BatchProcessor.close runtime
    if excessive then
      expectCloseError result .workerFailed "unbounded shutdown delay"
      expectEq (← calls.get) #[0] "close bypassed an excessive throttle"
      expectEq (← scheduler.delays.get) #[] "close slept past its wait budget"
      let .error .workerStopped ← TestSupport.awaitFlushUntil runtime ticket 60_000
        | fail "unattempted tail reported successful flush"
    else
      expectCloseOk result "throttled close"
      expectEq (← calls.get) #[0, 30_100] "close shortened the recovered delay"
      expectEq (← BatchProcessor.snapshot runtime).acknowledged 1 "close failed to drain the tail"

private def testFractionalThrottle : IO Unit := do
  for drain in #[false, true] do
    let now ← IO.mkRef 0
    let sends ← IO.mkRef (#[] : Array Nat)
    let sleeps ← IO.mkRef (#[] : Array Nat)
    let backend : Backend := {
      send := fun _ _ => do
        let start ← now.get
        sends.modify (·.push start)
        if start != 0 then return { outcome := .success }
        now.set 100_900_000
        return { outcome := .status .unavailable, retryDelayNs? := some 30_000_000_000 }
      close := pure (.ok ())
    }
    let onSleep ← IO.mkRef (pure () : IO Unit)
    let scheduler := { Scheduler.production with
      monotonicNanoseconds := now.get
      sleepMilliseconds := fun ms => do
        sleeps.modify (·.push ms)
        (← onSleep.get)
        now.modify (· + ms * 1_000_000) }
    let runtime ← TestSupport.createManual deterministicEncoder backend scheduler
    expectAccepted (← emitApplication runtime fixtureEvent) "fractional throttle first admission"
    expect (← TestSupport.pumpOne runtime) "fractional throttle first dispatch"
    now.set 30_100_100_000
    expectAccepted (← emitApplication runtime fixtureEvent) "fractional throttle tail admission"
    unless drain do
      -- Drive the worker while the actual forceFlush caller polls its cutoff.
      onSleep.set do
        expect (!(← TestSupport.pumpScheduledOne runtime)) "flush sent 800 µs early"
        now.set 30_100_900_000
        expect (← TestSupport.pumpScheduledOne runtime) "flush missed the exact deadline"
      let result ← forceFlush runtime
      onSleep.set (pure ())
      let .ok report := result | fail "fractional throttle flush failed"
      expectEq report.acknowledged 1 "fractional throttle flush settlement"
    expectCloseOk (← close runtime) "fractional throttle drain"
    expectEq (← sleeps.get) #[1] "fractional throttle remaining wait"
    expectEq (← sends.get) #[0, if drain then 30_101_100_000 else 30_100_900_000]
      "fractional throttle dispatch time"

private def testForceFlushTimeout : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  let runtime ← manualRuntime recorder scheduler
  discard <| BatchProcessor.emitApplication runtime fixtureEvent
  match ← BatchProcessor.forceFlushWithTimeout runtime 3 with
  | .error .timedOut => pure ()
  | result => fail s!"force flush timeout mismatch: {repr result}"
  expectCloseOk (← BatchProcessor.close runtime)
    "timed-out flush close"

private def testLateFlushCompletionCannotWin : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  let runtime ← manualRuntime recorder scheduler
  discard <| BatchProcessor.emitApplication runtime fixtureEvent
  let ticket ← match ← TestSupport.requestFlush runtime with
    | .ok ticket => pure ticket
    | .error error => fail s!"late flush ticket failed: {repr error}"
  discard <| TestSupport.pumpOne runtime
  scheduler.now.set 4
  match ← TestSupport.awaitFlushUntil runtime ticket 3 with
  | .error .timedOut => pure ()
  | result => fail s!"late flush completion won timeout: {repr result}"
  expectCloseOk (← BatchProcessor.close runtime)
    "late flush close"

private partial def awaitWorkerStopped
    (runtime : Runtime) (remaining : Nat := 2_000) : IO Unit := do
  if !(← BatchProcessor.snapshot runtime).workerOwned then
    pure ()
  else if remaining == 0 then
    fail "worker did not publish terminal ownership"
  else
    IO.sleep 1
    awaitWorkerStopped runtime (remaining - 1)

private partial def awaitDelay
    (delays : IO.Ref (Array Nat)) (remaining : Nat := 2_000) : IO Unit := do
  if !(← delays.get).isEmpty then
    pure ()
  else if remaining == 0 then
    fail "worker never entered scheduled sleep"
  else
    IO.sleep 1
    awaitDelay delays (remaining - 1)

private def awaitSignal
    (signal : IO.Promise Unit) (detail : String) : IO Unit := do
  let some () ← IO.wait signal.result?
    | fail detail

private partial def awaitWaitCount
    (waits : IO.Ref (Array Nat)) (count : Nat) (remaining : Nat := 2_000) :
    IO Unit := do
  if count ≤ (← waits.get).size then
    pure ()
  else if remaining == 0 then
    fail s!"worker did not publish wait {count}"
  else
    IO.sleep 1
    awaitWaitCount waits count (remaining - 1)

private def testFirstAdmissionStartsOneWindow : IO Unit := do
  let clock ← IO.mkRef 0
  let waits ← IO.mkRef (#[] : Array Nat)
  let firstEntered : IO.Promise Unit ← IO.Promise.new
  let firstWoken : IO.Promise Unit ← IO.Promise.new
  let releaseFirst : IO.Promise Unit ← IO.Promise.new
  let waitCalls ← IO.mkRef 0
  let scheduler : Scheduler := {
    monotonicNanoseconds := do return (← clock.get) * 1_000_000
    sleepMilliseconds := fun milliseconds => clock.modify (· + milliseconds)
    waitForWake := fun wake milliseconds => do
      let call := (← waitCalls.get) + 1
      waitCalls.set call
      waits.modify (·.push milliseconds)
      if call == 1 then firstEntered.resolve ()
      let sleeper ← (Std.Async.Sleep.mk
        (Std.Time.Millisecond.Offset.ofNat 5_000)).block
      let expired ← (Std.Async.Selectable.one #[
        .case wake.selector fun _ => pure false,
        .case sleeper.selector fun _ => pure true
      ]).block
      if call == 1 && !expired then
        firstWoken.resolve ()
        awaitSignal releaseFirst "first wait release dropped"
      pure expired
    chooseRetryDelay := fun window => pure window.lowerInclusiveMilliseconds
  }
  let recorder ← BackendRecorder.create
  let runtime ← match ← openWith deterministicEncoder recorder.backend scheduler with
    | .ok runtime => pure runtime
    | .error failure => fail s!"wake runtime open failed: {repr failure}"
  awaitSignal firstEntered "worker did not enter initial wait"
  discard <| BatchProcessor.emitApplication runtime fixtureEvent
  awaitSignal firstWoken "first admission did not wake idle worker"
  clock.set 999
  releaseFirst.resolve ()
  awaitWaitCount waits 2
  let observed ← waits.get
  expectEq observed[0]! 1_000 "initial idle wait"
  expectEq observed[1]! 1
    "first admission opened a second one-second window"
  expectCloseOk (← BatchProcessor.close runtime)
    "first-admission wake close"

private def testWorkerFailureDuringFlush : IO Unit := do
  let idle ← IO.Promise.new
  let flushing ← IO.Promise.new
  let closed ← IO.Promise.new
  let recorder ← BackendRecorder.create
  let scheduler : Scheduler := {
    monotonicNanoseconds := pure 0
    chooseRetryDelay := fun window => pure window.lowerInclusiveMilliseconds
    waitForWake := fun _ _ => do
      idle.resolve ()
      awaitSignal flushing "flush did not start"
      fail "scheduler failed before dispatch"
    sleepMilliseconds := fun _ => do
      flushing.resolve ()
      awaitSignal closed "worker cleanup was not joined"
  }
  let .ok runtime ← openWith deterministicEncoder recorder.backend scheduler
    | fail "failed to start flush fixture"
  awaitSignal idle "worker did not enter the scheduler"
  let .ok prior ← TestSupport.requestFlush runtime | fail "empty flush rejected"
  expectAccepted (← BatchProcessor.emitApplication runtime fixtureEvent) "flush fixture admission"
  let .ok pending ← TestSupport.requestFlush runtime | fail "pending flush rejected"
  let caller ← IO.asTask (BatchProcessor.forceFlush runtime) .dedicated
  awaitSignal flushing "caller never started waiting"
  let result ← BatchProcessor.close runtime
  closed.resolve ()
  expectCloseError result .workerFailed "worker cleanup after failed flush"
  expectEq (← recorder.attempts.get).size 0 "emergency cleanup reached the backend"
  expectEq (← BatchProcessor.snapshot runtime).unknown 1 "emergency cleanup lost the record"
  let .ok flush ← IO.wait caller | fail "forceFlush threw"
  for report in #[flush, ← TestSupport.awaitFlushUntil runtime pending 10] do
    let .error .workerStopped := report | fail s!"worker failure hidden by settlement: {repr report}"
  let .error .workerStopped ← BatchProcessor.forceFlush runtime
    | fail "subsequent flush lost the terminal failure"
  expect (← TestSupport.awaitFlushUntil runtime prior 10 |>.map Except.isOk)
    "later worker failure invalidated a completed cutoff"

private def testWorkerFatalAndSleepingClose : IO Unit := do
  let fatalScheduler ← ManualScheduler.create
  fatalScheduler.failSleep.set true
  let fatalRecorder ← BackendRecorder.create
  let fatalRuntime ← match ← openWith deterministicEncoder fatalRecorder.backend
      fatalScheduler.effects with
    | .ok runtime => pure runtime
    | .error failure => fail s!"fatal worker open failed: {repr failure}"
  awaitWorkerStopped fatalRuntime
  let fatalSnapshot ← BatchProcessor.snapshot fatalRuntime
  expectEq fatalSnapshot.phase Phase.draining
    "fatal sleeper did not fail closed"
  match ← BatchProcessor.emitApplication
      fatalRuntime fixtureEvent with
  | .rejected .notAccepting => pure ()
  | _ => fail "fatal worker continued accepting records"
  expectCloseError (← BatchProcessor.close fatalRuntime)
    .workerFailed "fatal worker close classification"
  expectEq (← fatalRecorder.closeCalls.get) 1
    "fatal worker close omitted or duplicated channel cleanup"
  expectCloseError (← BatchProcessor.close fatalRuntime)
    .workerFailed "fatal worker cached close classification"
  expectEq (← fatalRecorder.closeCalls.get) 1
    "fatal worker cached close retried channel cleanup"
  expectEq (← BatchProcessor.snapshot fatalRuntime).phase
    Phase.closed
    "fatal worker error did not complete supervisor cleanup"

  let delayCalls ← IO.mkRef (#[] : Array Nat)
  let sleepingScheduler : Scheduler := {
    monotonicNanoseconds := IO.monoNanosNow
    sleepMilliseconds := fun milliseconds => do
      delayCalls.modify (·.push milliseconds)
      IO.sleep 10
    waitForWake := fun _ milliseconds => do
      delayCalls.modify (·.push milliseconds)
      IO.sleep 10
      pure true
    chooseRetryDelay := fun window => pure window.lowerInclusiveMilliseconds
  }
  let sleepingRecorder ← BackendRecorder.create
  let sleepingRuntime ← match ← openWith deterministicEncoder
      sleepingRecorder.backend sleepingScheduler with
    | .ok runtime => pure runtime
    | .error failure => fail s!"sleeping worker open failed: {repr failure}"
  awaitDelay delayCalls
  let some firstDelay := (← delayCalls.get)[0]?
    | fail "worker delay observation missing"
  expectEq firstDelay workerWakeMilliseconds "worker wake was not one second"
  expectCloseOk (← BatchProcessor.close sleepingRuntime)
    "sleeping worker close"
  expectEq (← BatchProcessor.snapshot sleepingRuntime).phase
    Phase.closed
    "sleeping worker close did not finish"

private def awaitCloseTask
    (task : Task (Except IO.Error (Except CloseError Unit))) : IO Unit := do
  match ← IO.wait task with
  | .ok result => expectCloseOk result "concurrent close task"
  | .error error => fail s!"concurrent close task raised: {error}"

private def testConcurrentCloseJoinsOnce : IO Unit := do
  let scheduler ← ManualScheduler.create
  let closeCalls ← IO.mkRef 0
  let backend : Backend := {
    send := fun _ _ => pure { outcome := .success }
    close := do
      closeCalls.modify (· + 1)
      IO.sleep 10
      pure (.ok ())
  }
  let runtime ← TestSupport.createManual deterministicEncoder backend scheduler.effects
  let first ← IO.asTask (BatchProcessor.close runtime)
    Task.Priority.dedicated
  let second ← IO.asTask (BatchProcessor.close runtime)
    Task.Priority.dedicated
  awaitCloseTask first
  awaitCloseTask second
  expectEq (← closeCalls.get) 1 "concurrent close retried channel effect"
  expectCloseOk (← BatchProcessor.close runtime)
    "cached third close"
  expectEq (← closeCalls.get) 1 "cached close retried channel effect"

  let fallbackScheduler ← ManualScheduler.create
  let fallbackRecorder ← BackendRecorder.create
  let fallbackEffects := fallbackScheduler.effects (beforeCloseTask :=
    throw (IO.userError "secret-close-task-allocation"))
  let fallbackRuntime ← TestSupport.createManual deterministicEncoder fallbackRecorder.backend fallbackEffects
  expectCloseOk (← BatchProcessor.close fallbackRuntime)
    "close-task synchronous fallback"
  expectEq (← fallbackRecorder.closeCalls.get) 1
    "close-task fallback duplicated channel close"

  let publicationScheduler ← ManualScheduler.create
  let publicationHookEntered ← IO.Promise.new
  let publicationHookRelease ← IO.Promise.new
  let publicationEntered ← IO.Promise.new
  let publicationRelease ← IO.Promise.new
  let publicationCloseCalls ← IO.mkRef 0
  let publicationBackend : Backend := {
    send := fun _ _ => pure { outcome := .success }
    close := do
      publicationCloseCalls.modify (· + 1)
      publicationEntered.resolve ()
      awaitSignal publicationRelease
        "publication-failure backend close was not released"
      pure (.ok ())
  }
  let publicationEffects := publicationScheduler.effects
    (beforeCloseTaskPublication := do
      publicationHookEntered.resolve ()
      awaitSignal publicationHookRelease
        "close-task publication hook was not released"
      throw (IO.userError "secret-close-task-publication"))
  let publicationRuntime ← TestSupport.createManual deterministicEncoder publicationBackend publicationEffects
  expect (!(← TestSupport.hasRetainedCloseTask publicationRuntime))
    "unclaimed runtime invented a retained close task"
  let publicationFirst ← IO.asTask
    (BatchProcessor.close publicationRuntime)
    Task.Priority.dedicated
  awaitSignal publicationHookEntered
    "close-task publication hook did not begin"
  expectEq (← publicationCloseCalls.get) 0
    "close task ran before its exact handle was published"
  publicationHookRelease.resolve ()
  awaitSignal publicationEntered
    "publication-failure backend close did not begin"
  expect (← TestSupport.hasRetainedCloseTask publicationRuntime)
    "publication failure lost the exact detached close task"
  let publicationSecond ← IO.asTask
    (BatchProcessor.close publicationRuntime)
    Task.Priority.dedicated
  expectEq (← publicationCloseCalls.get) 1
    "close-task publication failure duplicated channel close"
  publicationRelease.resolve ()
  awaitCloseTask publicationFirst
  awaitCloseTask publicationSecond
  expectEq (← publicationCloseCalls.get) 1
    "joined publication failure retried channel close"

private def testBackendCloseFailureRetainsRuntime : IO Unit := do
  let scheduler ← ManualScheduler.create
  let recorder ← BackendRecorder.create
  recorder.failClose.set true
  let runtime ← manualRuntime recorder scheduler

  expectCloseError (← BatchProcessor.close runtime)
    .backendCloseFailed "backend close failure classification"
  let failed ← BatchProcessor.snapshot runtime
  expectEq failed.phase Phase.draining
    "backend close failure terminalized the runtime cleanly"
  expect failed.channelOwned
    "backend close failure erased the logical channel owner"
  expect (!failed.workerOwned && failed.resident == 0)
    "backend close failure retained unrelated worker or record custody"
  match ← BatchProcessor.emitApplication runtime fixtureEvent with
  | .rejected .notAccepting => pure ()
  | _ => fail "backend close failure reopened runtime admission"

  expectCloseError (← BatchProcessor.close runtime)
    .backendCloseFailed "cached backend close failure classification"
  expectEq (← recorder.closeCalls.get) 1
    "cached backend close failure retried the ambiguous close effect"
  let cached ← BatchProcessor.snapshot runtime
  expectEq cached.phase Phase.draining
    "cached backend close failure terminalized the runtime cleanly"
  expect cached.channelOwned
    "cached backend close failure erased the logical channel owner"

private def testPendingCloseThenAmbiguousFailure : IO Unit := do
  let attempts ← IO.mkRef 0
  let backend : Backend := {
    send := fun _ _ => fail "unexpected export during close"
    close := do
      attempts.modify (· + 1)
      if (← attempts.get) == 1 then return .error .pending
      throw (IO.userError "ambiguous close")
  }
  let runtime ← TestSupport.createManual deterministicEncoder backend .production
  expectCloseError (← BatchProcessor.close runtime) .backendClosePending "pending cleanup"
  for _ in [:2] do
    expectCloseError (← BatchProcessor.close runtime) .backendCloseFailed "ambiguous cleanup"
  expectEq (← attempts.get) 2 "ambiguous cleanup reused pending authorization"

private def testOpenFailureRetainsExactOwner : IO Unit := do
  let allocationScheduler ← ManualScheduler.create
  let allocationRecorder ← BackendRecorder.create
  allocationRecorder.failClose.set true
  let allocationEffects := allocationScheduler.effects
    (throw (IO.userError "secret-runtime-allocation"))
  let allocationFailure ← match ← openWith deterministicEncoder
      allocationRecorder.backend allocationEffects with
    | .ok runtime =>
        discard <| BatchProcessor.close runtime
        fail "injected runtime allocation unexpectedly succeeded"
    | .error failure => pure failure
  expectEq allocationFailure.error OpenError.runtimeAllocation
    "runtime-allocation error classification"
  expect allocationFailure.hasRetainedOwner
    "runtime-allocation failure erased backend owner"
  expect (!(reprStr allocationFailure).contains "secret")
    "open failure rendered injected details"
  let some allocationOwner := allocationFailure.retainedOwner?
    | fail "missing retained allocation owner"
  match ← allocationOwner.close with
  | .error .backendCloseFailed => pure ()
  | result => fail s!"ambiguous allocation owner mismatch: {repr result}"
  expectEq (← allocationRecorder.closeCalls.get) 1
    "ambiguous allocation close was retried"

  let taskScheduler ← ManualScheduler.create
  let taskRecorder ← BackendRecorder.create
  taskRecorder.failClose.set true
  let taskEffects := taskScheduler.effects (beforeWorkerTask :=
    throw (IO.userError "secret-worker-task"))
  let taskFailure ← match ← openWith deterministicEncoder
      taskRecorder.backend taskEffects with
    | .ok runtime =>
        discard <| BatchProcessor.close runtime
        fail "injected worker allocation unexpectedly succeeded"
    | .error failure => pure failure
  expectEq taskFailure.error OpenError.workerTask
    "worker-task error classification"
  let some taskOwner := taskFailure.retainedOwner?
    | fail "worker-task failure erased runtime owner"
  match ← taskOwner.close with
  | .error .backendCloseFailed => pure ()
  | result => fail s!"retained runtime close mismatch: {repr result}"
  expectEq (← taskRecorder.closeCalls.get) 1
    "retained runtime retried ambiguous channel close"

def run : IO Unit := do
  testImmutableRetryAndTruthfulFlush
  testForceFlushSpansResidualBatch
  testEmptyFlushDoesNotForceFutureAdmission
  testEncoderFailureSettlesUnknown
  testNaNValuesDoNotPreventClaim
  testPreparedBatchTracksExactPrefix
  testReentrantClock
  testClockBackendAndSleepFailures
  testOverDeadlineBackendCannotWin
  testThrottleDuringClose
  testFractionalThrottle
  testForceFlushTimeout
  testLateFlushCompletionCannotWin
  testFirstAdmissionStartsOneWindow
  testWorkerFailureDuringFlush
  testWorkerFatalAndSleepingClose
  testConcurrentCloseJoinsOnce
  testBackendCloseFailureRetainsRuntime
  testPendingCloseThenAmbiguousFailure
  testOpenFailureRetainsExactOwner

end OpenTelemetry.SDK.Logs.Test.BatchProcessor

def main : IO Unit :=
  OpenTelemetry.SDK.Logs.Test.BatchProcessor.run
