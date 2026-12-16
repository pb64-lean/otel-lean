import OpenTelemetry.Export.Otlp.Grpc.Logs
import OpenTelemetry.Export.Otlp.Grpc.Test.RetryDetails

namespace OpenTelemetry.Export.Otlp.Grpc.Test.Logs

open OpenTelemetry.SDK.Logs.Batch
open OpenTelemetry.SDK.Logs
open OpenTelemetry.Export.Otlp.Grpc.Logs

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def fixtureChannelConfiguration :
    IO _root_.Grpc.ManagedChannel.Config := do
  let endpoint ← match _root_.Grpc.Endpoint.parse
      "http://127.0.0.1:7233" with
    | .ok endpoint => pure endpoint
    | .error error => fail s!"OTLP close endpoint failed: {repr error}"
  pure { endpoint }

private def awaitSignal
    (signal : IO.Promise Unit) (detail : String) : IO Unit := do
  let some () ← IO.wait signal.result?
    | fail detail

private def statusCases : Array
    (_root_.Grpc.Code × OpenTelemetry.SDK.Logs.Batch.StatusCode) := #[
  (.ok, .ok),
  (.cancelled, .cancelled),
  (.unknown, .unknown),
  (.invalidArgument, .invalidArgument),
  (.deadlineExceeded, .deadlineExceeded),
  (.notFound, .notFound),
  (.alreadyExists, .alreadyExists),
  (.permissionDenied, .permissionDenied),
  (.resourceExhausted, .resourceExhausted),
  (.failedPrecondition, .failedPrecondition),
  (.aborted, .aborted),
  (.outOfRange, .outOfRange),
  (.unimplemented, .unimplemented),
  (.internal, .internal),
  (.unavailable, .unavailable),
  (.dataLoss, .dataLoss),
  (.unauthenticated, .unauthenticated)
]

private def testStatusProjection : IO Unit := do
  expectEq statusCases.size 17 "gRPC status vocabulary size"
  for (code, expected) in statusCases do
    expectEq (statusCode code) expected s!"gRPC status {code.toNat}"
    let peerError : Error :=
      .rpc (_root_.Grpc.Status.error code "collector-controlled secret")
    expectEq peerError.statusCode? (some expected)
      s!"peer status projection {code.toNat}"
    expectEq peerError.toOutcome (.status expected)
      s!"peer outcome projection {code.toNat}"
    let retryable := match code with
      | .cancelled | .deadlineExceeded | .aborted | .outOfRange | .unavailable | .dataLoss => true
      | _ => false
    expectEq expected.retryable retryable s!"OTLP status retry policy {code.toNat}"
    expect (!(toString (repr peerError)).contains "collector-controlled secret")
      "peer description escaped bounded rendering"
  expectEq (Error.toOutcome .actionFailed) (.status .unavailable)
    "pre-call action ambiguity"
  expectEq (Error.toOutcome .callActionFailed) (.status .unavailable)
    "post-call action ambiguity"
  expectEq (Error.toOutcome .localDeadlineExceeded) .overallDeadlineExpired
    "local deadline"
  expectEq (Error.toOutcome .ownerCancelled) .overallDeadlineExpired
    "owner cancellation"
  expectEq (Error.toOutcome .cleanupUncertain) .exception
    "cleanup uncertainty"

private def testResourceExhaustion : IO Unit := do
  let exhausted := _root_.Grpc.Status.resourceExhausted "google.rpc.RetryInfo"
  let details ← retryDetails
  let throttled : Error := .rpc exhausted (some details)
  expectEq throttled.statusCode? (some .resourceExhaustedWithRetryInfo) "typed status projection"
  expectEq throttled.toOutcome (.status .resourceExhaustedWithRetryInfo) "typed retry signal"
  expect (Retry.classify .resourceExhausted (some details)).retryable "RetryInfo was not retryable"
  for invalid in #[ByteArray.empty, ⟨#[255]⟩, ← retryDetails (code := 14),
      ← retryDetails (typeUrl := "type.googleapis.com/google.rpc.BadRequest"),
      ← retryDetails (payload := some ⟨#[255]⟩)] do
    expectEq (Error.toOutcome (.rpc exhausted (some invalid))) (.status .resourceExhausted)
      "malformed, unrelated or inconsistent details enabled replay"
  expectEq (Error.toOutcome (.rpc (.invalidArgument "bad request") (some details)))
    (.status .invalidArgument) "details overrode permanent status"

private def testDeadlineConversion : IO Unit := do
  expectEq (remainingDeadlineSeconds 0) 0 "zero deadline"
  expectEq (remainingDeadlineSeconds 1) 1 "one millisecond deadline"
  expectEq (remainingDeadlineSeconds 999) 1 "subsecond deadline"
  expectEq (remainingDeadlineSeconds 1_000) 1 "exact second deadline"
  expectEq (remainingDeadlineSeconds 1_001) 2 "ceiling deadline"
  expectEq (remainingDeadlineSeconds 10_000) 10 "batch deadline"

private def testResponseProjection : IO Unit := do
  expectEq (outcomeOfExportResult {
    partialSuccessPresent := false
    rejectedLogRecords := 0
    errorMessagePresent := false
  }) .success "absent partial-success envelope"
  expectEq (outcomeOfExportResult {
    partialSuccessPresent := true
    rejectedLogRecords := 0
    errorMessagePresent := true
  }) (.partialSuccess 0) "present empty partial-success envelope"
  expectEq (outcomeOfExportResult {
    partialSuccessPresent := true
    rejectedLogRecords := 7
    errorMessagePresent := true
  }) (.partialSuccess 7) "partial rejection count"

private def testTrustedClient : IO Unit := do
  let some deadline := _root_.Grpc.RpcDeadline.ofSeconds? 3
    | fail "valid test deadline was rejected"
  let request := ByteArray.mk #[1, 2, 3, 4]
  let called ← IO.mkRef false
  let client := Client.ofTrustedInvoker {
    invoke := fun method actualDeadline cancellation actualRequest => do
      expect (decide (method = OpenTelemetry.Export.Otlp.Logs.exportMethod))
        "client invoked the wrong OTLP method"
      expectEq actualDeadline deadline "client changed the deadline"
      expect cancellation.isNone "client added cancellation"
      expect (actualRequest == request) "client changed immutable bytes"
      called.set true
      pure (.ok {
        partialSuccessPresent := false
        rejectedLogRecords := 0
        errorMessagePresent := false
      })
  }
  match ← client.exportLogs deadline none request with
  | .error _ => fail "trusted client invocation failed"
  | .ok result =>
      expectEq (outcomeOfExportResult result) .success
        "trusted client response"
  expect (← called.get) "trusted client seam was not invoked"

private def testExactCancellationAndDisarm : IO Unit := do
  let deadlines ← IO.mkRef (#[] : Array Nat)
  let observedCancellation ← IO.mkRef (none : Option Cancellation)
  let waitingClient := Client.ofTrustedInvoker {
    invoke := fun _ deadline cancellation _ => do
      deadlines.modify (·.push deadline.seconds)
      observedCancellation.set cancellation
      let some cancellation := cancellation
        | pure (.error .actionFailed)
      cancellation.wait
      pure (.error .ownerCancelled)
  }
  let started ← IO.monoMsNow
  expectEq (← TestSupport.send waitingClient (ByteArray.mk #[1]) 1).outcome
    ExportOutcome.overallDeadlineExpired
    "exact-millisecond cancellation outcome"
  expect ((← IO.monoMsNow) - started < 1_000)
    "one-millisecond cancellation was not prompt"
  expectEq (← deadlines.get) #[1] "ceiling gRPC fallback deadline"
  let some cancellation := ← observedCancellation.get
    | fail "production send omitted its cancellation owner"
  expect (← cancellation.isCancelled)
    "exact deadline did not cancel the trusted invocation"

  let completedCancellation ← IO.mkRef (none : Option Cancellation)
  let completedClient := Client.ofTrustedInvoker {
    invoke := fun _ _ cancellation _ => do
      completedCancellation.set cancellation
      pure (.ok {
        partialSuccessPresent := false
        rejectedLogRecords := 0
        errorMessagePresent := false
      })
  }
  expectEq (← TestSupport.send completedClient (ByteArray.mk #[2]) 50).outcome
    ExportOutcome.success "completed export lost to its later timer"
  let some completed := ← completedCancellation.get
    | fail "completed export omitted its cancellation owner"
  expect (!(← completed.isCancelled))
    "completed export was cancelled before disarm"
  IO.sleep 60
  expect (!(← completed.isCancelled))
    "deadline task escaped after completed export"

  let partialClient := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ => pure (.ok {
      partialSuccessPresent := true
      rejectedLogRecords := 0
      errorMessagePresent := false
    })
  }
  expectEq (← TestSupport.send partialClient (ByteArray.mk #[3]) 50).outcome
    (ExportOutcome.partialSuccess 0)
    "present empty partial-success envelope was collapsed"
  let failedTimer := fun (_ : Nat) (_ disarm : Cancellation) => do
    disarm.wait
    fail "injected timer failure"
  expectEq (← TestSupport.sendWithTimer failedTimer partialClient .empty 50).outcome
    (ExportOutcome.partialSuccess 0) "timer failure replaced partial success"

private def testRetryScheduling : IO Unit := do
  for code in #[_root_.Grpc.Code.resourceExhausted, .unavailable] do
    for excessive in #[false, true] do
      let now ← IO.mkRef 0
      let waits ← IO.mkRef (#[] : Array Nat)
      let attempts ← IO.mkRef (#[] : Array (Nat × Nat))
      let details ← retryDetails (code := code.toNat.toInt32) (seconds := 5) (nanos := 1)
      let client := Client.ofTrustedInvoker {
        invoke := fun _ deadline _ _ => do
          let start ← now.get
          attempts.modify (·.push (start, deadline.seconds))
          if (← attempts.get).size == 1 then
            if excessive then now.set 5_000
            return .error (.rpc (.error code "busy") (some details))
          return .ok {
            partialSuccessPresent := false, rejectedLogRecords := 0, errorMessagePresent := false }
      }
      let scheduler := { BatchProcessor.Scheduler.production with
        monotonicNanoseconds := do return (← now.get) * 1_000_000
        chooseRetryDelay := fun window => pure window.lowerInclusiveMilliseconds
        sleepMilliseconds := fun ms => do
          waits.modify (·.push ms)
          now.modify (· + ms) }
      let processor ← BatchProcessor.TestSupport.createManual ⟨fun _ => .ok ⟨#[1]⟩⟩
        { send := TestSupport.send client, close := pure (.ok ()) } scheduler
      discard <| BatchProcessor.emitApplication processor {}
      -- Closing drains the batch through the production retry loop.
      let .ok () ← BatchProcessor.close processor | fail "log retry drain failed"
      let state ← BatchProcessor.snapshot processor
      if excessive then
        expectEq (← attempts.get) #[(0, 10)] "log replay exceeded the remaining deadline"
        expectEq (← waits.get) #[] "log processor slept for an impossible retry"
        expectEq state.unknown 1 "excessive log hint did not settle at the deadline"
      else
        expectEq (← waits.get) #[5_001] "log retry shortened the server delay"
        expectEq (← attempts.get) #[(0, 10), (5_001, 5)] "log retry reset its budget"
        expectEq state.acknowledged 1 "delayed log retry was not acknowledged"

private def testThrottleAcrossBatches : IO Unit := do
  let now ← IO.mkRef 0
  let attempts ← IO.mkRef (#[] : Array (Nat × Nat))
  let details ← retryDetails (code := 14) (seconds := 30) (nanos := 0)
  let client := Client.ofTrustedInvoker {
    invoke := fun _ deadline _ _ => do
      let start ← now.get
      attempts.modify (·.push (start, deadline.seconds))
      if (← attempts.get).size ≤ 2 then
        return .error (.rpc (.error .unavailable "busy") (some details))
      return .ok {
        partialSuccessPresent := false, rejectedLogRecords := 0, errorMessagePresent := false }
  }
  let scheduler := { BatchProcessor.Scheduler.production with
    monotonicNanoseconds := do return (← now.get) * 1_000_000
    chooseRetryDelay := fun window => pure window.lowerInclusiveMilliseconds
    sleepMilliseconds := fun ms => now.modify (· + ms) }
  let processor ← BatchProcessor.TestSupport.createManual ⟨fun _ => .ok ⟨#[1]⟩⟩
    { send := TestSupport.send client, close := pure (.ok ()) } scheduler
  for _ in [:1025] do
    let .accepted _ ← BatchProcessor.emitApplication processor {}
      | fail "throttle fixture rejected a record"
  let .ok ticket ← BatchProcessor.TestSupport.requestFlush processor
    | fail "throttle flush request failed"
  for time in #[0, 30_000] do
    expect (← BatchProcessor.TestSupport.pumpScheduledOne processor) "eligible full batch stayed queued"
    expect (!(← BatchProcessor.TestSupport.pumpOne processor)) "forced batch bypassed throttling"
    now.set (time + 29_999)
    expect (!(← BatchProcessor.TestSupport.pumpScheduledOne processor)) "collector delay shortened"
    expect (!(← BatchProcessor.TestSupport.flushComplete processor ticket)) "queued tail cleared early"
    now.set (time + 30_000)
  expect (← BatchProcessor.TestSupport.pumpScheduledOne processor) "eligible tail stayed queued"
  expectEq (← attempts.get) #[(0, 10), (30_000, 10), (60_000, 10)] "collector throttle across batches"
  let state ← BatchProcessor.snapshot processor
  expectEq state.unknown 1024 "throttled batch accounting"
  expectEq state.acknowledged 1 "tail acknowledgement"
  expect (← BatchProcessor.TestSupport.flushComplete processor ticket) "throttled prefix did not clear"
  let .ok () ← BatchProcessor.close processor | fail "throttle close failed"

private def testBoundedManagedChannelClose : IO Unit := do
  let configuration ← fixtureChannelConfiguration
  let forbiddenDependencies
      (beforeClaimedCloseTask : IO Unit := pure ()) :
      _root_.Grpc.ManagedChannel.Dependencies Nat := {
    resolve := fun _ => fail "idle OTLP close unexpectedly resolved"
    loadTrust := fail "idle OTLP close unexpectedly loaded trust"
    connector := {
      connect := fun _ _ => fail "idle OTLP close unexpectedly connected"
      selectedAlpn := fun _ =>
        fail "idle OTLP close unexpectedly queried ALPN"
      close := fun _ =>
        fail "idle OTLP close unexpectedly closed a resource"
    }
    beforeClaimedCloseTask
  }

  -- Only authoritative clean settlement maps to backend success.
  let clean ← _root_.Grpc.ManagedChannel.createWith
    forbiddenDependencies configuration
  match ← TestSupport.closeManagedChannelWithin clean 1_000 with
  | .ok () => pure ()
  | .error _ => fail "clean managed-channel close mapped to failure"
  expectEq (← clean.phase) _root_.Grpc.ChannelLease.Phase.closed
    "clean managed-channel close did not settle terminally"

  -- Recover unpublished driver custody before the processor caches its result.
  let transientAttempts ← IO.mkRef 0
  let recovering ← _root_.Grpc.ManagedChannel.createWith
    (forbiddenDependencies do
      transientAttempts.modify (· + 1)
      if (← transientAttempts.get) < 3 then
        throw (IO.userError "transient OTLP close-driver failure"))
    configuration
  let backendCalls ← IO.mkRef 0
  let backend : Backend := {
    send := fun _ _ => fail "idle OTLP close unexpectedly sent a batch"
    close := do
      backendCalls.modify (· + 1)
      TestSupport.closeManagedChannelWithin recovering 1_000
  }
  let runtime ← OpenTelemetry.SDK.Logs.BatchProcessor.TestSupport.createManual
    ⟨fun _ => .error ()⟩ backend OpenTelemetry.SDK.Logs.BatchProcessor.Scheduler.production
  for _ in [0:2] do
    match ← OpenTelemetry.SDK.Logs.BatchProcessor.close runtime with
    | .ok () => pure ()
    | .error error => fail s!"bounded close recovery failed: {error}"
  expectEq (← recovering.phase) _root_.Grpc.ChannelLease.Phase.closed
    "bounded recovery did not settle the channel"
  expectEq (← transientAttempts.get) 3 "bounded recovery driver attempts"
  expectEq (← backendCalls.get) 1 "bounded recovery repeated the backend close"

  -- Keep allocation broken across an entire processor observation. Recovery
  -- must come from another processor close on the same channel generation.
  let driverAttempts ← IO.mkRef 0
  let unavailable ← IO.mkRef true
  let missingDriver ← _root_.Grpc.ManagedChannel.createWith
    (forbiddenDependencies do
      driverAttempts.modify (· + 1)
      if ← unavailable.get then
        throw (IO.userError "deterministic OTLP close-driver failure"))
    configuration
  let .ok processor ← BatchProcessor.openWith ⟨fun _ => .error ()⟩ {
      send := fun _ _ => fail "idle processor sent a batch"
      close := TestSupport.closeManagedChannelWithin missingDriver 200 }
    | fail "could not open close-recovery processor"
  match ← BatchProcessor.close processor with
  | .error .backendClosePending => pure ()
  | result => fail s!"expected pending driver after first budget: {repr result}"
  let attempts ← driverAttempts.get
  expect (attempts > 0) "processor never attempted driver allocation"
  let draining ← BatchProcessor.snapshot processor
  expect (draining.phase == .draining && draining.channelOwned && !draining.workerOwned)
    "pending close lost channel custody or retained the worker"
  expect (← _root_.Grpc.ManagedChannel.TestSupport.closeNeedsOwner
    missingDriver) "needs-driver close erased driver custody"
  expect (!(← _root_.Grpc.ManagedChannel.TestSupport.hasRetainedCloseTask
    missingDriver)) "needs-driver close invented a detached task"
  unavailable.set false
  for _ in [:2] do
    match ← BatchProcessor.close processor with
    | .ok () => pure ()
    | .error error => fail s!"processor did not recover driver custody: {error}"
  expectEq (← driverAttempts.get) (attempts + 1) "recovery must publish exactly one driver"
  expectEq (← missingDriver.phase) _root_.Grpc.ChannelLease.Phase.closed
    "recovered driver did not settle the channel"
  let closed ← BatchProcessor.snapshot processor
  expect (closed.phase == .closed && !closed.channelOwned)
    "processor remained in draining after driver recovery"

  let destinations ← match ← _root_.Grpc.NameResolver.resolveWith
      (fun _ _ => pure (.ok #["127.0.0.1"])) configuration.endpoint with
    | .ok destinations => pure destinations
    | .error error => fail s!"OTLP close address refinement failed: {error}"

  -- Deadline expiry retains the detached task and exact resource generation.
  let closeEntered ← IO.Promise.new
  let allowClose ← IO.Promise.new
  let closeCalls ← IO.mkRef 0
  let blockedDependencies : _root_.Grpc.ManagedChannel.Dependencies Nat := {
    resolve := fun _ => pure (.ok destinations)
    loadTrust := fail "plaintext OTLP close loaded trust"
    connector := {
      connect := fun _ register => do
        let some receipt ← register 4_201
          | fail "OTLP close resource registration was rejected"
        pure (.connected receipt)
      selectedAlpn := fun _ => fail "plaintext OTLP close queried ALPN"
      close := fun resource => do
        expectEq resource 4_201 "OTLP close received the wrong resource"
        closeCalls.modify (· + 1)
        closeEntered.resolve ()
        awaitSignal allowClose "blocked OTLP transport close was not released"
    }
  }
  let blocked ← _root_.Grpc.ManagedChannel.createWith
    blockedDependencies configuration
  let initialized : Except _root_.Grpc.CallError Unit ←
    blocked.unaryWith fun _ _ =>
      pure (.ok () : Except _root_.Grpc.UnaryCall.Error Unit)
  match initialized with
  | .ok () => pure ()
  | result => fail s!"OTLP close channel initialization failed: {repr result}"
  match ← TestSupport.closeManagedChannelWithin blocked 0 with
  | .error .pending => pure ()
  | _ => fail "still-closing managed-channel close lost pending custody"
  awaitSignal closeEntered "OTLP transport close did not begin"
  expect (← _root_.Grpc.ManagedChannel.TestSupport.hasRetainedCloseTask
    blocked) "still-closing close discarded its detached task"
  expectEq (← closeCalls.get) 1
    "still-closing close duplicated transport cleanup"
  allowClose.resolve ()
  match ← blocked.close with
  | .ok () => pure ()
  | result => fail s!"blocked managed-channel close did not settle: {repr result}"
  expectEq (← closeCalls.get) 1
    "joining blocked close retried transport cleanup"

  -- Terminal transport failure remains cached without a second close effect.
  let failedCloseCalls ← IO.mkRef 0
  let failingDependencies : _root_.Grpc.ManagedChannel.Dependencies Nat := {
    resolve := fun _ => pure (.ok destinations)
    loadTrust := fail "failing plaintext OTLP close loaded trust"
    connector := {
      connect := fun _ register => do
        let some receipt ← register 4_202
          | fail "failing OTLP resource registration was rejected"
        pure (.connected receipt)
      selectedAlpn := fun _ => fail "failing plaintext OTLP close queried ALPN"
      close := fun resource => do
        expectEq resource 4_202 "failing OTLP close received wrong resource"
        failedCloseCalls.modify (· + 1)
        throw (IO.userError "deterministic OTLP transport close failure")
    }
  }
  let failing ← _root_.Grpc.ManagedChannel.createWith
    failingDependencies configuration
  let initialized : Except _root_.Grpc.CallError Unit ←
    failing.unaryWith fun _ _ =>
      pure (.ok () : Except _root_.Grpc.UnaryCall.Error Unit)
  match initialized with
  | .ok () => pure ()
  | result => fail s!"failing OTLP channel initialization failed: {repr result}"
  for _ in [0:2] do
    match ← TestSupport.closeManagedChannelWithin failing 1_000 with
    | .error .failed => pure ()
    | _ => fail "terminal transport close failure was not final"
  match ← failing.close with
  | .error .transport => pure ()
  | result => fail s!"terminal OTLP close evidence changed: {repr result}"
  expectEq (← failedCloseCalls.get) 1
    "terminal managed-channel close observation retried cleanup"
  let inventory ← _root_.Grpc.ManagedChannel.TestSupport.cleanupInventory
    failing
  expectEq inventory.channelOwners 1
    "terminal managed-channel close erased exact resource custody"

def run : IO Unit := do
  testStatusProjection
  testRetryDetails
  testResourceExhaustion
  testDeadlineConversion
  testResponseProjection
  testTrustedClient
  testExactCancellationAndDisarm
  testRetryScheduling
  testThrottleAcrossBatches
  testBoundedManagedChannelClose

end OpenTelemetry.Export.Otlp.Grpc.Test.Logs

def main : IO Unit :=
  OpenTelemetry.Export.Otlp.Grpc.Test.Logs.run
