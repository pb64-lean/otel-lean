import OpenTelemetry.Export.Otlp.Grpc.Logs

namespace OpenTelemetry.Export.Otlp.Grpc.Test.Logs

open OpenTelemetry.SDK.Logs.Batch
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
  expectEq (← TestSupport.send waitingClient (ByteArray.mk #[1]) 1)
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
  expectEq (← TestSupport.send completedClient (ByteArray.mk #[2]) 50)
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
  expectEq (← TestSupport.send partialClient (ByteArray.mk #[3]) 50)
    (ExportOutcome.partialSuccess 0)
    "present empty partial-success envelope was collapsed"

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
  | .error () => fail "clean managed-channel close mapped to failure"
  expectEq (← clean.phase) _root_.Grpc.ChannelLease.Phase.closed
    "clean managed-channel close did not settle terminally"

  -- A failed detached-driver allocation retains structural close custody.
  let driverAttempts ← IO.mkRef 0
  let missingDriver ← _root_.Grpc.ManagedChannel.createWith
    (forbiddenDependencies do
      driverAttempts.modify (· + 1)
      throw (IO.userError "deterministic OTLP close-driver failure"))
    configuration
  match ← TestSupport.closeManagedChannelWithin missingDriver 1_000 with
  | .error () => pure ()
  | .ok () => fail "needs-driver managed-channel close mapped to success"
  expect (← _root_.Grpc.ManagedChannel.TestSupport.closeNeedsOwner
    missingDriver) "needs-driver close erased driver custody"
  expect (!(← _root_.Grpc.ManagedChannel.TestSupport.hasRetainedCloseTask
    missingDriver)) "needs-driver close invented a detached task"
  match ← missingDriver.close with
  | .ok () => pure ()
  | result => fail s!"joining close did not recover driver custody: {repr result}"
  expectEq (← driverAttempts.get) 2
    "joining close changed the exact driver-attempt count"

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
  | .error () => pure ()
  | .ok () => fail "still-closing managed-channel close mapped to success"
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
    | .error () => pure ()
    | .ok () => fail "terminal transport close failure mapped to success"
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
  testDeadlineConversion
  testResponseProjection
  testTrustedClient
  testExactCancellationAndDisarm
  testBoundedManagedChannelClose

end OpenTelemetry.Export.Otlp.Grpc.Test.Logs

def main : IO Unit :=
  OpenTelemetry.Export.Otlp.Grpc.Test.Logs.run
