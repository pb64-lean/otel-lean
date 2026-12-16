import OpenTelemetry.Export.Otlp.Grpc.Signals
import OpenTelemetry.Export.Otlp.Grpc.Test.RetryDetails

open OpenTelemetry
open OpenTelemetry.Export.Otlp.Grpc.Signals

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do throw (IO.userError detail)

private def spanName? (bytes : ByteArray) : Option String := do
  let request ← (_root_.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest.decode bytes).toOption
  let resource ← request.resource_spans[0]?
  let scope ← resource.scope_spans[0]?
  let span ← scope.spans[0]?
  return span.name

/-- Fail the first one-span batch and observe how the provider drains both
that batch and the following span through the real OTLP exporter. -/
private def testSettlement (label : String) (retry : Bool)
    (failure : _root_.Grpc.Cancellation → IO _root_.Grpc.CallError)
    (timeoutMs : Nat := 10_000) : IO Unit := do
  let requests ← IO.mkRef (#[] : Array ByteArray)
  let client : Client := {
    invoke := fun _ _ _ cancellation bytes => do
      requests.modify (·.push bytes)
      if (← requests.get).size == 1 then return .error (← failure cancellation)
      return .ok {}
  }
  let provider ← SDK.Trace.Provider.create { maxBatchSize := 1 } {
    nowUnixNano := pure 100
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
  } (client.traceExporter timeoutMs)
  let first ← provider.tracer.start "large" {
    attributes := #[.bytes "payload" ⟨Array.replicate 1024 0⟩]
  }
  first.finish
  (← provider.tracer.start "next" {}).finish
  expect (!(← provider.flush).isOk) s!"{label} was silently acknowledged"
  let failed : SDK.Trace.Statistics := {
    accepted := 2, failures := 1, rejected := if retry then 0 else 1
  }
  expect ((← provider.statistics) == failed) s!"{label} settled the failed batch incorrectly"
  expect ((← provider.shutdown).isOk) s!"{label} blocked shutdown"
  expect ((← provider.statistics) == { failed with exported := 2 - failed.rejected })
    s!"{label} lost a span"
  let sent ← requests.get
  let expected := if retry then #["large", "large", "next"] else #["large", "next"]
  expect (sent.map spanName? == expected.map some) s!"{label} changed the batch order or retry count"
  if retry then
    expect (sent[0]? == sent[1]?) s!"{label} replayed different bytes"

private def testThrottle (code : _root_.Grpc.Code) (excessive : Bool) : IO Unit := do
  let now ← IO.mkRef 0
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let calls ← IO.mkRef (#[] : Array (Nat × Nat))
  let details ← OpenTelemetry.Export.Otlp.Grpc.Test.retryDetails
    (code := code.toNat.toInt32) (seconds := if excessive then 15 else 5) (nanos := 1)
  let client : Client := {
    invoke := fun _ _ deadline _ _ => do
      let start ← now.get
      calls.modify (·.push (start, deadline.seconds))
      if (← calls.get).size == 1 then
        return .error (.rpc (.error code "busy") (some details))
      return .ok {}
  }
  let base := client.traceExporter 10_000
  let wrapped ← IO.mkRef 0
  let provider ← SDK.Trace.Provider.create { maxBatchSize := 1 } {
    nowUnixNano := pure 100
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
    monotonicNanoseconds := do return (← now.get) * 1_000_000
    sleepMilliseconds := fun ms => do
      sleeps.modify (·.push ms)
      now.modify (· + ms)
  } {
    base with exportBatch := fun resource spans => do
      wrapped.modify (· + 1)
      base.exportBatch resource spans
  }
  (← provider.tracer.start "throttled" {}).finish
  (← provider.tracer.start "next" {}).finish
  expect (!(← provider.flush).isOk) "trace throttle was silently acknowledged"
  if excessive then
    expect (!(← provider.flush).isOk) "trace flush ignored an excessive hint"
    expect (!(← provider.shutdown).isOk) "trace shutdown ignored an excessive hint"
    expect ((← calls.get) == #[(0, 10)] && (← sleeps.get).isEmpty)
      "impossible trace retry waited or reached the server"
    -- Time elapsed between observations counts toward the original hint.
    now.set 11_000
  else
    now.set 1_000
  expect (← provider.shutdown |>.map Except.isOk) "delayed trace drain failed"
  let expected := if excessive then 15_001 else 5_001
  expect ((← sleeps.get) == #[4_001]) "trace retry shortened or restarted the delay"
  expect ((← calls.get) == #[(0, 10), (expected, 6), (expected, 6)])
    "trace retry or following batch reset the shutdown budget"
  expect ((← wrapped.get) == 3) "trace flush or shutdown bypassed the exportBatch wrapper"
  expect ((← provider.statistics).exported == 2) "trace throttle lost accepted spans"

private def testWrapperDeadline : IO Unit := do
  let nowMs ← IO.mkRef 5
  let delayMs ← IO.mkRef 200
  let calls ← IO.mkRef 0
  let client : Client := {
    invoke := fun _ _ _ _ _ => do
      calls.modify (· + 1)
      return .ok {}
  }
  let base := client.traceExporter 100
  let provider ← SDK.Trace.Provider.create {} {
    nowUnixNano := pure 100
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
    monotonicNanoseconds := do return (← nowMs.get) * 1_000_000
  } {
    base with exportBatch := fun resource spans => do
      let delay ← delayMs.get
      nowMs.modify (· + delay)
      base.exportBatch resource spans
  }
  (← provider.tracer.start "delayed" {}).finish
  for attempt in [provider.flush, provider.shutdown] do
    let result ← attempt
    expect ((← calls.get) == 0) "wrapper dispatched an RPC after the trace deadline"
    let .error "trace export deadline expired" := result
      | throw (IO.userError "wrapper timeout was not reported")
  delayMs.set 0
  expect (← provider.shutdown |>.map Except.isOk) "shutdown could not retry the timed-out batch"
  expect ((← calls.get) == 1 && (← provider.statistics).exported == 1)
    "wrapper timeout did not retain the batch for retry"

private def testMetricHint : IO Unit := do
  let details ← OpenTelemetry.Export.Otlp.Grpc.Test.retryDetails
    (code := 14) (seconds := 5) (nanos := 123)
  let client : Client := {
    invoke := fun _ _ _ _ _ => pure (.error (.rpc (.error .unavailable "busy") (some details)))
  }
  let .retryable _ delay ← client.exportMetrics {}
    | throw (IO.userError "metrics throttle lost its retryable outcome")
  expect (delay == some 5_000_000_123) "metrics exporter discarded the delay"

private def testFailedTimer (result : Except _root_.Grpc.CallError Result)
    (expected : SDK.Trace.Statistics) : IO Unit := do
  let calls ← IO.mkRef 0
  let disarmed ← IO.mkRef false
  let client : Client := {
    invoke := fun _ _ _ _ _ => do
      calls.modify (· + 1)
      return result
    waitForDeadline := fun _ disarm => do
      disarm.wait
      disarmed.set true
      throw (IO.userError "timer failed during disarm")
  }
  let provider ← SDK.Trace.Provider.create {} {
    nowUnixNano := pure 100
    monotonicNanoseconds := pure 0
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
  } client.traceExporter
  for name in #["first", "second"] do
    (← provider.tracer.start name {}).finish
  let first ← provider.flush
  expect (← disarmed.get) "failed timer was not disarmed and joined"
  expect (first.isOk == result.isOk) "timer failure replaced the RPC result"
  expect (← provider.flush |>.map Except.isOk) "second flush failed"
  expect (← provider.shutdown |>.map Except.isOk) "timer failure blocked shutdown"
  expect ((← calls.get) == 1) "timer failure replayed a settled batch"
  expect ((← provider.statistics) == expected) "timer failure changed settlement"

private def testCancellationRace : IO Unit := do
  let ownerWon ← IO.mkRef false
  let client : Client := {
    invoke := fun _ _ _ cancellation _ => do
      -- Race the 1 ms deadline and observe which cancellation actually won.
      IO.sleep 2
      let won ← cancellation.casesOn fun token _ => _root_.Http2.CancellationToken.cancel token
      ownerWon.set won
      -- Leave the RPC open past expiry even when the owner got there first.
      IO.sleep 2
      return .error .ownerCancelled
  }
  match ← client.exportMetrics {} 1 with
  | .permanentFailure _ => expect (← ownerWon.get) "timeout attributed to the owner"
  | .retryable .. => expect (!(← ownerWon.get)) "owner cancellation attributed to the timer"
  | _ => throw (IO.userError "cancelled RPC was acknowledged")

def main : IO Unit := do
  testFailedTimer (.ok {}) { accepted := 2, exported := 2 }
  testFailedTimer (.ok { partialSuccess := true, rejected := 1 })
    { accepted := 2, exported := 1, rejected := 1 }
  testFailedTimer (.error (.rpc (.invalidArgument "invalid batch")))
    { accepted := 2, rejected := 2, failures := 1 }
  testCancellationRace
  testMetricHint
  testWrapperDeadline
  for code in #[_root_.Grpc.Code.resourceExhausted, .unavailable] do
    testThrottle code false
    testThrottle code true
  testSettlement "export timeout" true (fun cancellation => do
    cancellation.wait
    return .ownerCancelled) 10
  testSettlement "explicit owner cancellation" false fun cancellation => do
    cancellation.cancel
    return .ownerCancelled
  testSettlement "oversized batch" false fun _ =>
    pure (.rpc (.resourceExhausted "payload too large"))
  let details ← OpenTelemetry.Export.Otlp.Grpc.Test.retryDetails
  testSettlement "throttled batch" true fun _ =>
    pure (.rpc (.resourceExhausted "busy") (some details))
  for code in #[_root_.Grpc.Code.cancelled, .outOfRange, .dataLoss] do
    testSettlement code.defaultMessage true fun _ => pure (.rpc (.error code "peer failure"))
  IO.println "OpenTelemetry OTLP/gRPC signal retry tests passed"
