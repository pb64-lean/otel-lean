import OpenTelemetry.Export.Otlp.Signals
import OpenTelemetry.Export.Otlp.Grpc.Retry
import OpenTelemetry.SDK.Trace
import Grpc.ManagedChannel
import Std.Async.Timer

namespace OpenTelemetry.Export.Otlp.Grpc.Signals

abbrev Result := OpenTelemetry.Export.Otlp.Signals.ExportResult
abbrev Decoder := ByteArray → Except String Result
abbrev Outcome := OpenTelemetry.SDK.Trace.ExportOutcome

private def waitForDeadline (timeout : Nat) (disarm : _root_.Grpc.Cancellation) : IO Bool := do
  let sleeper ← (Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat timeout)).block
  (Std.Async.Selectable.one #[
    .case disarm.selector fun _ => pure false,
    .case sleeper.selector fun _ => pure true
  ]).block

structure Client where
  invoke : _root_.Grpc.MethodName → Decoder → _root_.Grpc.RpcDeadline →
    _root_.Grpc.Cancellation → ByteArray → IO (Except _root_.Grpc.CallError Result)
  /-- True on expiry, false on disarm. Injectable for deterministic timer failures. -/
  waitForDeadline : Nat → _root_.Grpc.Cancellation → IO Bool := Signals.waitForDeadline

private def managedClient (channel : _root_.Grpc.ManagedChannel _root_.Grpc.Client.Connection)
    (afterDecode : _root_.Grpc.Cancellation → IO Unit) : Client := {
  invoke := fun method decode deadline cancellation bytes => do
    let acknowledged ← IO.mkRef none
    let result ← Retry.unaryWithAcknowledgement channel deadline cancellation method decode bytes
      fun response => do
        acknowledged.set (some response)
        afterDecode cancellation
    -- A local cancellation can win the channel's finalization race even
    -- after partial success. Only a call without an answer may time out.
    match result with
    | .error .localDeadlineExceeded | .error .ownerCancelled =>
        if let some response ← acknowledged.get then return .ok response
        return result
    | _ => return result
}

/-- This view borrows a managed channel; the application retains its close capability. -/
def Client.ofManagedChannel (channel : _root_.Grpc.ManagedChannel _root_.Grpc.Client.Connection) : Client :=
  managedClient channel (fun _ => pure ())

/-- Pause a real managed call between successful decoding and budget finalization. -/
def TestSupport.afterDecode := managedClient

private def Client.deadlineTask (client : Client) (timeout : Nat)
    (cancel disarm : _root_.Grpc.Cancellation) : IO Bool := do
  unless ← client.waitForDeadline timeout disarm do return false
  -- Grpc.Cancellation.cancel discards the atomic winner flag. Use the same
  -- operation and keep that flag so an owner cancellation cannot be relabeled.
  cancel.casesOn fun token _ => _root_.Http2.CancellationToken.cancel token

/-- One real bounded call, including lazy connection acquisition. The local
deadline task is always disarmed and joined before this operation returns. -/
def Client.send (client : Client) (method : _root_.Grpc.MethodName) (decode : Decoder)
    (bytes : ByteArray) (timeoutMilliseconds : Nat := 10000) : IO (Except _root_.Grpc.CallError Result) := do
  let some deadline := _root_.Grpc.RpcDeadline.ofSeconds? ((timeoutMilliseconds + 999) / 1000)
    | return .error .localDeadlineExceeded
  let cancel ← _root_.Grpc.Cancellation.create
  let disarm ← _root_.Grpc.Cancellation.create
  let timer ← IO.asTask (client.deadlineTask timeoutMilliseconds cancel disarm) .dedicated
  let result ← try client.invoke method decode deadline cancel bytes
    catch _ => pure (.error .actionFailed)
  disarm.cancel
  -- Only cancellation issued by this timer represents a retryable timeout.
  -- Keep explicit owner cancellation and completed RPC results intact.
  match ← IO.wait timer, result with
  | .ok true, .error .ownerCancelled => return .error .localDeadlineExceeded
  | _, _ => return result

private def outcome (result : Except _root_.Grpc.CallError Result) : Outcome :=
  match result with
  | .ok response => if response.partialSuccess then .partialSuccess response.rejected else .success
  | .error (.rpc status details) =>
      let result := Retry.classify status.code details
      if result.retryable then
        .retryable "retryable OTLP status" result.retryDelayNs?
      else .permanentFailure "non-retryable OTLP status"
  | .error .actionFailed | .error .callActionFailed | .error .localDeadlineExceeded =>
      .retryable "ambiguous OTLP transport failure"
  | .error _ => .permanentFailure "OTLP ownership or codec failure"

private def Client.exportTraces (client : Client) [budget : SDK.Trace.ExportBudget] (timeoutMilliseconds : Nat)
    (resource : Resource) (spans : Array Trace.SpanData) : IO Outcome := do
  let now ← budget.monotonicNanoseconds
  let transportDeadline := now + timeoutMilliseconds * 1_000_000
  let deadline := min transportDeadline (budget.deadlineNs?.getD transportDeadline)
  let expired : Outcome := .retryable "trace export deadline expired"
  if now ≥ deadline then return expired
  match OpenTelemetry.Export.Otlp.Signals.encodeTraces resource spans with
  | .error detail => return .permanentFailure detail
  | .ok bytes =>
      let remaining := deadline - (← budget.monotonicNanoseconds)
      if remaining == 0 then return expired
      let result ← client.send
        _root_.opentelemetry.proto.collector.trace.v1.TraceService.ExportMethod
        OpenTelemetry.Export.Otlp.Signals.decodeTraceResponse bytes ((remaining + 999_999) / 1_000_000)
      return outcome result

def Client.traceExporter (client : Client) (timeoutMilliseconds : Nat := 10000) : SDK.Trace.Exporter := {
  exportBatch := client.exportTraces timeoutMilliseconds
  timeoutMilliseconds
}

/-- Cumulative metrics can be re-exported without resetting or losing samples.
Partial-success responses are surfaced to the owner and never automatically replayed. -/
def Client.exportMetrics (client : Client) (snapshot : Metrics.Snapshot)
    (timeoutMilliseconds : Nat := 10000) : IO Outcome := do
  match OpenTelemetry.Export.Otlp.Signals.encodeMetrics snapshot with
  | .error detail => return .permanentFailure detail
  | .ok bytes =>
      return outcome (← client.send
        _root_.opentelemetry.proto.collector.metrics.v1.MetricsService.ExportMethod
        OpenTelemetry.Export.Otlp.Signals.decodeMetricsResponse bytes timeoutMilliseconds)

end OpenTelemetry.Export.Otlp.Grpc.Signals
