import OpenTelemetry.Export.Otlp.Signals
import OpenTelemetry.SDK.Trace
import Grpc.ManagedChannel
import Std.Async.Timer

namespace OpenTelemetry.Export.Otlp.Grpc.Signals

abbrev Result := OpenTelemetry.Export.Otlp.Signals.ExportResult
abbrev Decoder := ByteArray → Except String Result
abbrev Outcome := OpenTelemetry.SDK.Trace.ExportOutcome

structure Client where
  invoke : _root_.Grpc.MethodName → Decoder → _root_.Grpc.RpcDeadline →
    _root_.Grpc.Cancellation → ByteArray → IO (Except _root_.Grpc.CallError Result)

/-- This view borrows a managed channel; the application retains its close capability. -/
def Client.ofManagedChannel (channel : _root_.Grpc.ManagedChannel _root_.Grpc.Client.Connection) : Client := {
  invoke := fun method decode deadline cancellation bytes =>
    _root_.Grpc.ManagedChannel.unaryWithDeadlineAndCancellation channel deadline cancellation
      method (fun input => Except.ok input : ByteArray → Except Unit ByteArray) decode bytes
}

private def deadlineTask (timeout : Nat) (cancel disarm : _root_.Grpc.Cancellation) : IO Unit := do
  let sleeper ← (Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat timeout)).block
  let expired ← (Std.Async.Selectable.one #[
    .case disarm.selector fun _ => pure false,
    .case sleeper.selector fun _ => pure true
  ]).block
  if expired then cancel.cancel

/-- One real bounded call, including lazy connection acquisition. The local
deadline task is always disarmed and joined before this operation returns. -/
def Client.send (client : Client) (method : _root_.Grpc.MethodName) (decode : Decoder)
    (bytes : ByteArray) (timeoutMilliseconds : Nat := 10000) : IO (Except _root_.Grpc.CallError Result) := do
  let some deadline := _root_.Grpc.RpcDeadline.ofSeconds? ((timeoutMilliseconds + 999) / 1000)
    | return .error .localDeadlineExceeded
  let cancel ← _root_.Grpc.Cancellation.create
  let disarm ← _root_.Grpc.Cancellation.create
  let timer ← IO.asTask (deadlineTask timeoutMilliseconds cancel disarm) .dedicated
  let result ← try client.invoke method decode deadline cancel bytes
    catch _ => pure (.error .actionFailed)
  disarm.cancel
  match ← IO.wait timer with
  | .error _ => return .error .actionFailed
  | .ok () => return result

private def outcome (result : Except _root_.Grpc.CallError Result) : Outcome :=
  match result with
  | .ok response => if response.partialSuccess then .partialSuccess response.rejected else .success
  | .error (.rpc status _) =>
      match status.code with
      | .unavailable | .resourceExhausted | .deadlineExceeded | .aborted =>
          .retryable "retryable OTLP status"
      | _ => .permanentFailure "non-retryable OTLP status"
  | .error .actionFailed | .error .callActionFailed | .error .localDeadlineExceeded =>
      .retryable "ambiguous OTLP transport failure"
  | .error _ => .permanentFailure "OTLP ownership or codec failure"

def Client.traceExporter (client : Client) (timeoutMilliseconds : Nat := 10000) : SDK.Trace.Exporter := {
  exportBatch := fun resource spans => do
    match OpenTelemetry.Export.Otlp.Signals.encodeTraces resource spans with
    | .error detail => return .permanentFailure detail
    | .ok bytes =>
        let result ← client.send
          _root_.opentelemetry.proto.collector.trace.v1.TraceService.ExportMethod
          OpenTelemetry.Export.Otlp.Signals.decodeTraceResponse bytes timeoutMilliseconds
        return outcome result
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
