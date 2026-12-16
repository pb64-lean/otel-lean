module

public import OpenTelemetry.Export.Otlp.Logs
public import OpenTelemetry.Export.Otlp.Grpc.Retry
public import OpenTelemetry.SDK.Logs.BatchProcessor
import all OpenTelemetry.SDK.Logs.BatchProcessor
public import Grpc.ManagedChannel
public import Std.Async.Timer

public section

/-!
# OTLP logs over gRPC

This optional adapter binds the transport-neutral OpenTelemetry batch
processor to one dedicated `Grpc.ManagedChannel`.  A `Client` never owns or
closes its channel; `create` transfers the channel's exact close capability to
the returned processor before its worker is started.

Every retry sends the processor's immutable request bytes with the remaining
portion of its one batch-wide deadline.  The local millisecond cancellation
owner covers lazy channel initialization as well as the RPC.  Transport errors
are projected onto the bounded batch model without retaining or rendering
peer-controlled status descriptions.
-/

namespace OpenTelemetry.Export.Otlp.Grpc.Logs

abbrev Error := _root_.Grpc.CallError
abbrev RpcDeadline := _root_.Grpc.RpcDeadline
abbrev Cancellation := _root_.Grpc.Cancellation
abbrev ExportResult := OpenTelemetry.Export.Otlp.Logs.ExportResult
abbrev ExportOutcome := OpenTelemetry.SDK.Logs.Batch.ExportOutcome
abbrev StatusCode := OpenTelemetry.SDK.Logs.Batch.StatusCode
abbrev Encoder := OpenTelemetry.SDK.Logs.BatchProcessor.Encoder
abbrev Backend := OpenTelemetry.SDK.Logs.BatchProcessor.Backend
abbrev SendResult := OpenTelemetry.SDK.Logs.BatchProcessor.SendResult
abbrev BackendCloseError := OpenTelemetry.SDK.Logs.BatchProcessor.BackendCloseError
abbrev Scheduler := OpenTelemetry.SDK.Logs.BatchProcessor.Scheduler
abbrev Runtime := OpenTelemetry.SDK.Logs.BatchProcessor.Runtime
abbrev OpenFailure := OpenTelemetry.SDK.Logs.BatchProcessor.OpenFailure

/-- Raw peer code, independent of the optional rich status details. -/
def statusCode (code : _root_.Grpc.Code) : StatusCode :=
  (Retry.classify code none).code

namespace Error

/-- Project the peer status and retry signal without retaining its description. -/
def statusCode? : Error → Option StatusCode
  | .rpc status details => some (Retry.classify status.code details).code
  | _ => none

/-!
Locally acknowledged setup/call-action failures are `UNAVAILABLE`: OTLP log
delivery is at-least-once, so replay after an ambiguous call may duplicate a
record but does not violate an exactly-once mutation contract.  Cleanup and
supervisor uncertainty remain terminal exceptions.
-/
def toSendResult : Error → SendResult
  | .rpc status details =>
      let result := Retry.classify status.code details
      { outcome := .status result.code, retryDelayNs? := result.retryDelayNs? }
  | .actionFailed
  | .callActionFailed => { outcome := .status .unavailable }
  | .localDeadlineExceeded
  | .ownerCancelled => { outcome := .overallDeadlineExpired }
  | _ => { outcome := .exception }

def toOutcome (error : Error) : ExportOutcome :=
  error.toSendResult.outcome

end Error

/-! ## Typed byte client -/

/-- Trusted deterministic seam; production uses `Client.ofManagedChannel`. -/
structure TrustedInvoker where
  invoke :
    _root_.Grpc.MethodName →
      RpcDeadline →
      Option Cancellation →
      ByteArray →
      IO (Except Error ExportResult)

/-- A typed view which cannot acquire or release its managed-channel owner. -/
structure Client where
  private mk ::
  private invoker : TrustedInvoker

namespace Client

private def encodedIdentity (request : ByteArray) : Except Unit ByteArray :=
  .ok request

/-!
Bind a dedicated OTLP channel.  Its caller remains responsible for closing the
exact `ManagedChannel`; this view intentionally has no close operation.
-/
def ofManagedChannel
    (channel : _root_.Grpc.ManagedChannel
      _root_.Grpc.Client.Connection) : Client :=
  .mk {
    invoke := fun method deadline cancellation request =>
      match cancellation with
      | none =>
          _root_.Grpc.ManagedChannel.unaryWithDeadline
            channel deadline method encodedIdentity
              OpenTelemetry.Export.Otlp.Logs.decodeResponse request
      | some cancellation =>
          _root_.Grpc.ManagedChannel.unaryWithDeadlineAndCancellation
            channel deadline cancellation method encodedIdentity
              OpenTelemetry.Export.Otlp.Logs.decodeResponse request
  }

/-- Construct a client borrowing a shared managed channel. -/
def ofSharedChannel
    (channel : _root_.Grpc.ManagedChannel
      _root_.Grpc.Client.Connection) : Client :=
  ofManagedChannel channel

/-- Construct a client from the trusted deterministic-test seam. -/
def ofTrustedInvoker (invoker : TrustedInvoker) : Client :=
  .mk invoker

/-!
Send the immutable request bytes to the generated OTLP Export method using the
caller's remaining deadline and optional terminal cancellation owner.
-/
def exportLogs
    (client : Client)
    (deadline : RpcDeadline)
    (cancellation : Option Cancellation)
    (request : ByteArray) : IO (Except Error ExportResult) :=
  client.invoker.invoke OpenTelemetry.Export.Otlp.Logs.exportMethod
    deadline cancellation request

end Client

/-! ## Production batch-processor binding -/

/-- Ceiling conversion required by gRPC's integral-seconds timeout header. -/
def remainingDeadlineSeconds (remainingMilliseconds : Nat) : Nat :=
  (remainingMilliseconds + 999) / 1_000

private def closeManagedChannelWithin
    {ChannelResource : Type}
    (channel : _root_.Grpc.ManagedChannel ChannelResource)
    (milliseconds : Nat) : IO (Except BackendCloseError Unit) := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let mut backoff := 1
  repeat
    match ← channel.awaitCloseUntil deadline with
    | .settled (.ok ()) => return .ok ()
    | .settled (.error _) => return .error .failed
    | .stillClosing => return .error .pending
    | .needsDriver =>
        -- No driver was published. Retake this same generation's restored
        -- ownership within the original budget, without retrying cleanup.
        if deadline ≤ (← IO.monoMsNow) + backoff then return .error .pending
        IO.sleep (UInt32.ofNat backoff)
        if deadline ≤ (← IO.monoMsNow) then return .error .pending
        backoff := min 100 (2 * backoff)

private def cancelAfter
    (remainingMilliseconds : Nat)
    (cancellation disarm : Cancellation) : IO Unit := do
  let sleeper ← (Std.Async.Sleep.mk
    (Std.Time.Millisecond.Offset.ofNat remainingMilliseconds)).block
  let expired ← (Std.Async.Selectable.one #[
    .case disarm.selector fun _ => pure false,
    .case sleeper.selector fun _ => pure true
  ]).block
  if expired then cancellation.cancel

private abbrev TimerTask := Task (Except IO.Error Unit)

/-- Project a decoded OTLP response onto the batch settlement vocabulary. -/
def outcomeOfExportResult (response : ExportResult) : ExportOutcome :=
  if response.partialSuccessPresent then
    .partialSuccess response.rejectedLogRecords
  else
    .success

private def send
    (timerAction : Nat → Cancellation → Cancellation → IO Unit) (client : Client)
    (bytes : ByteArray) (remainingMilliseconds : Nat) : IO SendResult := do
  if remainingMilliseconds == 0 then
    pure { outcome := .overallDeadlineExpired }
  else
    let seconds := remainingDeadlineSeconds remainingMilliseconds
    let some deadline := _root_.Grpc.RpcDeadline.ofSeconds? seconds
      | pure { outcome := .exception }
    let cancellation ← _root_.Grpc.Cancellation.create
    let disarm ← _root_.Grpc.Cancellation.create
    let timer : Except IO.Error TimerTask ← try
      pure (Except.ok (← IO.asTask
        (timerAction remainingMilliseconds cancellation disarm)
        Task.Priority.dedicated))
    catch error =>
      pure (Except.error error)
    match timer with
    | .error _ => pure { outcome := .exception }
    | .ok owner =>
        let result : Except Error ExportResult ← try
          client.exportLogs deadline (some cancellation) bytes
        catch _ =>
          pure (.error .actionFailed)
        disarm.cancel
        -- Join even a failed timer without replacing the collector's answer.
        discard <| IO.wait owner
        match result with
        | .error error => pure error.toSendResult
        | .ok response => pure { outcome := outcomeOfExportResult response }

private def encoder (resource : OpenTelemetry.Resource) : Encoder := {
  encode := fun records =>
    match OpenTelemetry.Export.Otlp.Logs.encodeBatch {
        resource
        records := records.toArray
      } with
    | .ok bytes => .ok bytes
    | .error _ => .error ()
}

/-!
Create a dedicated lazy OTLP channel and transfer its close capability to a
transport-neutral batch processor.  Millisecond cancellation spans lazy
initialization and each RPC; gRPC's ceiling timeout is a peer/local fallback.
Each close observes the same channel generation within one monotonic budget.
Pending cleanup at expiry remains owned and can be resumed by the next close.
-/
def create
    (resource : OpenTelemetry.Resource)
    (configuration : _root_.Grpc.ManagedChannel.Config)
    (scheduler : Scheduler :=
      OpenTelemetry.SDK.Logs.BatchProcessor.Scheduler.production) :
    IO (Except OpenFailure Runtime) := do
  let channel ← _root_.Grpc.ManagedChannel.create configuration
  let client := Client.ofManagedChannel channel
  let backend : Backend := {
    send := Logs.send cancelAfter client
    close := closeManagedChannelWithin channel
      _root_.Grpc.productionCloseBudgetMilliseconds
  }
  OpenTelemetry.SDK.Logs.BatchProcessor.openWith
    (encoder resource) backend scheduler

/-! ## Deterministic production-boundary seams -/

namespace TestSupport

/-- Exercise the exact production deadline/cancellation wrapper. -/
def send
    (client : Client) (bytes : ByteArray) (remainingMilliseconds : Nat) :
    IO SendResult :=
  Logs.send cancelAfter client bytes remainingMilliseconds

/-- Exercise disarm and join with an injected timer. -/
def sendWithTimer (timer : Nat → Cancellation → Cancellation → IO Unit)
    (client : Client) (bytes : ByteArray) (remainingMilliseconds : Nat) : IO SendResult :=
  Logs.send timer client bytes remainingMilliseconds

/-- Exercise the exact bounded managed-channel close projection. -/
def closeManagedChannelWithin
    {ChannelResource : Type}
    (channel : _root_.Grpc.ManagedChannel ChannelResource)
    (milliseconds : Nat) : IO (Except BackendCloseError Unit) :=
  Logs.closeManagedChannelWithin channel milliseconds

end TestSupport

end OpenTelemetry.Export.Otlp.Grpc.Logs
