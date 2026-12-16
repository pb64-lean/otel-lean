module

public import OpenTelemetry.SDK.Logs.Batch
public import Grpc.Status
import Google.Rpc.status
import Google.Rpc.error_details

public section

namespace OpenTelemetry.Export.Otlp.Grpc.Retry

open OpenTelemetry.SDK.Logs.Batch (StatusCode)
open Protobuf.Encoding

structure Classification where
  code : StatusCode
  retryDelayNs? : Option Nat := none
deriving BEq, Repr

def Classification.retryable (result : Classification) : Bool :=
  result.code.retryable

/-- Generated decoders accept groups as messages and keep mistyped fields as
unknowns. Check every known field before interpreting a replay signal. Each
length-delimited child is checked separately, so no group nesting is needed. -/
private def checkedMessage (bytes : ByteArray) (valid : Record → Bool) : Option Message := do
  let parser := getMessageWithOptions (.withMaxRecursionDepth 0) 0
  let msg ← (Binary.Get.run parser bytes).toExcept.toOption
  guard (msg.records.all valid)
  return msg

private def decodeStatus (code : _root_.Grpc.Code) (bytes : ByteArray) :
    Option _root_.google.rpc.Status := do
  let msg ← checkedMessage bytes fun field =>
    match field.fieldNum with
    | 1 => field.value.isVARINT? == some code.toNat
    | 2 => field.value.isLEN
    | 3 => field.value.isLEN?.any fun detail =>
        (checkedMessage detail fun r =>
          (r.fieldNum != 1 && r.fieldNum != 2) || r.value.isLEN).isSome
    | _ => true
  let status ← (_root_.google.rpc.Status.fromMessage msg).toOption
  guard (status.code == code.toNat.toInt32)
  return status

private def decodeRetryInfo (bytes : ByteArray) : Option _root_.google.rpc.RetryInfo := do
  let msg ← checkedMessage bytes fun field =>
    field.fieldNum != 1 || field.value.isLEN?.any fun duration =>
      -- Check Duration bounds before signed conversion. Negative values are
      -- sign-extended on the wire, and oversized nanos must never wrap to zero.
      (checkedMessage duration fun r =>
        match r.fieldNum with
        | 1 => r.value.isVARINT?.any (· ≤ 315_576_000_000)
        | 2 => r.value.isVARINT?.any (· < 1_000_000_000)
        | _ => true).isSome
  (_root_.google.rpc.RetryInfo.fromMessage msg).toOption

private def statusCode (code : _root_.Grpc.Code) : StatusCode :=
  match code with
  | .ok => .ok
  | .cancelled => .cancelled
  | .unknown => .unknown
  | .invalidArgument => .invalidArgument
  | .deadlineExceeded => .deadlineExceeded
  | .notFound => .notFound
  | .alreadyExists => .alreadyExists
  | .permissionDenied => .permissionDenied
  | .resourceExhausted => .resourceExhausted
  | .failedPrecondition => .failedPrecondition
  | .aborted => .aborted
  | .outOfRange => .outOfRange
  | .unimplemented => .unimplemented
  | .internal => .internal
  | .unavailable => .unavailable
  | .dataLoss => .dataLoss
  | .unauthenticated => .unauthenticated

/-- Only a matching rich status can signal recoverable exhaustion or supply
a minimum delay. Honor the longest hint if several details are present. -/
private def classifyDetails (code : _root_.Grpc.Code) (bytes : ByteArray) :
    Option Classification := do
  let status ← decodeStatus code bytes
  let mut result : Classification := { code := statusCode code }
  for detail in status.details do
    if detail.type_url.endsWith "/google.rpc.RetryInfo" then
      let info ← decodeRetryInfo detail.value
      if code == .resourceExhausted then
        result := { result with code := .resourceExhaustedWithRetryInfo }
      if let some delay := info.retry_delay then
        let ns := delay.seconds.toInt.toNat * 1_000_000_000 + delay.nanos.toInt.toNat
        result := { result with retryDelayNs? := some (max ns (result.retryDelayNs?.getD 0)) }
  return result

/-- Project all OTLP/gRPC signals into the proved retry policy. Malformed
details cannot authorize replay or override the peer's status code. -/
def classify (code : _root_.Grpc.Code) (details : Option ByteArray) : Classification :=
  let plain : Classification := { code := statusCode code }
  match code with
  | .resourceExhausted | .unavailable =>
      (details.bind (classifyDetails code)).getD plain
  | _ => plain

end OpenTelemetry.Export.Otlp.Grpc.Retry
