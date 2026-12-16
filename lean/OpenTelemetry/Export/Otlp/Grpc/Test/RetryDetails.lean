import Google.Rpc.error_details
import Google.Rpc.status
import OpenTelemetry.Export.Otlp.Grpc.Retry

namespace OpenTelemetry.Export.Otlp.Grpc.Test

/-- A real grpc-status-details-bin payload, with overrides for invalid cases. -/
def retryDetails (code : Int32 := 8) (typeUrl : String := "type.googleapis.com/google.rpc.RetryInfo")
    (payload : Option ByteArray := none) (seconds : Int64 := 0) (nanos : Int32 := 1_000_000) :
    IO ByteArray := do
  let .ok delay := _root_.google.rpc.RetryInfo.encode {
      retry_delay := some { seconds, nanos } }
    | throw (IO.userError "RetryInfo encoding failed")
  let .ok bytes := _root_.google.rpc.Status.encode {
      code
      details := #[{ type_url := typeUrl, value := payload.getD delay }] }
    | throw (IO.userError "google.rpc.Status encoding failed")
  return bytes

private def expectInvalid (bytes : ByteArray) (label : String) : IO Unit := do
  let result := Retry.classify .resourceExhausted (some bytes)
  if result.retryable || result.retryDelayNs?.isSome then
    throw (IO.userError s!"{label} authorized replay or supplied a retry delay")

def testRetryDetails : IO Unit := do
  -- Use a real Any as the contents of a field-3 group (SGROUP/EGROUP).
  -- The generated decoder alone accepts it as a length-delimited detail.
  let .ok detail := _root_.google.protobuf.Any.encode {
      type_url := "type.googleapis.com/google.rpc.RetryInfo"
      value := ⟨#[0x0a, 2, 0x08, 5]⟩ }
    | throw (IO.userError "Any encoding failed")
  expectInvalid (ByteArray.mk #[0x08, 8, 0x1b] ++ detail ++ ⟨#[0x1c]⟩) "grouped Status.details"
  let valid ← retryDetails
  for extra in #[#[0x0a, 0], #[0x10, 0], #[0x18, 0], #[0x1a, 1], #[0x1e]] do
    expectInvalid (valid ++ ByteArray.mk extra) "mistyped or truncated Status field"
  expectInvalid (valid ++ ⟨#[0, 0]⟩) "field number zero"
  expectInvalid (valid.push 0x1c) "trailing end group"
  let overflow := ByteArray.mk (#[0x20] ++ Array.replicate 9 0x80 ++ #[2])
  expectInvalid (valid ++ overflow) "overflowing varint"
  for extra in #[#[0x08, 0], #[0x10, 0]] do
    let any := detail ++ ByteArray.mk extra
    expectInvalid (ByteArray.mk #[0x08, 8, 0x1a, any.size.toUInt8] ++ any) "mistyped Any field"
  for payload in #[
      #[0x0b, 0x08, 5, 0x0c],    -- grouped RetryInfo.retry_delay
      #[0x08, 0],                -- varint in place of retry_delay
      #[0x0a, 2, 0x0a, 0],       -- length-delimited seconds
      #[0x0a, 2, 0x12, 0],       -- length-delimited nanos
      #[0x0a, 1, 0x10],          -- truncated nanos
      #[0x0a, 6, 0x10, 0x80, 0x80, 0x80, 0x80, 0x10]] do  -- nanos = 2^32
    expectInvalid (← retryDetails (payload := some ⟨payload⟩)) "malformed RetryInfo"
  for (seconds, nanos) in #[(-1, 0), (1, -1), (0, 1_000_000_000), (315_576_000_001, 0)] do
    expectInvalid (← retryDetails (seconds := seconds) (nanos := nanos)) "invalid Duration"
  let noDelay ← retryDetails (payload := some .empty)
  let typed := Retry.classify .resourceExhausted (some noDelay)
  unless typed.retryable && typed.retryDelayNs?.isNone do
    throw (IO.userError "absent retry_delay lost its typed RetryInfo signal")
  for code in #[_root_.Grpc.Code.resourceExhausted, .unavailable] do
    let typeUrl := "type.googleapis.com/google.rpc.RetryInfo"
    let good : _root_.google.protobuf.Any := { type_url := typeUrl, value := ⟨#[0x0a, 2, 0x08, 5]⟩ }
    let bad : _root_.google.protobuf.Any := { type_url := typeUrl, value := ⟨#[0x0a, 1, 0x10]⟩ }
    for details in #[#[bad, good], #[good, bad]] do
      let .ok bytes := _root_.google.rpc.Status.encode { code := code.toNat.toInt32, details }
        | throw (IO.userError "mixed RetryInfo status encoding failed")
      let result := Retry.classify code (some bytes)
      unless result.retryable && result.retryDelayNs? == some 5_000_000_000 do
        throw (IO.userError s!"{code} lost a valid RetryInfo alongside a malformed one")
    for (seconds, nanos, expected) in #[(0, 0, 0), (5, 123, 5_000_000_123)] do
      let bytes ← retryDetails (code := code.toNat.toInt32) (seconds := seconds) (nanos := nanos)
      let result := Retry.classify code (some bytes)
      unless result.retryable && result.retryDelayNs? == some expected do
        throw (IO.userError s!"{code} lost its retry delay")
  unless (Retry.classify .unavailable (some valid)).retryDelayNs?.isNone do
    throw (IO.userError "inconsistent rich status supplied a retry delay")
  let unavailable ← retryDetails (code := 14)
  let malformed := Retry.classify .unavailable (some (unavailable ++ overflow))
  unless malformed.retryable && malformed.retryDelayNs?.isNone do
    throw (IO.userError "malformed details overrode UNAVAILABLE or supplied a delay")

end OpenTelemetry.Export.Otlp.Grpc.Test
