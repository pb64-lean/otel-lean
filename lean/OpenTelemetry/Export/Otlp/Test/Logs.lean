import OpenTelemetry.Export.Otlp.Logs

namespace OpenTelemetry.Export.Otlp.Test.Logs

open OpenTelemetry
open OpenTelemetry.Logs
open OpenTelemetry.Export.Otlp.Logs

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectRequest
    (result : Except Error ProtoRequest) (detail : String) : IO ProtoRequest :=
  match result with
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def expectRequestError
    (expected : Error) (result : Except Error ProtoRequest)
    (detail : String) : IO Unit :=
  match result with
  | .error actual => expectEq actual expected detail
  | .ok _ => fail s!"{detail}: request unexpectedly succeeded"

private def expectProto {α}
    (result : Except Protobuf.Encoding.ProtoError α)
    (detail : String) : IO α :=
  match result with
  | .ok value => pure value
  | .error error => fail s!"{detail}: {error.toString}"

private def bytes (count : Nat) (value : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate count value)

private def fixtureScope : InstrumentationScope := {
  name := "otel.test"
  version := "1.2.3"
  attributes := #[Attribute.string "scope.key" "scope-value"]
  droppedAttributesCount := 2
  schemaUrl := "https://example.test/scope-schema"
}

private def fixtureEvent : Event := {
  timeUnixNano := 0
  observedTimeUnixNano := 0
  severityNumber := .fatal4
  severityText := "EMERGENCY"
  scope := fixtureScope
  body := some (.string "hello")
  attributes := #[Attribute.bool "record.ok" true]
  droppedAttributesCount := 3
  flags := 1
  traceId := bytes 16 0xaa
  spanId := bytes 8 0xbb
  eventName := "example.event"
}

private def fixture : Batch := {
  resource := {
    attributes := #[Attribute.string "service.name" "otel-test"]
    droppedAttributesCount := 1
    schemaUrl := "https://example.test/resource-schema"
  }
  records := #[fixtureEvent]
}

private def testAnyValues : IO Unit := do
  match (toProtoValue .empty).value with
  | none => pure ()
  | some _ => fail "empty AnyValue unexpectedly selected a oneof case"
  match (toProtoValue (.string "text")).value with
  | some (.string_value value) => expectEq value "text" "string AnyValue"
  | _ => fail "string AnyValue used the wrong oneof case"
  match (toProtoValue (.bool true)).value with
  | some (.bool_value value) => expect value "bool AnyValue"
  | _ => fail "bool AnyValue used the wrong oneof case"
  match (toProtoValue (.int (-7))).value with
  | some (.int_value value) => expectEq value (-7) "int AnyValue"
  | _ => fail "int AnyValue used the wrong oneof case"
  match (toProtoValue (.double 1.5)).value with
  | some (.double_value value) => expect (value == 1.5) "double AnyValue"
  | _ => fail "double AnyValue used the wrong oneof case"
  let raw := ByteArray.mk #[1, 2, 3]
  match (toProtoValue (.bytes raw)).value with
  | some (.bytes_value value) => expect (value == raw) "bytes AnyValue"
  | _ => fail "bytes AnyValue used the wrong oneof case"
  match (toProtoValue (.array #[.string "nested", .bool false])).value with
  | some (.array_value value) =>
      expectEq value.values.size 2 "array AnyValue length"
      let some nestedValue := value.values[0]?
        | fail "array AnyValue lost its first nested value"
      match nestedValue.value with
      | some (.string_value nested) => expectEq nested "nested" "nested array value"
      | _ => fail "array AnyValue lost its first nested value"
  | _ => fail "array AnyValue used the wrong oneof case"
  match (toProtoValue (.kvlist #[Attribute.int "answer" 42])).value with
  | some (.kvlist_value value) =>
      expectEq value.values.size 1 "kvlist AnyValue length"
      let some entry := value.values[0]?
        | fail "kvlist AnyValue lost its entry"
      expectEq entry.key "answer" "kvlist key"
      let some nestedValue := entry.value
        | fail "kvlist AnyValue lost its nested value"
      match nestedValue.value with
      | some (.int_value nested) => expectEq nested 42 "nested kvlist value"
      | _ => fail "kvlist AnyValue lost its nested value"
  | _ => fail "kvlist AnyValue used the wrong oneof case"

private def allSeverities : Array SeverityNumber := #[
  .unspecified,
  .trace, .trace2, .trace3, .trace4,
  .debug, .debug2, .debug3, .debug4,
  .info, .info2, .info3, .info4,
  .warn, .warn2, .warn3, .warn4,
  .error, .error2, .error3, .error4,
  .fatal, .fatal2, .fatal3, .fatal4
]

private def testSeverities : IO Unit := do
  expectEq allSeverities.size 25 "severity vocabulary size"
  for index in [:allSeverities.size] do
    let some severity := allSeverities[index]?
      | fail "missing severity fixture"
    let expected := Int32.ofInt (Int.ofNat index)
    let wireSeverity := SeverityNumber.toProto severity
    expect wireSeverity.isKnown s!"severity {index} missing from generated enum"
    expectEq wireSeverity.toInt32 expected
      s!"severity number {index}"
    expectEq (SeverityNumber.ofNumber? (UInt32.ofNat index)) (some severity)
      s!"severity parser {index}"
  expectEq (SeverityNumber.ofNumber? 25) none "unknown severity parser"

private def bodyString?
    (record : _root_.opentelemetry.proto.logs.v1.LogRecord) : Option String := do
  let body ← record.body
  match body.value with
  | some (.string_value text) => some text
  | _ => none

private def testRequestShapeAndOrdering : IO Unit := do
  let otherScope := { fixtureScope with version := "2.0.0" }
  let built ← expectRequest (request { fixture with records := #[
    { fixtureEvent with body := some (.string "a-1") },
    { fixtureEvent with scope := otherScope, body := some (.string "b-1") },
    { fixtureEvent with body := some (.string "a-2") }
  ] }) "build fixture"
  expectEq built.resource_logs.size 1 "resource log count"
  let some resourceLogs := built.resource_logs[0]?
    | fail "missing resource logs"
  expectEq resourceLogs.schema_url fixture.resource.schemaUrl "resource schema URL"
  let some resource := resourceLogs.resource
    | fail "missing resource"
  expectEq resource.dropped_attributes_count 1 "resource dropped attribute count"
  expectEq resourceLogs.scope_logs.size 2 "complete-scope grouping"
  let some first := resourceLogs.scope_logs[0]?
    | fail "missing first scope"
  let some second := resourceLogs.scope_logs[1]?
    | fail "missing second scope"
  expectEq (first.scope.map (·.version)) (some "1.2.3") "first scope order"
  expectEq (second.scope.map (·.version)) (some "2.0.0") "second scope order"
  expectEq first.schema_url fixtureScope.schemaUrl "scope schema URL"
  let some scope := first.scope
    | fail "missing instrumentation scope"
  expectEq scope.dropped_attributes_count 2 "scope dropped attribute count"
  expectEq (first.log_records.map bodyString?) #[some "a-1", some "a-2"]
    "first-scope record order"
  expectEq (second.log_records.map bodyString?) #[some "b-1"]
    "second-scope record order"
  let some record := first.log_records[0]?
    | fail "missing first record"
  expectEq record.time_unix_nano 0 "zero timestamp is valid"
  expectEq record.observed_time_unix_nano 0 "zero observed timestamp is valid"
  expectEq record.severity_number.toInt32 24 "fatal4 severity"
  expectEq record.severity_text "EMERGENCY" "severity text"
  expectEq record.dropped_attributes_count 3 "record dropped attribute count"
  expectEq record.flags 1 "record flags"
  expect (record.trace_id == fixtureEvent.traceId) "trace ID"
  expect (record.span_id == fixtureEvent.spanId) "span ID"
  expectEq record.event_name "example.event" "event name"

  let encoded ← expectProto (encodeRequest built) "encode request"
  let encodedAgain ← expectProto (encodeRequest built) "encode request again"
  expect (encoded == encodedAgain) "deterministic request encoding"
  let decoded ← expectProto
    (_root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest.decode
      encoded)
    "decode request"
  let reencoded ← expectProto (encodeRequest decoded) "re-encode request"
  expect (encoded == reencoded) "deterministic request round trip"

private def testValidation : IO Unit := do
  let emptyKeyBody : AnyValue :=
    .array #[.kvlist #[Attribute.string "" "invalid"]]
  let duplicateKeyBody : AnyValue :=
    .kvlist #[
      Attribute.string "duplicate" "first",
      Attribute.empty "duplicate"
    ]
  expectRequestError .emptyBatch
    (request { fixture with records := #[] }) "empty batch"
  discard <| expectRequest
    (request { fixture with records := Array.replicate maximumBatchSize fixtureEvent })
    "maximum batch size"
  let oversized := Array.replicate (maximumBatchSize + 1) fixtureEvent
  expectRequestError (.batchTooLarge (maximumBatchSize + 1))
    (request { fixture with records := oversized })
    "oversized batch"
  expectRequestError (.emptyAttributeKey .resource)
    (request { fixture with resource := {
      attributes := #[Attribute.string "" "invalid"]
    } }) "empty resource attribute key"
  expectRequestError (.emptyAttributeKey (.scope 0))
    (request { fixture with records := #[{ fixtureEvent with scope := {
      name := "bad-scope"
      attributes := #[Attribute.string "" "invalid"]
    } }] }) "empty scope attribute key"
  expectRequestError (.emptyAttributeKey (.record 0))
    (request { fixture with records := #[{ fixtureEvent with attributes := #[
      Attribute.kvlist "outer" #[Attribute.bool "" true]
    ] }] }) "nested empty record attribute key"
  expectRequestError (.emptyAttributeKey (.body 0))
    (request { fixture with records := #[{
      fixtureEvent with body := some emptyKeyBody
    }] }) "nested empty body attribute key"
  expectRequestError (.duplicateAttributeKey .resource)
    (request { fixture with resource := {
      attributes := #[
        Attribute.string "duplicate" "first",
        Attribute.string "duplicate" "second"
      ]
    } }) "duplicate resource attribute key"
  expectRequestError (.duplicateAttributeKey (.scope 0))
    (request { fixture with records := #[{ fixtureEvent with scope := {
      name := "duplicate-scope"
      attributes := #[
        Attribute.int "duplicate" 1,
        Attribute.int "duplicate" 2
      ]
    } }] }) "duplicate scope attribute key"
  expectRequestError (.duplicateAttributeKey (.record 0))
    (request { fixture with records := #[{ fixtureEvent with attributes := #[
      Attribute.array "outer" #[.kvlist #[
        Attribute.bool "duplicate" true,
        Attribute.bool "duplicate" false
      ]]
    ] }] }) "nested duplicate record attribute key"
  expectRequestError (.duplicateAttributeKey (.body 0))
    (request { fixture with records := #[{
      fixtureEvent with body := some duplicateKeyBody
    }] }) "duplicate body attribute key"
  expectRequestError (.invalidTraceIdLength 0 15)
    (request { fixture with records := #[{ fixtureEvent with traceId := bytes 15 0 }] })
    "short trace ID"
  expectRequestError (.allZeroTraceId 0)
    (request { fixture with records := #[{ fixtureEvent with traceId := bytes 16 0 }] })
    "all-zero trace ID"
  expectRequestError (.invalidSpanIdLength 0 9)
    (request { fixture with records := #[{ fixtureEvent with spanId := bytes 9 0 }] })
    "long span ID"
  expectRequestError (.allZeroSpanId 0)
    (request { fixture with records := #[{ fixtureEvent with spanId := bytes 8 0 }] })
    "all-zero span ID"
  expectRequestError (.reservedFlagBitsSet 0 256)
    (request { fixture with records := #[{ fixtureEvent with flags := 256 }] })
    "reserved trace flag bits"
  discard <| expectRequest
    (request { fixture with records := #[{
      fixtureEvent with traceId := ByteArray.empty, spanId := ByteArray.empty
    }] }) "absent identifiers"

private def responseBytes (response : ProtoResponse) : IO ByteArray :=
  expectProto
    (_root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceResponse.encode
      response)
    "encode response"

private def testResponses : IO Unit := do
  let accepted ← match decodeResponse (← responseBytes {}) with
    | .ok result => pure result
    | .error error => fail s!"decode accepted response: {repr error}"
  expectEq accepted {
    partialSuccessPresent := false
    rejectedLogRecords := 0
    errorMessagePresent := false
  } "accepted response"
  let partialResult ← match decodeResponse (← responseBytes {
      partial_success := some {
        rejected_log_records := 2
        error_message := "collector-controlled secret"
      }
    }) with
    | .ok result => pure result
    | .error error => fail s!"decode partial response: {repr error}"
  expectEq partialResult {
    partialSuccessPresent := true
    rejectedLogRecords := 2
    errorMessagePresent := true
  } "partial-success response"
  expect (!(toString (repr partialResult)).contains "collector-controlled secret")
    "response result retained collector-controlled text"
  match responseResult {
      partial_success := some { rejected_log_records := -1 }
    } with
  | .error error =>
      expectEq error .negativeRejectedLogRecords "negative rejection count"
  | .ok _ => fail "negative rejection count was accepted"
  match decodeResponse (ByteArray.mk #[0x80]) with
  | .error error => expectEq error .responseDecoding "malformed response"
  | .ok _ => fail "malformed response was accepted"

def run : IO Unit := do
  testAnyValues
  testSeverities
  testRequestShapeAndOrdering
  testValidation
  testResponses

end OpenTelemetry.Export.Otlp.Test.Logs

def main : IO Unit :=
  OpenTelemetry.Export.Otlp.Test.Logs.run
