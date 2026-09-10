module

public import OpenTelemetry.Logs
public import OtlpProto.logs_service
public import Std.Data.HashMap
public import Std.Data.HashSet

public section

/-!
# OTLP logs protobuf codec

This module is the pure boundary between the transport-independent logs API
and the Bazel-pinned OpenTelemetry protobuf vocabulary.  It validates shapes,
constructs deterministic requests, and interprets partial-success responses.
Transport, retry, scheduling, and shutdown ownership belong to higher layers.
-/

namespace OpenTelemetry.Export.Otlp.Logs

open OpenTelemetry
open OpenTelemetry.Logs

abbrev ProtoRequest :=
  _root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest
abbrev ProtoResponse :=
  _root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceResponse
abbrev ProtoPartialSuccess :=
  _root_.opentelemetry.proto.collector.logs.v1.ExportLogsPartialSuccess
abbrev ProtoSeverity :=
  _root_.opentelemetry.proto.logs.v1.SeverityNumber
abbrev ProtoAnyValue :=
  _root_.opentelemetry.proto.common.v1.AnyValue
abbrev ProtoKeyValue :=
  _root_.opentelemetry.proto.common.v1.KeyValue
abbrev ProtoLogRecord :=
  _root_.opentelemetry.proto.logs.v1.LogRecord

/-- Maximum number of records accepted by one request encoder invocation. -/
def maximumBatchSize : Nat := 512

/-- Exact generated OTLP LogsService method; clients need not hand-spell it. -/
def exportMethod : Grpc.MethodName :=
  _root_.opentelemetry.proto.collector.logs.v1.LogsService.ExportMethod

/-- One OTLP export request shares a resource and may contain many scopes. -/
structure Batch where
  resource : Resource := {}
  records : Array Event
deriving BEq

/-- Identifies which OTLP attribute collection failed validation. -/
inductive AttributeOwner where
  | resource
  | scope (recordIndex : Nat)
  | record (recordIndex : Nat)
  | body (recordIndex : Nat)
deriving BEq, DecidableEq, Repr

inductive Error where
  | emptyBatch
  | batchTooLarge (actual : Nat)
  | emptyAttributeKey (owner : AttributeOwner)
  | duplicateAttributeKey (owner : AttributeOwner)
  | invalidTraceIdLength (recordIndex actual : Nat)
  | allZeroTraceId (recordIndex : Nat)
  | invalidSpanIdLength (recordIndex actual : Nat)
  | allZeroSpanId (recordIndex : Nat)
  | reservedFlagBitsSet (recordIndex : Nat) (actual : UInt32)
  | requestEncoding
  | responseDecoding
  | negativeRejectedLogRecords
deriving BEq, DecidableEq, Repr

namespace SeverityNumber

/-- Project the API severity onto the generated OTLP enum. -/
def toProto : OpenTelemetry.Logs.SeverityNumber → ProtoSeverity
  | .unspecified => .SEVERITY_NUMBER_UNSPECIFIED
  | .trace => .SEVERITY_NUMBER_TRACE
  | .trace2 => .SEVERITY_NUMBER_TRACE2
  | .trace3 => .SEVERITY_NUMBER_TRACE3
  | .trace4 => .SEVERITY_NUMBER_TRACE4
  | .debug => .SEVERITY_NUMBER_DEBUG
  | .debug2 => .SEVERITY_NUMBER_DEBUG2
  | .debug3 => .SEVERITY_NUMBER_DEBUG3
  | .debug4 => .SEVERITY_NUMBER_DEBUG4
  | .info => .SEVERITY_NUMBER_INFO
  | .info2 => .SEVERITY_NUMBER_INFO2
  | .info3 => .SEVERITY_NUMBER_INFO3
  | .info4 => .SEVERITY_NUMBER_INFO4
  | .warn => .SEVERITY_NUMBER_WARN
  | .warn2 => .SEVERITY_NUMBER_WARN2
  | .warn3 => .SEVERITY_NUMBER_WARN3
  | .warn4 => .SEVERITY_NUMBER_WARN4
  | .error => .SEVERITY_NUMBER_ERROR
  | .error2 => .SEVERITY_NUMBER_ERROR2
  | .error3 => .SEVERITY_NUMBER_ERROR3
  | .error4 => .SEVERITY_NUMBER_ERROR4
  | .fatal => .SEVERITY_NUMBER_FATAL
  | .fatal2 => .SEVERITY_NUMBER_FATAL2
  | .fatal3 => .SEVERITY_NUMBER_FATAL3
  | .fatal4 => .SEVERITY_NUMBER_FATAL4

end SeverityNumber

mutual
  /-- Encode every recursive OTLP `AnyValue` case. -/
  partial def toProtoValue : AttributeValue → ProtoAnyValue
    | .empty => {}
    | .string value => { value := some (.string_value value) }
    | .bool value => { value := some (.bool_value value) }
    | .int value => { value := some (.int_value value) }
    | .double value => { value := some (.double_value value) }
    | .bytes value => { value := some (.bytes_value value) }
    | .array values => {
        value := some (.array_value { values := values.map toProtoValue })
      }
    | .kvlist values => {
        value := some (.kvlist_value { values := values.map toProtoAttribute })
      }

  /-- Encode an OpenTelemetry key/value pair. -/
  partial def toProtoAttribute (entry : Attribute) : ProtoKeyValue := {
    key := entry.key
    value := some (toProtoValue entry.value)
  }
end

mutual
  private partial def valueHasEmptyKey : AttributeValue → Bool
    | .empty => false
    | .array values => values.any valueHasEmptyKey
    | .kvlist values => values.any attributeHasEmptyKey
    | _ => false

  private partial def attributeHasEmptyKey (entry : Attribute) : Bool :=
    entry.key.isEmpty || valueHasEmptyKey entry.value
end

private def hasDuplicateKeys (attributes : Array Attribute) : Bool := Id.run do
  -- Most instrumentation has only a handful of attributes. Avoid allocating
  -- a table there, but keep wide attribute collections expected-linear.
  if attributes.size ≤ 8 then
    for hi : i in [:attributes.size] do
      for hj : j in [:i] do
        have hj' : j < attributes.size :=
          Nat.lt_trans hj.upper hi.upper
        if attributes[i].key == attributes[j].key then
          return true
    return false
  let mut seen : Std.HashSet String := Std.HashSet.emptyWithCapacity attributes.size
  for entry in attributes do
    let (duplicate, next) := seen.containsThenInsert entry.key
    -- Consume the old table before the early return; retaining it here forces
    -- the native runtime to copy the bucket array on every successful insert.
    seen := next
    if duplicate then
      return true
  return false

mutual
  private partial def valueHasDuplicateKeys : AttributeValue → Bool
    | .empty => false
    | .array values => values.any valueHasDuplicateKeys
    | .kvlist values =>
        hasDuplicateKeys values || values.any attributeHasDuplicateKeys
    | _ => false

  private partial def attributeHasDuplicateKeys (entry : Attribute) : Bool :=
    valueHasDuplicateKeys entry.value
end

private def allZero (bytes : ByteArray) : Bool :=
  bytes.data.all (· == 0)

/-- Shared checked recursive attribute boundary used by all OTLP signals. -/
def validateAttributes
    (owner : AttributeOwner) (attributes : Array Attribute) : Except Error Unit := do
  if attributes.any attributeHasEmptyKey then
    throw (.emptyAttributeKey owner)
  if hasDuplicateKeys attributes || attributes.any attributeHasDuplicateKeys then
    throw (.duplicateAttributeKey owner)

private def validateValue
    (owner : AttributeOwner) (value : AttributeValue) : Except Error Unit := do
  if valueHasEmptyKey value then
    throw (.emptyAttributeKey owner)
  if valueHasDuplicateKeys value then
    throw (.duplicateAttributeKey owner)

private def logRecord (index : Nat) (event : Event) : Except Error ProtoLogRecord := do
  validateAttributes (.scope index) event.scope.attributes
  validateAttributes (.record index) event.attributes
  match event.body with
  | none => pure ()
  | some value => validateValue (.body index) value
  if event.traceId.size != 0 && event.traceId.size != 16 then
    throw (.invalidTraceIdLength index event.traceId.size)
  if event.traceId.size != 0 && allZero event.traceId then
    throw (.allZeroTraceId index)
  if event.spanId.size != 0 && event.spanId.size != 8 then
    throw (.invalidSpanIdLength index event.spanId.size)
  if event.spanId.size != 0 && allZero event.spanId then
    throw (.allZeroSpanId index)
  if 255 < event.flags.toNat then
    throw (.reservedFlagBitsSet index event.flags)
  pure {
    time_unix_nano := event.timeUnixNano
    observed_time_unix_nano := event.observedTimeUnixNano
    severity_number := SeverityNumber.toProto event.severityNumber
    severity_text := event.severityText
    body := event.body.map toProtoValue
    attributes := event.attributes.map toProtoAttribute
    dropped_attributes_count := event.droppedAttributesCount
    flags := event.flags
    trace_id := event.traceId
    span_id := event.spanId
    event_name := event.eventName
  }

private structure ScopeGroup where
  scope : InstrumentationScope
  records : Array ProtoLogRecord

-- The index deliberately excludes recursive attributes: scope equality uses
-- Float equality (including equal signed zero and nonreflexive NaN). Every
-- candidate receives a complete-scope comparison.
private abbrev ScopeKey := String × String × UInt32 × String

private def scopeKey (scope : InstrumentationScope) : ScopeKey :=
  (scope.name, scope.version, scope.droppedAttributesCount, scope.schemaUrl)

private structure ScopeGroups where
  ordered : Array ScopeGroup := #[]
  index : Std.HashMap ScopeKey (Array Nat) := {}

/-- The index only locates candidates; output always follows first-seen order. -/
private def appendScope
    (groups : ScopeGroups) (scope : InstrumentationScope)
    (record : ProtoLogRecord) : ScopeGroups := Id.run do
  -- The common single-scope batch avoids hashing on every record.
  if let some first := groups.ordered[0]? then
    if first.scope == scope then
      return { groups with ordered := groups.ordered.modify 0 fun group =>
        { group with records := group.records.push record } }
  let key := scopeKey scope
  let candidates := groups.index[key]?.getD #[]
  for i in candidates do
    if let some group := groups.ordered[i]? then
      if group.scope == scope then
        return { groups with ordered := groups.ordered.modify i fun group =>
          { group with records := group.records.push record } }
  return {
    ordered := groups.ordered.push { scope, records := #[record] }
    index := groups.index.insert key (candidates.push groups.ordered.size)
  }

private def scopeLogs (groups : Array ScopeGroup) :
    Array _root_.opentelemetry.proto.logs.v1.ScopeLogs :=
  groups.map fun group => {
    scope := some {
      name := group.scope.name
      version := group.scope.version
      attributes := group.scope.attributes.map toProtoAttribute
      dropped_attributes_count := group.scope.droppedAttributesCount
    }
    log_records := group.records
    schema_url := group.scope.schemaUrl
  }

/-- Construct one checked OTLP logs request. -/
def request (batch : Batch) : Except Error ProtoRequest := do
  if batch.records.isEmpty then
    throw .emptyBatch
  if batch.records.size > maximumBatchSize then
    throw (.batchTooLarge batch.records.size)
  validateAttributes .resource batch.resource.attributes
  let mut groups : ScopeGroups := {}
  for index in [:batch.records.size] do
    let some event := batch.records[index]?
      | throw .emptyBatch
    groups := appendScope groups event.scope (← logRecord index event)
  pure {
    resource_logs := #[{
      resource := some {
        attributes := batch.resource.attributes.map toProtoAttribute
        dropped_attributes_count := batch.resource.droppedAttributesCount
      }
      scope_logs := scopeLogs groups.ordered
      schema_url := batch.resource.schemaUrl
    }]
  }

/-- Deterministic request bytes used by runtimes and byte-level tests. -/
def encodeRequest (request : ProtoRequest) :
    Except Protobuf.Encoding.ProtoError ByteArray :=
  _root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest.encodeWithOptions
    Protobuf.Encoding.EncodeOptions.withDeterministic request

/-- Validate and deterministically encode a batch in one call. -/
def encodeBatch (batch : Batch) : Except Error ByteArray := do
  let request ← request batch
  match encodeRequest request with
  | .ok bytes => pure bytes
  | .error _ => throw .requestEncoding

structure ExportResult where
  /-- Distinguish an absent envelope from a present, empty envelope. -/
  partialSuccessPresent : Bool
  rejectedLogRecords : Nat
  /-- Presence only: never retain or render collector-controlled response text. -/
  errorMessagePresent : Bool
deriving BEq, Repr

/-- Interpret OTLP's optional partial-success envelope conservatively. -/
def responseResult (response : ProtoResponse) : Except Error ExportResult := do
  match response.partial_success with
  | none => pure {
      partialSuccessPresent := false
      rejectedLogRecords := 0
      errorMessagePresent := false
    }
  | some success =>
      if success.rejected_log_records < 0 then
        throw .negativeRejectedLogRecords
      pure {
        partialSuccessPresent := true
        rejectedLogRecords := success.rejected_log_records.toInt.toNat
        errorMessagePresent := !success.error_message.isEmpty
      }

/-- Decode generated protobuf bytes and then validate the semantic response. -/
def decodeResponse (bytes : ByteArray) : Except Error ExportResult := do
  let response ← match
      _root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceResponse.decode bytes with
    | .ok response => pure response
    | .error _ => throw .responseDecoding
  responseResult response

end OpenTelemetry.Export.Otlp.Logs
