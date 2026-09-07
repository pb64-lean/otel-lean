import OpenTelemetry.Export.Otlp.Logs

/-!
Test-only validation and request construction frozen from commit 533f493.
Keep this straightforward list implementation independent of codec optimizations.
Unchanged value projections and protobuf serialization are shared deliberately.
-/
namespace OpenTelemetry.Export.Otlp.Test.LegacyCodec

open OpenTelemetry OpenTelemetry.Logs OpenTelemetry.Export.Otlp.Logs

mutual
  private partial def valueHasEmptyKey : AttributeValue → Bool
    | .empty => false
    | .array values => values.any valueHasEmptyKey
    | .kvlist values => values.any attributeHasEmptyKey
    | _ => false
  private partial def attributeHasEmptyKey (entry : Attribute) : Bool :=
    entry.key.isEmpty || valueHasEmptyKey entry.value
end

private def hasDuplicateKeys (attributes : Array Attribute) : Bool :=
  let keys := attributes.toList.map (·.key)
  keys.eraseDups.length != keys.length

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

private def validateAttributes
    (owner : AttributeOwner) (attributes : Array Attribute) : Except Error Unit := do
  if attributes.any attributeHasEmptyKey then throw (.emptyAttributeKey owner)
  if hasDuplicateKeys attributes || attributes.any attributeHasDuplicateKeys then
    throw (.duplicateAttributeKey owner)

private def validateValue
    (owner : AttributeOwner) (value : AttributeValue) : Except Error Unit := do
  if valueHasEmptyKey value then throw (.emptyAttributeKey owner)
  if valueHasDuplicateKeys value then throw (.duplicateAttributeKey owner)

private def logRecord (index : Nat) (event : Event) : Except Error ProtoLogRecord := do
  validateAttributes (.scope index) event.scope.attributes
  validateAttributes (.record index) event.attributes
  match event.body with
  | none => pure ()
  | some value => validateValue (.body index) value
  if event.traceId.size != 0 && event.traceId.size != 16 then
    throw (.invalidTraceIdLength index event.traceId.size)
  if event.traceId.size != 0 && event.traceId.toList.all (· == 0) then
    throw (.allZeroTraceId index)
  if event.spanId.size != 0 && event.spanId.size != 8 then
    throw (.invalidSpanIdLength index event.spanId.size)
  if event.spanId.size != 0 && event.spanId.toList.all (· == 0) then
    throw (.allZeroSpanId index)
  if 255 < event.flags.toNat then throw (.reservedFlagBitsSet index event.flags)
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

private def appendScope
    (groups : List ScopeGroup) (scope : InstrumentationScope)
    (record : ProtoLogRecord) : List ScopeGroup :=
  match groups with
  | [] => [{ scope, records := #[record] }]
  | group :: rest =>
      if group.scope == scope then
        { group with records := group.records.push record } :: rest
      else group :: appendScope rest scope record

private def scopeLogs (groups : List ScopeGroup) :
    Array _root_.opentelemetry.proto.logs.v1.ScopeLogs :=
  groups.toArray.map fun group => {
    scope := some {
      name := group.scope.name
      version := group.scope.version
      attributes := group.scope.attributes.map toProtoAttribute
      dropped_attributes_count := group.scope.droppedAttributesCount
    }
    log_records := group.records
    schema_url := group.scope.schemaUrl
  }

def request (batch : Batch) : Except Error ProtoRequest := do
  if batch.records.isEmpty then throw .emptyBatch
  if batch.records.size > maximumBatchSize then
    throw (.batchTooLarge batch.records.size)
  validateAttributes .resource batch.resource.attributes
  let mut groups : List ScopeGroup := []
  for index in [:batch.records.size] do
    let some event := batch.records[index]? | throw .emptyBatch
    groups := appendScope groups event.scope (← logRecord index event)
  pure {
    resource_logs := #[{
      resource := some {
        attributes := batch.resource.attributes.map toProtoAttribute
        dropped_attributes_count := batch.resource.droppedAttributesCount
      }
      scope_logs := scopeLogs groups
      schema_url := batch.resource.schemaUrl
    }]
  }

def encodeBatch (batch : Batch) : Except Error ByteArray := do
  let request ← request batch
  match encodeRequest request with
  | .ok bytes => pure bytes
  | .error _ => throw .requestEncoding

end OpenTelemetry.Export.Otlp.Test.LegacyCodec
