import OpenTelemetry.Export.Otlp.Logs
import OpenTelemetry.Trace
import OpenTelemetry.Metrics
import OtlpProto.trace_service
import OtlpProto.metrics_service

namespace OpenTelemetry.Export.Otlp.Signals

abbrev TraceRequest := _root_.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest
abbrev TraceResponse := _root_.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse
abbrev MetricsRequest := _root_.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest
abbrev MetricsResponse := _root_.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse
abbrev ProtoSpan := _root_.opentelemetry.proto.trace.v1.Span
abbrev ProtoMetric := _root_.opentelemetry.proto.metrics.v1.Metric

private def attributes (entries : Array Attribute) : Except String Unit :=
  Logs.validateAttributes .resource entries |>.mapError (fun _ => "invalid OTLP attributes")

private def protoScope (scope : OpenTelemetry.Logs.InstrumentationScope) :
    _root_.opentelemetry.proto.common.v1.InstrumentationScope := {
  name := scope.name
  version := scope.version
  attributes := scope.attributes.map Logs.toProtoAttribute
  dropped_attributes_count := scope.droppedAttributesCount
}

private def protoResource (resource : Resource) :
    _root_.opentelemetry.proto.resource.v1.Resource := {
  attributes := resource.attributes.map Logs.toProtoAttribute
  dropped_attributes_count := resource.droppedAttributesCount
}

private def protoSpan (span : Trace.SpanData) : Except String ProtoSpan := do
  attributes span.attributes
  attributes span.scope.attributes
  if span.endTimeUnixNano < span.startTimeUnixNano then throw "invalid span interval"
  if span.parentSpanId.size != 0 && (span.parentSpanId.size != 8 || span.parentSpanId.data.all (· == 0)) then
    throw "invalid parent span ID"
  for event in span.events do attributes event.attributes
  for link in span.links do attributes link.attributes
  return {
    trace_id := span.context.traceId
    span_id := span.context.spanId
    trace_state := span.context.traceState
    parent_span_id := span.parentSpanId
    flags := span.context.traceFlags.toUInt32 ||| 256 ||| (if span.parentRemote then 512 else 0)
    name := span.name
    kind := match span.kind with
      | .internal => .SPAN_KIND_INTERNAL
      | .server => .SPAN_KIND_SERVER
      | .client => .SPAN_KIND_CLIENT
      | .producer => .SPAN_KIND_PRODUCER
      | .consumer => .SPAN_KIND_CONSUMER
    start_time_unix_nano := span.startTimeUnixNano
    end_time_unix_nano := span.endTimeUnixNano
    attributes := span.attributes.map Logs.toProtoAttribute
    dropped_attributes_count := span.droppedAttributes
    events := span.events.map fun event => {
      name := event.name
      time_unix_nano := event.timeUnixNano
      attributes := event.attributes.map Logs.toProtoAttribute
      dropped_attributes_count := event.droppedAttributes
    }
    dropped_events_count := span.droppedEvents
    links := span.links.map fun link => {
      trace_id := link.context.traceId
      span_id := link.context.spanId
      trace_state := link.context.traceState
      flags := link.context.traceFlags.toUInt32 ||| 256 ||| (if link.context.remote then 512 else 0)
      attributes := link.attributes.map Logs.toProtoAttribute
      dropped_attributes_count := link.droppedAttributes
    }
    dropped_links_count := span.droppedLinks
    status := some (match span.status with
      | .unset => { code := .STATUS_CODE_UNSET }
      | .ok => { code := .STATUS_CODE_OK }
      | .error detail => { code := .STATUS_CODE_ERROR, «message» := detail })
  }

/-- The request bounds match the trace SDK batch limit. Scope grouping preserves
first-seen order and compares the entire immutable scope. -/
def traceRequest (resource : Resource) (spans : Array Trace.SpanData) : Except String TraceRequest := do
  if spans.isEmpty || spans.size > 512 then throw "trace batch size must be 1..512"
  attributes resource.attributes
  let mut groups : Array (OpenTelemetry.Logs.InstrumentationScope × Array ProtoSpan) := #[]
  for span in spans do
    let encoded ← protoSpan span
    if let some index := groups.findIdx? (·.1 == span.scope) then
      groups := groups.modify index fun (scope, entries) => (scope, entries.push encoded)
    else groups := groups.push (span.scope, #[encoded])
  return { resource_spans := #[{
    resource := some (protoResource resource)
    schema_url := resource.schemaUrl
    scope_spans := groups.map fun (scope, spans) => {
      scope := some (protoScope scope), schema_url := scope.schemaUrl, spans }
  }] }

def encodeTraces (resource : Resource) (spans : Array Trace.SpanData) : Except String ByteArray := do
  _root_.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest.encodeWithOptions Protobuf.Encoding.EncodeOptions.withDeterministic
    (← traceRequest resource spans) |>.mapError (fun _ => "trace encoding failed")

private def pointAttributes (point : Metrics.Point) :=
  point.labels.map fun (key, value) => Logs.toProtoAttribute (.string key value)

private def numberPoint (point : Metrics.Point) :
    _root_.opentelemetry.proto.metrics.v1.NumberDataPoint := {
  attributes := pointAttributes point
  start_time_unix_nano := point.startTimeUnixNano
  time_unix_nano := point.timeUnixNano
  value := some (.as_double point.value)
}

private def histogramPoint (point : Metrics.Point) (bounds : Array Float) :
    _root_.opentelemetry.proto.metrics.v1.HistogramDataPoint := {
  attributes := pointAttributes point
  start_time_unix_nano := point.startTimeUnixNano
  time_unix_nano := point.timeUnixNano
  count := point.count
  sum := some point.sum
  bucket_counts := point.bucketCounts
  explicit_bounds := bounds
}

private def protoMetric (data : Metrics.Data) : Except String ProtoMetric := do
  attributes data.scope.attributes
  if data.descriptor.name.isEmpty then throw "empty metric name"
  let mut previous : Option Float := none
  for boundary in data.descriptor.boundaries do
    if boundary.isNaN || boundary.isInf || previous.any (· ≥ boundary) then
      throw "invalid explicit histogram boundaries"
    previous := some boundary
  for point in data.points do
    attributes (point.labels.map fun (key, value) => .string key value)
    if point.timeUnixNano < point.startTimeUnixNano || point.value.isNaN || point.value.isInf ||
        point.sum.isNaN || point.sum.isInf then throw "invalid metric point"
    if data.descriptor.kind == .counter && point.value < 0 then throw "negative monotonic counter"
    if data.descriptor.kind == .histogram &&
        (point.bucketCounts.size != data.descriptor.boundaries.size + 1 ||
         point.bucketCounts.foldl (· + ·) 0 != point.count) then throw "invalid histogram counts"
  let payload : _root_.opentelemetry.proto.metrics.v1.Metric.data_Type := match data.descriptor.kind with
    | .counter => .sum {
        data_points := data.points.map numberPoint
        aggregation_temporality := .AGGREGATION_TEMPORALITY_CUMULATIVE
        is_monotonic := true }
    | .gauge => .gauge { data_points := data.points.map numberPoint }
    | .histogram => .histogram {
        data_points := data.points.map (histogramPoint · data.descriptor.boundaries)
        aggregation_temporality := .AGGREGATION_TEMPORALITY_CUMULATIVE }
  return {
    name := data.descriptor.name
    description := data.descriptor.description
    unit := data.descriptor.unit
    data := some payload }

/-- Caller-owned snapshots are bounded at the wire boundary as well as the SDK. -/
def metricsRequest (snapshot : Metrics.Snapshot) : Except String MetricsRequest := do
  if snapshot.metrics.size > 128 then throw "metric batch exceeds 128 instruments"
  attributes snapshot.resource.attributes
  let mut groups : Array (OpenTelemetry.Logs.InstrumentationScope × Array ProtoMetric) := #[]
  for data in snapshot.metrics do
    if data.points.size > 2000 then throw "metric batch exceeds 2000 series per instrument"
    let encoded ← protoMetric data
    if let some index := groups.findIdx? (·.1 == data.scope) then
      groups := groups.modify index fun (scope, entries) => (scope, entries.push encoded)
    else groups := groups.push (data.scope, #[encoded])
  return { resource_metrics := #[{
    resource := some (protoResource snapshot.resource)
    schema_url := snapshot.resource.schemaUrl
    scope_metrics := groups.map fun (scope, metrics) => {
      scope := some (protoScope scope), schema_url := scope.schemaUrl, metrics }
  }] }

def encodeMetrics (snapshot : Metrics.Snapshot) : Except String ByteArray := do
  _root_.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest.encodeWithOptions Protobuf.Encoding.EncodeOptions.withDeterministic
    (← metricsRequest snapshot) |>.mapError (fun _ => "metric encoding failed")

structure ExportResult where
  partialSuccess : Bool := false
  rejected : Nat := 0
  errorMessagePresent : Bool := false
deriving BEq, Repr

def decodeTraceResponse (bytes : ByteArray) : Except String ExportResult := do
  let response ← _root_.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse.decode bytes |>.mapError (fun _ => "invalid trace response")
  match response.partial_success with
  | none => return {}
  | some success =>
      if success.rejected_spans < 0 then throw "negative rejected span count"
      return {
        partialSuccess := true
        rejected := success.rejected_spans.toInt.toNat
        errorMessagePresent := !success.error_message.isEmpty }

def decodeMetricsResponse (bytes : ByteArray) : Except String ExportResult := do
  let response ← _root_.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse.decode bytes |>.mapError (fun _ => "invalid metrics response")
  match response.partial_success with
  | none => return {}
  | some success =>
      if success.rejected_data_points < 0 then throw "negative rejected metric count"
      return {
        partialSuccess := true
        rejected := success.rejected_data_points.toInt.toNat
        errorMessagePresent := !success.error_message.isEmpty }

end OpenTelemetry.Export.Otlp.Signals
