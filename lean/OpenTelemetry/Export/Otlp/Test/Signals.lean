import OpenTelemetry.Export.Otlp.Signals
import OpenTelemetry.SDK.Metrics
import OpenTelemetry.SDK.Trace

open OpenTelemetry
open OpenTelemetry.Export.Otlp.Signals

private def check (ok : Bool) (detail : String) : IO Unit :=
  unless ok do throw (IO.userError detail)

private def wireHistogram (snapshot : Metrics.Snapshot) :
    IO _root_.opentelemetry.proto.metrics.v1.HistogramDataPoint := do
  let .ok encoded := encodeMetrics snapshot | throw (IO.userError "metric encoding")
  let .ok metrics := _root_.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest.decode encoded
    | throw (IO.userError "metric decoding")
  check (metrics.resource_metrics.size == 1) "metric resource wire"
  let some (.histogram histogram) := (do
      let resource ← metrics.resource_metrics[0]?
      let scope ← resource.scope_metrics[0]?
      let metric ← scope.metrics[0]?
      metric.data)
    | throw (IO.userError "histogram oneof wire")
  check (histogram.aggregation_temporality == .AGGREGATION_TEMPORALITY_CUMULATIVE)
    "histogram temporality wire"
  let some point := histogram.data_points[0]? | throw (IO.userError "histogram point wire")
  return point

private def gaugeTests : IO Unit := do
  let clock ← IO.mkRef (100 : UInt64)
  let provider ← SDK.Metrics.Provider.create {} clock.get
  let gauge ← provider.meter.gauge "active"
  for (time, value) in #[(100, 1), (300, 2), (200, 3)] do
    clock.set time
    check (← gauge.record value #[]) "gauge observation"
  clock.set 400
  let .ok bytes := encodeMetrics (← provider.collect) | throw (IO.userError "gauge encoding")
  let .ok request := _root_.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest.decode bytes
    | throw (IO.userError "gauge decoding")
  let some (.gauge data) := (do
      let resource ← request.resource_metrics[0]?
      let scope ← resource.scope_metrics[0]?
      let metric ← scope.metrics[0]?
      metric.data)
    | throw (IO.userError "missing gauge")
  let #[point] := data.data_points | throw (IO.userError "expected one gauge point")
  let some (.as_double value) := point.value | throw (IO.userError "missing gauge value")
  check (point.time_unix_nano == 300 && value == 2) "gauge timestamp and value came from different samples"

private def histogramTests : IO Unit := do
  let empty : Metrics.Point := {
    startTimeUnixNano := 100, timeUnixNano := 200, bucketCounts := #[0, 0] }
  let snapshot := fun (point : Metrics.Point) => ({
    metrics := #[{
      descriptor := { name := "duration", kind := .histogram, boundaries := #[1] }
      points := #[point] }]
  } : Metrics.Snapshot)
  check (metricsRequest (snapshot empty)).isOk "empty histogram"
  let wrapped := { empty with bucketCounts := #[(UInt64.size - 1).toUInt64, 1] }
  check (!(metricsRequest (snapshot wrapped)).isOk) "bucket counts must not wrap"
  check (!(metricsRequest (snapshot { empty with sum := 1 })).isOk) "empty histogram with nonzero sum"

  let clock ← IO.mkRef (100 : UInt64)
  let provider ← SDK.Metrics.Provider.create {} clock.get
  let instrument ← provider.meter.histogram "temperature" #[0]
  check (← instrument.record (-1) #[]) "negative sample"
  check (← instrument.record 3 #[]) "positive sample"
  for time in #[200, 300] do
    clock.set time
    let point ← wireHistogram (← provider.collect)
    check (point.start_time_unix_nano == 100 && point.time_unix_nano == time)
      "cumulative histogram collection interval"
    check (point.count == 2 && point.bucket_counts == #[1, 1] && point.sum.isNone)
      "mixed signs must omit sum even when the total is positive"

private def nestedAttributeTest (context : SpanContext) : IO Unit := do
  let nested := fun (entries : Array Attribute) =>
    #[Attribute.kvlist "outer" #[.array "items" #[.bool true, .kvlist entries]]]
  let entries := nested #[.int "x" 1, .string "" "empty", .int "y" 2, .int "x" 3]
  let expected := nested #[.int "x" 3, .int "y" 2]
  let sent ← IO.mkRef ((#[], #[]) : Array Attribute × Array Trace.SpanData)
  let provider ← SDK.Trace.Provider.create { maxAttributes := 1, resource.attributes := entries } {
    nowUnixNano := pure 100
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
  } {
    exportBatch := fun resource spans => do
      if let .error detail := encodeTraces resource spans then return .permanentFailure detail
      sent.set (resource.attributes, spans)
      return .success
  }
  let tracer := provider.tracer { attributes := entries }
  let first ← tracer.start "nested" {
    attributes := entries, links := #[{ context, attributes := entries }]
  }
  first.addEvent "event" entries
  first.finish
  (← provider.tracer.start "unrelated" {}).finish
  check (← provider.flush).isOk "nested attributes rejected the trace batch"
  let (resourceAttrs, #[span, other]) := ← sent.get | throw (IO.userError "expected both spans in one export")
  check (resourceAttrs == expected && span.scope.attributes == expected && other.scope.attributes.isEmpty)
    "resource and scope key normalization"
  check (span.name == "nested" && other.name == "unrelated" && span.attributes == expected &&
    span.droppedAttributes == 0 && span.events == #[{
      name := "event", timeUnixNano := 100, attributes := expected
    }] && span.links == #[{ context, attributes := expected }]) "nested key normalization"

def main : IO Unit := do
  let some context := SpanContext.parse?
      "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    | throw (IO.userError "context fixture")
  nestedAttributeTest context
  let span : Trace.SpanData := {
    context, name := "request", kind := .server,
    startTimeUnixNano := 100, endTimeUnixNano := 200,
    attributes := #[.string "rpc.system" "grpc"],
    events := #[{ name := "event", timeUnixNano := 150 }],
    links := #[{ context }], status := .error "failed"
  }
  let .ok bytes := encodeTraces {} #[span] | throw (IO.userError "trace encoding")
  let .ok decoded := _root_.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest.decode bytes
    | throw (IO.userError "trace decoding")
  let record := (decoded.resource_spans[0]?.bind (fun resource => resource.scope_spans[0]?) |>.bind (fun scope => scope.spans[0]?))
  check (record.map (·.trace_id) == some context.traceId) "trace ID wire"
  check (record.map (·.name) == some "request") "span wire"
  check (record.map (·.kind) == some .SPAN_KIND_SERVER) "span kind wire"
  let status := record.bind (·.status)
  check (status.map (·.code) == some .STATUS_CODE_ERROR) "span status wire"
  check (status.map (·.message) == some "failed") "span status message wire"
  check (!(encodeTraces {} #[{ span with endTimeUnixNano := 0 }]).isOk) "invalid interval rejected"
  check (!(encodeTraces {} #[span, { span with name := "" }]).isOk) "empty span name accepted"
  let events := span.events.push { name := "", timeUnixNano := 175 }
  check (!(encodeTraces {} #[{ span with events }]).isOk) "empty event name accepted"
  check (!(encodeTraces {} #[{ span with attributes := #[.string "a" "x", .string "a" "y"] }]).isOk) "duplicate keys rejected"
  let snapshot : Metrics.Snapshot := { metrics := #[{
    descriptor := { name := "duration", kind := .histogram, boundaries := #[1, 2] }
    points := #[{
      startTimeUnixNano := 100
      timeUnixNano := 200
      count := 3
      sum := 4
      bucketCounts := #[1, 1, 1] }]
  }] }
  let point ← wireHistogram snapshot
  check (point.count == 3 && point.sum == some 4) "histogram count and sum wire"
  check (point.explicit_bounds == #[1, 2] && point.bucket_counts == #[1, 1, 1])
    "histogram buckets wire"
  histogramTests
  gaugeTests
  check ((decodeTraceResponse .empty).toOption == some {}) "empty success response"
  let .ok partialBytes := _root_.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse.encode {
      partial_success := some { rejected_spans := 2, error_message := "collector detail" } }
    | throw (IO.userError "partial encoding")
  check ((decodeTraceResponse partialBytes).toOption == some { partialSuccess := true, rejected := 2, errorMessagePresent := true }) "partial success wire"
  let .ok negative := _root_.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse.encode {
      partial_success := some { rejected_data_points := -1 } }
    | throw (IO.userError "negative fixture encoding")
  check (!(decodeMetricsResponse negative).isOk) "negative rejected count"
  check (!(decodeMetricsResponse ⟨#[255]⟩).isOk) "malformed response"
  IO.println "OpenTelemetry OTLP signals wire tests passed"
