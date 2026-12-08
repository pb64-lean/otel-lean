import OpenTelemetry.Export.Otlp.Signals

open OpenTelemetry
open OpenTelemetry.Export.Otlp.Signals

private def check (ok : Bool) (detail : String) : IO Unit :=
  unless ok do throw (IO.userError detail)

def main : IO Unit := do
  let some context := SpanContext.parse?
      "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    | throw (IO.userError "context fixture")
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
  check (point.count == 3 && point.sum == some 4) "histogram count and sum wire"
  check (point.explicit_bounds == #[1, 2] && point.bucket_counts == #[1, 1, 1])
    "histogram buckets wire"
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
