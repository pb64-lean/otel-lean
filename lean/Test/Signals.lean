import OpenTelemetry.SDK.Trace
import OpenTelemetry.SDK.Metrics
import OpenTelemetry.Export.Prometheus

open OpenTelemetry

private def check (condition : Bool) (message : String) : IO Unit :=
  unless condition do throw (IO.userError message)

private def parent := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

private def contextTests : IO Unit := do
  let some span := SpanContext.parse? parent "vendor=value,other=value2"
    | throw (IO.userError "valid W3C context rejected")
  check (span.sampled && span.remote && span.traceparent == parent) "context round trip"
  let context := (Context.root.withSpan span).set "request" "one"
  let child := context.set "request" "two"
  check (context.get? "request" == some "one" && child.get? "request" == some "two") "context must remain immutable"
  check ((Context.extract (context.inject #[("TraceParent", "bad")])).span == some span) "replace propagation fields"
  check ((Context.extract #[("traceparent", parent), ("TraceParent", parent)]).span.isNone) "duplicate parents"
  for invalid in #[
      "00-00000000000000000000000000000000-b7ad6b7169203331-01",
      "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
      "00-0AF7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
      "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
      parent ++ "-extra", parent ++ "0", " " ++ parent] do
    check (SpanContext.parse? invalid |>.isNone) ("invalid traceparent accepted: " ++ invalid)
  check ((SpanContext.parse? (parent.replace "00-" "01-" ++ "-future")).isSome) "future version prefix"
  for invalid in #["vendor=a,vendor=b", "Upper=a", "a=", "a=x=y", "a=bad\nvalue", "a=x\r\n", "\na=x"] do
    check ((Propagation.traceState? invalid).isNone) "invalid tracestate accepted"
    check ((SpanContext.parse? parent invalid).map (·.traceState) == some "") "invalid state must not destroy valid parent"
  check (Propagation.traceState? "  a=x , ,b=y  " == some "a=x,b=y") "state OWS and empty members"
  let event := context.correlate { body := some (.string "hello") }
  check (event.traceId == span.traceId && event.spanId == span.spanId && event.flags == 1) "log correlation"

private def traceTests : IO Unit := do
  let clock ← Std.Mutex.new (100 : UInt64)
  let output ← Std.Mutex.new (#[] : Array Trace.SpanData)
  let fail ← Std.Mutex.new true
  let provider ← SDK.Trace.Provider.create {
    maxQueueSize := 2, maxBatchSize := 1, maxAttributes := 1, maxEvents := 1
  } {
    nowUnixNano := clock.atomically get
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
  } {
    exportBatch := fun _ spans => do
      if ← fail.atomically get then return .retryable "injected failure"
      output.atomically (modify (· ++ spans))
      return .success
  }
  let tracer := provider.tracer { name := "test" }
  let first ← tracer.start "first" {}
  first.setAttribute (.string "a" "1")
  first.setAttribute (.string "a" "2")
  first.setAttribute (.string "b" "3")
  first.addEvent "one" #[]
  first.addEvent "two" #[]
  first.setStatus .ok
  first.setStatus (.error "must not overwrite ok")
  clock.atomically (set (90 : UInt64))
  let tasks ← (List.range 16).mapM fun _ => IO.asTask first.finish
  for task in tasks do
    match ← IO.wait task with
    | .ok () => pure ()
    | .error error => throw error
  let second ← tracer.start "second" { parent := first.context }
  second.finish
  (← tracer.start "dropped" {}).finish
  check ((← provider.statistics).accepted == 2 && (← provider.statistics).dropped == 1) "idempotent finish and bounded queue"
  check (!(← provider.flush).isOk) "export failure visible"
  (← tracer.start "also dropped" {}).finish
  check ((← provider.statistics).dropped == 2) "inflight bytes count toward bound"
  fail.atomically (set false)
  check ((← provider.shutdown).isOk) "shutdown drains retained batch"
  let spans ← output.atomically get
  check (spans.size == 2) "exact export count"
  let some data := spans[0]? | throw (IO.userError "missing span")
  check (data.endTimeUnixNano == 100 && data.attributes == #[.string "a" "2"] &&
    data.droppedAttributes == 1 && data.events.size == 1 && data.droppedEvents == 1 &&
    data.status == .ok) "span limits, status precedence, monotonic duration"
  check (!(← tracer.start "closed" {}).isRecording) "closed provider does not record"
  check ((← provider.shutdown).isOk) "shutdown idempotence"
  let some remote := SpanContext.parse? parent | throw (IO.userError "missing remote context")
  check ((SDK.Trace.Sampler.parentBased .alwaysOff).sample (some remote) remote.traceId) "parent sampler"
  check (!(SDK.Trace.Sampler.ratio 0).sample none remote.traceId) "zero ratio"

private def metricTests : IO Unit := do
  let provider ← SDK.Metrics.Provider.create { maxSeries := 3 } (pure 100)
  let meter := provider.meter { name := "test" }
  let requests ← meter.counter "requests"
  let same ← meter.counter "requests"
  check (← requests.record 1 #[("route", "a")]) "counter admission"
  check (← same.record 2 #[("route", "a")]) "same descriptor shares aggregation"
  check (← requests.record 1 #[("route", "b")]) "second series"
  check (← requests.record 1 #[("route", "c")]) "overflow admission"
  check (← requests.record 1 #[("route", "d")]) "overflow aggregation"
  check (!(← requests.record (-1) #[])) "monotone counter"
  check (!(← requests.record (0 / 0) #[])) "NaN rejected"
  check (!(← requests.record 1 #[("route", "a"), ("route", "b")])) "duplicate labels rejected"
  let histogram ← meter.histogram "latency" #[1, 2] "s"
  for value in #[0.5, 1, 1.5, 3] do
    check (← histogram.record value #[]) "histogram admission"
  let concurrent ← meter.counter "concurrent"
  let tasks ← (List.range 16).mapM fun _ => IO.asTask do
    for _ in [:100] do check (← concurrent.record 1 #[]) "concurrent admission"
  for task in tasks do
    match ← IO.wait task with
    | .ok () => pure ()
    | .error error => throw error
  let snapshot ← provider.collect
  let some requestData := snapshot.metrics.find? (·.descriptor.name == "requests")
    | throw (IO.userError "missing requests")
  check (requestData.points.size == 3) "cardinality includes overflow"
  let overflow := requestData.points.find? (·.labels == #[("otel_metric_overflow", "true")])
  check (overflow.map (·.value) == some 2) "overflow preserves all measurements"
  let some histogramData := snapshot.metrics.find? (·.descriptor.name == "latency")
    | throw (IO.userError "missing histogram")
  check ((histogramData.points[0]?).map (·.bucketCounts) == some #[2, 1, 1]) "explicit buckets"
  let observed := snapshot.metrics.find? (·.descriptor.name == "concurrent")
  check ((observed.bind (fun data => data.points[0]?)).map (·.value) == some 1600) "atomic concurrent increments"
  let text := Export.Prometheus.encode snapshot
  check (Export.Prometheus.numberText 0.5 == "5e-1") "exact float exposition"
  check (Export.Prometheus.numberText 1e-9 != "0") "small measurements must survive exposition"
  check (Export.Prometheus.numberText 1 == "1") "integral float exposition"
  check ((text.splitOn "latency_bucket{le=\"+Inf\"} 4\n").length == 2) "Prometheus cumulative buckets"
  check ((← provider.collect) == snapshot) "collection does not reset cumulative data"
  let conflict ← try let _ ← meter.gauge "requests"; pure false catch _ => pure true
  check conflict "conflicting descriptors rejected"
  let _ ← provider.shutdown
  check (!(← requests.record 1 #[])) "closed provider rejects writes"

def main : IO Unit := do
  contextTests
  traceTests
  metricTests
  IO.println "OpenTelemetry context, trace, and metrics tests passed"
