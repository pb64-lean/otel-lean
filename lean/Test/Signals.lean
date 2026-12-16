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
  check (Context.extract #[] context == context) "absent traceparent cleared base context"
  check (Context.extract #[("tracestate", "new=state")] context == context)
    "tracestate without traceparent changed base context"
  check (Context.extract #[("traceparent", parent), ("TraceParent", parent)] context == context)
    "duplicate traceparent cleared base context"
  let replacement := Context.extract #[("traceparent", parent)] context
  check (replacement.span == SpanContext.parse? parent && replacement.values == context.values)
    "valid traceparent must replace only the base span"
  for invalid in #[
      "00-00000000000000000000000000000000-b7ad6b7169203331-01",
      "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
      "00-0AF7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
      "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
      parent ++ "-extra", parent ++ "0", " " ++ parent] do
    check (SpanContext.parse? invalid |>.isNone) ("invalid traceparent accepted: " ++ invalid)
    check (Context.extract #[("traceparent", invalid)] context == context)
      "malformed traceparent cleared base context"
  check ((SpanContext.parse? (parent.replace "00-" "01-" ++ "-future")).isSome) "future version prefix"
  let future := "01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-81"
  for suffix in #["", "-extra--more", "-"] do
    let extracted := Context.extract #[("traceparent", future ++ suffix)]
    check (extracted.inject == #[("traceparent", parent)]) "future traceparent downgrade"
  check ((SpanContext.parse? (future ++ "extra")).isNone) "missing future extension separator"
  check ((SpanContext.parse? (future.replace "01-" "ff-" ++ "-extra--more")).isNone)
    "reserved version with suffix"
  let some unsampled := SpanContext.create? span.traceId span.spanId 0x80
    | throw (IO.userError "context creation failed")
  check (unsampled.traceparent == parent.replace "-01" "-00") "reserved trace flags leaked"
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
  let some remote := SpanContext.parse? parent | throw (IO.userError "missing remote context")
  let entries := #[Attribute.string "" "empty", .string "a" "1", .string "b" "excess", .string "a" "2"]
  let maxDrops := (UInt32.size - 1).toUInt32
  let first ← tracer.start "first" {
    links := #[{ context := remote, attributes := entries, droppedAttributes := 3 },
      { context := remote, attributes := entries, droppedAttributes := maxDrops }]
  }
  first.setAttribute (.string "a" "1")
  first.setAttribute (.string "a" "2")
  first.setAttribute (.string "b" "3")
  first.addEvent "one" entries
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
  check (data.events == #[{
    name := "one", timeUnixNano := 100, attributes := data.attributes, droppedAttributes := 2
  }]) "event attribute replacement and limit"
  check (data.links[0]? == some {
    context := remote, attributes := data.attributes, droppedAttributes := 5
  }) "link replacement and prior drop count"
  check (data.links[1]?.map (·.droppedAttributes) == some maxDrops) "link drop count wrapped"
  let closed ← tracer.start "closed" {}
  check (!(← closed.isRecording)) "closed provider does not record"
  check ((← provider.shutdown).isOk) "shutdown idempotence"
  check ((SDK.Trace.Sampler.parentBased .alwaysOff).sample (some remote) remote.traceId) "parent sampler"
  check (!(SDK.Trace.Sampler.ratio 0).sample none remote.traceId) "zero ratio"

private def finishTests : IO Unit := do
  let calls ← IO.mkRef 0
  let provider ← SDK.Trace.Provider.create {} {
    nowUnixNano := do
      calls.modify (· + 1)
      if (← calls.get) > 2 then throw (IO.userError "clock used after finish")
      return 100
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
  } { exportBatch := fun _ _ => pure .success }
  let span ← provider.tracer.start "finish" {}
  check (← span.isRecording) "live sampled span was not recording"
  span.finish
  check (!(← span.isRecording)) "finished span still recording"
  span.finish
  span.addEvent "late" #[]
  check ((← calls.get) == 2 && (← provider.statistics).accepted == 1)
    "finished span read the clock or submitted twice"
  check (← provider.shutdown |>.map Except.isOk) "finished span did not drain"

private def overlappingFinishTests : IO Unit := do
  for failFirst in #[true, false] do
    let entered ← IO.Promise.new
    let release ← IO.Promise.new
    let joined ← IO.Promise.new
    let calls ← Std.Mutex.new 0
    let exported ← IO.mkRef (#[] : Array Trace.SpanData)
    let provider ← SDK.Trace.Provider.create {} {
      randomBytes := fun n => pure ⟨Array.replicate n 1⟩
      beforeFinishWait := joined.resolve true
      nowUnixNano := do
        let call ← calls.atomically do
          modify (· + 1)
          get
        if call == 2 then
          entered.resolve ()
          IO.wait release.result!
          if failFirst then throw (IO.userError "first end clock failed")
        return call.toUInt64
    } {
      exportBatch := fun _ spans => do
        exported.modify (· ++ spans)
        return .success
    }
    let span ← provider.tracer.start "overlap" {}
    let first ← IO.asTask span.finish .dedicated
    IO.wait entered.result!
    let second ← IO.asTask (do
      try span.finish
      finally joined.resolve false) .dedicated
    -- The second caller has either observed the pending attempt or returned
    -- prematurely. Only now let the first clock finish.
    let waited ← IO.wait joined.result!
    release.resolve ()
    let firstResult ← IO.wait first
    let secondResult ← IO.wait second
    check (waited && firstResult.isOk == !failFirst && secondResult.isOk)
      "overlapping finishers did not coordinate the first attempt"
    check (!(← span.isRecording) && (← provider.statistics).accepted == 1)
      "overlapping finish left the span recording or failed to submit exactly once"
    span.finish
    let expected := if failFirst then 3 else 2
    check ((← calls.atomically get) == expected) "unexpected end clock read"
    check (← provider.shutdown |>.map Except.isOk) "overlapping finish did not drain"
    let spans ← exported.get
    check (spans.size == 1 && spans[0]?.map (·.endTimeUnixNano) == some expected.toUInt64)
      "overlapping finish exported the wrong attempt"

private def traceClockTests : IO Unit := do
  let clock ← IO.mkRef (pure 0 : IO Nat)
  let sent ← IO.mkRef (#[] : Array String)
  let provider ← SDK.Trace.Provider.create { maxBatchSize := 1 } {
    nowUnixNano := pure 100
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
    monotonicNanoseconds := do (← clock.get)
  } {
    timeoutMilliseconds := 1
    exportBatch := fun _ spans => do
      sent.modify (· ++ spans.map (·.name))
      return .success
  }
  for name in #["first", "second"] do
    (← provider.tracer.start name {}).finish
  clock.set do
    clock.set (pure 0)
    let .error "trace export already in progress" ← provider.flush
      | throw (IO.userError "clock reentered flush")
    return 0
  check ((← provider.flush).isOk && (← sent.get) == #["first"]) "reentrant flush exported another batch"

  clock.set (throw (IO.userError "clock unavailable"))
  check (!(← provider.flush.toBaseIO).isOk) "flush ignored clock failure"
  clock.set do
    clock.set (pure 1_000_000)
    return 0
  check (!(← provider.flush).isOk && (← sent.get) == #["first"]) "dispatch at expired deadline"
  clock.set do
    clock.set (pure 999_999)
    return 0
  check ((← provider.flush).isOk && (← sent.get) == #["first", "second"])
    "positive sub-millisecond budget failed to dispatch the retained batch"

private def retryClockFailure : IO Unit := do
  let clock ← IO.mkRef (pure 0 : IO Nat)
  let calls ← IO.mkRef 0
  let provider ← SDK.Trace.Provider.create {} {
    nowUnixNano := pure 100
    randomBytes := fun n => pure ⟨Array.replicate n 1⟩
    monotonicNanoseconds := do (← clock.get)
  } {
    timeoutMilliseconds := 1
    exportBatch := fun _ _ => do
      calls.modify (· + 1)
      if (← calls.get) == 1 then
        clock.set (throw (IO.userError "retry clock unavailable"))
        return .retryable "busy" (some 2_000_000)
      return .success
  }
  (← provider.tracer.start "retry" {}).finish
  check (!(← provider.flush).isOk) "retry was acknowledged"
  clock.set (pure 0)
  check (!(← provider.flush).isOk && (← calls.get) == 1) "clock failure lost retry hint"
  clock.set (pure 2_000_000)
  check ((← provider.shutdown).isOk && (← calls.get) == 2) "clock recovery restarted retry hint"

private def labelIdentityTests : IO Unit := do
  let provider ← SDK.Metrics.Provider.create {} (pure 100)
  let requests ← provider.meter.counter "requests"
  check (← requests.record 1 #[]) "unlabelled series"
  let invalid : Metrics.Labels := #[("route", ""), ("__name__", "other"), ("__private", "x"), ("", "x")]
  for label in invalid do
    check (!(← requests.record 2 #[label])) "invalid label admitted"
  check ((← provider.rejected) == invalid.size) "label rejection accounting"
  check (← requests.record 3 #[("_route", "ok")]) "single underscore label rejected"
  let expected := "# TYPE requests counter\nrequests 1\nrequests{_route=\"ok\"} 3\n"
  let snapshot ← provider.collect
  check (Export.Prometheus.encode snapshot == expected) "conflicting Prometheus series"
  let some data := snapshot.metrics[0]? | throw (IO.userError "missing counter")
  let extra : Array Metrics.Point := invalid.map fun label =>
    { labels := #[label], startTimeUnixNano := 100, timeUnixNano := 100, value := 4 }
  let direct : Metrics.Snapshot := { metrics := #[{ data with points := data.points ++ extra }] }
  check (Export.Prometheus.encode direct == expected) "invalid caller-supplied series escaped"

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
  finishTests
  overlappingFinishTests
  traceClockTests
  retryClockFailure
  labelIdentityTests
  metricTests
  IO.println "OpenTelemetry context, trace, and metrics tests passed"
