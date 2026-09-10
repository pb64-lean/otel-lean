import OpenTelemetry.SDK.Metrics

open OpenTelemetry OpenTelemetry.Metrics OpenTelemetry.SDK.Metrics

private def check (condition : Bool) (message : String) : IO Unit :=
  unless condition do throw (IO.userError message)

private def fails (action : IO α) : IO Bool :=
  try
    let _ ← action
    pure false
  catch _ => pure true

private def firstData (snapshot : Snapshot) : IO Data :=
  match snapshot.metrics[0]? with
  | some data => pure data
  | none => throw (IO.userError "missing metric instrument")

private def checkBounds (config : Config) (snapshot : Snapshot) : IO Unit := do
  check (snapshot.metrics.size ≤ config.maxInstruments) "instrument bound"
  for data in snapshot.metrics do
    check (data.points.size ≤ config.maxSeries) "total series bound"
    check (data.points.countP Aggregation.isOverflow ≤ 1) "one reserved overflow series"
    check (data.points.countP (fun point => !Aggregation.isOverflow point) ≤ config.maxSeries - 1)
      "ordinary series reserve"

private def overflowOnly : IO Unit := do
  let config : Config := { maxInstruments := 1, maxSeries := 1 }
  let provider ← Provider.create config (pure 7)
  let counter ← provider.meter.counter "requests"
  check (!(← counter.record (-1) #[("route", "rejected")])) "rejected first overflow"
  let empty ← provider.collect
  check ((← firstData empty).points.isEmpty) "rejection allocates no overflow point"
  for index in [:100] do
    check (← counter.record 1 #[("route", toString index)]) "overflow-only admission"
    checkBounds config (← provider.collect)
  let snapshot ← provider.collect
  let some point := (← firstData snapshot).points[0]?
    | throw (IO.userError "missing overflow point")
  check (point.labels == Aggregation.overflowLabels && point.value == 100)
    "all labels share overflow when maxSeries is one"
  let same ← provider.meter.counter "requests"
  check (← same.record 1 #[]) "same registration remains available at instrument limit"
  check (← fails (provider.meter.counter "other")) "instrument limit rejects distinct registration"
  check (← fails (provider.meter.gauge "requests")) "conflicting registration rejected at limit"
  let before ← provider.collect
  let closed ← provider.shutdown
  check (closed == before && (← provider.collect) == before) "shutdown retains cumulative snapshot"
  check (!(← counter.record 1 #[("route", "closed")])) "closed observation rejected"
  check (← fails (provider.meter.counter "requests")) "closed registration rejected"
  check ((← provider.collect) == before && (← provider.shutdown) == before)
    "rejected observation and repeated shutdown preserve points"
  check ((← provider.rejected) == 2) "each rejected observation counted once"
  checkBounds config (← provider.collect)

private def ordinaryAfterOverflow : IO Unit := do
  let config : Config := { maxInstruments := 3, maxSeries := 3 }
  let provider ← Provider.create config (pure 11)
  let counter ← provider.meter.counter "requests"
  let a : Labels := #[("route", "a")]
  let b : Labels := #[("route", "b")]
  check (← counter.record 1 a) "first ordinary series"
  check (← counter.record 2 b) "second ordinary series"
  check (!(← counter.record (0 / 0) #[("route", "c")])) "invalid first overflow rejected"
  check ((← firstData (← provider.collect)).points.size == 2) "rejected overflow consumes no capacity"
  check (← counter.record 3 #[("route", "c")]) "overflow appended"
  check (← counter.record 4 a) "existing ordinary series remains addressable"
  check (← counter.record 5 #[("route", "d")]) "overflow reused"
  let snapshot ← provider.collect
  let points := (← firstData snapshot).points
  check (points.map (·.labels) == #[a, b, Aggregation.overflowLabels]) "stable snapshot series order"
  check (points.map (·.value) == #[5, 2, 8]) "ordinary and overflow updates remain separate"
  check (!(← counter.record 1 Aggregation.overflowLabels)) "reserved labels rejected"
  check ((← provider.collect) == snapshot) "reserved-label rejection preserves snapshot"
  check ((← provider.rejected) == 2) "invalid and reserved observations counted"
  checkBounds config snapshot

private def arithmeticRejection : IO Unit := do
  let config : Config := { maxSeries := 1 }
  let provider ← Provider.create config (pure 13)
  let counter ← provider.meter.counter "large"
  let maximum : Float := 1.7976931348623157e308
  check (← counter.record maximum #[("key", "a")]) "finite overflow value accepted"
  let before ← provider.collect
  check (!(← counter.record maximum #[("key", "b")])) "nonfinite aggregate rejected"
  check ((← provider.collect) == before) "rejected aggregate preserves overflow point"
  checkBounds config (← provider.collect)

private def concurrentLabels : IO Unit := do
  let config : Config := { maxInstruments := 2, maxSeries := 7 }
  let provider ← Provider.create config (pure 17)
  let counter ← provider.meter.counter "concurrent"
  let tasks ← (List.range 16).mapM fun worker => IO.asTask do
    for index in [:100] do
      check (← counter.record 1 #[("worker", toString worker), ("sample", toString index)])
        "concurrent distinct-label admission"
  for task in tasks do
    match ← IO.wait task with
    | .ok () => pure ()
    | .error error => throw error
  let snapshot ← provider.collect
  checkBounds config snapshot
  let points := (← firstData snapshot).points
  check (points.size == 7 && points.foldl (fun sum point => sum + point.value) 0 == 1600)
    "concurrent distinct labels retain all measurements within bound"

def main : IO Unit := do
  check (← fails (Provider.create { maxSeries := 0 } (pure 0))) "zero series limit rejected"
  check (← fails (Provider.create { maxInstruments := 0 } (pure 0))) "zero instrument limit rejected"
  overflowOnly
  ordinaryAfterOverflow
  arithmeticRejection
  concurrentLabels
  IO.println "OpenTelemetry metric cardinality and overflow tests passed"
