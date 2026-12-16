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

private def collectionTimes : IO Unit := do
  let clock ← IO.mkRef (100 : UInt64)
  let provider ← Provider.create {} clock.get
  let counter ← provider.meter.counter "requests"
  let gauge ← provider.meter.gauge "active"
  check (← counter.record 1 #[]) "counter sample"
  check (← gauge.record 42 #[]) "gauge sample"
  for time in #[200, 300, 400] do
    clock.set time
    let snapshot ← if time == 400 then provider.shutdown else provider.collect
    let some total := (← firstData snapshot).points[0]?
      | throw (IO.userError "missing counter point")
    check (total.startTimeUnixNano == 100 && total.timeUnixNano == time && total.value == 1)
      "cumulative interval must advance even without another observation"
    let sample := snapshot.metrics[1]?.bind (fun data => data.points[0]?)
    check (sample.map (·.timeUnixNano) == some 100) "gauge preserves the observation time"

private def gaugeWriteOrder : IO Unit := do
  let clock ← IO.mkRef (pure 100 : IO UInt64)
  let provider ← Provider.create { maxSeries := 1 } do (← clock.get)
  let gauge ← provider.meter.gauge "active"
  check (← gauge.record 1 #[]) "first gauge observation"
  -- The newer writer acquires the mutex while the older clock read is pending.
  clock.set do
    clock.set (pure 300)
    check (← gauge.record 2 #[("route", "newer")]) "intervening gauge observation"
    return 200
  check (← gauge.record 3 #[("route", "older")]) "out-of-order gauge observation"
  let #[point] := (← firstData (← provider.collect)).points
    | throw (IO.userError "missing overflow gauge")
  check (Aggregation.isOverflow point && point.timeUnixNano == 300 && point.value == 2)
    "stale writer changed the overflow gauge"
  check (← gauge.record 4 #[]) "equal-time gauge observation"
  let #[latest] := (← firstData (← provider.shutdown)).points
    | throw (IO.userError "missing final gauge")
  check (latest.timeUnixNano == 300 && latest.value == 4) "last writer lost a timestamp tie"

private def collectionFence : IO Unit := do
  let clock ← IO.mkRef (pure 100 : IO UInt64)
  let provider ← Provider.create {} do (← clock.get)
  let counter ← provider.meter.counter "requests"
  check (← counter.record 1 #[]) "first sample"
  check (← counter.record 1 #[("route", "other")]) "second series"
  -- Reenter during the clock callback so the order is deterministic.
  clock.set do
    clock.set (pure 300)
    check (← counter.record 2 #[]) "intervening sample"
    return 200
  let some first := (← firstData (← provider.collect)).points[0]?
    | throw (IO.userError "missing first sample")
  check (first.value == 1 && first.startTimeUnixNano == 100 && first.timeUnixNano == 200)
    "collection included a sample taken during its clock callback"
  clock.set (pure 250)
  let points := (← firstData (← provider.collect)).points
  let some next := points[0]?
    | throw (IO.userError "missing intervening sample")
  check (next.value == 3 && next.startTimeUnixNano == 100 &&
      points.map (·.timeUnixNano) == #[300, 300])
    "next collection must include the sample and end no earlier than its timestamp"
  clock.set (pure 400)
  let high ← provider.collect
  clock.set (pure 350)
  check ((← provider.collect) == high && (← provider.shutdown) == high)
    "a regressing clock moved a cumulative endpoint backward"

private def expectBusy (action : IO Snapshot) : IO Unit := do
  match ← action.toBaseIO with
  | .error (.userError "metric collection already in progress") => pure ()
  | .error error => throw error
  | .ok _ => throw (IO.userError "overlapping metric collection succeeded")

private def reentrantCollection : IO Unit := do
  let clock ← IO.mkRef (pure 100 : IO UInt64)
  let provider ← Provider.create {} do (← clock.get)
  let counter ← provider.meter.counter "requests"
  check (← counter.record 1 #[]) "sample before reentrant collection"
  clock.set do
    clock.set (pure 200)
    expectBusy provider.collect
    check (← counter.record 1 #[]) "reentrant collect closed admission"
    expectBusy provider.shutdown
    check (!(← counter.record 1 #[])) "reentrant shutdown left recording open"
    check (← fails (provider.meter.counter "other")) "reentrant shutdown left registration open"
    return 300
  let first ← provider.collect
  let final ← provider.shutdown
  check ((← firstData first).points.map (·.value) == #[1] &&
      (← firstData final).points.map (·.value) == #[2])
    "reentrant collection changed the snapshot or lost an admitted sample"

private def overlappingCollections : IO Unit := do
  let clock ← IO.mkRef (pure 100 : IO UInt64)
  let provider ← Provider.create {} do (← clock.get)
  let counter ← provider.meter.counter "requests"
  check (← counter.record 1 #[]) "sample before collection"
  let captured ← IO.Promise.new
  let releaseClock ← IO.Promise.new
  clock.set do
    captured.resolve ()
    IO.wait releaseClock.result!
    return 400
  let collecting ← IO.asTask provider.collect .dedicated
  IO.wait captured.result!
  try
    clock.set (pure 200)
    check (← counter.record 1 #[]) "sample during collection"
    clock.set (pure 300)
    expectBusy provider.shutdown
    check (!(← counter.record 1 #[])) "overlapping shutdown left recording open"
  finally
    releaseClock.resolve ()
  let first ← IO.ofExcept (← IO.wait collecting)
  let final ← provider.shutdown
  let some before := (← firstData first).points[0]?
    | throw (IO.userError "missing collection point")
  let some after := (← firstData final).points[0]?
    | throw (IO.userError "missing shutdown point")
  check (before.value == 1 && after.value == 2 && before.timeUnixNano == 400 &&
      before.timeUnixNano ≤ after.timeUnixNano)
    "overlapping shutdown assigned an earlier endpoint to a larger total"

private def shutdownClockFailure : IO Unit := do
  let clock ← IO.mkRef (pure 100 : IO UInt64)
  let provider ← Provider.create {} do (← clock.get)
  let counter ← provider.meter.counter "requests"
  check (← counter.record 1 #[]) "sample before shutdown"
  clock.set (throw (IO.userError "shutdown clock unavailable"))
  check (← fails (counter.record 1 #[])) "open provider must surface a clock failure"
  check (← fails provider.shutdown) "shutdown must surface a clock failure"
  check (!(← counter.record 1 #[])) "shutdown clock failure left recording open"
  check (← fails (provider.meter.counter "other")) "shutdown clock failure left registration open"
  clock.set (pure 200)
  check (!(← counter.record 1 #[]) && (← provider.rejected) == 2)
    "clock recovery reopened recording or changed rejection accounting"
  let some point := (← firstData (← provider.shutdown)).points[0]?
    | throw (IO.userError "missing sample after shutdown clock failure")
  check (point.value == 1 && point.timeUnixNano == 200) "shutdown retry lost the original snapshot"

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
  collectionTimes
  gaugeWriteOrder
  collectionFence
  reentrantCollection
  overlappingCollections
  shutdownClockFailure
  concurrentLabels
  IO.println "OpenTelemetry metric cardinality and overflow tests passed"
