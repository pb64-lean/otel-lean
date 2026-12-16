import OpenTelemetry.Export.Otlp.Logs
import OpenTelemetry.SDK.Logs.BatchProcessor

/-!
Native microbenchmarks. Fixtures and warmup are outside the timed region.
Each iteration crosses an IO/noinline boundary so pure work is not hoisted.
The codec fingerprint checks complete bytes outside timing; timed digests
observe results without adding a second linear byte scan to every encode.
Runtime modes use the production admission/claim/settlement path with a manual
worker and an immediately successful backend, excluding network and timers.
-/

namespace Benchmark.Logs

open OpenTelemetry

private def fixture (count width scopes bodyBytes : Nat) : OpenTelemetry.Export.Otlp.Logs.Batch :=
  let attributes := (Array.range width).map fun i =>
    Attribute.string s!"attribute.{i}" s!"value-{i}"
  let body := String.ofList (List.replicate bodyBytes 'x')
  { resource := { attributes := #[
      Attribute.string "service.name" "otel-benchmark",
      Attribute.string "service.version" "1.0.0"] }
    records := (Array.range count).map fun i => {
      timeUnixNano := 1_750_000_000_000_000_000 + i.toUInt64
      observedTimeUnixNano := 1_750_000_000_000_000_001 + i.toUInt64
      severityNumber := .info
      severityText := "INFO"
      scope := {
        name := s!"benchmark.scope.{i % scopes}"
        version := "1.0.0"
        attributes := #[Attribute.string "component" "benchmark"] }
      body := some (.string body)
      attributes
      flags := 1
      traceId := ByteArray.mk (Array.replicate 16 1)
      spanId := ByteArray.mk (Array.replicate 8 2)
      eventName := "benchmark.event"
    } }

private def checked {ε α} [Repr ε] (result : Except ε α) : IO α :=
  match result with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"benchmark failed: {repr error}")

private def digest (bytes : ByteArray) : UInt64 :=
  bytes.size.toUInt64 + (bytes[0]?.getD 0).toUInt64 +
    (bytes[bytes.size / 2]?.getD 0).toUInt64 +
    (bytes[bytes.size - 1]?.getD 0).toUInt64

@[noinline] private def encodeOnce (batch : OpenTelemetry.Export.Otlp.Logs.Batch) : IO UInt64 := do
  pure (digest (← checked (OpenTelemetry.Export.Otlp.Logs.encodeBatch batch)))

@[noinline] private def requestOnce (batch : OpenTelemetry.Export.Otlp.Logs.Batch) : IO UInt64 := do
  let request ← checked (OpenTelemetry.Export.Otlp.Logs.request batch)
  let mut sum := 0
  for resource in request.resource_logs do
    for scope in resource.scope_logs do
      sum := sum + scope.log_records.size.toUInt64
      for record in scope.log_records do
        sum := sum + record.time_unix_nano + record.attributes.size.toUInt64
  pure sum

@[noinline] private def wireOnce (request : OpenTelemetry.Export.Otlp.Logs.ProtoRequest) : IO UInt64 := do
  match OpenTelemetry.Export.Otlp.Logs.encodeRequest request with
  | .ok bytes => pure (digest bytes)
  | .error error => throw (IO.userError error.toString)

@[noinline] private def kernelOnce (events : Array Logs.Event) : IO UInt64 := do
  let mut state := OpenTelemetry.SDK.Logs.Batch.State.initial
  for event in events do
    let transition := OpenTelemetry.SDK.Logs.Batch.step state (.emit .application event)
    match transition.decision with
    | .accepted _ => state := transition.state
    | _ => throw (IO.userError "kernel admission failed")
  unless state.pendingCount == events.size do
    throw (IO.userError "incorrect pending count")
  pure state.admittedCount.toUInt64

@[noinline] private def dropOnce (state : OpenTelemetry.SDK.Logs.Batch.State) (event : Logs.Event) : IO UInt64 := do
  let transition := OpenTelemetry.SDK.Logs.Batch.step state (.emit .application event)
  unless transition.state.accounting.dropped == state.accounting.dropped + 1 do
    throw (IO.userError "incorrect drop count")
  pure transition.state.accounting.dropped.toUInt64

private def scheduler : OpenTelemetry.SDK.Logs.BatchProcessor.Scheduler := {
  monotonicNanoseconds := pure 1_000_000_000
  sleepMilliseconds := fun _ => pure ()
  waitForWake := fun _ _ => pure true
  chooseRetryDelay := fun delay => pure delay.lowerInclusiveMilliseconds
}

@[noinline] private def runtimeOnce
    (runtime : OpenTelemetry.SDK.Logs.BatchProcessor.Runtime) (events : Array Logs.Event) : IO UInt64 := do
  for event in events do
    match ← OpenTelemetry.SDK.Logs.BatchProcessor.emitApplication runtime event with
    | .accepted _ => pure ()
    | _ => throw (IO.userError "runtime admission failed")
  let mut batches := 0
  for _ in [:((events.size + OpenTelemetry.SDK.Logs.Batch.maximumBatchSize - 1) / OpenTelemetry.SDK.Logs.Batch.maximumBatchSize)] do
    unless ← OpenTelemetry.SDK.Logs.BatchProcessor.TestSupport.pumpOne runtime do
      throw (IO.userError "runtime pump made no progress")
    batches := batches + 1
  let state ← OpenTelemetry.SDK.Logs.BatchProcessor.snapshot runtime
  unless state.pending == 0 && state.resident == 0 && state.failed == 0 &&
      state.unknown == 0 do
    throw (IO.userError "runtime did not settle all records")
  pure (events.size + batches).toUInt64

@[noinline] private def run (action : IO UInt64) (iterations : Nat) : IO UInt64 := do
  let mut checksum : UInt64 := 0
  for _ in [:iterations] do
    checksum := checksum + (← action)
  pure checksum

private def natural (text : String) : IO Nat :=
  match text.toNat? with
  | some value => pure value
  | none => throw (IO.userError s!"expected natural number: {text}")

def main (args : List String) : IO Unit := do
  let [mode, countText, widthText, scopesText, iterationsText, warmupText, bodyText] := args
    | throw (IO.userError
        "usage: logs_benchmark MODE RECORDS ATTRS SCOPES ITERATIONS WARMUP BODY_BYTES")
  let count ← natural countText
  let width ← natural widthText
  let scopes ← natural scopesText
  let iterations ← natural iterationsText
  let warmup ← natural warmupText
  let bodyBytes ← natural bodyText
  unless count > 0 && count ≤ OpenTelemetry.SDK.Logs.Batch.queueCapacity && scopes > 0 do
    throw (IO.userError "require 1..2048 records and positive scopes")
  let batch := fixture count width scopes bodyBytes
  -- The first wire batch fingerprint is stable across all implementation variants.
  let wireBatch := { batch with records := batch.records.extract 0 OpenTelemetry.Export.Otlp.Logs.maximumBatchSize }
  let encoded ← checked (OpenTelemetry.Export.Otlp.Logs.encodeBatch wireBatch)
  let fingerprint := encoded.data.foldl
    (fun h b => (h ^^^ b.toUInt64) * 1_099_511_628_211) (14_695_981_039_346_656_037 : UInt64)
  let (action, cleanup) ← match mode with
    | "encode" => pure (encodeOnce batch, pure ())
    | "request" => pure (requestOnce batch, pure ())
    | "wire" => do
        let request ← checked (OpenTelemetry.Export.Otlp.Logs.request batch)
        pure (wireOnce request, pure ())
    | "kernel" => pure (kernelOnce batch.records, pure ())
    | "drop" => do
        let event := batch.records[0]?.getD {}
        let mut state := OpenTelemetry.SDK.Logs.Batch.State.initial
        for _ in [:OpenTelemetry.SDK.Logs.Batch.queueCapacity] do
          state := (OpenTelemetry.SDK.Logs.Batch.step state (.emit .application event)).state
        pure (dropOnce state event, pure ())
    | "runtime" | "runtime-encode" => do
        let encoder : OpenTelemetry.SDK.Logs.BatchProcessor.Encoder := if mode == "runtime" then
          { encode := fun _ => .ok (ByteArray.mk #[1, 2, 3]) }
        else
          { encode := fun records =>
              (OpenTelemetry.Export.Otlp.Logs.encodeBatch { resource := batch.resource, records := records.toArray }).mapError
                (fun _ => ()) }
        let backend : OpenTelemetry.SDK.Logs.BatchProcessor.Backend := {
          send := fun _ _ => pure { outcome := .success }
          close := pure (.ok ()) }
        let runtime ← OpenTelemetry.SDK.Logs.BatchProcessor.TestSupport.createManual encoder backend scheduler
        let cleanup := do
          let state ← OpenTelemetry.SDK.Logs.BatchProcessor.snapshot runtime
          unless state.acknowledged == (iterations + warmup) * count do
            throw (IO.userError "incorrect acknowledged count")
          discard <| checked (← OpenTelemetry.SDK.Logs.BatchProcessor.close runtime)
        pure (runtimeOnce runtime batch.records, cleanup)
    | _ => throw (IO.userError s!"unknown mode: {mode}")
  discard <| run action warmup
  let started ← IO.monoNanosNow
  let checksum ← run action iterations
  let elapsed := (← IO.monoNanosNow) - started
  cleanup
  IO.println s!"\{\"mode\":\"{mode}\",\"records\":{count},\"attributes\":{width},\"scopes\":{scopes},\"body_bytes\":{bodyBytes},\"iterations\":{iterations},\"elapsed_ns\":{elapsed},\"checksum\":{checksum},\"fingerprint\":{fingerprint},\"wire_bytes\":{encoded.size}}"

end Benchmark.Logs

def main := Benchmark.Logs.main
