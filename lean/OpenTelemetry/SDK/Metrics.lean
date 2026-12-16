import OpenTelemetry.SDK.Metrics.State
import Std.Sync.Mutex

namespace OpenTelemetry.SDK.Metrics

open OpenTelemetry.Metrics

private structure Collection where
  collecting : Bool := false
  lastEndpoint : UInt64 := 0

structure Provider where
  private mk ::
  private config : Config
  private nowUnixNano : IO UInt64
  private state : Std.Mutex (Aggregation.State config)
  private collection : Std.Mutex Collection

def Provider.create (config : Config) (nowUnixNano : IO UInt64) : IO Provider := do
  let state ← match Aggregation.State.create config with
    | .error message => throw (IO.userError message)
    | .ok state => pure state
  return ⟨config, nowUnixNano, ← Std.Mutex.new state, ← Std.Mutex.new {}⟩

private def Provider.record (provider : Provider) (index : Nat) (value : Float)
    (labels : Labels) : IO Bool := do
  let sample ← provider.nowUnixNano.toBaseIO
  provider.state.atomically do
    match sample with
    | .ok time => modifyGet fun state => state.record index time value labels
    | .error error =>
        -- A closed provider rejects writes even while its clock is unavailable.
        if !(← get).closed then throw error
        modify Aggregation.State.reject
        return false

def Provider.meter (provider : Provider) (scope : Logs.InstrumentationScope := {}) : Meter := {
  instrument := fun descriptor => do
    if !validName descriptor.name || descriptor.boundaries.size > provider.config.maxBuckets then
      throw (IO.userError "invalid metric name or bucket limit")
    let mut previous : Option Float := none
    for bound in descriptor.boundaries do
      if !Aggregation.finite bound || (previous.any (· ≥ bound)) then
        throw (IO.userError "histogram boundaries must be finite and strictly increasing")
      previous := some bound
    if descriptor.kind != .histogram && !descriptor.boundaries.isEmpty then
      throw (IO.userError "only histogram instruments accept boundaries")
    let result ← provider.state.atomically <| modifyGet fun state =>
      match state.register descriptor scope with
      | .error message => (Except.error message, state)
      | .ok (index, next) => (Except.ok index, next)
    match result with
    | .error message => throw (IO.userError message)
    | .ok index => return { record := provider.record index }
}

/-- Claim collection before capturing the snapshot. Neither mutex is held
while the clock runs, so reentrant collection can report a busy error. -/
private def Provider.snapshot (provider : Provider) (close : Bool) : IO Snapshot := do
  if close then
    provider.state.atomically do modify fun state => state.shutdown.2
  provider.collection.atomically do
    let state ← get
    if state.collecting then throw (IO.userError "metric collection already in progress")
    set { state with collecting := true }
  let capture : IO (Snapshot × UInt64) := do
    let snapshot ← provider.state.atomically do return (← get).collect
    let clock ← provider.nowUnixNano
    let latest := snapshot.metrics.foldl (fun latest data =>
      data.points.foldl (fun t point => max t point.timeUnixNano) latest) clock
    return (snapshot, latest)
  let ((snapshot, _), endpoint) ← tryFinally' capture fun result =>
    provider.collection.atomically <| modifyGet fun state =>
      let endpoint := match result with
        | some (_, latest) => max state.lastEndpoint latest
        | none => state.lastEndpoint
      (endpoint, { collecting := false, lastEndpoint := endpoint })
  return Aggregation.atCollectionTime snapshot endpoint

/-- Capture before sampling the external clock. A reentrant observation belongs
to the next collection. -/
def Provider.collect (provider : Provider) : IO Snapshot :=
  provider.snapshot (close := false)

def Provider.rejected (provider : Provider) : IO Nat :=
  provider.state.atomically do return (← get).rejected

/-- Close admission before attempting collection, even if busy or the clock fails. -/
def Provider.shutdown (provider : Provider) : IO Snapshot :=
  provider.snapshot (close := true)

end OpenTelemetry.SDK.Metrics
