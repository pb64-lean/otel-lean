import OpenTelemetry.SDK.Metrics.State
import Std.Sync.Mutex

namespace OpenTelemetry.SDK.Metrics

open OpenTelemetry.Metrics

structure Provider where
  private mk ::
  private config : Config
  private nowUnixNano : IO UInt64
  private state : Std.Mutex (Aggregation.State config)

def Provider.create (config : Config) (nowUnixNano : IO UInt64) : IO Provider := do
  let state ← match Aggregation.State.create config with
    | .error message => throw (IO.userError message)
    | .ok state => pure state
  return ⟨config, nowUnixNano, ← Std.Mutex.new state⟩

private def Provider.record (provider : Provider) (index : Nat) (value : Float)
    (labels : Labels) : IO Bool := do
  let time ← provider.nowUnixNano
  provider.state.atomically <| modifyGet fun state => state.record index time value labels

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

/-- Atomic cumulative snapshot; collection never clears unexported measurements. -/
def Provider.collect (provider : Provider) : IO Snapshot :=
  provider.state.atomically do
    return (← get).collect

def Provider.rejected (provider : Provider) : IO Nat :=
  provider.state.atomically do return (← get).rejected

def Provider.shutdown (provider : Provider) : IO Snapshot :=
  provider.state.atomically <| modifyGet Aggregation.State.shutdown

end OpenTelemetry.SDK.Metrics
