import OpenTelemetry.Trace
import Std.Sync.Mutex
import Std.Time

namespace OpenTelemetry.SDK.Trace

open OpenTelemetry.Trace

inductive Sampler where
  | alwaysOn | alwaysOff
  /-- Deterministic threshold against the low 64 trace-ID bits. -/
  | ratio (threshold : UInt64)
  | parentBased (root : Sampler)
deriving Repr

def Sampler.sample (sampler : Sampler) (parent : Option SpanContext)
    (traceId : ByteArray) : Bool :=
  match sampler with
  | .alwaysOn => true
  | .alwaysOff => false
  | .ratio threshold =>
      let low := (traceId.data.toList.drop 8).foldl
        (fun (n : UInt64) b => n * 256 + b.toUInt64) 0
      low < threshold
  | .parentBased root =>
      match parent with
      | some ctx => ctx.sampled
      | none => root.sample none traceId

structure Config where
  resource : Resource := {}
  sampler : Sampler := .parentBased .alwaysOn
  maxQueueSize : Nat := 2048
  maxBatchSize : Nat := 512
  maxAttributes : Nat := 128
  maxEvents : Nat := 128
  maxLinks : Nat := 128

/-- Injected clock and entropy make all timing/sampling paths deterministic in tests. -/
structure Runtime where
  nowUnixNano : IO UInt64
  randomBytes : Nat → IO ByteArray := fun n => IO.getRandomBytes n.toUSize

def Runtime.system : Runtime := {
  nowUnixNano := do
    return (← Std.Time.Timestamp.now).toNanosecondsSinceUnixEpoch.val.toNat.toUInt64
}

inductive ExportOutcome where
  | success
  | partialSuccess (rejected : Nat)
  | retryable (message : String)
  | permanentFailure (message : String)
deriving BEq, Repr

structure Exporter where
  exportBatch : Resource → Array SpanData → IO ExportOutcome

structure Statistics where
  accepted : Nat := 0
  dropped : Nat := 0
  exported : Nat := 0
  rejected : Nat := 0
  failures : Nat := 0
deriving Repr, BEq

private structure ProviderState where
  pending : Array SpanData := #[]
  inFlight : Array SpanData := #[]
  flushing : Bool := false
  closed : Bool := false
  statistics : Statistics := {}

structure Provider where
  private mk ::
  private config : Config
  private runtime : Runtime
  private exporter : Exporter
  private state : Std.Mutex ProviderState

def Provider.create (config : Config) (runtime : Runtime) (exporter : Exporter) : IO Provider := do
  if config.maxQueueSize == 0 || config.maxBatchSize == 0 || config.maxBatchSize > 512 then
    throw (IO.userError "trace queue must be nonempty; batch size must be 1..512")
  return ⟨config, runtime, exporter, ← Std.Mutex.new {}⟩

def Provider.statistics (provider : Provider) : IO Statistics :=
  provider.state.atomically do return (← get).statistics

private def Provider.submit (provider : Provider) (span : SpanData) : IO Unit :=
  provider.state.atomically do
    let state ← get
    if state.closed || state.pending.size + state.inFlight.size ≥ provider.config.maxQueueSize then
      set { state with statistics.dropped := state.statistics.dropped + 1 }
    else
      set { state with
        pending := state.pending.push span
        statistics.accepted := state.statistics.accepted + 1 }

/-- Export one bounded immutable batch. A failed batch remains owned for retry on
the next flush. Concurrent/reentrant flush returns an explicit busy error. -/
def Provider.flush (provider : Provider) : IO (Except String Unit) := do
  let claimed ← provider.state.atomically do
    let state ← get
    if state.flushing then return none
    let batch := if state.inFlight.isEmpty then
      state.pending.extract 0 provider.config.maxBatchSize else state.inFlight
    let pending := if state.inFlight.isEmpty then
      state.pending.extract batch.size state.pending.size else state.pending
    set { state with inFlight := batch, pending, flushing := true }
    return some batch
  let some batch := claimed | return .error "trace export already in progress"
  let outcome ← if batch.isEmpty then pure ExportOutcome.success else
    try provider.exporter.exportBatch provider.config.resource batch
    catch _ => pure (.retryable "trace exporter failed")
  provider.state.atomically do
    let state ← get
    match outcome with
    | .success => set { state with
        inFlight := #[]
        flushing := false
        statistics.exported := state.statistics.exported + batch.size }
    | .partialSuccess rejected => set { state with
        inFlight := #[]
        flushing := false
        statistics.exported := state.statistics.exported + (batch.size - min rejected batch.size)
        statistics.rejected := state.statistics.rejected + min rejected batch.size }
    | .permanentFailure _ => set { state with
        inFlight := #[]
        flushing := false
        statistics.rejected := state.statistics.rejected + batch.size
        statistics.failures := state.statistics.failures + 1 }
    | .retryable _ => set { state with
        flushing := false
        statistics.failures := state.statistics.failures + 1 }
  return match outcome with
    | .success | .partialSuccess _ => .ok ()
    | .retryable error | .permanentFailure error => .error error

/-- Fence admission and drain the finite accepted backlog. Failure is visible;
call shutdown again to retry retained data. Exporter/channel ownership is external. -/
def Provider.shutdown (provider : Provider) : IO (Except String Unit) := do
  let count ← provider.state.atomically do
    let state ← get
    set { state with closed := true }
    return state.pending.size + state.inFlight.size
  for _ in [:count + 1] do
    match ← provider.flush with
    | .error error => return .error error
    | .ok () => pure ()
    let empty ← provider.state.atomically do
      let state ← get
      return state.pending.isEmpty && state.inFlight.isEmpty
    if empty then return .ok ()
  return .error "trace drain did not settle"

private structure ActiveSpan where
  data : SpanData
  ended : Bool := false

private def putAttribute (data : SpanData) (maximum : Nat) (entry : Attribute) : SpanData :=
  if entry.key.isEmpty then { data with droppedAttributes := data.droppedAttributes + 1 }
  else if let some index := data.attributes.findIdx? (·.key == entry.key) then
    { data with attributes := data.attributes.set! index entry }
  else if data.attributes.size < maximum then
    { data with attributes := data.attributes.push entry }
  else { data with droppedAttributes := data.droppedAttributes + 1 }

def Provider.tracer (provider : Provider) (scope : Logs.InstrumentationScope := {}) : Tracer := {
  start := fun name options => do
    let parent := options.parent.span
    let traceId ← match parent with
      | some context => pure context.traceId
      | none => provider.runtime.randomBytes 16
    let spanId ← provider.runtime.randomBytes 8
    let sampled := provider.config.sampler.sample parent traceId
    let flags : UInt8 := if sampled then 1 else 0
    let some context := SpanContext.create? traceId spanId flags
        (parent.map (·.traceState) |>.getD "")
      | throw (IO.userError "trace ID generator returned invalid identifiers")
    let recording ← provider.state.atomically do return sampled && !(← get).closed
    let start ← provider.runtime.nowUnixNano
    let initial : SpanData := {
      context, parentSpanId := parent.map (·.spanId) |>.getD .empty,
      parentRemote := parent.any (·.remote),
      name, kind := options.kind, scope,
      startTimeUnixNano := start, endTimeUnixNano := start,
      links := (options.links.extract 0 provider.config.maxLinks).map fun link =>
        { link with
          attributes := link.attributes.extract 0 provider.config.maxAttributes
          droppedAttributes := link.droppedAttributes +
            (link.attributes.size - provider.config.maxAttributes).toUInt32 },
      droppedLinks := (options.links.size - provider.config.maxLinks).toUInt32
    }
    let initial := options.attributes.foldl (fun d a => putAttribute d provider.config.maxAttributes a) initial
    let state ← Std.Mutex.new ({ data := initial } : ActiveSpan)
    return {
      context := options.parent.withSpan context
      isRecording := recording
      setAttribute := fun entry => if !recording then pure () else state.atomically do
        let active ← get
        if !active.ended then set { active with data := putAttribute active.data provider.config.maxAttributes entry }
      addEvent := fun name attributes => do
        if !recording then return
        let time ← provider.runtime.nowUnixNano
        state.atomically do
          let active ← get
          if !active.ended then
            if active.data.events.size < provider.config.maxEvents then
              let event : Event := {
                name
                timeUnixNano := time
                attributes := attributes.extract 0 provider.config.maxAttributes
                droppedAttributes := (attributes.size - provider.config.maxAttributes).toUInt32 }
              set { active with data.events := active.data.events.push event }
            else set { active with data.droppedEvents := active.data.droppedEvents + 1 }
      setStatus := fun status => if !recording then pure () else state.atomically do
        let active ← get
        -- OK has precedence over ERROR; UNSET must never clear a recorded status.
        if !active.ended && active.data.status != .ok && status != .unset then
          set { active with data.status := status }
      finish := do
        if !recording then return
        let time ← provider.runtime.nowUnixNano
        let ended ← state.atomically do
          let active ← get
          if active.ended then return none
          set { active with ended := true }
          return some { active.data with endTimeUnixNano := max time active.data.startTimeUnixNano }
        if let some data := ended then provider.submit data
    }
}

end OpenTelemetry.SDK.Trace
