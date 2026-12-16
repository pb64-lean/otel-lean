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
  monotonicNanoseconds : IO Nat := IO.monoNanosNow
  sleepMilliseconds : Nat → IO Unit := fun ms => IO.sleep ms.toUInt32
  /-- Observe a concurrent finisher joining the current attempt outside the span lock. -/
  beforeFinishWait : BaseIO Unit := pure ()

def Runtime.system : Runtime := {
  nowUnixNano := do
    return (← Std.Time.Timestamp.now).toNanosecondsSinceUnixEpoch.val.toNat.toUInt64
}

inductive ExportOutcome where
  | success
  | partialSuccess (rejected : Nat)
  | retryable (message : String) (retryDelayNs? : Option Nat := none)
  | permanentFailure (message : String)
deriving BEq, Repr

/-- Providers pass the operation's absolute deadline and its clock through
inline `exportBatch` wrappers. Separately defined wrappers can forward them
with `[ExportBudget]`. Direct calls use the transport's own timeout. -/
class ExportBudget where
  deadlineNs? : Option Nat := none
  monotonicNanoseconds : IO Nat := IO.monoNanosNow

instance : ExportBudget := {}

structure Exporter where
  exportBatch : [ExportBudget] → Resource → Array SpanData → IO ExportOutcome
  timeoutMilliseconds : Nat := 10_000

structure Statistics where
  accepted : Nat := 0
  dropped : Nat := 0
  exported : Nat := 0
  rejected : Nat := 0
  failures : Nat := 0
deriving Repr, BEq

private inductive RetryTime where
  | atNs (time : Nat)
  /-- The clock failed when the hint arrived. Start the delay on recovery. -/
  | afterNs (delay : Nat)

private structure ProviderState where
  pending : Array SpanData := #[]
  inFlight : Array SpanData := #[]
  /-- Monotonic lower bound on replay of the retained batch. -/
  retry : RetryTime := .atNs 0
  flushing : Bool := false
  closed : Bool := false
  statistics : Statistics := {}

structure Provider where
  private mk ::
  private config : Config
  private runtime : Runtime
  private exporter : Exporter
  private state : Std.Mutex ProviderState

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

/-- Wait outside the mutex. A short budget or an interrupted sleep must never
erase the retained batch's earliest safe replay time. -/
private def Provider.waitUntilReady (provider : Provider) (retry : RetryTime) (deadlineNs : Nat) :
    IO Bool := do
  let mut ready ← provider.runtime.monotonicNanoseconds
  let retryAtNs ← match retry with
    | .atNs time => pure time
    | .afterNs delay => do
      let time := ready + delay
      provider.state.atomically do modify fun state => { state with retry := .atNs time }
      pure time
  if ready < retryAtNs then
    let ms := (retryAtNs - ready + 999_999) / 1_000_000
    if ready + ms * 1_000_000 ≥ deadlineNs || ms ≥ UInt32.size then return false
    try provider.runtime.sleepMilliseconds ms
    catch _ => return false
    ready ← provider.runtime.monotonicNanoseconds
  return retryAtNs ≤ ready && ready < deadlineNs

private def Provider.flushUntil (provider : Provider) (deadlineNs : Nat) : IO (Except String Unit) := do
  let (batch, retry) ← provider.state.atomically do
    let state ← get
    if !state.inFlight.isEmpty then return (state.inFlight, state.retry)
    let batch := state.pending.extract 0 provider.config.maxBatchSize
    let pending := state.pending.extract batch.size state.pending.size
    set { state with inFlight := batch, pending }
    return (batch, state.retry)
  if batch.isEmpty then return .ok ()
  unless ← provider.waitUntilReady retry deadlineNs do
    return .error "trace export cannot proceed within the deadline"
  let _ : ExportBudget := ⟨some deadlineNs, provider.runtime.monotonicNanoseconds⟩
  let outcome ← try provider.exporter.exportBatch provider.config.resource batch
    catch _ => pure (.retryable "trace exporter failed")
  let nextRetry : RetryTime ← match outcome with
    | .retryable _ (some ns) =>
      try pure (.atNs ((← provider.runtime.monotonicNanoseconds) + ns))
      catch _ => pure (.afterNs ns)
    | _ => pure (.atNs 0)
  provider.state.atomically do
    let state := { (← get) with retry := nextRetry }
    match outcome with
    | .success => set { state with
        inFlight := #[]
        statistics.exported := state.statistics.exported + batch.size }
    | .partialSuccess rejected => set { state with
        inFlight := #[]
        statistics.exported := state.statistics.exported + (batch.size - min rejected batch.size)
        statistics.rejected := state.statistics.rejected + min rejected batch.size }
    | .permanentFailure _ => set { state with
        inFlight := #[]
        statistics.rejected := state.statistics.rejected + batch.size
        statistics.failures := state.statistics.failures + 1 }
    | .retryable .. => set { state with
        statistics.failures := state.statistics.failures + 1 }
  return match outcome with
    | .success | .partialSuccess _ => .ok ()
    | .retryable error _ | .permanentFailure error => .error error

/-- Claim the whole operation before invoking any clock or exporter. Even a
busy shutdown must fence admission. -/
private def Provider.runFlush (provider : Provider) (close : Bool) : IO (Except String Unit) := do
  let claimed ← provider.state.atomically do
    let state ← get
    set { state with closed := state.closed || close, flushing := true }
    if state.flushing then return none
    return some (state.pending.size + state.inFlight.size)
  let some count := claimed | return .error "trace export already in progress"
  try
    let deadline := (← provider.runtime.monotonicNanoseconds) +
      provider.exporter.timeoutMilliseconds * 1_000_000
    if !close then return ← provider.flushUntil deadline
    for _ in [:count] do
      if let .error error ← provider.flushUntil deadline then return .error error
      if ← provider.state.atomically (do return (← get).pending.isEmpty) then break
    return .ok ()
  finally
    provider.state.atomically do modify fun state => { state with flushing := false }

/-- Export one bounded immutable batch. A retryable failure retains the batch for
the next flush. Concurrent/reentrant flush returns an explicit busy error. -/
def Provider.flush (provider : Provider) : IO (Except String Unit) :=
  provider.runFlush (close := false)

/-- Fence admission and drain the finite accepted backlog. Failure is visible;
call shutdown again to retry retained data. Exporter/channel ownership is external. -/
def Provider.shutdown (provider : Provider) : IO (Except String Unit) :=
  provider.runFlush (close := true)

private inductive SpanState where
  | recording (data : SpanData)
  | finishing (done : IO.Promise Unit)
  | finished

private inductive FinishAction where
  | submit (data : SpanData) (done : IO.Promise Unit)
  | wait (done : IO.Promise Unit)
  | completed

private def Provider.finishSpan (provider : Provider) (state : Std.Mutex SpanState) : IO Unit := do
  repeat
    let action ← state.atomically do
      match ← get with
      | .finished => return FinishAction.completed
      | .finishing done => return FinishAction.wait done
      | .recording data =>
        let done ← IO.Promise.new
        set (SpanState.finishing done)
        return FinishAction.submit data done
    match action with
    | .completed => return
    | .wait done =>
      provider.runtime.beforeFinishWait
      -- Recheck under the lock. A failed clock reopens the span for one waiter.
      discard <| IO.wait done.result?
    | .submit data done =>
      try
        let time ← provider.runtime.nowUnixNano
        provider.submit { data with endTimeUnixNano := max time data.startTimeUnixNano }
        state.atomically do set SpanState.finished
      catch error =>
        state.atomically do set (SpanState.recording data)
        throw error
      finally
        done.resolve ()
      return

private def incrementDropped (count : UInt32) : UInt32 :=
  UInt32.ofNatClamp (count.toNat + 1)

mutual
  /-- Nested maps share the key policy. Only top-level attributes count toward
  the span, event, or link limit and its dropped-attribute count. -/
  private def normalizeValue : AttributeValue → AttributeValue
    | .array values => .array (values.map normalizeValue)
    | .kvlist entries => .kvlist (entries.foldl (putAttribute entries.size) (#[], 0)).1
    | value => value

  /-- Updates to existing keys are allowed even after reaching the attribute limit. -/
  private def putAttribute (maximum : Nat) (state : Array Attribute × UInt32)
      (entry : Attribute) : Array Attribute × UInt32 :=
    let (attributes, dropped) := state
    let ⟨key, value⟩ := entry
    if key.isEmpty then (attributes, incrementDropped dropped)
    else if let some index := attributes.findIdx? (·.key == key) then
      (attributes.set! index ⟨key, normalizeValue value⟩, dropped)
    else if attributes.size < maximum then (attributes.push ⟨key, normalizeValue value⟩, dropped)
    else (attributes, incrementDropped dropped)
end

def Provider.create (config : Config) (runtime : Runtime) (exporter : Exporter) : IO Provider := do
  if config.maxQueueSize == 0 || config.maxBatchSize == 0 || config.maxBatchSize > 512 then
    throw (IO.userError "trace queue must be nonempty; batch size must be 1..512")
  let resource := config.resource
  let (attributes, droppedAttributesCount) := resource.attributes.foldl
    (putAttribute resource.attributes.size) (#[], resource.droppedAttributesCount)
  let config := { config with resource := { resource with attributes, droppedAttributesCount } }
  return ⟨config, runtime, exporter, ← Std.Mutex.new {}⟩

def Provider.tracer (provider : Provider) (scope : Logs.InstrumentationScope := {}) : Tracer :=
  let (attributes, droppedAttributesCount) := scope.attributes.foldl
    (putAttribute scope.attributes.size) (#[], scope.droppedAttributesCount)
  let scope := { scope with attributes, droppedAttributesCount }
  { start := fun name options => do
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
    let put := putAttribute provider.config.maxAttributes
    let (attributes, droppedAttributes) := options.attributes.foldl put (#[], 0)
    let initial : SpanData := {
      context, parentSpanId := parent.map (·.spanId) |>.getD .empty,
      parentRemote := parent.any (·.remote),
      name, kind := options.kind, scope, attributes, droppedAttributes,
      startTimeUnixNano := start, endTimeUnixNano := start,
      links := (options.links.extract 0 provider.config.maxLinks).map fun link =>
        let (attributes, droppedAttributes) := link.attributes.foldl put (#[], link.droppedAttributes)
        { link with attributes, droppedAttributes },
      droppedLinks := UInt32.ofNatClamp (options.links.size - provider.config.maxLinks)
    }
    let state ← Std.Mutex.new (SpanState.recording initial)
    let isRecording : IO Bool := state.atomically do return recording && ((← get) matches .recording _)
    return {
      context := options.parent.withSpan context
      isRecording
      setAttribute := fun entry => if !recording then pure () else state.atomically do
        if let .recording data ← get then
          let (attributes, droppedAttributes) :=
            put (data.attributes, data.droppedAttributes) entry
          set (SpanState.recording { data with attributes, droppedAttributes })
      addEvent := fun name attributes => do
        unless ← isRecording do return
        let time ← provider.runtime.nowUnixNano
        state.atomically do
          if let .recording data ← get then
            if data.events.size < provider.config.maxEvents then
              let (attributes, droppedAttributes) := attributes.foldl put (#[], 0)
              let event : Event := {
                name
                timeUnixNano := time
                attributes
                droppedAttributes }
              set (SpanState.recording { data with events := data.events.push event })
            else set (SpanState.recording { data with droppedEvents := incrementDropped data.droppedEvents })
      setStatus := fun status => if !recording then pure () else state.atomically do
        let .recording data ← get | return
        -- OK has precedence over ERROR; UNSET must never clear a recorded status.
        if data.status != .ok && status != .unset then
          set (SpanState.recording { data with status })
      finish := if recording then provider.finishSpan state else pure ()
    }
  }

end OpenTelemetry.SDK.Trace
