import OpenTelemetry.Metrics

namespace OpenTelemetry.SDK.Metrics

open OpenTelemetry.Metrics

structure Config where
  resource : Resource := {}
  maxInstruments : Nat := 128
  /-- Includes one reserved overflow series for each instrument. -/
  maxSeries : Nat := 2000
  maxLabels : Nat := 16
  maxLabelValueBytes : Nat := 256
  maxBuckets : Nat := 128

private def letter (c : Char) : Bool :=
  ('a' ≤ c && c ≤ 'z') || ('A' ≤ c && c ≤ 'Z')
private def nameChar (c : Char) : Bool := letter c || ('0' ≤ c && c ≤ '9') || c == '_'

/-- Portable metric names with the generated histogram suffixes reserved. -/
def validName (name : String) : Bool :=
  !name.isEmpty && name.length ≤ 255 && letter (name.toList.headD ' ') &&
    name.toList.all nameChar && !(name.endsWith "_bucket") &&
    !(name.endsWith "_count") && !(name.endsWith "_sum")

private def labels? (config : Config) (labels : Labels) : Option Labels := do
  if labels.size > config.maxLabels then none else do
    let sorted := labels.toList.mergeSort (fun a b => a.1 ≤ b.1)
    let mut previous := ""
    for (key, value) in sorted do
      if key.isEmpty || key == previous || key == "le" || key == "otel_metric_overflow" ||
          !(letter (key.toList.headD ' ') || key.startsWith "_") ||
          !(key.toList.all nameChar) || key.utf8ByteSize > 255 ||
          value.utf8ByteSize > config.maxLabelValueBytes then none else do
        previous := key
    return sorted.toArray

namespace Aggregation

def overflowLabels : Labels := #[("otel_metric_overflow", "true")]

def isOverflow (point : Point) : Bool := point.labels == overflowLabels

/-- Counts refer to the stored points, including the reserved overflow label. -/
structure SeriesBound (maximum : Nat) (points : Array Point) : Prop where
  total : points.size ≤ maximum
  overflow : points.countP isOverflow ≤ 1
  ordinary : points.countP (fun point => !isOverflow point) ≤ maximum - 1

theorem SeriesBound.empty (maximum : Nat) : SeriesBound maximum #[] := by
  constructor <;> simp

private theorem countP_set_same {points : Array Point} {index : Nat} {next : Point}
    (hindex : index < points.size) (predicate : Point → Bool)
    (hsame : predicate next = predicate points[index]) :
    (points.set index next).countP predicate = points.countP predicate := by
  rw [Array.countP_set hindex, hsame]
  have := Array.boole_getElem_le_countP (p := predicate) hindex
  omega

theorem SeriesBound.set {maximum : Nat} {points : Array Point} {index : Nat} {next : Point}
    (bound : SeriesBound maximum points) (hindex : index < points.size)
    (hlabels : next.labels = points[index].labels) :
    SeriesBound maximum (points.set index next) := by
  constructor
  · simpa using bound.total
  · rw [countP_set_same hindex isOverflow (by simp [isOverflow, hlabels])]
    exact bound.overflow
  · rw [countP_set_same hindex (fun point => !isOverflow point) (by simp [isOverflow, hlabels])]
    exact bound.ordinary

private theorem overflow_zero_of_missing {points : Array Point}
    (missing : points.findIdx? isOverflow = none) : points.countP isOverflow = 0 := by
  apply Array.countP_eq_zero.mpr
  intro point member
  simp [(Array.findIdx?_eq_none_iff.mp missing) point member]

theorem SeriesBound.push_available {maximum : Nat} {points : Array Point} {next : Point}
    (bound : SeriesBound maximum points) (room : points.size < maximum - 1)
    (missing : points.findIdx? (fun point => point.labels == next.labels) = none) :
    SeriesBound maximum (points.push next) := by
  have ordinarySize := Array.countP_le_size (p := fun point => !isOverflow point) (xs := points)
  by_cases hover : isOverflow next = true
  · have hlabels : next.labels = overflowLabels := by simpa [isOverflow] using hover
    have zero := overflow_zero_of_missing (by simpa [isOverflow, hlabels] using missing)
    constructor
    · simp only [Array.size_push]; omega
    · simp [hover, zero]
    · simpa [Array.countP_push, hover] using bound.ordinary
  · have hover : isOverflow next = false := by simpa using hover
    constructor
    · simp only [Array.size_push]; omega
    · simpa [Array.countP_push, hover] using bound.overflow
    · simp only [Array.countP_push, hover, Bool.not_false, ↓reduceIte]
      omega

theorem SeriesBound.push_overflow {maximum : Nat} {points : Array Point} {next : Point}
    (positive : 0 < maximum) (bound : SeriesBound maximum points)
    (missing : points.findIdx? isOverflow = none) (hlabels : next.labels = overflowLabels) :
    SeriesBound maximum (points.push next) := by
  have zero := overflow_zero_of_missing missing
  have partition : points.size = points.countP isOverflow +
      points.countP (fun point => !isOverflow point) := by
    simpa using (Array.size_eq_countP_add_countP (p := isOverflow) (xs := points))
  have hover : isOverflow next = true := by simp [isOverflow, hlabels]
  constructor
  · simp only [Array.size_push]
    have ordinary := bound.ordinary
    omega
  · simp [hover, zero]
  · simpa [Array.countP_push, hover] using bound.ordinary

def finite (value : Float) : Bool := !value.isNaN && !value.isInf

def updatePoint (descriptor : Descriptor) (point : Point) (time : UInt64)
    (value : Float) : Point :=
  match descriptor.kind with
  | .counter => { point with value := point.value + value, timeUnixNano := max point.timeUnixNano time }
  | .gauge => { point with value, timeUnixNano := max point.timeUnixNano time }
  | .histogram =>
      let index := (descriptor.boundaries.findIdx? (value ≤ ·)).getD descriptor.boundaries.size
      { point with
        timeUnixNano := max point.timeUnixNano time
        count := point.count + 1
        sum := point.sum + value
        hasNegativeObservation := point.hasNegativeObservation || value < 0
        bucketCounts := point.bucketCounts.modify index (· + 1) }

theorem updatePoint_labels (descriptor : Descriptor) (point : Point) (time : UInt64)
    (value : Float) : (updatePoint descriptor point time value).labels = point.labels := by
  unfold updatePoint
  split <;> rfl

private def checkedUpdate (descriptor : Descriptor) (point : Point) (time : UInt64)
    (value : Float) : Option { next : Point // next.labels = point.labels } := do
  let next := updatePoint descriptor point time value
  if !finite next.value || !finite next.sum ||
      (descriptor.kind == .histogram && next.count == 0) then none else
    some ⟨next, updatePoint_labels descriptor point time value⟩

private def initialPoint (descriptor : Descriptor) (labels : Labels) (time : UInt64) : Point := {
  labels
  startTimeUnixNano := time
  timeUnixNano := time
  bucketCounts := Array.replicate (descriptor.boundaries.size + 1) 0
}

/-- Existing series retain their position. New labels use the reserved series
once the ordinary-series capacity is full. A rejected update stores no point. -/
def recordPoints (maximum : Nat) (positive : 0 < maximum) (descriptor : Descriptor)
    (points : Array Point) (bound : SeriesBound maximum points)
    (time : UInt64) (value : Float) (labels : Labels) :
    Option { next : Array Point // SeriesBound maximum next } := do
  match found : points.findIdx? (fun point => point.labels == labels) with
  | some index =>
      have hindex := (Array.findIdx?_eq_some_iff_getElem.mp found).choose
      let next ← checkedUpdate descriptor points[index] time value
      return ⟨points.set index next.val, bound.set hindex next.property⟩
  | none =>
      if room : points.size < maximum - 1 then
        let next ← checkedUpdate descriptor (initialPoint descriptor labels time) time value
        have hlabels : next.val.labels = labels := next.property
        return ⟨points.push next.val, bound.push_available room (by simpa [hlabels] using found)⟩
      else
        match overflow : points.findIdx? isOverflow with
        | some index =>
            have hindex := (Array.findIdx?_eq_some_iff_getElem.mp overflow).choose
            let next ← checkedUpdate descriptor points[index] time value
            return ⟨points.set index next.val, bound.set hindex next.property⟩
        | none =>
            let next ← checkedUpdate descriptor (initialPoint descriptor overflowLabels time) time value
            return ⟨points.push next.val, bound.push_overflow positive overflow next.property⟩

/-- The proof fields erase during compilation. Capturing the array takes
constant time. The provider stamps cumulative points after releasing the lock. -/
structure State (config : Config) where
  private mk ::
  instruments : Array Data := #[]
  rejected : Nat := 0
  closed : Bool := false
  private positive : 0 < config.maxSeries
  private instrumentBound : instruments.size ≤ config.maxInstruments
  private seriesBound : ∀ data ∈ instruments, SeriesBound config.maxSeries data.points

def State.create (config : Config) : Except String (State config) :=
  if h : config.maxInstruments == 0 || config.maxSeries == 0 then
    .error "metric instrument and cardinality limits must be positive"
  else
    .ok { positive := by simp at h; omega
          instrumentBound := by simp
          seriesBound := by simp }

def State.reject (state : State config) : State config :=
  { state with rejected := state.rejected + 1 }

private def State.replace (state : State config) (index : Nat) (hindex : index < state.instruments.size)
    (data : Data) (bound : SeriesBound config.maxSeries data.points) : State config := {
  state with
  instruments := state.instruments.set index data
  instrumentBound := by simpa using state.instrumentBound
  seriesBound := by
    intro item member
    rcases Array.mem_or_eq_of_mem_set member with old | same
    · exact state.seriesBound item old
    · simpa [same] using bound
}

def State.record (state : State config) (index : Nat) (time : UInt64) (value : Float)
    (labels : Labels) : Bool × State config := Id.run do
  if state.closed || !finite value then return (false, state.reject)
  let some labels := labels? config labels | return (false, state.reject)
  if hindex : index < state.instruments.size then
    let data := state.instruments[index]
    if data.descriptor.kind == .counter && value < 0 then return (false, state.reject)
    let some next := recordPoints config.maxSeries state.positive data.descriptor data.points
        (state.seriesBound data (Array.getElem_mem hindex)) time value labels
      | return (false, state.reject)
    return (true, state.replace index hindex { data with points := next.val } next.property)
  else return (false, state.reject)

def State.register (state : State config) (descriptor : Descriptor)
    (scope : Logs.InstrumentationScope) : Except String (Nat × State config) := do
  if state.closed then throw "metric provider is closed"
  match found : state.instruments.findIdx? (·.descriptor.name == descriptor.name) with
  | some index =>
      have hindex := (Array.findIdx?_eq_some_iff_getElem.mp found).choose
      let existing := state.instruments[index]
      if existing.descriptor != descriptor || existing.scope != scope then
        throw "conflicting metric registration"
      return (index, state)
  | none =>
      if full : state.instruments.size ≥ config.maxInstruments then
        throw "metric instrument limit reached"
      else
        let data : Data := { descriptor, scope, points := #[] }
        return (state.instruments.size, {
          state with
          instruments := state.instruments.push data
          instrumentBound := by simp only [Array.size_push]; omega
          seriesBound := by
            intro item member
            simp only [Array.mem_push] at member
            rcases member with old | same
            · exact state.seriesBound item old
            · simpa [same, data] using SeriesBound.empty config.maxSeries
        })

def State.collect (state : State config) : Snapshot :=
  { resource := config.resource, metrics := state.instruments }

def State.shutdown (state : State config) : Snapshot × State config :=
  (state.collect, { state with closed := true })

/-- Public snapshot bounds include one reserved overflow series per instrument. -/
def Cardinality (config : Config) (snapshot : Snapshot) : Prop :=
  snapshot.metrics.size ≤ config.maxInstruments ∧
  ∀ data ∈ snapshot.metrics, SeriesBound config.maxSeries data.points

private def stampCumulative (time : UInt64) (data : Data) : Data :=
  if data.descriptor.kind == .gauge then data else
    { data with points := data.points.map fun point =>
        { point with timeUnixNano := max point.timeUnixNano time } }

/-- Cumulative intervals end at collection, never before the last observation.
Gauges keep the time of their last sample. -/
def atCollectionTime (snapshot : Snapshot) (time : UInt64) : Snapshot :=
  { snapshot with metrics := snapshot.metrics.map (stampCumulative time) }

theorem Cardinality.atCollectionTime {snapshot : Snapshot} (bound : Cardinality config snapshot)
    (time : UInt64) : Cardinality config (Aggregation.atCollectionTime snapshot time) := by
  constructor
  · simpa [Aggregation.atCollectionTime] using bound.1
  · intro data member
    obtain ⟨item, present, rfl⟩ := Array.mem_map.mp member
    have original := bound.2 item present
    unfold stampCumulative
    split
    · exact original
    constructor
    · simpa using original.total
    · simpa only [Array.countP_map] using! original.overflow
    · simpa only [Array.countP_map] using! original.ordinary

theorem State.cardinality (state : State config) : Cardinality config state.collect :=
  ⟨state.instrumentBound, state.seriesBound⟩

theorem create_cardinality {config : Config} {state : State config}
    (_created : State.create config = .ok state) : Cardinality config state.collect :=
  state.cardinality

theorem record_cardinality (state : State config) (index : Nat) (time : UInt64)
    (value : Float) (labels : Labels) :
    Cardinality config (state.record index time value labels).2.collect :=
  State.cardinality _

theorem register_cardinality {state next : State config} {descriptor : Descriptor}
    {scope : Logs.InstrumentationScope} {index : Nat}
    (_registered : state.register descriptor scope = .ok (index, next)) :
    Cardinality config next.collect := next.cardinality

theorem reject_cardinality (state : State config) : Cardinality config state.reject.collect :=
  state.reject.cardinality

theorem shutdown_cardinality (state : State config) :
    Cardinality config state.shutdown.1 ∧ Cardinality config state.shutdown.2.collect :=
  ⟨state.cardinality, State.cardinality _⟩

/-- Successful registration, observation (accepted or rejected), collection and
shutdown are the provider's complete state transition interface. -/
inductive Step : State config → State config → Prop where
  | register (h : state.register descriptor scope = .ok (index, next)) : Step state next
  | registerRejected (h : state.register descriptor scope = .error message) : Step state state
  | record : Step state (state.record index time value labels).2
  | reject : Step state state.reject
  | collect : Step state state
  | shutdown : Step state state.shutdown.2

inductive Reachable : State config → Prop where
  | create (h : State.create config = .ok state) : Reachable state
  | step : Reachable state → Step state next → Reachable next

theorem reachable_cardinality {state : State config} (_reachable : Reachable state) :
    Cardinality config state.collect := state.cardinality

theorem reachable_limits {state : State config} (reachable : Reachable state) :
    state.instruments.size ≤ config.maxInstruments ∧
    ∀ data ∈ state.instruments,
      data.points.size ≤ config.maxSeries ∧
      data.points.countP isOverflow ≤ 1 ∧
      data.points.countP (fun point => !isOverflow point) ≤ config.maxSeries - 1 := by
  obtain ⟨instruments, series⟩ := reachable_cardinality reachable
  refine ⟨instruments, fun data member => ?_⟩
  have bound := series data member
  exact ⟨bound.total, bound.overflow, bound.ordinary⟩

end Aggregation
end OpenTelemetry.SDK.Metrics
