import OpenTelemetry.Logs

namespace OpenTelemetry.Metrics

abbrev Labels := Array (String × String)

/-- Portable label identity shared by recording and text exposition.
Empty values alias absent labels and double underscores are reserved. -/
def validLabel (key value : String) : Bool :=
  !value.isEmpty && !key.startsWith "__" && key != "le" && key.utf8ByteSize ≤ 255 &&
    key.startsWith (fun c : Char => c.isAlpha || c == '_') &&
    key.all (fun c : Char => c.isAlphanum || c == '_')

inductive Kind where
  | counter | gauge | histogram
deriving BEq, Repr

structure Descriptor where
  name : String
  description : String := ""
  unit : String := ""
  kind : Kind
  boundaries : Array Float := #[]
deriving BEq

/-- Cumulative aggregation. Buckets are non-cumulative and include +Inf. -/
structure Point where
  labels : Labels := #[]
  startTimeUnixNano : UInt64
  timeUnixNano : UInt64
  value : Float := 0
  count : UInt64 := 0
  sum : Float := 0
  bucketCounts : Array UInt64 := #[]
  /-- A mixed-sign histogram cannot report a monotonic sum, even if the total is positive. -/
  hasNegativeObservation : Bool := false
deriving BEq

structure Data where
  descriptor : Descriptor
  scope : Logs.InstrumentationScope := {}
  points : Array Point
deriving BEq

structure Snapshot where
  resource : Resource := {}
  metrics : Array Data := #[]
deriving BEq

/-- Returns false for invalid/nonfinite observations or a closed provider. -/
structure Instrument where
  record : Float → Labels → IO Bool

structure Meter where
  instrument : Descriptor → IO Instrument

def Meter.counter (meter : Meter) (name : String) (unit : String := "") : IO Instrument :=
  meter.instrument { name, unit, kind := .counter }
def Meter.gauge (meter : Meter) (name : String) (unit : String := "") : IO Instrument :=
  meter.instrument { name, unit, kind := .gauge }
def Meter.histogram (meter : Meter) (name : String) (boundaries : Array Float)
    (unit : String := "") : IO Instrument :=
  meter.instrument { name, unit, kind := .histogram, boundaries }

end OpenTelemetry.Metrics
