import OpenTelemetry.Attributes

namespace OpenTelemetry.Logs

/-- Canonical OpenTelemetry severity bands. -/
inductive Severity where
  | trace | debug | info | warn | error | fatal
deriving BEq, DecidableEq, Repr

/-- The canonical `SeverityNumber` at the start of each severity band. -/
def Severity.number : Severity → UInt32
  | .trace => 1 | .debug => 5 | .info => 9
  | .warn => 13 | .error => 17 | .fatal => 21

/-- The instrumentation scope which produced a log event. -/
structure InstrumentationScope where
  name : String
  version : String := ""
  attributes : Array Attribute := #[]
  droppedAttributesCount : UInt32 := 0
  schemaUrl : String := ""
deriving BEq

/-- A transport-independent OpenTelemetry log event. -/
structure Event where
  timeUnixNano : UInt64 := 0
  observedTimeUnixNano : UInt64 := 0
  severity : Severity := .info
  severityText : String := ""
  scope : InstrumentationScope
  body : AttributeValue
  attributes : Array Attribute := #[]
  droppedAttributesCount : UInt32 := 0
  flags : UInt32 := 0
  traceId : ByteArray := ByteArray.empty
  spanId : ByteArray := ByteArray.empty
deriving BEq

/-- Minimal logging capability used by instrumentation libraries. -/
structure Logger where
  emit : Event → IO Unit

namespace Logger

/-- A logger suitable as the default when no provider is installed. -/
def noop : Logger := ⟨fun _ => pure ()⟩

/-- Prevent telemetry failure from changing application behavior. -/
def failureIsolated (logger : Logger) : Logger := ⟨fun event =>
  try logger.emit event catch _ => pure ()⟩

/-- Send each event to every logger in declaration order. -/
def fanout (loggers : Array Logger) : Logger := ⟨fun event =>
  for logger in loggers do logger.emit event⟩

end Logger

end OpenTelemetry.Logs
