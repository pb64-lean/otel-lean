module

public import OpenTelemetry.Attributes

public section

namespace OpenTelemetry.Logs

/-!
# OpenTelemetry logs API

These types represent the complete transport-independent shape needed by the
OTLP logs protocol.  In particular, timestamps may be zero and a body may be
absent; those are valid OTLP states rather than exporter errors.
-/

/-- The complete OTLP `SeverityNumber` vocabulary. -/
inductive SeverityNumber where
  | unspecified
  | trace | trace2 | trace3 | trace4
  | debug | debug2 | debug3 | debug4
  | info | info2 | info3 | info4
  | warn | warn2 | warn3 | warn4
  | error | error2 | error3 | error4
  | fatal | fatal2 | fatal3 | fatal4
deriving BEq, DecidableEq, Repr

namespace SeverityNumber

/-- The numeric OTLP wire value, in the inclusive range 0 through 24. -/
def number : SeverityNumber → UInt32
  | .unspecified => 0
  | .trace => 1 | .trace2 => 2 | .trace3 => 3 | .trace4 => 4
  | .debug => 5 | .debug2 => 6 | .debug3 => 7 | .debug4 => 8
  | .info => 9 | .info2 => 10 | .info3 => 11 | .info4 => 12
  | .warn => 13 | .warn2 => 14 | .warn3 => 15 | .warn4 => 16
  | .error => 17 | .error2 => 18 | .error3 => 19 | .error4 => 20
  | .fatal => 21 | .fatal2 => 22 | .fatal3 => 23 | .fatal4 => 24

/-- Parse a known OTLP severity number. -/
def ofNumber? : UInt32 → Option SeverityNumber
  | 0 => some .unspecified
  | 1 => some .trace | 2 => some .trace2 | 3 => some .trace3 | 4 => some .trace4
  | 5 => some .debug | 6 => some .debug2 | 7 => some .debug3 | 8 => some .debug4
  | 9 => some .info | 10 => some .info2 | 11 => some .info3 | 12 => some .info4
  | 13 => some .warn | 14 => some .warn2 | 15 => some .warn3 | 16 => some .warn4
  | 17 => some .error | 18 => some .error2 | 19 => some .error3 | 20 => some .error4
  | 21 => some .fatal | 22 => some .fatal2 | 23 => some .fatal3 | 24 => some .fatal4
  | _ => none

end SeverityNumber

/-- Short name for the severity-number type. -/
abbrev Severity := SeverityNumber

/-- The instrumentation scope which produced a log event. -/
structure InstrumentationScope where
  name : String := ""
  version : String := ""
  attributes : Array OpenTelemetry.Attribute := #[]
  droppedAttributesCount : UInt32 := 0
  /-- Schema URL attached to the containing OTLP `ScopeLogs` envelope. -/
  schemaUrl : String := ""
deriving BEq

/-- A transport-independent OpenTelemetry log event. -/
structure Event where
  timeUnixNano : UInt64 := 0
  observedTimeUnixNano : UInt64 := 0
  severityNumber : SeverityNumber := .unspecified
  severityText : String := ""
  scope : InstrumentationScope := {}
  body : Option OpenTelemetry.AnyValue := none
  attributes : Array OpenTelemetry.Attribute := #[]
  droppedAttributesCount : UInt32 := 0
  /--
  W3C trace flags occupy the low eight bits. Checked OTLP exporters reject
  nonzero reserved bits 8 through 31.
  -/
  flags : UInt32 := 0
  /-- Empty means absent; a present trace ID contains exactly 16 bytes. -/
  traceId : ByteArray := ByteArray.empty
  /-- Empty means absent; a present span ID contains exactly 8 bytes. -/
  spanId : ByteArray := ByteArray.empty
  eventName : String := ""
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
