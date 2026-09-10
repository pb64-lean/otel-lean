module

public section

namespace OpenTelemetry

/-!
# OpenTelemetry attributes and resources

The API mirrors OTLP's recursive `AnyValue` vocabulary without importing any
protobuf or transport implementation.  Keeping these types in the API layer
allows instrumentation to remain independent of a particular exporter.
-/

mutual
  /-- A transport-independent representation of every OTLP `AnyValue` case. -/
  inductive AttributeValue where
    | empty
    | string (value : String)
    | bool (value : Bool)
    | int (value : Int64)
    | double (value : Float)
    | bytes (value : ByteArray)
    | array (values : Array AttributeValue)
    | kvlist (values : Array Attribute)
  deriving BEq

  /-- A key/value attribute carried by a resource, scope, or telemetry item. -/
  structure Attribute where
    key : String
    value : AttributeValue
  deriving BEq
end

/-- OpenTelemetry's name for the recursive value vocabulary. -/
abbrev AnyValue := AttributeValue

namespace Attribute

def empty (key : String) : Attribute := ⟨key, .empty⟩
def string (key value : String) : Attribute := ⟨key, .string value⟩
def bool (key : String) (value : Bool) : Attribute := ⟨key, .bool value⟩
def int (key : String) (value : Int64) : Attribute := ⟨key, .int value⟩
def double (key : String) (value : Float) : Attribute := ⟨key, .double value⟩
def bytes (key : String) (value : ByteArray) : Attribute := ⟨key, .bytes value⟩
def array (key : String) (values : Array AttributeValue) : Attribute :=
  ⟨key, .array values⟩
def kvlist (key : String) (values : Array Attribute) : Attribute :=
  ⟨key, .kvlist values⟩

end Attribute

/-- Immutable attributes describing the entity producing telemetry. -/
structure Resource where
  attributes : Array Attribute := #[]
  droppedAttributesCount : UInt32 := 0
  /-- Schema URL attached to the signal's OTLP `ResourceLogs` envelope. -/
  schemaUrl : String := ""
deriving BEq

end OpenTelemetry
