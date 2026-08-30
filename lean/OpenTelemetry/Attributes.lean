namespace OpenTelemetry

/-- The scalar OpenTelemetry attribute values supported by the core API. -/
inductive AttributeValue where
  | string (value : String)
  | bool (value : Bool)
  | int (value : Int64)
  | double (value : Float)
  | bytes (value : ByteArray)

instance : BEq AttributeValue where
  beq
    | .string a, .string b => a == b
    | .bool a, .bool b => a == b
    | .int a, .int b => a == b
    | .double a, .double b => a == b
    | .bytes a, .bytes b => a == b
    | _, _ => false

/-- A key/value attribute carried by a resource, scope, or telemetry item. -/
structure Attribute where
  key : String
  value : AttributeValue
deriving BEq

namespace Attribute

def string (key value : String) : Attribute := ⟨key, .string value⟩
def bool (key : String) (value : Bool) : Attribute := ⟨key, .bool value⟩
def int (key : String) (value : Int64) : Attribute := ⟨key, .int value⟩
def double (key : String) (value : Float) : Attribute := ⟨key, .double value⟩
def bytes (key : String) (value : ByteArray) : Attribute := ⟨key, .bytes value⟩

end Attribute

/-- Immutable attributes describing the entity producing telemetry. -/
structure Resource where
  attributes : Array Attribute := #[]
  droppedAttributesCount : UInt32 := 0
  schemaUrl : String := ""
deriving BEq

end OpenTelemetry
