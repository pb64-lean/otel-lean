import OpenTelemetry.Logs

namespace OpenTelemetry

/-- Validated W3C identifiers; immutable and safe to pass between tasks. -/
structure SpanContext where
  private mk ::
  traceId : ByteArray
  spanId : ByteArray
  traceFlags : UInt8
  traceState : String
  remote : Bool
deriving BEq

namespace Propagation

private def hexDigit (n : Nat) : Char :=
  Char.ofNat (if n < 10 then 48 + n else 87 + n)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.data.toList.flatMap fun b =>
    [hexDigit (b.toNat / 16), hexDigit (b.toNat % 16)])

private def nibble (c : Char) : Option Nat :=
  if '0' ≤ c && c ≤ '9' then some (c.toNat - 48)
  else if 'a' ≤ c && c ≤ 'f' then some (c.toNat - 87) else none

private def unhexList : List Char → Option (List UInt8)
  | [] => some []
  | a :: b :: rest => do
      let hi ← nibble a
      let lo ← nibble b
      return (hi * 16 + lo).toUInt8 :: (← unhexList rest)
  | _ => none

def unhex (s : String) : Option ByteArray :=
  (unhexList s.toList).map fun bytes => ⟨bytes.toArray⟩

private def lower (c : Char) : Bool := 'a' ≤ c && c ≤ 'z'
private def digit (c : Char) : Bool := '0' ≤ c && c ≤ '9'
private def keyChar (c : Char) : Bool :=
  lower c || digit c || c == '_' || c == '-' || c == '*' || c == '/'

private def validKey (s : String) : Bool := Id.run do
  let parts := s.splitOn "@"
  match parts with
  | [simple] =>
      return simple.length ≤ 256 && !simple.isEmpty &&
        lower (simple.toList.headD ' ') && simple.toList.all keyChar
  | [tenant, system] =>
      return !tenant.isEmpty && tenant.length ≤ 241 && !system.isEmpty &&
        system.length ≤ 14 &&
        (lower (tenant.toList.headD ' ') || digit (tenant.toList.headD ' ')) &&
        lower (system.toList.headD ' ') && tenant.toList.all keyChar &&
        system.toList.all keyChar
  | _ => return false

/-- Canonicalize optional whitespace, reject duplicates and malformed members.
Empty list members are ignored as required by the HTTP list grammar. -/
def traceState? (value : String) : Option String := do
  if value.utf8ByteSize > 512 ||
      value.toList.any (fun c => c.toNat < 32 && c != '\t') then none else do
    let mut seen : List String := []
    let mut members : List String := []
    for raw in value.splitOn "," do
      let item := raw.trimAscii.toString
      if !item.isEmpty then
        let [key, val] := item.splitOn "=" | none
        if !validKey key || seen.contains key || val.isEmpty || val.length > 256 ||
            !(val.toList.all fun c => 32 ≤ c.toNat && c.toNat ≤ 126 &&
              c != ',' && c != '=') || val.endsWith " " then none else do
          seen := key :: seen
          members := members ++ [item]
    if members.length > 32 then none else some (String.intercalate "," members)

end Propagation

namespace SpanContext

def create? (traceId spanId : ByteArray) (traceFlags : UInt8 := 0)
    (traceState : String := "") (remote : Bool := false) : Option SpanContext := do
  if traceId.size != 16 || spanId.size != 8 || traceId.data.all (· == 0) ||
      spanId.data.all (· == 0) then none else do
    let state ← Propagation.traceState? traceState
    return ⟨traceId, spanId, traceFlags, state, remote⟩

def sampled (ctx : SpanContext) : Bool := ctx.traceFlags &&& 1 != 0

def traceparent (ctx : SpanContext) : String :=
  "00-" ++ Propagation.hex ctx.traceId ++ "-" ++ Propagation.hex ctx.spanId ++
    (if ctx.sampled then "-01" else "-00")

/-- Parse v00 strictly; accept the known prefix of future versions. -/
def parse? (parent : String) (state : String := "") : Option SpanContext := do
  let [version, trace, span, flags] := (parent.take 55).toString.splitOn "-" | none
  -- Only the separator after the flags is defined for future extensions.
  let suffix := parent.drop 55
  guard (suffix.isEmpty || (version != "00" && suffix.startsWith "-"))
  let v ← Propagation.unhex version
  guard (v.size == 1 && version != "ff" && flags.length == 2)
  let traceId ← Propagation.unhex trace
  let spanId ← Propagation.unhex span
  let flagBytes ← Propagation.unhex flags
  -- Invalid tracestate never invalidates a valid traceparent.
  create? traceId spanId (flagBytes[0]!)
    ((Propagation.traceState? state).getD "") true

end SpanContext

/-- Explicit immutable context: there is no process-global or thread-local state. -/
structure Context where
  span : Option SpanContext := none
  values : Array (String × String) := #[]
deriving BEq

namespace Context

def root : Context := {}
def withSpan (ctx : Context) (span : SpanContext) : Context := { ctx with span := some span }
def set (ctx : Context) (key value : String) : Context :=
  { ctx with values := (ctx.values.filter (·.1 != key)).push (key, value) }
def get? (ctx : Context) (key : String) : Option String :=
  (ctx.values.find? (·.1 == key)).map (·.2)

/-- Only a single valid traceparent replaces the base span. Multiple tracestate
fields combine. -/
def extract (headers : Array (String × String)) (base : Context := {}) : Context := Id.run do
  let parents := headers.filter (fun h => h.1.toLower == "traceparent")
  if parents.size != 1 then return base
  let states := headers.filter (fun h => h.1.toLower == "tracestate")
  let some span := SpanContext.parse? parents[0]!.2
      (String.intercalate "," (states.toList.map (·.2))) | return base
  return base.withSpan span

/-- Replace, never append, propagation fields to avoid ambiguous duplicate parents. -/
def inject (ctx : Context) (headers : Array (String × String) := #[]) : Array (String × String) :=
  let clean := headers.filter fun h => h.1.toLower != "traceparent" && h.1.toLower != "tracestate"
  match ctx.span with
  | none => clean
  | some span =>
      let result := clean.push ("traceparent", span.traceparent)
      if span.traceState.isEmpty then result else result.push ("tracestate", span.traceState)

def correlate (ctx : Context) (event : Logs.Event) : Logs.Event :=
  match ctx.span with
  | none => event
  | some span => { event with
      traceId := span.traceId
      spanId := span.spanId
      flags := span.traceFlags.toUInt32 }

end Context
end OpenTelemetry
