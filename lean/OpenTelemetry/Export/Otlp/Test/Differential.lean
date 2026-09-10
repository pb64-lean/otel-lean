import OpenTelemetry.Export.Otlp.Test.ReferenceCodec

namespace OpenTelemetry.Export.Otlp.Test.Differential

open OpenTelemetry OpenTelemetry.Logs OpenTelemetry.Export.Otlp.Logs

private instance : Inhabited InstrumentationScope := ⟨{}⟩

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do throw (IO.userError detail)

/-- Compare deterministic bytes, not `BEq` on floating point request fields. -/
private def check (label : String) (batch : Batch) : IO Unit := do
  match encodeBatch batch, ReferenceCodec.encodeBatch batch with
  | .ok actual, .ok expected => expect (actual == expected) s!"{label}: byte mismatch"
  | .error actual, .error expected =>
      expect (actual == expected) s!"{label}: expected {repr expected}, got {repr actual}"
  | .error error, .ok _ => throw (IO.userError s!"{label}: unexpected {repr error}")
  | .ok _, .error error => throw (IO.userError s!"{label}: missing {repr error}")

private def attrs (width : Nat) : Array Attribute :=
  (List.range width).toArray.map fun index =>
    Attribute.int s!"key.{index}" (Int64.ofInt (Int.ofNat index))

private def event (index : Nat) (scope : InstrumentationScope := {}) : Event := {
  timeUnixNano := UInt64.ofNat index
  observedTimeUnixNano := UInt64.ofNat (index + 1)
  severityNumber := .info
  severityText := "INFO"
  body := some (.string s!"record.{index}")
  eventName := s!"event.{index}"
  scope
}

private def batch (attributes : Array Attribute) : Batch := {
  records := #[{ event 0 with attributes }]
}

private def testWidths : IO Unit := do
  -- Cross both sides of the small-array/hash-set dispatch, including duplicate
  -- keys at every possible position and nested collections using the same path.
  for width in #[0, 1, 2, 7, 8, 9, 10, 16, 64, 257] do
    let values := attrs width
    check s!"unique/{width}" (batch values)
    check s!"nested-unique/{width}" (batch #[Attribute.kvlist "nested" values])
    for index in [:width] do
      let duplicate := values.push (Attribute.bool s!"key.{index}" true)
      check s!"duplicate/{width}/{index}" (batch duplicate)
      check s!"nested-duplicate/{width}/{index}"
        (batch #[Attribute.array "nested" #[.int 0, .kvlist duplicate]])

private def testValidationOrder : IO Unit := do
  let duplicate := #[Attribute.int "same" 1, Attribute.int "same" 2]
  let empty := Attribute.array "deep" #[.kvlist #[Attribute.empty ""]]
  let bad := duplicate.push empty
  check "empty-before-duplicate" (batch bad)
  check "nested-empty-before-top-level-duplicate"
    (batch (duplicate.push (Attribute.kvlist "nested" #[empty])))
  for width in #[7, 8, 9, 16] do
    let values := (attrs width).push (Attribute.kvlist "duplicate" duplicate)
    check s!"late-empty/{width}" (batch (values.push empty))
    check s!"early-empty/{width}" (batch (#[empty] ++ values))
  let invalid : Event := {
    event 0 with
    scope := { attributes := duplicate }
    attributes := bad
    body := some (.kvlist bad)
    traceId := ByteArray.mk #[0]
    spanId := ByteArray.mk #[0]
    flags := 256
  }
  check "resource-before-record" {
    resource := { attributes := duplicate }
    records := #[invalid]
  }
  check "scope-before-attributes" { records := #[invalid] }
  check "attributes-before-body" { records := #[{ invalid with scope := {} }] }
  check "body-before-identifiers" {
    records := #[{ invalid with scope := {}, attributes := #[] }]
  }
  let ids := { invalid with scope := {}, attributes := #[], body := none }
  check "trace-before-span" { records := #[ids] }
  check "span-before-flags" { records := #[{ ids with traceId := ByteArray.empty }] }
  check "flags" { records := #[{ ids with
    traceId := ByteArray.empty, spanId := ByteArray.empty
  }] }
  check "record-index-precedence" { records := #[event 0, ids, invalid] }
  for size in #[0, 1, 8, 15, 16, 17] do
    for byte in #[0, 1] do
      let value := ByteArray.mk (Array.replicate size byte)
      check s!"trace/{size}/{byte}" { records := #[{ event 0 with traceId := value }] }
      check s!"span/{size}/{byte}" { records := #[{ event 0 with spanId := value }] }

private def scopes : Array InstrumentationScope := #[
  { name := "same" },
  { name := "same", version := "v2" },
  { name := "same", schemaUrl := "schema:2" },
  { name := "same", droppedAttributesCount := 1 },
  { name := "same", attributes := #[Attribute.int "a" 1] },
  { name := "same", attributes := #[Attribute.int "a" 2] },
  { name := "same", attributes := #[Attribute.int "a" 1, Attribute.int "b" 2] },
  { name := "same", attributes := #[Attribute.int "b" 2, Attribute.int "a" 1] },
  { name := "other" }
]

private def testGrouping : IO Unit := do
  for count in #[0, 1, 7, 8, 9, 32, 511, 512, 513] do
    let records := (List.range count).toArray.map fun index =>
      event index (scopes[index % scopes.size]!)
    check s!"interleaved/{count}" { records }
    check s!"unique-scopes/{count}" {
      records := records.mapIdx fun index record =>
        { record with scope := { name := s!"scope.{index}" } }
    }
  let signedZero : Array InstrumentationScope := #[
    { name := "float", attributes := #[Attribute.double "value" (Float.ofBits 0)] },
    { name := "float", attributes := #[Attribute.double "value" (Float.ofBits 0x8000000000000000)] }
  ]
  expect (signedZero[0]! == signedZero[1]!) "fixture requires equal signed-zero scopes"
  let nan : InstrumentationScope := {
    name := "float", attributes := #[Attribute.double "value" (Float.ofBits 0x7ff8000000000001)]
  }
  expect (!(nan == nan)) "fixture requires NaN scope inequality"
  for first in [:2] do
    let records := #[event 0 signedZero[first]!, event 1 signedZero[1 - first]!,
      event 2 nan, event 3 nan, event 4 signedZero[first]!]
    check s!"float-grouping/{first}" { records }
    let .ok built := request { records } | throw (IO.userError "float request failed")
    expect (built.resource_logs[0]!.scope_logs.size == 3)
      "signed zeros must merge; each NaN scope must remain separate"

private def valueFor (seed : Nat) : AttributeValue :=
  match seed % 8 with
  | 0 => .empty
  | 1 => .string s!"value.{seed}"
  | 2 => .bool (seed % 3 == 0)
  | 3 => .int (Int64.ofInt (-(Int.ofNat seed)))
  | 4 => .double (Float.ofBits (UInt64.ofNat (0x3ff0000000000000 + seed)))
  | 5 => .bytes (ByteArray.mk #[UInt8.ofNat seed, 0, 255])
  | 6 => .array #[.empty, .string "nested", .kvlist (attrs (seed % 10))]
  | _ => .kvlist #[Attribute.array "inner" #[.bool false, .int 1]]

private def testGenerated : IO Unit := do
  -- Deterministic arithmetic corpus: reproducible without a random dependency.
  for seed in [:96] do
    let width := seed * 17 % 19
    let values := (attrs width).mapIdx fun index attr =>
      { attr with value := valueFor (seed * 31 + index) }
    let records := (List.range (1 + seed * 7 % 32)).toArray.map fun index => {
      event index (scopes[(seed + index * 5) % scopes.size]!) with
      attributes := values
      body := some (valueFor (seed + index))
      flags := UInt32.ofNat (seed % 256)
    }
    check s!"generated/{seed}" {
      resource := { attributes := attrs (seed % 12), schemaUrl := s!"schema:{seed}" }
      records
    }
    check s!"generated-invalid/{seed}" {
      records := records.push { event records.size with
        body := some (.array #[valueFor seed, .kvlist #[
          Attribute.int "duplicate" 0, Attribute.empty "duplicate"
        ]])
      }
    }

def run : IO Unit := do
  testWidths
  testValidationOrder
  testGrouping
  testGenerated

end OpenTelemetry.Export.Otlp.Test.Differential

def main : IO Unit := OpenTelemetry.Export.Otlp.Test.Differential.run
