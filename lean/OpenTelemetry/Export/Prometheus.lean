import OpenTelemetry.Metrics

namespace OpenTelemetry.Export.Prometheus

open OpenTelemetry.Metrics

private def escape (value : String) : String :=
  (value.replace "\\" "\\\\").replace "\n" "\\n" |>.replace "\"" "\\\""

private def labelsText (labels : Labels) : String :=
  if labels.isEmpty then "" else
    "{" ++ String.intercalate "," (labels.toList.map fun (key, value) =>
      key ++ "=\"" ++ escape value ++ "\"") ++ "}"

private def sample (name : String) (labels : Labels) (value : String) : String :=
  name ++ labelsText labels ++ " " ++ value ++ "\n"

private def trimDecimal (coefficient : Nat) : Nat → Nat × Nat
  | 0 => (coefficient, 0)
  | scale + 1 =>
      if coefficient % 10 == 0 then trimDecimal (coefficient / 10) scale
      else (coefficient, scale + 1)

/-- Exact finite binary64-to-decimal conversion. Lean's default Float.toString
uses six decimal places on the pinned runtime and would erase small samples. -/
def numberText (value : Float) : String := Id.run do
  if value.isNaN then return "NaN"
  if value.isInf then return if value < 0 then "-Inf" else "+Inf"
  let bits := value.toBits
  let sign := if bits >>> 63 == 0 then "" else "-"
  let exponent := ((bits >>> 52) &&& 2047).toNat
  let fraction := (bits &&& 4503599627370495).toNat
  let significand := fraction + (if exponent == 0 then 0 else 4503599627370496)
  if significand == 0 then return sign ++ "0"
  let power : Int := (if exponent == 0 then 1 else exponent) - 1075
  if power ≥ 0 then return sign ++ toString (significand * 2^power.toNat)
  let scale := (-power).toNat
  let (coefficient, scale) := trimDecimal (significand * 5^scale) scale
  return sign ++ toString coefficient ++ (if scale == 0 then "" else "e-" ++ toString scale)

/-- Prometheus text exposition 0.0.4, from a cumulative SDK snapshot. -/
def encode (snapshot : Snapshot) : String := Id.run do
  let mut output := ""
  for data in snapshot.metrics do
    let name := data.descriptor.name
    if !data.descriptor.description.isEmpty then
      output := output ++ "# HELP " ++ name ++ " " ++ escape data.descriptor.description ++ "\n"
    let kind := match data.descriptor.kind with
      | .counter => "counter" | .gauge => "gauge" | .histogram => "histogram"
    output := output ++ "# TYPE " ++ name ++ " " ++ kind ++ "\n"
    for point in data.points do
      -- A caller can construct a snapshot directly. Dropping just an invalid
      -- label would silently change the series identity.
      unless point.labels.all (fun (key, value) => validLabel key value) do continue
      match data.descriptor.kind with
      | .counter | .gauge => output := output ++ sample name point.labels (numberText point.value)
      | .histogram =>
          let mut cumulative : UInt64 := 0
          for index in [:point.bucketCounts.size] do
            cumulative := cumulative + point.bucketCounts[index]!
            let boundary := (data.descriptor.boundaries[index]?).map numberText |>.getD "+Inf"
            output := output ++ sample (name ++ "_bucket")
              (point.labels.push ("le", boundary)) (toString cumulative)
          output := output ++ sample (name ++ "_count") point.labels (toString point.count)
          output := output ++ sample (name ++ "_sum") point.labels (numberText point.sum)
  return output

end OpenTelemetry.Export.Prometheus
