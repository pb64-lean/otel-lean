import OpenTelemetry

private def expect (condition : Bool) (message : String) : IO Unit :=
  unless condition do
    throw (IO.userError message)

def main : IO Unit := do
  expect (OpenTelemetry.packageVersion == "0.1.0")
    "unexpected otel-lean package version"
