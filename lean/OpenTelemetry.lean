/-!
# OpenTelemetry

Public import facade for `otel-lean`.

The initial package intentionally exposes only its development version while
the context and telemetry APIs are designed.
-/

namespace OpenTelemetry

/-- Development package version. This is not yet a compatibility promise. -/
def packageVersion : String := "0.1.0"

end OpenTelemetry
