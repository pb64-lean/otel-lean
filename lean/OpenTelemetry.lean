import OpenTelemetry.Attributes
import OpenTelemetry.Logs
import OpenTelemetry.SDK.Logs.Batch
import OpenTelemetry.SDK.Logs.BatchProcessor

/-! # OpenTelemetry

Public facade for the transport-independent API and bounded logs SDK.
-/

namespace OpenTelemetry

/-- Development package version. This is not yet a compatibility promise. -/
def packageVersion : String := "0.1.0"

end OpenTelemetry
