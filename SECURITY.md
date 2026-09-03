# Security policy

## Supported versions

`otel-lean` is pre-release. Only the current main development line receives
security fixes; no released version currently carries a stable support
commitment.

## Reporting a vulnerability

Do not open a public issue for a suspected vulnerability. Use GitHub's private
vulnerability reporting flow for the repository. If that is unavailable,
contact the `pb64-lean` maintainers privately before disclosing details.

Include the affected revision, a minimal reproduction, expected and observed
behavior, potential impact, and any known mitigation when possible.

## Security boundary

Exporter configuration, collector responses, and transport failures are
untrusted. Implementations must enforce explicit size and cardinality limits,
avoid placing secrets in diagnostics, and preserve bounded lifecycle ownership
under failure.

The current logs SDK bounds queued and in-flight *record counts*, but the API
does not impose byte limits on a caller-owned event or its recursive values.
Applications that derive telemetry from untrusted or arbitrarily large input
must enforce an appropriate payload bound before calling `Logger.emit`; the
OTLP codec validates wire shape, not application-specific size policy.
