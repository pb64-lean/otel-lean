import OpenTelemetry.Trace
import OpenTelemetry.Metrics

namespace OpenTelemetry.Instrumentation

structure Operations where
  tracer : Trace.Tracer
  completed : Metrics.Instrument
  duration : Metrics.Instrument
  monotonicMilliseconds : IO Nat

def Operations.create (tracer : Trace.Tracer) (meter : Metrics.Meter)
    (monotonicMilliseconds : IO Nat := IO.monoMsNow) : IO Operations := do
  return {
    tracer
    completed := ← meter.counter "service_operations" "{operation}"
    duration := ← meter.histogram "service_operation_duration_seconds"
      #[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10] "s"
    monotonicMilliseconds
  }

private def startTime? (clock : IO Nat) : IO (Option Nat) :=
  try some <$> clock catch _ => pure none

private def Operations.observe (ops : Operations) (system operation outcome : String)
    (start : Option Nat) : IO Unit := do
  try
    let labels := #[("system", system), ("operation", operation), ("outcome", outcome)]
    let _ ← ops.completed.record 1 labels
    let some start := start | return
    let duration := ((← ops.monotonicMilliseconds) - start).toFloat / 1000
    let _ ← ops.duration.record duration labels
  catch _ => pure ()

/-- Caller supplies a bounded operation name, never raw SQL, URLs, or user IDs.
Instrumentation failures cannot replace the original result or exception. -/
def Operations.run (ops : Operations) (system operation : String) (kind : Trace.SpanKind)
    (context : Context) (action : Context → IO α) : IO α := do
  let start ← startTime? ops.monotonicMilliseconds
  try
    let result ← ops.tracer.inSpan operation {
      parent := context, kind,
      attributes := #[.string "component.system" system, .string "operation.name" operation]
    } action
    ops.observe system operation "success" start
    return result
  catch error =>
    ops.observe system operation "error" start
    throw error

/-- Client RPC integration: propagate the newly created client span into real
outbound metadata. Existing non-propagation metadata remains untouched. -/
def Operations.grpcClient (ops : Operations) (service method : String)
    (context : Context) (metadata : Array (String × String))
    (invoke : Array (String × String) → IO α) : IO α :=
  ops.run "grpc" (service ++ "/" ++ method) .client context fun child =>
    invoke (child.inject metadata)

/-- Typed-error operations retain their exact outcome; an `Except.error` is a
failed operation even though no IO exception was thrown. -/
def Operations.runExcept (ops : Operations) (system operation : String) (kind : Trace.SpanKind)
    (context : Context) (action : Context → IO (Except ε α)) : IO (Except ε α) := do
  let start ← startTime? ops.monotonicMilliseconds
  let span? ← try pure (some (← ops.tracer.start operation {
      parent := context, kind, attributes := #[.string "component.system" system] }))
    catch _ => pure none
  try
    let result ← action (span?.map (·.context) |>.getD context)
    if let some span := span? then
      try span.setStatus (if result.isOk then .ok else .error "operation failed") catch _ => pure ()
    ops.observe system operation (if result.isOk then "success" else "error") start
    return result
  catch error =>
    if let some span := span? then
      try span.setStatus (.error "operation failed") catch _ => pure ()
    ops.observe system operation "error" start
    throw error
  finally
    if let some span := span? then
      try span.finish catch _ => pure ()

def Operations.grpcClientExcept (ops : Operations) (service method : String)
    (context : Context) (metadata : Array (String × String))
    (invoke : Array (String × String) → IO (Except ε α)) : IO (Except ε α) :=
  ops.runExcept "grpc" (service ++ "/" ++ method) .client context fun child =>
    invoke (child.inject metadata)

/-- Server handlers extract remote parentage before starting their own span. -/
def Operations.grpcServer (ops : Operations) (service method : String)
    (metadata : Array (String × String)) (handler : Context → IO α) : IO α :=
  ops.run "grpc" (service ++ "/" ++ method) .server (Context.extract metadata) handler

def Operations.database (ops : Operations) (operation : String)
    (context : Context) (query : IO α) : IO α :=
  ops.run "postgresql" operation .client context (fun _ => query)

structure PoolMetrics where
  used : Metrics.Instrument
  idle : Metrics.Instrument
  pending : Metrics.Instrument
  wait : Metrics.Instrument

def PoolMetrics.create (meter : Metrics.Meter) : IO PoolMetrics := do
  return {
    used := ← meter.gauge "db_pool_connections_used" "{connection}"
    idle := ← meter.gauge "db_pool_connections_idle" "{connection}"
    pending := ← meter.gauge "db_pool_pending_requests" "{request}"
    wait := ← meter.histogram "db_pool_wait_seconds" #[0.001, 0.01, 0.1, 1, 10] "s"
  }

/-- Adapter for pg-lean's pool snapshot. Values are absolute gauges, so missed
observations do not corrupt later snapshots. -/
def PoolMetrics.observe (metrics : PoolMetrics) (pool : String) (used idle pending : Nat) : IO Unit := do
  try
    let labels := #[("pool", pool)]
    let _ ← metrics.used.record used.toFloat labels
    let _ ← metrics.idle.record idle.toFloat labels
    let _ ← metrics.pending.record pending.toFloat labels
  catch _ => pure ()

/-- Measure actual acquisition without taking ownership of connection release. -/
def PoolMetrics.acquire (metrics : PoolMetrics) (pool : String) (acquire : IO α)
    (monotonicMilliseconds : IO Nat := IO.monoMsNow) : IO α := do
  let start ← startTime? monotonicMilliseconds
  try acquire finally
    if let some start := start then
      try
        let elapsed := ((← monotonicMilliseconds) - start).toFloat / 1000
        let _ ← metrics.wait.record elapsed #[("pool", pool)]
      catch _ => pure ()

end OpenTelemetry.Instrumentation
