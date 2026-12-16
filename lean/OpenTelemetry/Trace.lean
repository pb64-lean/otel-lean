import OpenTelemetry.Context

namespace OpenTelemetry.Trace

inductive SpanKind where
  | internal | server | client | producer | consumer
deriving BEq, Repr

inductive Status where
  | unset | ok | error (description : String)
deriving BEq, Repr

structure Event where
  name : String
  timeUnixNano : UInt64
  attributes : Array Attribute := #[]
  droppedAttributes : UInt32 := 0
deriving BEq

structure Link where
  context : SpanContext
  attributes : Array Attribute := #[]
  droppedAttributes : UInt32 := 0
deriving BEq

structure SpanData where
  context : SpanContext
  parentSpanId : ByteArray := .empty
  parentRemote : Bool := false
  name : String
  kind : SpanKind := .internal
  scope : Logs.InstrumentationScope := {}
  startTimeUnixNano : UInt64
  endTimeUnixNano : UInt64
  attributes : Array Attribute := #[]
  events : Array Event := #[]
  links : Array Link := #[]
  status : Status := .unset
  droppedAttributes : UInt32 := 0
  droppedEvents : UInt32 := 0
  droppedLinks : UInt32 := 0
deriving BEq

structure StartOptions where
  parent : Context := {}
  kind : SpanKind := .internal
  attributes : Array Attribute := #[]
  links : Array Link := #[]

/-- End is idempotent; the handle carries context even for non-recording spans. -/
structure Span where
  context : Context
  /-- Read the current recording state. Finished spans never record. -/
  isRecording : IO Bool
  setAttribute : Attribute → IO Unit
  addEvent : String → Array Attribute → IO Unit
  setStatus : Status → IO Unit
  finish : IO Unit

structure Tracer where
  start : String → StartOptions → IO Span

/-- Scope the lifetime explicitly. Exception messages are not recorded by default. -/
def Tracer.inSpan (tracer : Tracer) (name : String) (options : StartOptions)
    (action : Context → IO α) : IO α := do
  let span? ← try pure (some (← tracer.start name options)) catch _ => pure none
  let some span := span? | action options.parent
  try
    let result ← action span.context
    try span.setStatus .ok catch _ => pure ()
    return result
  catch error =>
    try span.setStatus (.error "operation failed") catch _ => pure ()
    throw error
  finally
    try span.finish catch _ => pure ()

end OpenTelemetry.Trace
