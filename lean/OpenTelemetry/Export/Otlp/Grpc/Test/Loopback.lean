import OpenTelemetry.Export.Otlp.Grpc.Logs
import OpenTelemetry.Export.Otlp.Grpc.Signals
import OpenTelemetry.Export.Otlp.Grpc.Test.RetryDetails
import OpenTelemetry.SDK.Metrics
import Grpc
import Std.Async.System

/-!
# OTLP logs, traces and metrics TLS loopback

This integration test exercises the generated OTLP method over a real TLS
managed channel.  Credential evidence is reduced to one boolean at the server
boundary; neither credentials nor collector-controlled descriptions are
retained in test observations.
-/

namespace OpenTelemetry.Export.Otlp.Grpc.Test.Loopback

open OpenTelemetry
open OpenTelemetry.Logs
open OpenTelemetry.Export.Otlp.Grpc.Logs
open _root_.opentelemetry.proto.collector.trace.v1 (TraceService)
open _root_.opentelemetry.proto.collector.metrics.v1 (MetricsService)

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def rpcDeadline (seconds : Nat) : IO _root_.Grpc.RpcDeadline :=
  match _root_.Grpc.RpcDeadline.ofSeconds? seconds with
  | some deadline => pure deadline
  | none => fail "test RPC deadline was outside the refined domain"

private def configuration (port : UInt16) :
    IO _root_.Grpc.ManagedChannel.Config := do
  let endpoint ← match
      _root_.Grpc.Endpoint.parse s!"https://localhost:{port.toNat}" with
    | .ok endpoint => pure endpoint
    | .error error => fail s!"bound loopback endpoint failed: {repr error}"
  let some credential :=
      _root_.Grpc.CredentialEntry.bearer? "otel-loopback-api-key"
    | fail "static loopback bearer credential was rejected"
  pure {
    endpoint
    credentials := _root_.Grpc.CallCredentials.ofEntries #[credential]
    deadline := ← rpcDeadline 10
  }

private def awaitSignal (promise : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait promise.result?
    | fail "test synchronization promise was dropped"

private def encodeResponse
    (response : OpenTelemetry.Export.Otlp.Logs.ProtoResponse) : IO ByteArray :=
  match
      _root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceResponse.encode
        response with
  | .ok bytes => pure bytes
  | .error _ => fail "test OTLP response encoding failed"

private def fixtureResource : OpenTelemetry.Resource := {
  attributes := #[
    Attribute.string "service.name" "otel-lean-loopback",
    Attribute.string "service.version" "0.1.0"
  ]
}

private def fixtureEvent : Event := {
  timeUnixNano := 1
  observedTimeUnixNano := 2
  severityNumber := .info
  severityText := "INFO"
  scope := {
    name := "OpenTelemetry.Export.Otlp.Grpc.Test.Loopback"
    version := "0.1.0"
  }
  body := some (.string "authenticated TLS loopback")
  attributes := #[Attribute.bool "loopback" true]
}

private def requestBytes : IO ByteArray :=
  match OpenTelemetry.Export.Otlp.Logs.encodeBatch {
      resource := fixtureResource
      records := #[fixtureEvent]
    } with
  | .ok bytes => pure bytes
  | .error error => fail s!"test OTLP request failed: {repr error}"

private def validateRequest (bytes : ByteArray) : IO Unit := do
  let request ← match
      _root_.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest.decode
        bytes with
    | .ok request => pure request
    | .error _ => fail "captured OTLP request did not decode"
  let some resourceLogs := request.resource_logs[0]?
    | fail "captured OTLP request omitted resource logs"
  let some scopeLogs := resourceLogs.scope_logs[0]?
    | fail "captured OTLP request omitted scope logs"
  let some scope := scopeLogs.scope
    | fail "captured OTLP request omitted instrumentation scope"
  expectEq scope.name fixtureEvent.scope.name
    "captured OTLP instrumentation scope"
  let some record := scopeLogs.log_records[0]?
    | fail "captured OTLP request omitted log record"
  expectEq record.time_unix_nano fixtureEvent.timeUnixNano
    "captured OTLP event timestamp"
  expectEq record.observed_time_unix_nano fixtureEvent.observedTimeUnixNano
    "captured OTLP observed timestamp"
  expectEq record.severity_number.toInt32 9
    "captured OTLP severity"
  let some body := record.body
    | fail "captured OTLP record omitted body"
  match body.value with
  | some (.string_value value) =>
      expectEq value "authenticated TLS loopback" "captured OTLP body"
  | _ => fail "captured OTLP record body used the wrong AnyValue case"

private structure HeaderEvidence where
  methodPath : String
  credentialExact : Bool
  timeout : Option String
deriving BEq, Repr

private def closeChannel
    (channel : _root_.Grpc.ManagedChannel
      _root_.Grpc.Client.Connection) : IO Unit := do
  match ← _root_.Grpc.ManagedChannel.close channel with
  | .ok () => pure ()
  | .error error => fail s!"dedicated OTLP channel close failed: {error}"
  expect ((← channel.phase) == .closed)
    "dedicated OTLP channel did not publish closed after close"

private def clientWork
    (port : UInt16)
    (expectedRequest : ByteArray)
    (headers : IO.Ref (Array HeaderEvidence))
    (requests : IO.Ref (Array ByteArray))
    (cancelEntered cancelRelease cancelExited : IO.Promise (Option Unit)) :
    IO Unit := do
  let channel ← _root_.Grpc.ManagedChannel.create (← configuration port)
  try
    let client := Client.ofManagedChannel channel
    let first ← client.exportLogs (← rpcDeadline 5) none expectedRequest
    match first with
    | .ok result =>
        expectEq result {
          partialSuccessPresent := true
          rejectedLogRecords := 2
          errorMessagePresent := true
        } "TLS partial-success response"
        expectEq (outcomeOfExportResult result) (.partialSuccess 2)
          "TLS partial-success settlement"
    | .error _ => fail "TLS partial-success call failed"

    match ← client.exportLogs (← rpcDeadline 6) none expectedRequest with
    | .error error@(.rpc status _) =>
        expect (status.code == .resourceExhausted)
          "TLS status code changed"
        expect (status.message == some "server-private-status-description")
          "TLS exact status was not propagated at the gRPC boundary"
        expectEq (Error.statusCode? error) (some .resourceExhausted)
          "TLS status projection"
        expectEq (Error.toOutcome error) (.status .resourceExhausted)
          "TLS supervisor outcome"
        expect (!(toString (repr error)).contains
            "server-private-status-description")
          "bounded exporter error rendered peer-controlled text"
    | _ => fail "TLS status failure was not propagated"

    let cancellation ← _root_.Grpc.Cancellation.create
    let callTask ← IO.asTask
      (client.exportLogs (← rpcDeadline 8) (some cancellation) expectedRequest)
      Task.Priority.dedicated
    awaitSignal cancelEntered
    expect (!(← IO.hasFinished callTask))
      "cancellable OTLP call completed before owner cancellation"
    cancellation.cancel
    let cancelledResult ← try
        IO.wait callTask
      finally
        cancelRelease.resolve (some ())
    awaitSignal cancelExited
    match cancelledResult with
    | .ok (.error .ownerCancelled) => pure ()
    | _ => fail "TLS cancellation did not return ownerCancelled"

    expect ((← requests.get) ==
      #[expectedRequest, expectedRequest, expectedRequest])
      "TLS transport changed immutable request bytes"
    let observedHeaders ← headers.get
    expect (observedHeaders.size == 3) "TLS OTLP call count changed"
    for (header, maximumMilliseconds) in
        observedHeaders.zip #[5_000, 6_000, 8_000] do
      expect (header.methodPath ==
          "/opentelemetry.proto.collector.logs.v1.LogsService/Export" &&
          header.methodPath == OpenTelemetry.Export.Otlp.Logs.exportMethod.path &&
          header.credentialExact)
        "TLS method path or static credential evidence changed"
      let some timeoutText := header.timeout
        | fail "TLS OTLP call omitted grpc-timeout"
      let some timeout := _root_.Grpc.Timeout.parse? timeoutText
        | fail s!"TLS OTLP call emitted invalid timeout {timeoutText}"
      expect (timeout.toMillisecondsCeil ≤ maximumMilliseconds)
        "TLS OTLP call restarted or exceeded its absolute deadline"
  finally
    closeChannel channel

private def productionRuntimeWork
    (port : UInt16)
    (expectedRequest : ByteArray)
    (headers : IO.Ref (Array HeaderEvidence))
    (requests : IO.Ref (Array ByteArray)) : IO Unit := do
  let runtime ← match ← create fixtureResource (← configuration port) with
    | .ok runtime => pure runtime
    | .error failure => fail s!"production exporter open failed: {repr failure}"
  try
    match ← OpenTelemetry.SDK.Logs.BatchProcessor.emitApplication
        runtime fixtureEvent with
    | .accepted _ => pure ()
    | _ => fail "production exporter rejected a valid event"
    match ← OpenTelemetry.SDK.Logs.BatchProcessor.forceFlushWithTimeout
        runtime 5_000 with
    | .ok report => do
        expectEq report.cutoff 1 "production flush cutoff"
        expectEq report.cleared 1 "production flush cleared count"
        expectEq report.acknowledged 1 "production flush acknowledgement"
    | .error error => fail s!"production exporter flush failed: {repr error}"
  finally
    match ← OpenTelemetry.SDK.Logs.BatchProcessor.close runtime with
    | .ok () => pure ()
    | .error error => fail s!"production exporter close failed: {error.render}"

  expect ((← requests.get) == Array.replicate 5 expectedRequest)
    "production exporter failed to replay the same request after RetryInfo"
  let observedHeaders ← headers.get
  expectEq observedHeaders.size 5 "production exporter call count"
  for header in observedHeaders.extract 3 5 do
    expect (header.methodPath == OpenTelemetry.Export.Otlp.Logs.exportMethod.path &&
        header.credentialExact)
      "production exporter changed its method or credentials"
    let some timeoutText := header.timeout
      | fail "production exporter omitted grpc-timeout"
    let some timeout := _root_.Grpc.Timeout.parse? timeoutText
      | fail s!"production exporter emitted invalid timeout {timeoutText}"
    expect (timeout.toMillisecondsCeil ≤ 10_000)
      "production exporter exceeded its batch-wide deadline"

private def requiredEnvironment (name : String) : IO String := do
  let some value ← Std.Async.System.getEnvVar name
    | fail s!"required test environment variable {name} is absent"
  pure value

private def traceWork (client : Signals.Client) : IO Unit := do
  let provider ← SDK.Trace.Provider.create {} { nowUnixNano := pure 100 }
    client.traceExporter
  let span ← provider.tracer.start "tls-trace" {}
  span.addEvent "dedup" #[.string "tag" "old", .string "tag" "new"]
  span.finish
  let result ← provider.flush
  expect (← provider.shutdown |>.map Except.isOk) "TLS trace shutdown failed"
  expect result.isOk "TLS trace export failed"
  expectEq (← provider.statistics) { accepted := 1, rejected := 1 }
    "TLS trace partial success was replayed or miscounted"

private def signalsWork (port : UInt16) : IO Unit := do
  let channel ← _root_.Grpc.ManagedChannel.create (← configuration port)
  try
    let client := Signals.Client.ofManagedChannel channel
    traceWork client

    -- Fire the export timer only after the TLS response has decoded. Hold
    -- the managed call there until its actual owner token is cancelled.
    let decoded ← _root_.Grpc.Cancellation.create
    let racing := Signals.TestSupport.afterDecode channel fun cancel => do
      decoded.cancel
      cancel.wait
    traceWork { racing with waitForDeadline := fun _ disarm =>
      (Std.Async.Selectable.one #[
        .case decoded.selector fun _ => pure true,
        .case disarm.selector fun _ => pure false
      ]).block }
    expect (← decoded.isCancelled) "TLS call missed the post-decode race"

    let metrics ← SDK.Metrics.Provider.create {} (pure 100)
    let gauge ← metrics.meter.gauge "tls_gauge"
    let _ ← gauge.record 42 #[]
    expect ((← client.exportMetrics (← metrics.collect)) == .success) "TLS metrics export failed"
  finally closeChannel channel

private def tlsFixture (name : String) : IO System.FilePath := do
  let sourceRoot ← requiredEnvironment "TEST_SRCDIR"
  pure <| System.FilePath.mk sourceRoot /
    "rules_lean_grpc+" / "Test" / "Fixtures" / "Tls" / name

private def restoreEnvironment (name : String) (value : Option String) :
    IO Unit :=
  match value with
  | some value => Std.Async.System.setEnvVar name value
  | none => Std.Async.System.unsetEnvVar name

private def traceService (calls : IO.Ref Nat) : TraceService := {
  handleExport := fun request => do
    calls.modify (· + 1)
    let some resource := request.resource_spans[0]? | fail "missing trace resource"
    let some scope := resource.scope_spans[0]? | fail "missing trace scope"
    let some span := scope.spans[0]? | fail "missing trace span"
    expect (span.name == "tls-trace") "TLS trace payload changed"
    let some event := span.events[0]? | fail "missing trace event"
    expectEq event.attributes.size 1 "duplicate event keys on the wire"
    let some entry := event.attributes[0]? | fail "missing trace event attribute"
    let some (.string_value value) := entry.value.bind (·.value)
      | fail "wrong event attribute type"
    expectEq (entry.key, value) ("tag", "new") "event key replacement"
    pure { partial_success := some { rejected_spans := 1 } }
}

private def metricsService (calls : IO.Ref Nat) : MetricsService := {
  handleExport := fun request => do
    calls.modify (· + 1)
    let some resource := request.resource_metrics[0]? | fail "missing metric resource"
    let some scope := resource.scope_metrics[0]? | fail "missing metric scope"
    let some metric := scope.metrics[0]? | fail "missing metric"
    expect (metric.name == "tls_gauge") "TLS metric payload changed"
    let some (.gauge gauge) := metric.data | fail "wrong TLS metric kind"
    let some point := gauge.data_points[0]? | fail "missing gauge sample"
    let some (.as_double value) := point.value | fail "wrong gauge sample type"
    expectEq value 42 "TLS gauge value"
    pure {}
}

private def testTlsLoopback : IO Unit := do
  let certDer ← IO.FS.readBinFile (← tlsFixture "server_cert.der")
  let signingKey ← IO.FS.readBinFile (← tlsFixture "server_key.raw")
  let certPemPath ← tlsFixture "server_cert.pem"
  let expectedRequest ← requestBytes
  validateRequest expectedRequest
  let partialBytes ← encodeResponse {
    partial_success := some {
      rejected_log_records := 2
      error_message := "server-private-partial-description"
    }
  }
  let acceptedBytes ← encodeResponse {}
  let retryBytes ← retryDetails
  let headers ← IO.mkRef (#[] : Array HeaderEvidence)
  let requests ← IO.mkRef (#[] : Array ByteArray)
  let invocationCount ← IO.mkRef 0
  let traceCalls ← IO.mkRef 0
  let metricCalls ← IO.mkRef 0
  let cancelEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let cancelRelease : IO.Promise (Option Unit) ← IO.Promise.new
  let cancelExited : IO.Promise (Option Unit) ← IO.Promise.new
  let registry :=
    _root_.Grpc.Registry.empty
    |>.registerUnary OpenTelemetry.Export.Otlp.Logs.exportMethod
      (fun request => do
        requests.modify (·.push request.data)
        let invocation ← invocationCount.get
        invocationCount.set (invocation + 1)
        match invocation with
        | 0 => pure { data := partialBytes }
        | 1 => pure {
            status := _root_.Grpc.Status.resourceExhausted
              "server-private-status-description"
          }
        | 2 => do
            cancelEntered.resolve (some ())
            awaitSignal cancelRelease
            cancelExited.resolve (some ())
            pure { data := acceptedBytes }
        | 3 => pure {
            status := _root_.Grpc.Status.resourceExhausted "throttled"
            trailers := _root_.Grpc.Metadata.insertBinary _root_.Http2.Headers.empty
              "grpc-status-details-bin" retryBytes
          }
        | 4 => pure { data := acceptedBytes }
        | _ => pure {
            status := _root_.Grpc.Status.internal "unexpected OTLP invocation"
          })
    |> (TraceService.register · (traceService traceCalls))
    |> (MetricsService.register · (metricsService metricCalls))
    |>.withRequestHeaderAuthorizer fun entry metadata => do
      let credentialExact :=
        metadata.getAll "authorization" ==
          #["Bearer otel-loopback-api-key"]
      headers.modify (·.push {
        methodPath := entry.name.path
        credentialExact
        timeout := metadata.get? "grpc-timeout"
      })
      if entry.name != OpenTelemetry.Export.Otlp.Logs.exportMethod &&
          entry.name != TraceService.ExportMethod &&
          entry.name != MetricsService.ExportMethod then
        throw (_root_.Grpc.Status.internal
          "OTLP authorizer received wrong method")
      if !credentialExact then
        throw (_root_.Grpc.Status.error .unauthenticated
          "OTLP loopback credential mismatch")
      pure (.accept entry.handler)

  let previousSslCertFile ← Std.Async.System.getEnvVar "SSL_CERT_FILE"
  Std.Async.System.setEnvVar "SSL_CERT_FILE" certPemPath.toString
  try
    let server ← _root_.Grpc.Server.serveTls registry
      { certificateChain := #[certDer], signingKey }
      { address := _root_.Grpc.Server.loopback 0 }
    try
      let port ← match server.localAddress with
        | .v4 address => do
            expect (address.addr == Std.Net.IPv4Addr.ofParts 127 0 0 1)
              "OTLP TLS server did not bind IPv4 loopback"
            expect (address.port != 0)
              "OTLP TLS server retained ephemeral port zero"
            pure address.port
        | .v6 _ => fail "OTLP TLS server unexpectedly bound IPv6"
      let clientTask ← IO.asTask
        (do
          clientWork port expectedRequest headers requests
            cancelEntered cancelRelease cancelExited
          productionRuntimeWork port expectedRequest headers requests
          signalsWork port)
        Task.Priority.dedicated
      match ← IO.wait clientTask with
      | .ok () => pure ()
      | .error error => throw error
      expectEq (← invocationCount.get) 5 "TLS log service invocations"
      expectEq (← traceCalls.get) 2 "TLS trace service invocations"
      expectEq (← metricCalls.get) 1 "TLS metric service invocations"
    finally
      _root_.Grpc.Server.shutdown server
      _root_.Grpc.Server.wait server
      expect (← _root_.Grpc.Server.isShutdown server)
        "OTLP TLS server did not join shutdown"
  finally
    restoreEnvironment "SSL_CERT_FILE" previousSslCertFile

def run : IO Unit := do
  testTlsLoopback
  IO.println "OpenTelemetry OTLP/gRPC TLS loopback test passed"

end OpenTelemetry.Export.Otlp.Grpc.Test.Loopback

def main : IO Unit :=
  OpenTelemetry.Export.Otlp.Grpc.Test.Loopback.run
