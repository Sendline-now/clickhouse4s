# Observing operations

[← back to the README](../README.md) · [all guides](README.md)

Attach an `Observer` to any backend before creating the client. The same observer can see concurrent
sessions. Keep callbacks short and thread-safe. The client emits events only when an observer is attached.

```scala
import java.util.concurrent.atomic.LongAdder

import clickhouse4s.*

val inserted = new LongAdder()
val observed = backend.observed { event =>
  if event.operation == Operation.Insert && event.completion == Completion.Success
  then inserted.add(event.rows)
}
```

Pass `observed` to your runtime's `fromBackend`. Each operation reports its kind, completion,
elapsed nanoseconds, rows and optional query ID. `Stopped` includes an early read such as `first`.
For chunks, rows count what the cursor delivered to the runtime. Streaming writes report preparation
and individual insert attempts. Local size splits can produce `WriteFailed(NotSent)`. Count successful
inserts for acknowledged totals.

`errorCode` carries the numeric ClickHouse error, including errors wrapped in `InsertFailure`.
`stats` includes `poolWaitNanos`, `inUse` and `capacity` at acquisition. On a cluster, wait time
includes probes. `readRows`, `readBytes`, `writtenRows` and `writtenBytes` come from Native progress
packets or the HTTP `X-ClickHouse-Summary` header. These are server counters. A streaming HTTP
response may have only a partial summary. Unavailable counters default to zero. A small Native insert can finish without a write progress packet. Use `event.rows` on successful inserts to count acknowledgements.

## OpenTelemetry

The optional `clickhouse4s-opentelemetry` module exports a span context to Native ClientInfo or
HTTP `traceparent` and `tracestate`. Capture it in the active request scope before crossing a
thread boundary. The application owns span creation and completion.

```scala
import clickhouse4s.integrations.opentelemetry.OpenTelemetry

val options = QueryOptions(trace = OpenTelemetry.capture())
```

Use `OpenTelemetry.fromSpan(span.getSpanContext)` with an explicit parent.

## logging4s and metrics4s

The optional `clickhouse4s-logging4s` and `clickhouse4s-metrics4s` modules wrap existing loggers and
registered instruments. Supply a counter in `Long` and two histograms in `FiniteDuration` with
the same label type. In this example the label is the operation name.

```scala
import clickhouse4s.integrations.logging4s.LoggingObserver
import clickhouse4s.integrations.metrics4s.MetricsObserver

val logged = backend.observed(LoggingObserver(log)(dispatcher.unsafeRunAndForget(_)))
val traced = logged.observed(MetricsObserver(requests, duration, poolWait)(_.operation.toString))
```

`LoggingObserver` logs failures at Warn and other events at Debug. `MetricsObserver` uses synchronous
instrument updates. To combine application-specific effects, implement the callback directly.

In a Cats Effect application with a `Dispatcher[IO]`, a logging4s `Logging[IO]` named `log` and
a metrics4s counter registered as `Counter("clickhouse_failures", "Failed database operations")`,
the callback can hand off work to the application.

```scala
import logging4s.core.syntax.all.*

val monitored = backend.observed { event =>
  event.completion match
    case Completion.Failed | Completion.WriteFailed(_) =>
      dispatcher.unsafeRunAndForget(
        failures.inc().flatMap(_ => log.warn("ClickHouse operation failed", event.operation.toString.asLogValue("operation")))
      )
    case _ => ()
}
```

Keep the dispatcher alive for the client lifetime. Use bounded operation and completion values as
metric labels. Keep IDs for tracing. Events omit SQL, parameters, credentials, tokens and server
messages. Nonfatal callback failures cannot change a receipt.
