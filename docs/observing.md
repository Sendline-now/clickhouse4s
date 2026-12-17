# Observing operations

[← back to the README](../README.md) · [all guides](README.md)

Attach an `Observer` to any backend before creating the client. The same observer can see concurrent
sessions. Keep callbacks short and thread-safe. With no observer the client skips instrumentation.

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

## logging4s and metrics4s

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
