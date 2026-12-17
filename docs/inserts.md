# Inserts

[← back to the README](../README.md) · [all guides](README.md)

For repeated writes to the same table, [prepare once](#prepare-once). By default, each nonempty `values` call
runs `DESCRIBE TABLE`. A prepared writer reuses that schema until you replace it.

Given `analytics.page_views(path String, visitor UInt64)` and a client in scope, submit a vector with
one insert.

```scala
import clickhouse4s.*
import clickhouse4s.codec.{RowEncoder, UInt64}

final case class View(path: String, visitor: UInt64) derives RowEncoder

val views = Table[View]("analytics", "page_views")
val rows  = Vector(View("/docs", UInt64(42)), View("/", UInt64(43)))
val write = client.insertInto(views).values(rows)
```

Running `write` yields an `InsertResult`. `submittedRows` counts the rows supplied by the caller.
An empty vector returns zero and `queryId = None` without contacting the server. Split large inputs
into bounded batches. The writer buffers the encoded batch before dispatch.

## Stream rows

With Cats Effect, pass an fs2 stream. Other runtimes accept their own [stream types](runtimes.md).

```scala
val source = fs2.Stream.emits(rows).covary[cats.effect.IO]
val upload = client.insertInto(views).stream(source, BatchSize(maxRows = 8192, maxBytes = 8 * 1024 * 1024))
```

These are the defaults. The writer prepares once on the first batch. Empty streams skip the schema
lookup. Each batch waits for acknowledgement before the next one starts. Input order is preserved.
The byte limit includes the binary header and, for HTTP, the SQL prefix. Native checks both raw and
framed payloads. When encoding exceeds the limit the writer splits the unsent batch in half. A single
oversized row fails locally. The row limit bounds buffered input references. The byte limit applies
during encoding, so also bound the size of individual objects and upstream chunks.

`IngestSummary` reports `submittedRows`, `submittedBatches` and the last receipt. On failure,
`IngestFailure.acknowledged` contains the successful prefix. Check `outcome` and `underlying` before
resuming. Cancellation or source failure discards the unsent tail. A partial batch waits for normal
completion. Use upstream timed grouping with `writer.values` for low-volume continuous input.

A supplied query ID seeds a distinct ID per offset and batch size. A token gains an `:offset:count`
suffix within the 1,024 character limit. Keep input and batching settings stable when reconciling a
write. Use a separate client or allow another pool slot when the source itself streams a query.

## Check the schema

The writer reads `DESCRIBE TABLE`, checks the selected columns and sends them in model order.
Use `withNaming(FieldNaming.snakeCase)` on the table for snake_case columns.

* Omit `DEFAULT` and `EPHEMERAL` columns when you want the server to supply them.
* Leave `MATERIALIZED` and `ALIAS` columns out of the model.
* For an ordinary column that you deliberately leave out, use `views.allowOmitted("source")`.
  The name must exist in the table and be absent from the model. Nullable columns follow the same rule.

## Prepare once

In a Cats Effect client scope, submit two batches with one schema lookup.

```scala
val both = for
  writer <- client.insertInto(views).prepare
  first  <- writer.values(rows.take(1))
  second <- writer.values(rows.drop(1))
yield first.submittedRows + second.submittedRows
```

Keep the writer inside its client scope. Prepare again after DDL. Native checks the live insert sample
before sending each batch. HTTP sends column names and types with the payload.

Native can cache `DESCRIBE` for direct writes. Set `schemaCache = Some(SchemaCache(capacity = 256, ttl = 1.minute))`
in `NativeSettings` and reuse the same `Table` instance. The cache belongs to one pool and defaults
to off. A sample mismatch fails with `NotSent` and evicts the entry. A sample covers the selected
columns only. After DDL, prepare again to recheck omitted columns.

## Buffer events

Use one long-lived writer for many producers. The Cats Effect example closes it before the client.

```scala
import cats.effect.{IO, Resource}
import scala.concurrent.duration.*

val config = BufferConfig(
  capacity = 10000,
  batch = BatchSize(maxRows = 500, maxBytes = 8 * 1024 * 1024),
  flushInterval = 5.seconds,
  retryDelays = Vector(1.second, 5.seconds, 15.seconds, 30.seconds, 60.seconds),
  retryUnknown = false,
  shutdownTimeout = 10.seconds
)

val writer = Resource.make(client.insertInto(views).buffered(config))(_.close.void)
val accepted: IO[Boolean] = writer.use(_.offer(View("/docs", UInt64(42))))
```

An offer returns `true` when queued. It never waits for space. A full or closed queue rejects the new
row with `false`. One worker per buffer sends batches by size or age, splitting oversized unsent
batches. Memory includes queued row references, one active batch and encoding buffers. Keep rows
immutable. A process crash loses pending rows.

`stats` and the idempotent `close` return `BufferStats`. Client shutdown also drains open buffers.
When the deadline expires, queued rows fail locally and the worker is interrupted. An outstanding
attempt can still commit.

| Counter | Rows |
| --- | --- |
| `acknowledged` | Server confirmed the batch |
| `dropped` | Offer rejected, queue full or closed |
| `failed` | Accepted but unsent or rejected by the server |
| `unknown` | Delivery uncertain, reconcile before resubmitting |
| `pending` | Queued or active |

`retries` counts attempts after the initial send. `lastLoss` and `BufferConfig(onLoss = ...)` expose
the reason, outcome, row count and optional token. Keep the callback fast and thread-safe. It runs
on the offering, worker or closing thread. Avoid logging the token or raw cause.

The worker generates a fresh query ID per attempt and one stable deduplication token per batch.
Leave both unset in `InsertOptions`. It retries transient server failures and pre-dispatch transport
failures. Enable `retryUnknown` only after checking deduplication. On ordinary `MergeTree` set
`non_replicated_deduplication_window` above zero and size the window to cover your retries.
A dependent view may already have received rows even on a server error.

## Set options per batch

```scala
import java.util.UUID

def options(id: UUID, batchKey: String): InsertOptions =
  InsertOptions(
    query = QueryOptions(queryId = Some(id)),
    deduplicationToken = Some(batchKey),
    mode = InsertMode.Synchronous
  )

val attempt = client.insertInto(views).withOptions(options(UUID.randomUUID(), "views-42")).values(rows)
```

Use `writer.withOptions(...)` on a prepared writer. Generate a fresh query ID per attempt and keep
one stable token per logical batch. Reusing a token for different rows can suppress a new write.
Tokens must be nonempty, at most 1,024 characters and free of control characters.

The default is synchronous. `InsertMode.AsyncWait` sets `async_insert` and waits for the flush.
Check the table's [deduplication settings and window](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries)
before relying on a token. A query ID is useful for tracing.

## When a write fails

Direct, prepared and streaming inserts make one attempt per batch. Check [the write outcome](errors.md#write-outcomes) before retrying.
A prepared writer does not group batches into a transaction. An earlier successful call can remain
visible when a later call fails.
