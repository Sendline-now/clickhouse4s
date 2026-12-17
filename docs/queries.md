# Queries

[← back to the README](../README.md) · [all guides](README.md)

Use `query[A]` to describe the rows you expect. In a Cats Effect client scope, this reads up to ten
unsigned integers without collecting the rest.

```scala
import clickhouse4s.sql.*
import clickhouse4s.codec.UInt64
import clickhouse4s.runtime.cats.CatsInstances.given

val read = client.query[UInt64](sql"SELECT number FROM numbers(1000) ORDER BY number")
val ten  = read.streamAtMost(10).compile.toList
```

The builder is reusable. Running a second terminal operation executes a fresh query.

## Running a query

| Call | Result | Behavior |
| --- | --- | --- |
| `one` | `F[A]` | Require exactly one row |
| `option` | `F[Option[A]]` | Accept zero or one row |
| `first` | `F[Option[A]]` | Return the first row if present and stop |
| `all` | `F[List[A]]` | Collect the result in memory |
| `collectAtMost(n)` | `F[List[A]]` | Fail on row `n + 1` |
| `withTotals(limit)` | `F[QueryResult[A]]` | Collect bounded rows and the optional totals row on Native |
| `fold(initial)(step)` | `F[B]` | Update an accumulator for every row |
| `stream` | `S[A]` | Pull rows with the selected runtime |
| `streamAtMost(n)` | `S[A]` | Stop at the limit without asking for the next row |

An unexpected row count raises `CardinalityError`. Prefer `LIMIT` in SQL when the server can avoid work.
A stream can emit rows and later fail. Only full consumption verifies the end of the response. Stopping
early releases the lease and may require a new TCP connection on the next query.

## Options

```scala
import java.util.UUID

import scala.concurrent.duration.*

import clickhouse4s.QueryOptions

val options = QueryOptions(
  queryId = Some(UUID.randomUUID()),
  timeout = Some(3.minutes),
  idleTimeout = Some(20.seconds),
  maxExecutionTime = Some(2.minutes),
  maxThreads = Some(4),
  maxBlockSize = Some(8192)
)

val total = read.withOptions(options).fold(BigInt(0))((sum, n) => sum + n.toBigInt)
```

`timeout` and `idleTimeout` override the client budgets. The overall deadline includes time spent consuming the stream. The other three limits are ClickHouse settings.
`maxBlockSize` is a server hint. Keep [client limits](connecting.md#block-limits) in place.
Use `QueryOptions(settings = Map("max_memory_usage" -> "100000000"))` to supply extra server options.
The [allowlist](../core/src/main/scala/clickhouse4s/Options.scala) includes `log_comment` and `final`.
For HTTP reads, see [server cancellation](http.md#cancelling-a-read).
For a setting outside the allowlist, use `unsafeSettings = Map("join_algorithm" -> "hash")`.
Keep keys and values under application control. The client reserves protocol and authentication
keys, format settings and typed options. ClickHouse validates other names and values.

Set `defaults` on `NativeSettings` or `HttpSettings` to reuse options across operations.

```scala
val defaults = QueryOptions(
  maxExecutionTime = Some(30.seconds),
  maxThreads = Some(4),
  settings = Map("log_comment" -> "reporting")
)
```

Explicit per-operation options override defaults, including individual map entries. Query IDs and
trace contexts belong to individual requests. The client generates a fresh ID by default.

## Totals

On Native TCP, collect the main result and its optional totals row separately.

```scala
import clickhouse4s.codec.{RowDecoder, UInt64}

final case class Grouped(k: Int, n: UInt64) derives RowDecoder
val report = client.query[Grouped](
  sql"SELECT toInt32(number % 2) AS k, count() AS n FROM numbers(6) GROUP BY k WITH TOTALS"
).withTotals(limit = 10)
```

`QueryResult.rows` holds the two groups. `totals` contains `Grouped(0, UInt64(6))`. The limit
applies to the main rows. HTTP RowBinary omits totals, so `withTotals` rejects HTTP before sending.
Ordinary reads reject `WITH TOTALS` to avoid silently losing the extra result.

## Projections and commands

A scalar expects a single column. A derived decoder matches names, including aliases, and checks the
exact number of columns. Select the fields you need and use `read.withNaming(FieldNaming.snakeCase)`
for snake_case labels. See [Row codecs](codecs.md).

Use `client.execute(sql"CREATE TABLE ...", options)` when you only need the query ID.
It returns `F[CommandResult]` after consuming the response. Commands such as `CHECK TABLE`,
`KILL QUERY ... SYNC` and distributed DDL can return status rows. `execute` discards those rows
and propagates server exceptions. Use `query` when the status of individual hosts or checks matters.
Use [Inserts](inserts.md) for typed row data.
