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
The client rejects unknown settings and protocol overrides. The client generates a query ID by default. Supply a distinct ID per attempt when tracing requests.

## Projections and commands

A scalar expects a single column. A derived decoder matches names, including aliases, and checks the
exact number of columns. Select the fields you need and use `read.withNaming(FieldNaming.snakeCase)`
for snake_case labels. See [Row codecs](codecs.md).

For a statement without a result set, use `client.execute(sql"CREATE TABLE ...", options)`.
It returns `F[CommandResult]` with the query ID. Use [Inserts](inserts.md) for typed row data.
