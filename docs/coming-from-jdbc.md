# Coming from JDBC and Doobie

[← back to the README](../README.md) · [all guides](README.md)

Your tables, your SQL and most of your case classes stay. What changes is how a row is checked, how a batch is sent and
what happens when a query is canceled. The part that needs care is timestamps: a model that uses `LocalDateTime` or
`java.sql.Timestamp` depends on the time zone of the JVM. Read [The stored data](#the-stored-data) before you move such
a table.

Both libraries can run in one service and move query by query. They do not share connections: the JDBC driver talks HTTP
on port 8123, and Native TCP uses port 9000, or 9440 with TLS.

```scala
(transactor, ClickHouseClientResource.fromBackend[IO](Native(settings))).tupled.use { (xa, client) =>
  program(xa, client)
}
```

This page was checked against `com.clickhouse:clickhouse-jdbc` 0.11.3 and `org.typelevel::doobie-hikari` 1.0.0-RC14, on
ClickHouse 26.3. Older Doobie releases have the group `org.tpolecat` and the package `doobie`.

* [Side by side](#side-by-side)
* [Before you start](#before-you-start)
* [One query at a time](#one-query-at-a-time)
* [The stored data](#the-stored-data)
* [The calls](#the-calls)
* [What behaves differently](#what-behaves-differently)
* [Tests](#tests)

## Side by side

The same small program over a table of page visits, in both libraries.

### The model

<table>
<tr><th width="50%">Doobie</th><th width="50%">clickhouse4s</th></tr>
<tr><td valign="top">

```scala doobie
final case class Visit(
    at: Instant,
    site: String,
    visitor: UUID,
    duration: Long,
    referrer: Option[String],
)

given Meta[UUID] =
  Meta.Advanced.other[UUID]("UUID")
```

</td><td valign="top">

```scala clickhouse4s
final case class Visit(
    at: Instant,
    site: String,
    visitor: UUID,
    duration: UInt32,
    referrer: Option[String],
) derives RowCodec

val visits = Table[Visit]("visits")
```

</td></tr>
</table>

`UInt32` is a type of its own here, because the codec checks the exact column type.

### Connecting

<table>
<tr><th width="50%">Doobie</th><th width="50%">clickhouse4s</th></tr>
<tr><td valign="top">

```scala doobie
val config = HikariConfig()
config.setJdbcUrl(url)
config.setUsername("default")
config.setPassword(password)

HikariTransactor
  .fromHikariConfig[IO](config)
  .map(Transactor.strategy.set(_, Strategy.void))
  .use(program)
```

</td><td valign="top">

```scala clickhouse4s
val settings = NativeSettings(
  host = host,
  port = port,
  user = "default",
  password = Secret(password),
  tls = false,
)

ClickHouseClientResource
  .fromBackend[IO](Native(settings))
  .use(program)
```

</td></tr>
</table>

The driver refuses `setAutoCommit(false)`, so a Doobie program needs `Strategy.void`. If only the HTTP port is
reachable, take an [HTTP backend](http.md) of `clickhouse4s`. It needs ClickHouse 25.12 or newer.

### Insert and find

<table>
<tr><th width="50%">Doobie</th><th width="50%">clickhouse4s</th></tr>
<tr><td valign="top">

```scala doobie
Update[Visit](
  """INSERT INTO visits
       (at, site, visitor, duration, referrer)
     VALUES (?, ?, ?, ?, ?)"""
).updateMany(rows).transact(xa)

sql"""
  SELECT at, site, visitor, duration, referrer
  FROM visits
  WHERE site = $site AND at >= $since
  ORDER BY at DESC
  LIMIT 10
""".query[Visit].to[List].transact(xa)
```

</td><td valign="top">

```scala clickhouse4s
client.insertInto(visits).values(rows)

client.query[Visit](sql"""
  SELECT at, site, visitor, duration, referrer
  FROM visits
  WHERE site = $site AND at >= $since
  ORDER BY at DESC
  LIMIT 10
""").all
```

</td></tr>
</table>

### Plain JDBC

<table>
<tr><th width="50%">JDBC</th><th width="50%">clickhouse4s</th></tr>
<tr><td valign="top">

```scala jdbc
Using.resource(
  connection.prepareStatement(
    "SELECT DISTINCT site FROM visits WHERE at >= ?"
  )
) { statement =>
  statement.setObject(1, since)
  Using.resource(statement.executeQuery()) { rows =>
    Iterator
      .continually(rows)
      .takeWhile(_.next())
      .map(_.getString("site"))
      .toList
  }
}
```

</td><td valign="top">

```scala clickhouse4s
client
  .query[String](sql"""
    SELECT DISTINCT site FROM visits
    WHERE at >= $since
  """)
  .all
```

</td></tr>
</table>

[`ComingFromJdbcSpec`](../benchmarks/client/src/test/scala/clickhouse4s/benchmarks/ComingFromJdbcSpec.scala) compiles
these programs, with their imports, and checks that this page shows the same code.
[`ComingFromJdbcItSpec`](../benchmarks/client/src/test/scala/clickhouse4s/benchmarks/ComingFromJdbcItSpec.scala) runs
them, and the differences described below, against one server.

## Before you start

Stay with JDBC, or with Doobie on top of it, if one of these is a requirement:

* **Scala 2, or Scala 3 before 3.9.** Doobie is published for 2.12, 2.13 and 3.
* **Tools that speak JDBC**: a migration tool or a BI tool.
* **One data layer for several databases.** Doobie runs the same kind of program on PostgreSQL and ClickHouse.
* **`Variant`, `Dynamic`, `BFloat16`, geo or interval columns.** `clickhouse4s` does not read them. You can convert the
  column in the query.
* **A server older than 25.12 that you can reach only over HTTP.**

## One query at a time

1. Add `clickhouse4s-native` and `clickhouse4s-cats`, or `clickhouse4s-zio`, and build one client next to the
   transactor, as above. The server now sees two pools: HikariCP holds up to 10 connections by default, `poolSize` is 8.
2. Look for queries that run longer than two minutes. The driver has no time limit by default. In `clickhouse4s` a
   request has 2 minutes in total and 30 seconds without data or progress. Raise it with `settings.copy(requestTimeout =
   10.minutes)`, or for one query with `QueryOptions(timeout = Some(10.minutes))`.
3. Move the reads. Derive a `RowDecoder` and run each query once: a wrong type or a missing column fails with a
   `CodecError` that names the column, even when the result has no rows. Most failures are a `Long` that has to be
   `UInt64`, or a nullable column without `Option`.
4. Move the inserts, one table at a time. Decide on [`async_insert`](#what-behaves-differently) first. Every column
   without a default has to be in the model, or be listed in `allowOmitted`. One `values` call takes up to 1,048,576
   rows and 64 MiB. For more, use [`stream`](inserts.md#stream-rows).
5. When the last query has moved, remove the transactor, HikariCP and the driver.

## The stored data

Rows written by one library are read by the other. The test writes the same values through both, compares what the
server stored, and reads each row with the other library:

| ClickHouse | Doobie | `clickhouse4s` |
| --- | --- | --- |
| `DateTime`, `DateTime64`, with or without a zone | `Instant`, with `javatimedrivernative` | `Instant` |
| `Date`, `Decimal(18, 4)`, `LowCardinality(String)` | `LocalDate`, `BigDecimal`, `String` | the same |
| `UUID` | `Meta.Advanced.other[UUID]("UUID")` | `UUID` |
| `Enum8` | `String` | `String`, or an `enum` with `derives ValueCodec` |
| `Nullable(Int32)` | `Option[Int]` | `Option[Int]` |
| `UInt8`, `UInt32` | `Int`, `Long` | `UInt8`, `UInt32` |
| `UInt64` | `BigDecimal`; `Long` fails above `Long.MaxValue` | `UInt64` |
| `Array(String)` | `Meta.Advanced.array[String]("String", "Array(String)")` | `Vector[String]` or `List[String]` |
| `Map(String, Int64)` | `Meta.Advanced.other[java.util.Map[String, java.lang.Long]](...)` | `Map[String, Long]` |

### Timestamps

ClickHouse stores a `DateTime` as a moment. The zone in the column type only changes how it is shown. With `Instant`
both libraries agree on the moment. Two other mappings depend on the JVM:

* **`LocalDateTime`** is written in the zone of the JVM and read in the zone of the column, or of the server if the
  column has none. With the JVM in Tokyo and the server in UTC, 19:20:30 comes back as 10:20:30. The stored moment is
  right for Tokyo.
* **`java.sql.Timestamp`**, and `implicits.legacy.instant` which goes through it, is written correctly. It is read as
  the column's wall clock in the zone of the JVM. In the same setup the moment comes back nine hours too early.

If both zones are UTC, neither shows. If they are not, find out what the old code did about it. A correction applied
after reading has to go, because `clickhouse4s` returns the stored moment.

There is no `LocalDateTime` codec. To keep the field type, name the zone the old JVM wrote in:

```scala
val zone = ZoneId.of("Asia/Tokyo")

given ValueCodec[LocalDateTime] =
  summon[ValueCodec[Instant]].imap(LocalDateTime.ofInstant(_, zone))(_.atZone(zone).toInstant)
```

### Values that do not fit

These inserts succeed over JDBC, because the server converts the literals. In `clickhouse4s` they fail with
`InsertFailure` before any row is sent:

| Value and column | JDBC stores | `clickhouse4s` |
| --- | --- | --- |
| `1.23456` in `Decimal(18, 4)` | `1.2345` | fails; round the value yourself |
| nanoseconds in `DateTime64(3)` | milliseconds | fails, unless the codec is `ValueCodec.truncateInstant(3)` |
| `None` in a column that is not `Nullable` | the default, `0` for a number | fails; the field cannot be an `Option` |

`Instant.now()` usually has microseconds, so the second row is the one you will meet. See
[Numeric and timestamp precision](codecs.md#numeric-and-timestamp-precision).

## The calls

| Doobie or JDBC | `clickhouse4s` |
| --- | --- |
| `sql"... $value"`, `?` | `sql"... $value"`, with the type taken from `Parameter[A]` |
| `Fragment.const(name)` for a table or column | `Table`, `Identifier.of(name)`, `QualifiedName.of(database, name)` |
| `Fragment.const(text)` for any SQL | `Sql.unsafeRaw(text)` |
| `Fragments.whereAndOpt(...)` | `WHERE ${Sql.and(...)}`, with conditions such as `visits.column(_.site).equalTo(name)` |
| `Fragments.in(fr"id", ids)` | `sql"id IN $ids"`, with a `Seq` |
| `query[A].unique`, `.option`, `.to[List]` | `query[A](sql).one`, `.option`, `.all` |
| `query[A].stream.transact(xa)` | `query[A](sql).stream` |
| `query[(String, Long)]` | a case class; a tuple is one `Tuple` column |
| `Meta[A].imap`, `tiemap` | `ValueCodec[A].imap`, `emap` |
| `Get` and `Put`, `Read` and `Write` | `ValueCodec` for a column, `Parameter` for a value in SQL, `RowCodec` for a row |
| `update.run` for DDL | `client.execute(sql)` |
| `Update[A](sql).updateMany(rows)`, `addBatch` and `executeBatch` | `insertInto(table).values(rows)` |
| `clickhouse_setting_max_threads=4` in the URL | `defaults = QueryOptions(maxThreads = Some(4))` |
| `Statement.setQueryTimeout(n)` | `QueryOptions(maxExecutionTime = Some(n.seconds))` |
| `jdbc_query_id_generator`, `StatementImpl.getLastQueryId` | `QueryOptions(queryId = Some(id))`; an insert returns its ID |
| `SQLException.getErrorCode` | `ServerError.code`, the same numbers |
| `LogHandler` | [an observer](observing.md) |

## What behaves differently

**Reading**

* **Columns go by name, not by position.** Doobie reads the first column into the first field. Here `count()` needs an
  alias that matches the field, the order is free, and an extra column is an error.
* **Numbers are not converted.** The driver reads `UInt64` as `Long` while it fits, and `1.5` as the `Int` 1. Here
  `query[Long]` accepts only `Int64`. To read a `count()` as `Long`, put `given ValueCodec[Long] =
  ValueCodec.uint64AsLong` next to the query.
* **Print a `UInt64` with `decimalString`.** `toString` shows large values as negative numbers.
* **Some SQL text is rejected**: a trailing semicolon, `SET`, `USE`, and a map literal in braces. Write `map('a', 1)`.
  See [Guardrails](sql.md#guardrails).

**Inserting**

* **`async_insert` is turned off.** The driver leaves the choice to the server, and ClickHouse 26.3 has it on by
  default: the server collects small inserts from all clients into one part. `clickhouse4s` sends `async_insert = 0`, so
  every `values` call makes a part of its own. If you insert a few rows at a time, keep the old behavior with
  `client.insertInto(visits).withOptions(InsertOptions(mode = InsertMode.AsyncWait))`, or [buffer the
  rows](inserts.md#buffer-events) in the service.
* **Nothing is retried.** The driver repeats a request up to three times when it gets no response, cannot connect, or
  gets an error such as `TOO_MANY_PARTS`. That includes inserts. A direct insert here makes one attempt, so failures the
  driver used to hide become visible. `InsertFailure.outcome` says whether rows may have been written. See
  [Write outcomes](errors.md#write-outcomes).
* **The row count is what you submitted.** `updateMany` returns 0 when a materialized view also wrote rows and
  `async_insert` is off, because the driver cannot match the server's count to the batch.

**Cancellation and timeouts**

* **Canceling an `IO` stops the query over Native.** In Doobie the cancellation waits until the query has ended on the
  server: a query limited to 4 seconds kept `cancel` waiting for the rest of them. `IO.timeout` waits the same way.
  Plain JDBC has `Statement.cancel()`, which sends `KILL QUERY` from another thread.
* **Over HTTP the cancellation returns at once, and the server goes on.** Set `maxExecutionTime`, or
  [ask the server to watch the connection](http.md#cancelling-a-read).
* **`stream.take(n)` stops the server's work over Native.** With JDBC the rest of the result is still read when the
  result set closes. In the test, three rows out of 50 million cost all 50 million.

**Transactions**

* There were none, and there are none. The driver refuses `commit` and `rollback`. With
  `jdbc_ignore_unsupported_values=true` it accepts them and does nothing, so two inserts in one `ConnectionIO` were
  never atomic. Each call here returns an `F` that runs on its own. There is no `ConnectionIO` to compose first.

**Connections**

* **Compression is off by default.** The driver asks for compressed responses. Over a slow network turn it on, see
  [Compression](connecting.md#compression).
* **TLS is on by default.** `NativeSettings(host)` means port 9440 with a verified certificate. For port 9000 set
  `tls = false` as well.

## Tests

* `doobie-munit`, `doobie-specs2` and `doobie-weaver` check a query against the schema with `check(query)`. There is no
  counterpart, and you need it less: the decoder compares the result header with the case class on every run. A test
  that runs the query on empty tables finds a wrong name or type.
* `clickhouse4s-testkit` has a scripted server for failures that a real one does not produce on request. See
  [Testing](testing.md).
