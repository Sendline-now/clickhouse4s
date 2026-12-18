# Benchmarks

[← back to the README](README.md) · [all guides](docs/README.md)

How fast `clickhouse4s` reads and writes next to the official Java client, the JDBC driver and crobox, what its two
wire formats cost, and which runtime is the fastest. Every number here is the time or the memory of **one operation,
so lower is better**.

<!-- report:chart -->
<!-- /report -->

<!-- after the run: three or four bold bullets with the numbers that matter, in the mongo4s shape:
* reading 10,000 rows: clickhouse4s over Native, then client-v2 and JDBC, time and memory
* streaming 1,000,000 rows: the same comparison, and how much garbage each client leaves
* a single row and the GROUP BY: say whether the clients are close, because the server does most of that work
* inserting 10,000 rows, and where clickhouse4s loses, if it does anywhere
-->

On this page:

* [clickhouse4s, the Java client, JDBC and crobox](#clickhouse4s-the-java-client-jdbc-and-crobox)
* [Native or HTTP](#native-or-http)
* [The wire formats](#the-wire-formats)
* [Choosing a runtime](#choosing-a-runtime)
* [Getting the most out of clickhouse4s](#getting-the-most-out-of-clickhouse4s)
* [How it was measured](#how-it-was-measured)

## clickhouse4s, the Java client, JDBC and crobox

All of them talk to the same ClickHouse server and work with the same table: page view events of twelve columns, with a
location tuple and an array of tags. The table that the reads use holds 1,000,000 events in one part.

| Column | ClickHouse type | Scala |
| --- | --- | --- |
| `id`, the sorting key | `Int64` | `Long` |
| `at` | `DateTime64(3, 'UTC')` | `Instant` |
| `site`, `device` | `LowCardinality(String)` | `String` |
| `path`, `referrer` | `String` | `String` |
| `visitor` | `UUID` | `UUID` |
| `duration` | `Int32` | `Int` |
| `revenue` | `Decimal(12, 2)` | `BigDecimal` |
| `bounced` | `Bool` | `Boolean` |
| `location` | `Tuple(country String, city String, latitude Float64, longitude Float64)` | `Location`, a case class |
| `tags` | `Array(String)` | `List[String]` |

Every client reads into the same Scala `Event` case class and writes from it:

* **client-v2** 0.11.3 is the official Java client. It speaks HTTP. Rows are read with its `newBinaryFormatReader`, the
  fast path in its documentation, and inserted as registered POJOs, its recommended way to write. The POJOs are built
  before the measurement, so a write measures the client alone.
* **JDBC** is `clickhouse-jdbc` 0.11.3, the official driver, which runs on top of client-v2. It is what most JVM
  applications use, often under Doobie or an ORM. Connections come from HikariCP 7.1.0. Reads use a `PreparedStatement`
  and writes use `addBatch` and `executeBatch` with the driver's default settings.
* **crobox** is the [crobox clickhouse-scala-client](https://github.com/crobox/clickhouse-scala-client) 2.0.2 for
  Scala 3, on Pekko HTTP. It returns the server's text, so rows are read as `JSONEachRow` and turned into the case class
  with spray-json 1.3.6, the JSON library it is built with. Inserts send a `JSONEachRow` body.
* **clickhouse4s** reads with `derives RowCodec` and writes with a writer prepared once, both over Native TCP and over
  HTTP with Apache HttpClient, on cats-effect.

What each operation does, and why it matters:

| Operation | What it does | Why it matters |
| --- | --- | --- |
| Read one row by key | `WHERE id = ?` with a different key each time | A lookup from a request handler. Mostly the round trip and the server |
| Read 10,000 rows | `WHERE id >= 0 AND id < 10000`, into a list | A report page or one chunk of an export. Decoding starts to count |
| Stream 1,000,000 rows | The whole table, one row at a time, adding up `duration` and keeping nothing | Exports and pipelines. It shows the cost of a row and the garbage it leaves |
| GROUP BY over 1,000,000 rows | `count()`, `sum(revenue)` and `avg(duration)` per site, six rows back | A dashboard query. The server does the work |
| Insert one row | One event per call | What an application does before it batches. It shows the cost of a call |
| Insert 10,000 rows | One batch of 10,000 events | The way ClickHouse wants data to arrive |

To keep the comparison fair:

* **Nobody compresses.** client-v2 and JDBC ask the server to compress responses by default. That is turned off here, so
  every client moves the same bytes over the loopback. clickhouse4s and crobox do not compress unless asked.
* **Every insert is synchronous.** ClickHouse 26 turns on asynchronous inserts by default: the server keeps a small
  insert in a buffer and answers after it flushes, 50 to 200 ms later. clickhouse4s turns them off unless asked, so
  the server profile here turns them off for everybody. Every client waits until its rows are written to a part.
* **Every client runs the same SQL text.** Each binds the parameters its own way. crobox has no binding, so the numbers
  are written into the text.
* **Everything else is each library's default**, with its own connection pool, created once and reused.
* **Each benchmark first checks every client.** It must read back the same event, the same 10,000 events, the same sum
  over the stream and the same totals per site, and what it writes must read back equal. A broken client cannot look
  fast.

### Time

<!-- report:clients-time -->
<!-- /report -->

### Memory allocated in the JVM

<!-- report:clients-memory -->
<!-- /report -->

### What to take from it

<!-- after the run: four or five bullets, in the mongo4s shape:
* the more rows an operation moves, the larger the difference; say by how much for 10,000 rows and for the stream
* where the time of client-v2 and JDBC goes: a row read through the reader's getters, and, for JDBC, a batch insert that
  becomes the text of an INSERT ... VALUES statement the server has to parse
* crobox: JSON text in both directions; say what that costs in time and in garbage
* a single row and the GROUP BY: say whether nobody stands out, and that the server time dominates
* a network between the client and the server makes the time differences smaller; the memory stays the same
-->

The memory column is what the client allocates in the JVM. It leaves out the server.

## Native or HTTP

The API is the same on both transports, so this is a choice about the network and not about features. Native TCP sends
and receives column blocks, the server's own format. HTTP sends rows in `RowBinary`, one after another. The two
`clickhouse4s` columns in the tables above are the same code with a different transport.

<!-- after the run: two or three bullets that compare the clickhouse4s Native and HTTP columns:
* which one reads 10,000 rows and streams 1,000,000 faster, by how much, and with how much garbage
* which one inserts faster
* single rows: say whether the default Native probe (see "Skip the probe on a busy pool") makes Native slower than HTTP
-->

Choose Native when you connect to the server directly. Choose HTTP when there is an HTTP proxy or load balancer in
between, or when the application already runs an http4s or sttp client. Only the Apache adapter is measured here.

## The wire formats

A wire format turns the bytes from the server into your class and back. There is no server in this part. The same
10,000 events as above, in the column types of the table:

<!-- report:codec -->
<!-- /report -->

* **Read** checks the header against the case class and builds every `Event`.
* **Write** turns the 10,000 events into the bytes that go to the server.

<!-- after the run: say which format reads and writes faster, and what share of "Read 10,000 rows" in the client table
the decoding takes; the rest is the server and the transport -->

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same
operations as above, over Native TCP:

<!-- report:runtimes-time -->
<!-- /report -->

<!-- after the run: say how much the memory differs between the four (report.py prints it as "runtimes, ... memory
differs by"), and name the runtime that stands out, if one does -->

* If your application already uses a runtime, stay with it.
* These are calls one at a time. They say nothing about how a runtime schedules thousands of fibers.

The memory of each runtime, for the record:

<!-- report:runtimes-memory -->
<!-- /report -->

## Getting the most out of clickhouse4s

### Prepare a writer once

`values` on `insertInto(table)` reads `DESCRIBE TABLE` before every batch, to check the case class against the table. A
writer from `prepare` reads it once. `buffered` collects single rows from many callers and sends them in batches. All of
it over Native TCP on cats-effect:

<!-- report:inserts -->
<!-- /report -->

<!-- after the run:
* say what the DESCRIBE costs on one row: the difference between the first two lines
* say what a buffer costs for 10,000 rows in batches of 500 against one prepared insert of 10,000, and how much of it
  goes away with batches of 10,000
-->

A buffered row waits in memory until its batch is sent, and `offer` never waits. See [Buffer events](docs/inserts.md#buffer-events)
for what happens to queued rows when the process stops. The buffer rows above include starting and closing the
buffer, which is one thread.

### Skip the probe on a busy pool

By default Native pings a pooled connection every time it hands it out, so a dead socket is found before a query and not
during one. That is one more round trip per call. With `probeAfter` set, a connection that was in use a moment ago goes
out without the ping:

<!-- report:probe -->
<!-- /report -->

<!-- after the run: say how much a call saves, and that it matters for single rows and not for large reads -->

```scala
NativeSettings("db.example.org", probeAfter = 1.second)
```

See [Connecting](docs/connecting.md) for the other pool settings.

## How it was measured

<!-- after the run: the date, as "Measured with JMH on December NN, 2026." -->
Measured with [JMH](https://github.com/openjdk/jmh). The code is in [benchmarks](benchmarks):
[ClientBenchmark](benchmarks/client/src/main/scala/clickhouse4s/benchmarks/ClientBenchmark.scala) for the clients and
the runtimes, [InsertBenchmark](benchmarks/client/src/main/scala/clickhouse4s/benchmarks/InsertBenchmark.scala) for the
ways to insert, and [EventCodecBenchmark](benchmarks/src/main/scala/clickhouse4s/benchmarks/EventCodecBenchmark.scala)
for the wire formats. The competitors live in their own module, `clientBenchmarks`, so the wire format benchmarks build
without them.

* One call at a time, from one thread, on a connection that is already open. Each number is the mean of 3 JVMs with 5
  iterations each, after a warmup.
* <!-- after the run: JMH's 99.9% error as a share of the score, for the clients and for the codecs (report.py prints
  both); say to read smaller differences as none -->
* The inserts go to a second table of the same shape, which is emptied before every iteration.
* ClickHouse and the JVM run in two containers that share a loopback interface, on separate CPU sets.

| | |
| --- | --- |
| Machine | <!-- after the run: CPU, RAM, OS --> |
| ClickHouse | 26.8.67.13, the newest version the integration tests use |
| JVM | <!-- after the run: from java.txt -->, G1, a 1 GB heap |
| Libraries | client-v2 0.11.3, clickhouse-jdbc 0.11.3, HikariCP 7.1.0, crobox clickhouse-scala-client 2.0.2, spray-json 1.3.6, Apache HttpClient 5.6.4 |
| Runtimes | cats-effect 3.7.1, fs2 3.16.0, ZIO 2.1.27, rapid 2.10.0, Kyo 1.0.0-RC7 |

### Reproducing the run

It needs Linux, JDK 25, sbt, Docker and Python 3. The [runner](benchmarks/run-linux.sh) starts a disposable ClickHouse,
fills it with the events and stops it at the end.

```bash
SMOKE=1 bash benchmarks/run-linux.sh                     # about 15 minutes: checks the setup
bash benchmarks/run-linux.sh                             # everything, about an hour and a half
SUITES="EventCodec Insert" bash benchmarks/run-linux.sh  # only these suites
python3 benchmarks/report.py target/jmh-<date> --write BENCHMARKS.md README.md
```

The last line fills the tables of this page and of the README, and draws the charts in `benchmarks/charts`. By default
the JVM takes CPUs 0–15 and ClickHouse 16–23. On a smaller machine set `JVM_CPUS` and `DB_CPUS` to two sets that do not
overlap.
