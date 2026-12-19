# Benchmarks

[← back to the README](README.md) · [all guides](docs/README.md)

How fast `clickhouse4s` reads and writes next to the official Java client, the JDBC driver and crobox, what its two
wire formats cost, and which runtime is the fastest. Every number here is the time or the memory of **one operation,
so lower is better**.

<!-- report:chart -->

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/clients-dark.svg">
  <img src="benchmarks/charts/clients-light.svg" width="480" alt="Time to read 10,000 rows: clickhouse4s, Native: 8.30 ms, clickhouse4s, HTTP: 11.6 ms, client-v2: 10.5 ms, JDBC: 13.4 ms, crobox: 41.2 ms. Time to stream 1,000,000 rows: clickhouse4s, Native: 0.59 s, clickhouse4s, HTTP: 1.04 s, client-v2: 0.67 s, JDBC: 0.95 s, crobox: 2.48 s. Time to insert 10,000 rows: clickhouse4s, Native: 9.39 ms, clickhouse4s, HTTP: 11.7 ms, client-v2: 7.80 ms, JDBC: 52.6 ms, crobox: 39.8 ms">
</picture>

<!-- /report -->

* **Reading 10,000 rows into case classes:** 8.3 ms with clickhouse4s over Native, 10.5 ms with the official
  client-v2, 13.4 ms with JDBC and 41.2 ms with crobox. client-v2 allocates the least, 17.1 MB against 20.4 MB.
* **Streaming 1,000,000 rows:** 0.59 s with clickhouse4s over Native and 0.67 s with client-v2. JDBC takes 0.95 s and
  crobox 2.48 s. client-v2 leaves the least garbage, 1.7 GB against 2.0 GB, and crobox leaves 10 GB.
* **A single row and the GROUP BY:** every client takes 2.2 to 2.4 ms and 4.0 to 4.4 ms. The server does that work.
* **Inserting 10,000 rows:** client-v2 is the fastest, 7.8 ms against 9.4 ms with clickhouse4s over Native, which
  allocates the least: 4.0 MB against 7.1 MB. JDBC and crobox take 40 to 53 ms and about 100 MB, because they send the
  rows as text.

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

| Operation | client-v2 | JDBC | crobox | **clickhouse4s**, Native | **clickhouse4s**, HTTP |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read one row by key | 2.19 ms | 2.17 ms | 2.42 ms | 2.19 ms | 2.16 ms |
| Read 10,000 rows | 10.5 ms | 13.4 ms | 41.2 ms | 8.30 ms | 11.6 ms |
| Stream 1,000,000 rows | 673 ms | 951 ms | 2.48 s | 594 ms | 1.04 s |
| GROUP BY over 1,000,000 rows | 3.95 ms | 4.03 ms | 4.40 ms | 4.17 ms | 4.10 ms |
| Insert one row | 1.95 ms | 2.28 ms | 2.50 ms | 2.49 ms | 2.29 ms |
| Insert 10,000 rows | 7.80 ms | 52.6 ms | 39.8 ms | 9.39 ms | 11.7 ms |

<!-- /report -->

### Memory allocated in the JVM

<!-- report:clients-memory -->

| Operation | client-v2 | JDBC | crobox | **clickhouse4s**, Native | **clickhouse4s**, HTTP |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read one row by key | 40.1 KB | 101 KB | 73.4 KB | 62.9 KB | 148 KB |
| Read 10,000 rows | 17.1 MB | 19.0 MB | 90.5 MB | 20.4 MB | 19.4 MB |
| Stream 1,000,000 rows | 1.68 GB | 1.75 GB | 10.1 GB | 2.01 GB | 1.92 GB |
| GROUP BY over 1,000,000 rows | 31.8 KB | 95.2 KB | 78.2 KB | 43.4 KB | 134 KB |
| Insert one row | 25.5 KB | 95.7 KB | 61.8 KB | 66.7 KB | 74.3 KB |
| Insert 10,000 rows | 7.10 MB | 104 MB | 93.8 MB | 3.97 MB | 8.60 MB |

<!-- /report -->

### What to take from it

* **The client matters when rows move.** On a single row or an aggregate the round trip and the server take nearly all
  the time, and the clients are within 0.5 ms of each other. With 10,000 rows the slowest read is five times the
  fastest.
* **Reads: clickhouse4s over Native is the fastest.** 21% faster than client-v2 on 10,000 rows and 12% faster on the
  stream, and nearly 40% faster than JDBC on both. It allocates about a fifth more than client-v2: the Native format
  arrives as columns, and every row is put together from them.
* **Inserts: client-v2 is the fastest.** It writes 10,000 rows in 7.8 ms, against 9.4 ms with clickhouse4s over Native
  and 11.7 ms over HTTP. clickhouse4s over Native allocates the least for them, 4.0 MB against 7.1 MB. On one row
  client-v2 is 0.3 to 0.5 ms faster than clickhouse4s on either transport.
* **JDBC writes a batch as SQL text.** With the driver's defaults, `executeBatch` sends an `INSERT ... VALUES`
  statement that the server has to parse, so 10,000 rows take 52.6 ms and 104 MB. The driver has a binary writer behind
  its beta setting `beta.row_binary_for_simple_insert`; it is not used here.
* **crobox moves JSON text both ways.** Reading 10,000 rows takes 41.2 ms and 90 MB, five times clickhouse4s over
  Native, and the stream leaves 10 GB of garbage.
* **A network between the client and the server** adds the same time to every client, so the differences in time
  shrink. The memory stays the same.

The memory column is what the client allocates in the JVM. It leaves out the server.

## Native or HTTP

The API is the same on both transports, so this is a choice about the network and not about features. Native TCP sends
and receives column blocks, the server's own format. HTTP sends rows in `RowBinary`, one after another. The two
`clickhouse4s` columns in the tables above are the same code with a different transport.

* **Native reads faster.** 10,000 rows take 8.3 ms against 11.6 ms over HTTP, and the stream takes 0.59 s against
  1.04 s. Both allocate about the same.
* **Native writes a batch faster.** 10,000 rows take 9.4 ms and 4.0 MB over Native, 11.7 ms and 8.6 MB over HTTP. One
  row is 0.2 ms faster over HTTP, which sends the query and the rows in one request.
* **Single reads and the GROUP BY are level**, within 0.1 ms.

Choose Native when you connect to the server directly. Choose HTTP when there is an HTTP proxy or load balancer in
between, or when the application already runs an http4s or sttp client. Only the Apache adapter is measured here.

## The wire formats

A wire format turns the bytes from the server into your class and back. There is no server in this part. The same
10,000 events as above, in the column types of the table:

<!-- report:codec -->

| Format | Read: time | Read: memory | Write: time | Write: memory |
| --- | ---: | ---: | ---: | ---: |
| Native block, used over TCP | 3.37 ms | 18.6 MB | 2.47 ms | 6.30 MB |
| RowBinary, used over HTTP | 4.21 ms | 16.7 MB | 2.29 ms | 6.01 MB |

<!-- /report -->

* **Read** checks the header against the case class and builds every `Event`.
* **Write** turns the 10,000 events into the bytes that go to the server.

Native blocks read a fifth faster than `RowBinary`, 3.4 ms against 4.2 ms. Both write in 2.3 to 2.5 ms. Decoding is
more than a third of "Read 10,000 rows" in the client table on both transports: 3.4 of 8.3 ms over Native and 4.2 of
11.6 ms over HTTP. The rest is the server and the transport.

Encoding is about a quarter of "Insert 10,000 rows": 2.5 of 9.4 ms over Native. The benchmark here writes into a
buffer that starts small and grows, so it allocates 6.3 MB. A transport sizes the buffer from the rows first, which is
why the whole insert over Native allocates 4.0 MB.

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same
operations as above, over Native TCP:

<!-- report:runtimes-time -->

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Read one row by key | 2.19 ms | 2.25 ms | 2.06 ms | 2.24 ms |
| Read 10,000 rows | 8.30 ms | 8.34 ms | 8.10 ms | 8.68 ms |
| Stream 1,000,000 rows | 594 ms | 593 ms | 551 ms | 598 ms |
| GROUP BY over 1,000,000 rows | 4.17 ms | 4.14 ms | 3.95 ms | 4.21 ms |
| Insert one row | 2.49 ms | 2.37 ms | 2.26 ms | 2.34 ms |
| Insert 10,000 rows | 9.39 ms | 9.65 ms | 9.38 ms | 9.60 ms |

<!-- /report -->

rapid streams 1,000,000 rows 7 to 8% faster than the other three, 0.55 s against 0.59 to 0.60 s. On the other
operations the four are within 0.3 ms of each other on a single call and within 0.6 ms on 10,000 rows, and rapid is a
little ahead on most of them. Memory differs by at most 12% between them, and the largest gaps are on the smallest
numbers, a few kilobytes per call.

* If your application already uses a runtime, stay with it.
* These are calls one at a time. They say nothing about how a runtime schedules thousands of fibers.

The memory of each runtime, for the record:

<!-- report:runtimes-memory -->

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Read one row by key | 62.9 KB | 63.2 KB | 58.3 KB | 62.9 KB |
| Read 10,000 rows | 20.4 MB | 20.4 MB | 20.4 MB | 21.1 MB |
| Stream 1,000,000 rows | 2.01 GB | 2.00 GB | 2.14 GB | 2.08 GB |
| GROUP BY over 1,000,000 rows | 43.4 KB | 43.7 KB | 39.0 KB | 43.6 KB |
| Insert one row | 66.7 KB | 67.0 KB | 62.2 KB | 66.7 KB |
| Insert 10,000 rows | 3.97 MB | 4.12 MB | 3.97 MB | 3.97 MB |

<!-- /report -->

## Getting the most out of clickhouse4s

### Prepare a writer once

`values` on `insertInto(table)` reads `DESCRIBE TABLE` before every batch, to check the case class against the table. A
writer from `prepare` reads it once. `buffered` collects single rows from many callers and sends them in batches. All of
it over Native TCP on cats-effect:

<!-- report:inserts -->

| Insert | Time | Memory |
| --- | ---: | ---: |
| One row, `values` without `prepare` | 2.90 ms | 106 KB |
| One row, a prepared writer | 2.44 ms | 66.1 KB |
| 10,000 rows, a prepared writer | 9.45 ms | 3.97 MB |
| 10,000 rows through `buffered`, batches of 500 | 56.6 ms | 6.25 MB |
| 10,000 rows through `buffered`, one batch | 10.3 ms | 5.14 MB |

<!-- /report -->

* **The `DESCRIBE` costs about 0.5 ms and 40 KB per call**, a sixth of a one-row insert. Prepare the writer once.
* **Batch size is what matters for a buffer.** In batches of 500, 10,000 rows become 20 inserts and take 56.6 ms. In one
  batch they take 10.3 ms, 0.9 ms more than a single prepared insert. That 0.9 ms is 10,000 calls to `offer` and
  starting and closing the buffer.

A buffered row waits in memory until its batch is sent, and `offer` never waits. See [Buffer events](docs/inserts.md#buffer-events)
for what happens to queued rows when the process stops. The buffer rows above include starting and closing the
buffer, which is one thread.

### Skip the probe on a busy pool

By default Native pings a pooled connection every time it hands it out, so a dead socket is found before a query and not
during one. That is one more round trip per call. With `probeAfter` set, a connection that was in use a moment ago goes
out without the ping:

<!-- report:probe -->

| Operation | Default, a probe on every reuse | `probeAfter = 1.second` |
| --- | ---: | ---: |
| Read one row by key | 2.19 ms | 2.16 ms |
| GROUP BY over 1,000,000 rows | 4.17 ms | 4.14 ms |
| Insert one row | 2.49 ms | 2.31 ms |

<!-- /report -->

On a loopback the ping costs under 0.2 ms, within the noise of a call. Over a real network the ping costs a whole
round trip, so the saving grows with the distance to the server. It matters for single rows, not for large reads.

```scala
NativeSettings("db.example.org", probeAfter = 1.second)
```

See [Connecting](docs/connecting.md) for the other pool settings.

## How it was measured

Measured with [JMH](https://github.com/openjdk/jmh) on December 19, 2026. The code is in [benchmarks](benchmarks):
[ClientBenchmark](benchmarks/client/src/main/scala/clickhouse4s/benchmarks/ClientBenchmark.scala) for the clients and
the runtimes, [InsertBenchmark](benchmarks/client/src/main/scala/clickhouse4s/benchmarks/InsertBenchmark.scala) for the
ways to insert, and [EventCodecBenchmark](benchmarks/src/main/scala/clickhouse4s/benchmarks/EventCodecBenchmark.scala)
for the wire formats. The competitors live in their own module, `clientBenchmarks`, so the wire format benchmarks build
without them.

* One call at a time, from one thread, on a connection that is already open. Each number is the mean of 3 JVMs with 5
  iterations each, after a warmup.
* JMH's 99.9% error is at most 6% of the score for the clients, 2% on the median, and at most 5% for the wire formats.
  Read smaller differences as none.
* The suites ran one after another. Compare numbers within one table.
* The inserts go to a second table of the same shape, which is emptied before every iteration.
* ClickHouse and the JVM run in two containers that share a loopback interface, on separate CPU sets.

| | |
| --- | --- |
| Machine | Intel Core i7-13700KF, 64 GB, Windows 11 with WSL 2: Ubuntu 24.04, 24 CPUs and 31 GB, Docker 29.10.2 |
| ClickHouse | 26.8.67.13, the newest version the integration tests use |
| JVM | Temurin 25.0.5.1+2, G1, a 1 GB heap |
| Libraries | client-v2 0.11.3, clickhouse-jdbc 0.11.3, HikariCP 7.1.0, crobox clickhouse-scala-client 2.0.2, spray-json 1.3.6, Apache HttpClient 5.6.6 |
| Runtimes | cats-effect 3.7.1, fs2 3.16.0, ZIO 2.1.28, rapid 2.10.0, Kyo 1.0.0-RC7 |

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
