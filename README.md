<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logos/clickhouse4s-dark.svg">
    <img src="logos/clickhouse4s-light.svg" alt="clickhouse4s" height="96">
  </picture>
</p>

# clickhouse4s

A `ClickHouse` client for `Scala 3`. Write ClickHouse SQL, bind Scala values and stream rows into case classes with
`cats-effect`, `ZIO`, `Kyo`, `rapid` or `ox`.

[![CI](https://github.com/sendline-now/clickhouse4s/actions/workflows/ci.yml/badge.svg)](https://github.com/sendline-now/clickhouse4s/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/now.sendline/clickhouse4s-core_3?color=blue)](https://central.sonatype.com/search?q=g:now.sendline%20clickhouse4s)
[![Scala 3](https://img.shields.io/badge/Scala-3-blue)](https://www.scala-lang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

If clickhouse4s saves you time, a ⭐ on GitHub helps other Scala developers find it.

Native TCP is the default choice. For deployments behind an HTTP proxy or applications with an existing
HTTP client, choose Apache HttpClient, http4s or sttp. A query has the same Scala type on all four transports.

> Upgrading from 0.1.0? See the [migration notes](COMPATIBILITY.md#migrating-from-010-to-020) and
> [changelog](CHANGELOG.md).

## What you get

* **Typed parameters and fields.** `sql"SELECT ... WHERE path = $path"` binds the value separately.
  `views.column(_.path)` checks the field at compile time. ClickHouse checks the SQL.
* **Derived row codecs.** `derives RowCodec` reads and writes a case class. The decoder checks the
  result header before the first row, even for an empty result.
* **Bounded reads.** Ask for one row, fold a large result or use your runtime's own stream.
* **Streaming inserts.** Bound each batch by rows and encoded bytes. Check a table once with `prepare` and reuse the writer. A failed write tells you
  whether data may already have reached the server.
* **Compression and observation.** Enable [compression](docs/connecting.md#compression)
  or [record operation outcomes](docs/observing.md) on any runtime.

## Quick start

Add one transport and one runtime. This example uses Native TCP and `cats-effect`:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "clickhouse4s-native" % "1.1.0", // or clickhouse4s-http-apache, clickhouse4s-http4s, clickhouse4s-sttp
  "now.sendline" %% "clickhouse4s-cats"   % "1.1.0", // or clickhouse4s-zio, clickhouse4s-kyo, clickhouse4s-rapid, clickhouse4s-ox
)
```

Start a throwaway ClickHouse server that lets the default user in without a password:

```sh
docker run --rm -e CLICKHOUSE_SKIP_USER_SETUP=1 -p 127.0.0.1:9000:9000 -p 127.0.0.1:8123:8123 clickhouse/clickhouse-server:26.3.77.6
```

This program reads five numbers from a local ClickHouse server on port 9000. It creates no tables.

```scala
import cats.effect.{IO, IOApp}

import clickhouse4s.sql.*
import clickhouse4s.codec.{UInt64, RowDecoder}
import clickhouse4s.runtime.cats.ClickHouseClientResource
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.cats.CatsInstances.given

final case class NumberRow(number: UInt64) derives RowDecoder

object Main extends IOApp.Simple:
  def run: IO[Unit] =
    val settings = NativeSettings("127.0.0.1", port = 9000, tls = false)
    val size     = UInt64(5)

    ClickHouseClientResource.fromBackend[IO](Native(settings)).use { client =>
      client
        .query[NumberRow](sql"SELECT number FROM numbers($size) ORDER BY number")
        .stream
        .evalMap(row => IO.println(row.number.decimalString))
        .compile
        .drain
    }
```

It prints `0` through `4`, one number per line. For a remote server, `NativeSettings("db.example.org")`
uses verified TLS on port 9440.

`clickhouse4s` needs Scala 3.9 or newer and JDK 17 or newer (JDK 21 for `clickhouse4s-rapid` and `clickhouse4s-ox`, JDK 25 for
`clickhouse4s-kyo`). [Getting started](docs/getting-started.md) walks through the program.

## A short tour

Inside the same `use` block, suppose you have a table of page views. The snippets share these definitions.

```scala
import clickhouse4s.Table
import clickhouse4s.codec.RowCodec

final case class View(path: String, visitor: UInt64) derives RowCodec

val views = Table[View]("analytics", "page_views")
val path  = views.column(_.path)
```

### Filter and count

```scala
val docs = path.equalTo("/docs")
val hits = client.query[UInt64](sql"SELECT count() FROM $views WHERE $docs").one
```

`hits` is an `IO[UInt64]`. Use `decimalString` to print the full unsigned range.
See [SQL and parameters](docs/sql.md) and [Row codecs](docs/codecs.md).

### Read a few rows

```scala
val visitors = client.query[View](sql"SELECT path, visitor FROM $views WHERE $docs ORDER BY visitor")
val firstTen = visitors.streamAtMost(10).compile.toList
```

`streamAtMost(10)` stops after ten rows. `collectAtMost(10)` fails if an eleventh row arrives.
See [Queries](docs/queries.md).

### Insert a batch

```scala
val batch = Vector(View("/docs", UInt64(42)), View("/", UInt64(43)))
val write = client.insertInto(views).values(batch)
```

For repeated batches, see [Inserts](docs/inserts.md). The [daily report](examples/src/main/scala/clickhouse4s/examples/DailyReport.scala)
combines a write with an aggregate query.

## Choose a runtime

| Module | Effect | Stream | Import |
| --- | --- | --- | --- |
| `clickhouse4s-cats` | any `F` with `cats.effect.kernel.Async` | `fs2.Stream` | `clickhouse4s.runtime.cats.CatsInstances.given` |
| `clickhouse4s-zio` | `zio.Task` | `zio.stream.ZStream` | `clickhouse4s.runtime.zio.ZioInstances.given` |
| `clickhouse4s-kyo` | `A < (Async & Abort[Throwable])` | `kyo.Stream` | `clickhouse4s.runtime.kyo.KyoInstances.given` |
| `clickhouse4s-rapid` | `rapid.Task` | `rapid.Stream` | `clickhouse4s.runtime.rapid.RapidInstances.given` |
| `clickhouse4s-ox` | `Direct[A]`, which is `Ox ?=> A` | `ox.flow.Flow` | `clickhouse4s.runtime.ox.OxInstances.given` |

To change runtime, swap the module and the import. The queries stay the same. Acquiring the client follows each
runtime's own resource idiom. See [Runtimes](docs/runtimes.md).

## Choose a transport

| Module | Transport | Choose it when |
| --- | --- | --- |
| `clickhouse4s-native` | Native TCP | you connect to the server directly; this is the default choice |
| `clickhouse4s-http-apache` | HTTP over Apache HttpClient 5 | there is an HTTP proxy in between and you have no HTTP client yet |
| `clickhouse4s-http4s` | HTTP over your `http4s` client | the application already runs one |
| `clickhouse4s-sttp` | HTTP over your `sttp` 4 streaming backend | the application already runs one |

Use one backend or [group equivalent replicas](docs/connecting.md#multiple-hosts). HTTP needs ClickHouse 25.12 or newer. See
[Connecting](docs/connecting.md) and [HTTP adapters](docs/http.md).

## Documentation

[All guides](docs/README.md) are organized by task.

| Guide | Read it when you want to |
| --- | --- |
| [Getting started](docs/getting-started.md) | install the library, walk through the quick start and choose modules |
| [Coming from JDBC and Doobie](docs/coming-from-jdbc.md) | move a service query by query, with both libraries running |
| [Connecting](docs/connecting.md) | configure Native TCP, TLS, credentials, health checks and timeouts |
| [HTTP adapters](docs/http.md) | choose Apache, http4s or sttp and manage borrowed clients |
| [SQL and parameters](docs/sql.md) | bind values, select typed columns and combine predicates |
| [Queries](docs/queries.md) | choose a result size, stream rows and set query options |
| [Inserts](docs/inserts.md) | write batches, prepare a writer and reconcile a failed insert |
| [Row codecs](docs/codecs.md) | map ClickHouse types, derive codecs and rename fields |
| [Testing](docs/testing.md) | exercise failures locally and run against real servers |
| [Runtimes](docs/runtimes.md) | run the same query on cats-effect, ZIO, Kyo, rapid and ox |
| [Observation](docs/observing.md) | record timings and outcomes |
| [Errors](docs/errors.md) | interpret failures and decide what is safe to log |

## Modules

Published for `Scala 3.9 LTS` under `now.sendline`:

```scala
"now.sendline" %% "clickhouse4s-<module>" % "1.1.0"
```

| | Module | What it gives you |
| --- | --- | --- |
| core | `clickhouse4s-core` | the client, `sql"..."`, table selectors and options |
| codec | `clickhouse4s-codec` | ClickHouse types, parameters and row derivation |
| | `clickhouse4s-codec-native`, `clickhouse4s-codec-rowbinary` | the two wire formats, brought in by the transports |
| transport | `clickhouse4s-native` | the TCP pool, TLS and packet handling |
| | `clickhouse4s-http` | the HTTP protocol and the interface for an adapter of your own |
| | `clickhouse4s-http-apache`, `clickhouse4s-http4s`, `clickhouse4s-sttp` | the adapters |
| | `clickhouse4s-http-fs2` | the fs2 response bridge for http4s and sttp |
| runtime | `clickhouse4s-cats`, `clickhouse4s-zio`, `clickhouse4s-kyo`, `clickhouse4s-rapid`, `clickhouse4s-ox` | `ClickHouseClientResource` and the stream instances |
| integrations | `clickhouse4s-logging4s`, `clickhouse4s-metrics4s`, `clickhouse4s-opentelemetry` | [observers and trace propagation](docs/observing.md) |
| testkit | `clickhouse4s-testkit` | a scripted Native server and runtime checks |
| | `clickhouse4s-http-testkit` | the contract checks for an HTTP adapter |

```mermaid
flowchart LR
    app[Application] --> runtime[cats / zio / kyo / rapid / ox] --> core
    app --> native --> core
    app --> adapter[Apache / http4s / sttp] --> http --> core
    native --> codecNative --> codec
    http --> codecRowBinary --> codec
    core --> codec
```

## Compatibility

Published class files target Java 17, so every module runs on JDK 17 or newer, with these exceptions:
`clickhouse4s-rapid` and `clickhouse4s-ox` need JDK 21, because both run on virtual threads, and `clickhouse4s-kyo` needs JDK 25, because
Kyo ships Java 25 class files. Building the repository needs JDK 25.

The integration tests run on ClickHouse 26.3 and 26.8. Binary compatibility is checked by
[MiMa](https://github.com/lightbend/mima) on every build, with `0.1.0` as the first baseline. `clickhouse4s-kyo` sits
outside that promise while Kyo is on a release candidate. See [Compatibility](COMPATIBILITY.md) for the full policy
and [Changelog](CHANGELOG.md) for the changes per release.

## Benchmarks

The same server and the same table of events for every client. Time of one operation, lower is better:

<!-- report:readme -->

| Operation | client-v2 | JDBC | crobox | **clickhouse4s**, Native | **clickhouse4s**, HTTP |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read 10,000 rows | 10.4 ms | 13.2 ms | 40.7 ms | 7.75 ms | 11.0 ms |
| Stream 1,000,000 rows | 664 ms | 974 ms | 2.60 s | 575 ms | 1.05 s |
| Insert 10,000 rows | 7.58 ms | 52.1 ms | 36.2 ms | 9.34 ms | 11.2 ms |

<!-- /report -->

[Benchmarks](BENCHMARKS.md) has the memory, single rows, a GROUP BY, the two wire formats, the four runtimes and how to
reproduce the run.

## Design notes

[Design](DESIGN.md) explains the protocol choice, where type checks happen and why a lost acknowledgement
can leave an insert outcome unknown. [Roadmap](ROADMAP.md) lists the gaps.

## How it compares

* **[Official Java client](https://clickhouse.com/docs/integrations/language-clients/java/client)** has the widest
  coverage of types and settings, over HTTP. Its public response does not expose the header that marks an error after
  the first rows, and rows arrive as Java readers. Use it from Java or when you need a feature missing here.
* **[ClickHouse JDBC](https://clickhouse.com/docs/integrations/language-clients/java/jdbc)**, also under
  [Doobie](https://typelevel.org/doobie/), fits an application that already speaks JDBC. JDBC has no place for a
  query ID, a batch receipt or the outcome of a failed insert. To move from it, read
  [Coming from JDBC and Doobie](docs/coming-from-jdbc.md).
* **[Crobox clickhouse-scala-client](https://github.com/crobox/clickhouse-scala-client)** is built on Pekko HTTP and
  has cluster balancing, host health checks, retries and a SQL DSL. If you run Pekko and need several hosts, choose it.
* **`clickhouse4s`** gives you Native TCP, derived rows checked against the result header, a choice of five runtimes
  and an honest answer about what a failed insert may have written. Direct writes make one attempt. [Buffered writes](docs/inserts.md#buffer-events) have an explicit retry policy.

## Adopters

* [Sendline](https://sendline.now)

Using clickhouse4s in production? Open a pull request adding your company to this list.

## Contributing

Bug reports and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to build and test the project.
This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md). Please report security issues per
[SECURITY.md](SECURITY.md) rather than in a public issue.

## License

Apache 2.0 — see [LICENSE](LICENSE).
