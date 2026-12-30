# Getting started

[← back to the README](../README.md) · [all guides](README.md)

This guide installs the library and goes through the [quick start](../README.md#quick-start) line by line. It needs a
ClickHouse server that accepts the default user on `127.0.0.1:9000` without a password. The query reads the `numbers`
table function, so it needs no tables and no write privileges.

## Install

Add one transport and one runtime:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "clickhouse4s-native" % "1.1.0",
  "now.sendline" %% "clickhouse4s-cats"   % "1.1.0",
)
```

Both bring in `clickhouse4s-core` and `clickhouse4s-codec`. See [Modules](../README.md#modules) for the others.

* **Scala 3.9 or newer.**
* **JDK 17 or newer.** `clickhouse4s-rapid` and `clickhouse4s-ox` need JDK 21, `clickhouse4s-kyo` needs JDK 25.
* **ClickHouse 25.12 or newer** over HTTP. Native TCP is tested on 26.3 and 26.8.

## The quick start, line by line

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

* `NumberRow` names the column returned by `numbers`. `derives RowDecoder` tells the compiler to build
  its decoder. `UInt64` represents the full range of that column.
* `NativeSettings` selects plaintext only for this local example. [Connecting](connecting.md) covers TLS.
* `fromBackend[IO]` returns a resource. Keep the client open for the application's lifetime and finish
  consuming every stream inside `use`.
* `$size` is a typed query parameter. Leave the quotes off. The [SQL guide](sql.md) covers identifiers too.
* `.stream` uses the imported `given` to produce an fs2 stream. `compile.drain` runs it without collecting rows.

## Where things live

| Import | What it gives you |
| --- | --- |
| `clickhouse4s.*` | `ClickHouseClient`, `Table`, options, results and execution errors |
| `clickhouse4s.sql.*` | `sql` interpolation, `Sql`, `Identifier` and `QualifiedName` |
| `clickhouse4s.codec.*` | Row and value codecs, `Parameter`, unsigned integers and `CodecError` |
| `clickhouse4s.backend.native.*` | `Native` and `NativeSettings` |
| `clickhouse4s.backend.http.*` | `Http`, `HttpSettings` and the transport interface |
| `clickhouse4s.runtime.cats.ClickHouseClientResource` | The Cats Effect resource factory |
| `clickhouse4s.runtime.cats.CatsInstances.given` | Evidence for `stream` and `streamAtMost` |

## Change one choice at a time

To use [HTTP](http.md), replace `Native(settings)` with an HTTP backend. To switch [runtimes](runtimes.md),
change the factory, stream import and consumption code. The query and model stay the same.
For a write followed by a report, see [DailyReport.scala](../examples/src/main/scala/clickhouse4s/examples/DailyReport.scala).
To run the quick start from a checkout, use `sbt "examples/runMain clickhouse4s.examples.Main"`.
