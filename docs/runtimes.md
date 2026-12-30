# Runtimes

[← back to the README](../README.md) · [all guides](README.md)

The examples below read the same numbers using a shared backend definition and SQL statement.
Use one runtime section at a time, with these definitions in scope.

```scala
import clickhouse4s.sql.*
import clickhouse4s.codec.UInt64
import clickhouse4s.backend.native.{Native, NativeSettings}

val backend = Native(NativeSettings("127.0.0.1", port = 9000, tls = false))
val query   = sql"SELECT number FROM numbers(5) ORDER BY number"
```

## Cats Effect

```scala
import cats.effect.IO

import clickhouse4s.runtime.cats.ClickHouseClientResource
import clickhouse4s.runtime.cats.CatsInstances.given

val result: IO[List[UInt64]] =
  ClickHouseClientResource.fromBackend[IO](backend).use { client =>
    client.query[UInt64](query).stream.compile.toList
  }
```

The resource works with any `F` that has `Async[F]`. Keep the fs2 consumer inside `use`.

## ZIO

```scala
import zio.{Chunk, Task, ZIO}

import clickhouse4s.runtime.zio.ClickHouseClientResource
import clickhouse4s.runtime.zio.ZioInstances.given

val result: Task[Chunk[UInt64]] = ZIO.scoped {
  ClickHouseClientResource.fromBackend(backend).flatMap { client =>
    client.query[UInt64](query).stream.runCollect
  }
}
```

The client belongs to the enclosing scope. `runCollect` consumes the ZStream before the scope closes.

## Kyo

```scala
import kyo.Scope

import clickhouse4s.runtime.kyo.{ClickHouseClientResource, KIO}
import clickhouse4s.runtime.kyo.KyoInstances.given

val result: KIO[Vector[UInt64]] = Scope.run {
  ClickHouseClientResource.fromBackend(backend).map { client =>
    Scope.run(client.query[UInt64](query).stream.run).map(_.toVector)
  }
}
```

Keep the inner `Scope.run` around each stream consumer. An early stop then releases the session
while the outer client stays available. `KIO[A]` is `A < (Async & Abort[Throwable])`.

## rapid

```scala
import rapid.Task

import clickhouse4s.runtime.rapid.ClickHouseClientResource
import clickhouse4s.runtime.rapid.RapidInstances.given

val result: Task[List[UInt64]] =
  ClickHouseClientResource.fromBackend(backend) { client =>
    client.query[UInt64](query).stream.toList
  }
```

Return a task from the callback. Use `streamAtMost(n)` when you want to stop without requesting row
`n + 1` from the source.

## ox

```scala
import ox.supervised

import clickhouse4s.runtime.ox.ClickHouseClientResource
import clickhouse4s.runtime.ox.OxInstances.given

val result: List[UInt64] = supervised {
  val client = ClickHouseClientResource.fromBackend(backend)
  client.query[UInt64](query).stream.runToList()
}
```

A call returns its result inside the `supervised` scope, and the client closes with it. Each run of the `Flow` runs the
query again. Under `-Wvalue-discard` drop a result with `val _ =`: the usual `: Unit` does not silence the compiler here.

## Shared application code

Use `ClickHouseClient[F, S]` for a service that only constructs queries. Keep the matching
`Streamable[S, A]` evidence where you call `stream`. [DailyReport](../examples/src/main/scala/clickhouse4s/examples/DailyReport.scala)
builds a generic `Read[F, S, Daily]` and consumes it with Cats Effect.
