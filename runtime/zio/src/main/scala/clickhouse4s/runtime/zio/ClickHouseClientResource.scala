package clickhouse4s.runtime.zio

import zio.{Scope, Task, ZIO}

import clickhouse4s.{Backend, ClickHouseClient, Client, Runtime}

import ZioInstances.given

object ClickHouseClientResource:
  def fromBackend(backend: Backend): ZIO[Scope, Throwable, ClickHouseClient[Task, ZioStream]] =
    ZIO.acquireRelease(ZIO.attemptBlocking(new Client(backend.open(), new Runtime[Task, ZioStream])))(_.close.orDie)
