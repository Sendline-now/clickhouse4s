package clickhouse4s.runtime.kyo

import kyo.{<, Abort, Async, Scope, Sync}

import clickhouse4s.{Backend, ClickHouseClient, Client, Runtime}

import KyoInstances.given

object ClickHouseClientResource:
  def fromBackend(backend: Backend): ClickHouseClient[KIO, KStream] < (Scope & Async & Abort[Throwable]) =
    Scope.acquireRelease(Sync.defer(Abort.catching[Throwable](new Client(backend.open(), new Runtime[KIO, KStream]))))(_.close)
