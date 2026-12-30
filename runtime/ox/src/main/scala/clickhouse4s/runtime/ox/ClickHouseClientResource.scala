package clickhouse4s.runtime.ox

import ox.useInScope

import clickhouse4s.{Backend, ClickHouseClient, Client, Runtime}

import OxInstances.given

object ClickHouseClientResource:
  def fromBackend(backend: Backend): Direct[ClickHouseClient[Direct, DirectFlow]] =
    useInScope(new Client(backend.open(), new Runtime[Direct, DirectFlow]))(_.close)
