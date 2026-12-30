package clickhouse4s.runtime.cats

import cats.effect.kernel.{Async, Resource}

import clickhouse4s.{Backend, ClickHouseClient, Client, Runtime}

import CatsInstances.given

object ClickHouseClientResource:
  def fromBackend[F[*]](backend: Backend)(using F: Async[F]): Resource[F, ClickHouseClient[F, CatsStream[F]]] =
    Resource.make(F.blocking(new Client(backend.open(), new Runtime[F, CatsStream[F]])))(_.close)
