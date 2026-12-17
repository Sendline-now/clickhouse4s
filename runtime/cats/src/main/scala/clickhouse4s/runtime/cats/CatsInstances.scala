package clickhouse4s.runtime.cats

import clickhouse4s.Streamable

object CatsInstances:
  given catsStreamable: [F[*], A] => Streamable[CatsStream[F], A] = Streamable.instance
