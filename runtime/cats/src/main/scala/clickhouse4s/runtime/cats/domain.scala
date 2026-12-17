package clickhouse4s.runtime.cats

import fs2.Stream

type CatsStream[F[*]] = [A] =>> Stream[F, A]
