package clickhouse4s.runtime.kyo

import kyo.*

type KIO[A]     = A < (Async & Abort[Throwable])
type KStream[A] = Stream[A, Scope & Async & Abort[Throwable]]
