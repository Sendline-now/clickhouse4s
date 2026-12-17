package clickhouse4s.runtime.zio

import zio.stream.ZStream

type ZioStream[A] = ZStream[Any, Throwable, A]
