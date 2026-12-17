package clickhouse4s.runtime.zio

import clickhouse4s.Streamable

object ZioInstances:
  given zioStreamable: [A] => Streamable[ZioStream, A] = Streamable.instance
