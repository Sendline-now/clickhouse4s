package clickhouse4s.runtime.rapid

import clickhouse4s.Streamable

object RapidInstances:
  given rapidStreamable: [A] => Streamable[RapidStream, A] = Streamable.instance
