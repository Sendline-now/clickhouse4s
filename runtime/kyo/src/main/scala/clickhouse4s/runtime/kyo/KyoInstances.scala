package clickhouse4s.runtime.kyo

import kyo.{Chunk, Emit, Tag}

import clickhouse4s.Streamable

object KyoInstances:
  given kyoStreamable: [A] => (tag: Tag[Emit[Chunk[A]]]) => Streamable[KStream, A] = new StreamTag(tag)

private final class StreamTag[A](val tag: Tag[Emit[Chunk[A]]]) extends Streamable[KStream, A]
