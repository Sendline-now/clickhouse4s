package clickhouse4s.backend.http.fs2

import java.util.concurrent.LinkedBlockingQueue
import java.io.{ByteArrayInputStream, IOException, InputStream}

import scala.concurrent.blocking

import fs2.Chunk

private[fs2] enum BodyEvent:
  case Data(chunk: Chunk[Byte], taken: () => Unit)
  case End
  case Failed(error: Throwable)

private[fs2] final class ChunkInput extends InputStream:
  private val events            = new LinkedBlockingQueue[BodyEvent]()
  private var current           = new ByteArrayInputStream(Array.emptyByteArray)
  private var last              = Option.empty[BodyEvent]
  private var taken: () => Unit = () => ()

  def offer(event: BodyEvent): Unit = events.put(event)

  def finish(result: Either[Throwable, Unit]): Unit = offer(result.fold(BodyEvent.Failed(_), _ => BodyEvent.End))

  def closed(): Unit = offer(BodyEvent.Failed(new IOException("HTTP response body closed")))

  override def available(): Int = current.available()

  override def read(): Int =
    val one = new Array[Byte](1)
    if read(one, 0, 1) < 0 then -1 else one(0) & 255

  override def read(buffer: Array[Byte], start: Int, n: Int): Int =
    if n == 0 then 0
    else if current.available() > 0 then current.read(buffer, start, n)
    else if advance() then read(buffer, start, n)
    else -1

  private def advance(): Boolean =
    if last.isEmpty
    then
      taken()
      taken = () => ()
    last.getOrElse(blocking(events.take())) match
      case BodyEvent.Data(chunk, next) =>
        val slice = chunk.toArraySlice
        current = new ByteArrayInputStream(slice.values, slice.offset, slice.length)
        taken = next
        true
      case BodyEvent.End               =>
        last = Some(BodyEvent.End)
        false
      case failed: BodyEvent.Failed    =>
        last = Some(failed)
        throw failed.error
