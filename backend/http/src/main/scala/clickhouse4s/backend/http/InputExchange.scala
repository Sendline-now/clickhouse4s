package clickhouse4s.backend.http

import java.io.{IOException, InputStream}
import java.util.concurrent.atomic.AtomicBoolean

import clickhouse4s.codec.Bytes

private[http] abstract class InputExchange extends HttpExchange:
  private val started                   = new AtomicBoolean()
  private val aborted                   = new AtomicBoolean()
  private val closed                    = new AtomicBoolean()
  private var responseBody: InputStream = InputStream.nullInputStream()

  protected def start(): (HttpResponseHead, InputStream)
  protected final def isAborted: Boolean = aborted.get()
  protected def cancel(): Unit
  protected def release(): Unit

  final def response(): HttpResponseHead =
    if !started.compareAndSet(false, true) || aborted.get() || closed.get() then throw IllegalStateException("Exchange unavailable")
    val (head, body) = start()
    responseBody = body
    if aborted.get() || closed.get()
    then
      release()
      throw IOException("Exchange cancelled")
    head

  final def read(maxBytes: Int): Option[Bytes] =
    require(maxBytes > 0)
    if !started.get() || aborted.get() || closed.get() then throw IllegalStateException("Exchange unavailable")
    val array = new Array[Byte](maxBytes)
    val count = responseBody.read(array)
    if count < 0 then None
    else Some(new Bytes(if count == array.length then array else java.util.Arrays.copyOf(array, count)))

  final def abort(): Unit = if !closed.get() && aborted.compareAndSet(false, true) then cancel()

  final def close(): Unit = if closed.compareAndSet(false, true) then release()
