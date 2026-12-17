package clickhouse4s.backend.http

import java.util.UUID
import java.io.{ByteArrayOutputStream, InputStream}
import java.nio.charset.StandardCharsets.{US_ASCII, UTF_8}

import scala.util.control.ControlThrowable

import clickhouse4s.{ProtocolError, ServerError}

private[http] object HttpError:
  def apply(id: UUID, code: Int, message: String): ServerError =
    val detail = message.stripPrefix(s"Code: $code. ").stripTrailing()
    val end    = detail.indexOf(": ")
    if end > 0 && end < 128 && detail.substring(0, end).matches("[A-Za-z_][A-Za-z0-9_:]*")
    then
      val text   = detail.substring(end + 2)
      val suffix = text.lastIndexOf(" (version ")
      val reason = if suffix > 0 && text.endsWith(")") then text.take(suffix) else text
      ServerError(Some(id), code, reason, detail.take(end))
    else ServerError(Some(id), code, detail)

private object NeedMore extends ControlThrowable

private[http] final class CheckedBody(source: InputStream, tag: String, id: UUID) extends InputStream:
  if !tag.matches("[a-zA-Z0-9]{16}") then throw ProtocolError("Invalid exception tag")
  private val marker  = s"\r\n__exception__\r\n$tag\r\n".getBytes(US_ASCII)
  private val pending = new Array[Byte](marker.length)
  private var count   = 0

  private var local = false

  def buffered(consume: => Unit): Boolean =
    if count != 0 || source.available() == 0 then false
    else
      source.mark(source.available())
      local = true
      try
        consume
        true
      catch
        case NeedMore =>
          source.reset()
          count = 0
          false
      finally local = false

  private def pull(): Int =
    if local && source.available() == 0 then throw NeedMore
    source.read()

  private def shift(): Int =
    val b = pending(0) & 255
    count -= 1
    if count > 0 then System.arraycopy(pending, 1, pending, 0, count)
    b

  private def matches: Boolean =
    var i = 0
    while i < count && pending(i) == marker(i) do i += 1
    i == count

  override def read(): Int =
    if count == 0
    then
      val b = pull()
      if b != 13 then return b
      pending(0) = 13
      count = 1
    while matches do
      if count == marker.length
      then
        if local then throw NeedMore
        exception()
      val b = pull()
      if b < 0 then return shift()
      pending(count) = b.toByte
      count += 1
    shift()

  override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
    var n = 0
    while n < length do
      val b = read()
      if b < 0 then return if n == 0 then -1 else n
      bytes(offset + n) = b.toByte
      n += 1
    n

  private def exception(): Nothing =
    val trailer = s" $tag\r\n__exception__\r\n".getBytes(US_ASCII)
    val data    = new ByteArrayOutputStream()
    var matched = 0
    while matched < trailer.length && data.size() < 16384 do
      val b = pull()
      if b < 0 then throw ProtocolError("Truncated HTTP exception")
      data.write(b)
      if b == trailer(matched) then matched += 1
      else matched = if b == trailer(0) then 1 else 0
    if matched != trailer.length then throw ProtocolError("Invalid HTTP exception trailer")
    val bytes   = data.toByteArray
    val end     = bytes.length - trailer.length
    var start   = end
    while start > 0 && bytes(start - 1) >= 48 && bytes(start - 1) <= 57 do start -= 1
    val size    = new String(bytes, start, end - start, US_ASCII).toIntOption
    if start < 1 || bytes(start - 1) != 10 || !size.contains(start) then throw ProtocolError("Invalid HTTP exception length")
    val message = new String(bytes, 0, start - 1, UTF_8)
    val code    = message.stripPrefix("Code: ").takeWhile(_.isDigit).toIntOption.getOrElse(throw ProtocolError("Invalid HTTP exception code"))
    throw HttpError(id, code, message)
  end exception
