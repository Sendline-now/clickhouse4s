package clickhouse4s.codec

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.charset.CharacterCodingException
import java.io.{ByteArrayOutputStream, EOFException, InputStream}

private[clickhouse4s] final class BinaryInput(in: InputStream, maxBytes: Int):
  private var remaining        = maxBytes
  private var budget           = Long.MaxValue
  def bound(bytes: Int): Unit  = budget = bytes.toLong
  def unbound(): Unit          = budget = Long.MaxValue
  def resetLimit(): Unit       = remaining = math.min(maxBytes.toLong, budget).toInt
  def check(count: Long): Unit =
    if count < 0 || count > remaining then throw CodecError("Wire size limit exceeded")

  private var pending  = -1
  def hasData: Boolean =
    if pending < 0 then pending = in.read()
    pending >= 0

  def byte(): Int =
    if remaining == 0 then throw CodecError("Wire size limit exceeded")
    budget -= 1
    remaining -= 1
    val n =
      if pending < 0 then in.read()
      else
        val value = pending
        pending = -1
        value
    if n < 0 then throw EOFException("Truncated response")
    n

  def bool(): Boolean = byte() match
    case 0 => false
    case 1 => true
    case _ => throw CodecError("Invalid boolean")

  def short(): Int = byte() | (byte() << 8)
  def int(): Int   = short() | (short() << 16)
  def long(): Long = (int().toLong & 0xffffffffL) | (int().toLong << 32)

  def unsigned(): Long =
    var bits  = 0L
    var shift = 0
    var b     = 0
    while
      b = byte()
      if shift == 63 && b > 1 then throw CodecError("Invalid VarUInt")
      bits |= (b & 127).toLong << shift
      shift += 7
      b >= 128
    do ()
    bits

  def count(limit: Int): Int =
    val n = unsigned()
    if n < 0 || n > limit then throw CodecError(s"Size exceeds $limit")
    n.toInt

  def payload(limit: Int): Bytes =
    val n     = count(limit)
    check(n)
    val bytes = new Array[Byte](n)
    readFully(bytes, 0, n)
    new Bytes(bytes)

  def readFully(bytes: Array[Byte], start: Int, n: Int): Unit =
    check(n)
    budget -= n
    remaining -= n
    var offset = start
    if pending >= 0 && n > 0 then
      bytes(offset) = pending.toByte
      pending = -1
      offset += 1
    while offset < start + n do
      val bytesRead = in.read(bytes, offset, start + n - offset)
      if bytesRead <= 0 then throw EOFException("Truncated string")
      offset += bytesRead

  def metadata(): String = string(1024 * 1024)

  def string(limit: Int = 8388608): String =
    val bytes = payload(limit)
    if bytes.length == 0 then ""
    else
      try bytes.utf8
      catch case _: CharacterCodingException => throw CodecError("Invalid UTF-8 in protocol metadata")

private[clickhouse4s] final class BatchOverflow extends RuntimeException("Encoded batch exceeds limit")

private[clickhouse4s] final class BinaryOutput(limit: Int, batching: Boolean = false) extends ByteArrayOutputStream(256):
  private def overflow(): Nothing =
    if batching then throw new BatchOverflow
    throw CodecError("Encoded data exceeds limit")

  def checkSpace(n: Int): Unit =
    if n > limit - count then overflow()

  def raw(bytes: Array[Byte]): Unit =
    if bytes.length > limit - count then overflow()
    write(bytes, 0, bytes.length)

  def sizeInBytes: Int       = count
  def bytes: Array[Byte]     = buf
  def byte(value: Int): Unit =
    if count >= limit then overflow()
    if count < buf.length
    then
      buf(count) = value.toByte
      count += 1
    else write(value)

  def short(value: Int): Unit =
    byte(value)
    byte(value >>> 8)

  def int(value: Int): Unit =
    short(value)
    short(value >>> 16)

  def long(value: Long): Unit =
    int(value.toInt)
    int((value >>> 32).toInt)

  def unsigned(value: Long): Unit =
    var n = value
    while (n & ~127L) != 0 do
      byte(n.toInt | 128)
      n >>>= 7
    byte(n.toInt)

  def string(value: String): Unit =
    if value.length > limit - count then overflow()
    var i    = 0
    while i < value.length do
      val c = value.charAt(i)
      if Character.isSurrogate(c)
      then
        if i + 1 >= value.length || !Character.isSurrogatePair(c, value.charAt(i + 1)) then throw CodecError("Invalid Unicode")
        i += 1
      i += 1
    val data = value.getBytes(UTF_8)
    unsigned(data.length.toLong)
    if data.length > limit - count then overflow()
    write(data, 0, data.length)
