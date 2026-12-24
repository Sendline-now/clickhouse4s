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

  private val word = new Array[Byte](8)

  private def fill(n: Int): Unit =
    if n > remaining then throw CodecError("Wire size limit exceeded")
    budget -= n
    remaining -= n
    var offset = 0
    if pending >= 0
    then
      word(0) = pending.toByte
      pending = -1
      offset = 1
    while offset < n do
      val count = in.read(word, offset, n - offset)
      if count <= 0 then throw EOFException("Truncated response")
      offset += count
  end fill

  private def intAt(i: Int): Int = (word(i) & 255) | ((word(i + 1) & 255) << 8) | ((word(i + 2) & 255) << 16) | (word(i + 3) << 24)

  def short(): Int = byte() | (byte() << 8)

  def int(): Int =
    fill(4)
    intAt(0)

  def long(): Long =
    fill(8)
    (intAt(0).toLong & 0xffffffffL) | (intAt(4).toLong << 32)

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

private[clickhouse4s] final class BinaryOutput(limit: Int, batching: Boolean = false, initial: Int = 256) extends ByteArrayOutputStream(initial):
  private def overflow(): Nothing =
    if batching then throw new BatchOverflow
    throw CodecError("Encoded data exceeds limit")

  private def reserve(n: Int): Unit =
    if n > limit - count then overflow()
    if n > buf.length - count then grow(n)

  private def grow(n: Int): Unit =
    val wanted = math.max(buf.length.toLong * 2, count.toLong + n)
    buf = java.util.Arrays.copyOf(buf, math.min(wanted, Int.MaxValue - 8L).toInt)

  def checkSpace(n: Int): Unit =
    if n > limit - count then overflow()

  def raw(bytes: Array[Byte]): Unit =
    reserve(bytes.length)
    System.arraycopy(bytes, 0, buf, count, bytes.length)
    count += bytes.length

  def sizeInBytes: Int       = count
  def bytes: Array[Byte]     = buf
  def byte(value: Int): Unit =
    reserve(1)
    buf(count) = value.toByte
    count += 1

  def short(value: Int): Unit =
    reserve(2)
    val at = count
    buf(at) = value.toByte
    buf(at + 1) = (value >>> 8).toByte
    count = at + 2

  def int(value: Int): Unit =
    reserve(4)
    val at = count
    buf(at) = value.toByte
    buf(at + 1) = (value >>> 8).toByte
    buf(at + 2) = (value >>> 16).toByte
    buf(at + 3) = (value >>> 24).toByte
    count = at + 4

  def long(value: Long): Unit =
    reserve(8)
    val at = count
    buf(at) = value.toByte
    buf(at + 1) = (value >>> 8).toByte
    buf(at + 2) = (value >>> 16).toByte
    buf(at + 3) = (value >>> 24).toByte
    buf(at + 4) = (value >>> 32).toByte
    buf(at + 5) = (value >>> 40).toByte
    buf(at + 6) = (value >>> 48).toByte
    buf(at + 7) = (value >>> 56).toByte
    count = at + 8

  def unsigned(value: Long): Unit =
    var n = value
    while (n & ~127L) != 0 do
      byte(n.toInt | 128)
      n >>>= 7
    byte(n.toInt)

  def string(value: String): Unit =
    val length = value.length
    if length > limit - count then overflow()
    val start  = count
    unsigned(length.toLong)
    reserve(length)
    val at     = count
    var i      = 0
    while i < length && value.charAt(i) < 128 do
      buf(at + i) = value.charAt(i).toByte
      i += 1
    if i == length then count = at + length
    else
      count = start
      encoded(value)
  end string

  private def encoded(value: String): Unit =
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
    raw(data)
  end encoded

private[clickhouse4s] object BinaryOutput:
  private val MostAhead = 16L * 1024 * 1024

  def sized(limit: Int, batching: Boolean, fields: Vector[Field], rows: Int): BinaryOutput =
    val row   = fields.iterator.map(field => width(field.dataType).toLong).sum
    val bytes = math.min(row * rows + 64L * fields.length + 64L, math.min(limit.toLong, MostAhead))
    new BinaryOutput(limit, batching, math.max(256L, bytes).toInt)

  private def width(t: DataType): Int = t match
    case DataType.Int8 | DataType.UInt8 | DataType.Bool                                                               => 1
    case DataType.Int16 | DataType.UInt16 | DataType.Date | DataType.Enumeration(_) | DataType.LowCardinality(_)      => 2
    case DataType.Int32 | DataType.UInt32 | DataType.Float32 | DataType.Date32 | DataType.DateTime(_) | DataType.IPv4 => 4
    case DataType.Int64 | DataType.UInt64 | DataType.Float64 | DataType.DateTime64(_, _) | DataType.Time64(_)         => 8
    case DataType.UUID | DataType.IPv6 | DataType.Int128 | DataType.UInt128                                           => 16
    case DataType.Int256 | DataType.UInt256                                                                           => 32
    case DataType.Decimal(precision, _)                                                                               =>
      if precision <= 9 then 4 else if precision <= 18 then 8 else if precision <= 38 then 16 else 32
    case DataType.FixedString(size)                                                                                   => size
    case DataType.Nullable(inner)                                                                                     => 1 + width(inner)
    case DataType.Array(inner)                                                                                        => 8 + 2 * width(inner)
    case DataType.Map(key, value)                                                                                     => 8 + 2 * (width(key) + width(value))
    case DataType.Tuple(elements)                                                                                     => elements.iterator.map(width).sum
    case DataType.NamedTuple(_) | DataType.Nested(_)                                                                  => width(t.logical)
    case _                                                                                                            => 16
