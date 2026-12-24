package clickhouse4s.codec.native

import java.util.UUID
import java.time.{Instant, LocalDate}
import java.net.{Inet6Address, InetAddress}

import clickhouse4s.codec.*

private abstract class Cells:
  def apply(index: Int): Any

private object ColumnWriter:
  private val Small = 32

  final class InvalidRow(val index: Int, val dataType: DataType, val error: CodecError) extends scala.util.control.NoStackTrace

  def prefix(out: BinaryOutput, t: DataType): Unit = t match
    case DataType.NamedTuple(_) | DataType.Nested(_) => prefix(out, t.logical)
    case DataType.JSON                               => out.long(1L)
    case DataType.Tuple(types)                       => types.foreach(tpe => prefix(out, tpe))
    case DataType.Map(k, v)                          =>
      prefix(out, k)
      prefix(out, v)
    case DataType.LowCardinality(_)                  => out.long(1)
    case DataType.Nullable(inner)                    => prefix(out, inner)
    case DataType.Array(inner)                       => prefix(out, inner)
    case _                                           => ()

  def write(limits: BlockLimits, out: BinaryOutput, t: DataType, n: Int, get: Cells): Unit = t match
    case DataType.NamedTuple(_) | DataType.Nested(_) => write(limits, out, t.logical, n, get)
    case DataType.Map(k, v)                          => write(limits, out, DataType.Array(DataType.Tuple(Vector(k, v))), n, get)
    case DataType.Tuple(types)                       =>
      val tuples = new Array[Array[Any]](n)
      var i      = 0
      while i < n do
        tuples(i) = get(i).asInstanceOf[Array[Any]]
        i += 1
      types.indices.foreach { index =>
        write(limits, out, types(index), n, i => tuples(i)(index))
      }
    case DataType.Nullable(inner)                    =>
      val values = new Array[Any](n)
      var i      = 0
      while i < n do
        val value = get(i)
        values(i) = value
        out.byte(if value == null then 1 else 0)
        i += 1
      write(limits, out, inner, n, i => if values(i) == null then default(inner) else values(i))
    case DataType.Array(inner)                       =>
      val offsets = out.sizeInBytes
      val vectors = new Array[Vector[Any]](n)
      var count   = 0
      var i       = 0
      while i < n do
        val vector = get(i).asInstanceOf[Vector[Any]]
        if vector.length > limits.maxBytes - count || (count.toLong + vector.length) * 8 > limits.maxDecodedBytes then throw CodecError("Too many array elements")
        count += vector.length
        vectors(i) = vector
        out.long(count.toLong)
        i += 1
      val values  = new Array[Any](count)
      var filled  = 0
      i = 0
      while i < n do
        val vector = vectors(i)
        val length = vector.length
        if length > Small then filled += vector.copyToArray(values, filled)
        else
          var k = 0
          while k < length do
            values(filled + k) = vector(k)
            k += 1
          filled += length
        i += 1
      try write(limits, out, inner, count, i => values(i))
      catch
        case failure: InvalidRow =>
          val bytes = java.nio.ByteBuffer.wrap(out.bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN)
          var row   = 0
          while row < n && bytes.getLong(offsets + 8 * row) <= failure.index do row += 1
          throw new InvalidRow(row, failure.dataType, failure.error)
    case DataType.LowCardinality(inner)              => if n > 0 then dictionary(out, inner, n, get)
    case _                                           =>
      val scalar = Scalar.writer(t)
      var i      = 0
      try
        while i < n do
          scalar(out, get(i))
          i += 1
      catch case e: CodecError => throw new InvalidRow(i, t, e)
  end write

  private def default(t: DataType): Any = t match
    case DataType.Enumeration(layout)                                            => layout.default
    case DataType.FixedString(size)                                              => new Bytes(new Array[Byte](size))
    case DataType.IPv4                                                           => InetAddress.getByAddress(new Array[Byte](4))
    case DataType.IPv6                                                           => Inet6Address.getByAddress(null, new Array[Byte](16), -1)
    case DataType.Int128 | DataType.Int256 | DataType.UInt128 | DataType.UInt256 => BigInt(0)
    case DataType.Time | DataType.Time64(_)                                      => java.time.Duration.ZERO
    case DataType.JSON                                                           => "{}"
    case DataType.String                                                         => ""
    case DataType.DateTime(_) | DataType.DateTime64(_, _)                        => Instant.EPOCH
    case DataType.Decimal(_, _)                                                  => BigDecimal(0)
    case DataType.UUID                                                           => new UUID(0L, 0L)
    case DataType.Date | DataType.Date32                                         => LocalDate.EPOCH
    case DataType.Int8                                                           => 0.toByte
    case DataType.Int16 | DataType.UInt8                                         => 0.toShort
    case DataType.Int32 | DataType.UInt16                                        => 0
    case DataType.Int64 | DataType.UInt64 | DataType.UInt32                      => 0L
    case DataType.Float32                                                        => 0f
    case DataType.Float64                                                        => 0d
    case DataType.Bool                                                           => false
    case _                                                                       => throw CodecError("Unsupported nullable field")

  private def dictionary(out: BinaryOutput, inner: DataType, n: Int, get: Cells): Unit =
    val actual   = inner match
      case DataType.Nullable(base) => base
      case _                       => inner
    val nullable = actual != inner
    val dict     = new java.util.LinkedHashMap[Any, Integer]
    val offset   = if nullable then 1 else 0
    val empty    = default(actual)
    dict.put(empty, offset): Unit
    val keys     = new Array[Int](n)
    var i        = 0
    while i < n do
      val value = get(i)
      if !nullable || value != null
      then
        val known = dict.get(value)
        if known != null then keys(i) = known.intValue
        else
          keys(i) = dict.size + offset
          dict.put(value, keys(i)): Unit
      i += 1
    val count    = dict.size + offset
    val width    = if count <= 256 then 0 else if count <= 65536 then 1 else 2
    out.long(0x600L | width.toLong)
    out.long(count.toLong)
    if nullable then Scalar.write(out, actual, empty)
    dict.forEach { (value, key) =>
      try Scalar.write(out, actual, value)
      catch case e: CodecError => throw new InvalidRow(keys.indexOf(key.intValue).max(0), actual, e)
    }
    out.long(n.toLong)
    keys.foreach { key =>
      if width == 0 then out.byte(key)
      else if width == 1 then out.short(key)
      else out.int(key)
    }
  end dictionary
