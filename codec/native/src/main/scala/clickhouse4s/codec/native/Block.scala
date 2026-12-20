package clickhouse4s.codec.native

import java.util.UUID
import java.time.{Instant, LocalDate}
import java.net.{Inet4Address, Inet6Address, InetAddress}

import scala.collection.immutable.ArraySeq

import clickhouse4s.codec.*

final case class BlockLimits(
    maxBytes: Int = 64 * 1024 * 1024,
    maxRows: Int = 1048576,
    maxColumns: Int = 4096,
    maxStringBytes: Int = 8 * 1024 * 1024,
    maxDecodedBytes: Long = 256L * 1024 * 1024
):
  require(maxBytes > 0 && maxRows > 0 && maxColumns > 0 && maxStringBytes > 0 && maxDecodedBytes > 0)

private[clickhouse4s] final class Block(val fields: Vector[Field], val rows: Int, val columns: Array[Column])

private[clickhouse4s] object Block:
  def read(in: BinaryInput, limits: BlockLimits = BlockLimits()): Block =
    var n       = in.count(2)
    while n > 0 do
      if n == 1
      then
        val _ = in.bool()
      else
        val _ = in.int()
      n = in.count(2)
    val size    = in.count(limits.maxColumns)
    val rows    = in.count(limits.maxRows)
    if size == 0 && rows != 0 then throw CodecError("Rows without columns")
    in.check(size.toLong * 3)
    val columns = new Array[Column](size)
    val reader  = new ColumnReader(in, limits)
    val fields  = Vector.tabulate(size) { i =>
      val name = in.metadata()
      val tpe  = DataType.parse(in.metadata())
      if in.byte() != 0 then throw CodecError("Unsupported custom serialization")
      if rows > 0
      then
        reader.prefix(tpe)
        columns(i) = reader.read(tpe, rows)
      Field(name, tpe)
    }
    new Block(fields, rows, columns)
  end read

  def header(out: BinaryOutput, columns: Int, rows: Int): Unit =
    out.unsigned(1)
    out.byte(0)
    out.unsigned(2)
    out.int(-1)
    out.unsigned(0)
    out.unsigned(columns.toLong)
    out.unsigned(rows.toLong)

  def write[A](out: BinaryOutput, fields: Vector[Field], encoder: RowEncoder[A], rows: Vector[A], limits: BlockLimits = BlockLimits()): Unit =
    require(rows.length <= limits.maxRows && fields.length <= limits.maxColumns, "Batch too large")
    header(out, fields.length, rows.length)
    val items = rows.toArray[Any]
    fields.indices.foreach { i =>
      val field = fields(i)
      out.string(field.name)
      out.string(field.dataType.sql)
      out.byte(0)
      if rows.nonEmpty
      then
        ColumnWriter.prefix(out, field.dataType)
        var row = 0
        try
          ColumnWriter.write(
            limits,
            out,
            field.dataType,
            rows.length,
            j => {
              row = j
              encoder.field(items(j).asInstanceOf[A], i)
            }
          )
        catch
          case e: ColumnWriter.InvalidRow => throw WriteError.at(field.copy(dataType = e.dataType), e.index, e.error)
          case e: CodecError              => throw WriteError.at(field, row, e)
    }

private final class ColumnReader(in: BinaryInput, limits: BlockLimits):
  private var budget = limits.maxDecodedBytes

  private def reserve(n: Int, width: Int): Unit =
    val bytes = n.toLong * width
    if bytes > budget then throw CodecError("Decoded block byte limit exceeded")
    budget -= bytes
  def prefix(t: DataType): Unit                 = t match
    case DataType.NamedTuple(_) | DataType.Nested(_) => prefix(t.logical)
    case DataType.JSON                               => if in.long() != 1L then throw CodecError("Expected Native JSON string serialization")
    case DataType.Tuple(types)                       => types.foreach(prefix)
    case DataType.Map(k, v)                          =>
      prefix(k)
      prefix(v)
    case DataType.LowCardinality(_)                  => if in.long() != 1L then throw CodecError("Unknown dictionary version")
    case DataType.Array(inner)                       => prefix(inner)
    case DataType.Nullable(inner)                    => prefix(inner)
    case _                                           => ()

  private def bounded(n: Long): Int =
    if n < 0 || n > Int.MaxValue then throw CodecError("Invalid column size")
    n.toInt

  private def dense[A: scala.reflect.ClassTag](n: Int)(value: => A): Column =
    val array = Array.fill(n)(value)
    i => array(i)

  private def fixed(n: Int, width: Int): java.nio.ByteBuffer =
    val length = n.toLong * width
    in.check(length)
    val bytes  = new Array[Byte](length.toInt)
    in.readFully(bytes, 0, bytes.length)
    java.nio.ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN)

  def read(t: DataType, n: Int): Column =
    val width = t match
      case DataType.Int8 | DataType.Bool | DataType.Nullable(_)                                                 => 1
      case DataType.Int16 | DataType.UInt8                                                                      => 2
      case DataType.Int32 | DataType.UInt16 | DataType.Float32 | DataType.Array(_) | DataType.LowCardinality(_) => 4
      case DataType.Int64 | DataType.UInt32 | DataType.UInt64 | DataType.Float64                                => 8
      case DataType.Decimal(_, _)                                                                               => 96
      case _                                                                                                    => 40
    reserve(n, width)
    in.check(n.toLong)
    t match
      case DataType.Enumeration(layout)                                          => dense(n)(layout.read(in))
      case DataType.Nothing                                                      =>
        var i = 0
        while i < n do
          if in.byte() != 48 then throw CodecError("Invalid Nothing placeholder")
          i += 1
        _ => null
      case DataType.FixedString(size)                                            =>
        if size > limits.maxStringBytes then throw CodecError("FixedString too large")
        reserve(n, size)
        in.check(size.toLong * n)
        dense(n) {
          val bytes = new Array[Byte](size)
          in.readFully(bytes, 0, size)
          new Bytes(bytes)
        }
      case DataType.IPv4                                                         =>
        dense(n) {
          val bits = in.int()
          InetAddress.getByAddress(Array((bits >>> 24).toByte, (bits >>> 16).toByte, (bits >>> 8).toByte, bits.toByte)).asInstanceOf[Inet4Address]
        }
      case DataType.IPv6                                                         => dense(n)(Inet6Address.getByAddress(null, Array.fill[Byte](16)(in.byte().toByte), -1))
      case DataType.UInt128 | DataType.UInt256                                   =>
        val bytes = if t == DataType.UInt128 then 16 else 32
        dense(n)(Numbers.integer(in, bytes, unsigned = true))
      case DataType.Int128 | DataType.Int256                                     =>
        val bytes = if t == DataType.Int128 then 16 else 32
        dense(n)(Numbers.integer(in, bytes))
      case DataType.Map(k, v)                                                    => read(DataType.Array(DataType.Tuple(Vector(k, v))), n)
      case DataType.Tuple(types)                                                 =>
        val columns = types.iterator.map(tpe => read(tpe, n)).toArray
        i =>
          val tuple = new Array[Any](columns.length)
          var j     = 0
          while j < tuple.length do
            tuple(j) = columns(j)(i)
            j += 1
          tuple
      case DataType.Int8                                                         =>
        val data = fixed(n, 1)
        i => data.get(i * 1)
      case DataType.Int16                                                        =>
        val data = fixed(n, 2)
        i => data.getShort(i * 2)
      case DataType.Int32                                                        =>
        val data = fixed(n, 4)
        i => data.getInt(i * 4)
      case DataType.Int64 | DataType.UInt64                                      =>
        val data = fixed(n, 8)
        i => data.getLong(i * 8)
      case DataType.UInt8                                                        =>
        val data = fixed(n, 1)
        i => (data.get(i * 1) & 255).toShort
      case DataType.UInt16                                                       =>
        val data = fixed(n, 2)
        i => data.getShort(i * 2) & 65535
      case DataType.UInt32                                                       =>
        val data = fixed(n, 4)
        i => data.getInt(i * 4).toLong & 0xffffffffL
      case DataType.Float32                                                      =>
        val data = fixed(n, 4)
        i => data.getFloat(i * 4)
      case DataType.Float64                                                      =>
        val data = fixed(n, 8)
        i => data.getDouble(i * 8)
      case DataType.Bool                                                         => dense(n)(in.bool())
      case DataType.NamedTuple(_) | DataType.Nested(_)                           => read(t.logical, n)
      case DataType.AggregateFunction(_, _) | DataType.Time | DataType.Time64(_) => dense(n)(Scalar.read(in, t, limits.maxStringBytes))
      case DataType.String | DataType.JSON                                       =>
        dense(n) {
          val value = in.payload(limits.maxStringBytes)
          reserve(value.length, 2)
          value
        }
      case DataType.Date                                                         => dense(n)(LocalDate.ofEpochDay(in.short().toLong))
      case DataType.Date32                                                       => dense(n)(LocalDate.ofEpochDay(in.int().toLong))
      case DataType.DateTime(_)                                                  => dense(n)(Instant.ofEpochSecond(in.int().toLong & 0xffffffffL))
      case DataType.DateTime64(p, _)                                             => dense(n)(Numbers.instant(in.long(), p))
      case DataType.Decimal(p, scale)                                            => dense(n)(Numbers.decimal(in, p, scale))
      case DataType.UUID                                                         => dense(n)(new UUID(in.long(), in.long()))
      case DataType.Nullable(inner)                                              =>
        val nulls  = Array.fill(n)(in.bool())
        val values = read(inner, n)
        i => if nulls(i) then null else values(i)
      case DataType.Array(inner)                                                 =>
        val offsets = new Array[Int](n)
        var last    = 0
        var row     = 0
        while row < n do
          val end = bounded(in.long())
          if end < last then throw CodecError("Decreasing array offset")
          last = end
          offsets(row) = end
          row += 1
        val values  = read(inner, last)
        i =>
          val start = if i == 0 then 0 else offsets(i - 1)
          val size  = offsets(i) - start
          if size == 0
          then Vector.empty
          else
            val items = new Array[AnyRef](size)
            var j     = 0
            while j < size do
              items(j) = values(start + j).asInstanceOf[AnyRef]
              j += 1
            Vector.from(ArraySeq.unsafeWrapArray(items))
      case DataType.LowCardinality(inner)                                        => dictionary(inner, n)
  end read

  private def dictionary(inner: DataType, n: Int): Column =
    if n == 0 then return _ => throw CodecError("Empty dictionary")
    val meta     = in.long()
    if (meta & ~3L) != 0x600L then throw CodecError("Unsupported dictionary flags")
    val count    = bounded(in.long())
    val actual   = inner match
      case DataType.Nullable(base) => base
      case _                       => inner
    val nullable = actual != inner
    val values   = read(actual, count)
    if in.long() != n.toLong then throw CodecError("Dictionary key count mismatch")
    val width    = (meta & 3L).toInt
    val keys     = new Array[Int](n)
    var row      = 0
    while row < n do
      val index = width match
        case 0 => in.byte()
        case 1 => in.short()
        case 2 => in.int()
        case _ => bounded(in.long())
      if index < 0 || index >= count then throw CodecError("Invalid dictionary key")
      keys(row) = index
      row += 1
    i => if nullable && keys(i) == 0 then null else values(keys(i))
  end dictionary
