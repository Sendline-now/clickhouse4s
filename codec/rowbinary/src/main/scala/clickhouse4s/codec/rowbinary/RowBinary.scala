package clickhouse4s.codec.rowbinary

import java.io.InputStream

import clickhouse4s.codec.*

final case class RowLimits(maxBytes: Int = 67108864, maxColumns: Int = 4096, maxStringBytes: Int = 8388608, maxElements: Int = 1048576):
  require(maxBytes > 0 && maxColumns > 0 && maxStringBytes > 0 && maxElements > 0)

private[clickhouse4s] final class RowBinary(input: InputStream, limits: RowLimits):
  private val in            = new BinaryInput(input, limits.maxBytes)
  private val size          = in.count(limits.maxColumns)
  if size == 0 then throw CodecError("Empty RowBinary header")
  private val names         = Vector.fill(size)(in.metadata())
  val fields: Vector[Field] = names.map(name => Field(name, DataType.parse(in.metadata())))
  private val current       = new Array[Any](size)
  private val columns       = Array.tabulate[Int => Any](size)(i => _ => current(i))
  private var remaining     = 0

  def hasNext: Boolean = in.hasData

  def read[A](projection: Projection[A]): A =
    advance()
    projection.at(columns, 0)

  def apply(index: Int): Any = current(index)

  def advance(): Unit =
    in.resetLimit()
    remaining = limits.maxElements
    var i = 0
    while i < size do
      current(i) = value(fields(i).dataType)
      i += 1

  private def value(t: DataType): Any = t.logical match
    case DataType.Nullable(inner) => if in.bool() then null else value(inner)
    case DataType.Array(inner)    =>
      val count = in.count(remaining)
      remaining -= count
      Vector.fill(count)(value(inner))
    case DataType.Map(k, v)       =>
      val count = in.count(remaining)
      remaining -= count
      Vector.fill(count)(Array[Any](value(k), value(v)))
    case DataType.Tuple(types)    => Array.tabulate[Any](types.length)(i => value(types(i)))
    case scalar                   => Scalar.read(in, scalar, limits.maxStringBytes)

private[clickhouse4s] object RowBinary:
  def write[A](out: BinaryOutput, fields: Vector[Field], encoder: RowEncoder[A], rows: Vector[A]): Unit =
    require(fields.nonEmpty && fields.length == encoder.fields.length)
    out.unsigned(fields.length.toLong)
    fields.foreach(f => out.string(f.name))
    fields.foreach(f => out.string(f.dataType.sql))
    var index = 0
    rows.foreach { row =>
      var i = 0
      while i < fields.length do
        try writeValue(out, fields(i).dataType, encoder.field(row, i))
        catch case e: CodecError => throw WriteError.at(fields(i), index, e)
        i += 1
      index += 1
    }

  private def writeValue(out: BinaryOutput, t: DataType, value: Any): Unit = t.logical match
    case DataType.Nullable(inner) =>
      if value == null then out.byte(1)
      else
        out.byte(0)
        writeValue(out, inner, value)
    case DataType.Array(inner)    =>
      val values = value.asInstanceOf[Vector[Any]]
      out.unsigned(values.length.toLong)
      values.foreach(v => writeValue(out, inner, v))
    case DataType.Map(k, v)       =>
      val pairs = value.asInstanceOf[Vector[Array[Any]]]
      out.unsigned(pairs.length.toLong)
      pairs.foreach { pair =>
        writeValue(out, k, pair(0))
        writeValue(out, v, pair(1))
      }
    case DataType.Tuple(types)    =>
      val elems = value.asInstanceOf[Array[Any]]
      types.indices.foreach(i => writeValue(out, types(i), elems(i)))
    case scalar                   => Scalar.write(out, scalar, value)
  end writeValue
