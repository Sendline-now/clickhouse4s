package clickhouse4s.codec.rowbinary

import java.io.InputStream

import scala.collection.immutable.ArraySeq

import clickhouse4s.codec.*

final case class RowLimits(maxBytes: Int = 67108864, maxColumns: Int = 4096, maxStringBytes: Int = 8388608, maxElements: Int = 1048576):
  require(maxBytes > 0 && maxColumns > 0 && maxStringBytes > 0 && maxElements > 0)

private[clickhouse4s] final class RowBinary(input: InputStream, limits: RowLimits):
  private val in            = new BinaryInput(input, limits.maxBytes)
  private val size          = in.count(limits.maxColumns)
  if size == 0 then throw CodecError("Empty RowBinary header")
  private val names         = Vector.fill(size)(in.metadata())
  val fields: Vector[Field] = names.map(name => Field(name, DataType.parse(in.metadata())))
  private val readers       = Array.tabulate(size)(i => reader(fields(i).dataType))
  private val current       = new Array[Any](size)
  private val columns       = Array.tabulate[Column](size)(i => _ => current(i))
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
      current(i) = readers(i).read()
      i += 1

  private def reader(t: DataType): Cell = t.logical match
    case DataType.Nullable(inner)         =>
      val present = reader(inner)
      () => if in.bool() then null else present.read()
    case DataType.Array(inner)            =>
      val element = reader(inner)
      () => several(element)
    case DataType.Map(k, v)               =>
      val key   = reader(k)
      val value = reader(v)
      val entry = new Cell:
        def read(): Any = Array[Any](key.read(), value.read())
      () => several(entry)
    case DataType.Tuple(types)            =>
      val members = types.iterator.map(reader).toArray
      () =>
        val tuple = new Array[Any](members.length)
        var i     = 0
        while i < tuple.length do
          tuple(i) = members(i).read()
          i += 1
        tuple
    case DataType.String | DataType.JSON  => () => in.payload(limits.maxStringBytes)
    case DataType.Int64 | DataType.UInt64 => () => in.long()
    case DataType.Int32                   => () => in.int()
    case DataType.Float64                 => () => java.lang.Double.longBitsToDouble(in.long())
    case DataType.Bool                    => () => in.bool()
    case scalar                           => () => Scalar.read(in, scalar, limits.maxStringBytes)

  private def several(element: Cell): Vector[Any] =
    val count = in.count(remaining)
    remaining -= count
    if count == 0
    then Vector.empty
    else
      val items = new Array[AnyRef](count)
      var i     = 0
      while i < count do
        items(i) = element.read().asInstanceOf[AnyRef]
        i += 1
      Vector.from(ArraySeq.unsafeWrapArray(items))
  end several

private abstract class Cell:
  def read(): Any

private[clickhouse4s] object RowBinary:
  private val Small = 32

  def write[A](out: BinaryOutput, fields: Vector[Field], encoder: RowEncoder[A], rows: Vector[A]): Unit =
    require(fields.nonEmpty && fields.length == encoder.fields.length)
    out.unsigned(fields.length.toLong)
    fields.foreach(f => out.string(f.name))
    fields.foreach(f => out.string(f.dataType.sql))
    val writers = Array.tabulate(fields.length)(i => writer(fields(i).dataType))
    var index   = 0
    rows.foreach { row =>
      var i = 0
      while i < writers.length do
        try writers(i)(out, encoder.field(row, i))
        catch case e: CodecError => throw WriteError.at(fields(i), index, e)
        i += 1
      index += 1
    }
  end write

  private def writer(t: DataType): Scalar.Writer = t.logical match
    case DataType.Nullable(inner) =>
      val present = writer(inner)
      (out, value) =>
        if value == null then out.byte(1)
        else
          out.byte(0)
          present(out, value)
    case DataType.Array(inner)    =>
      val element = writer(inner)
      (out, value) =>
        val values = value.asInstanceOf[Vector[Any]]
        val length = values.length
        out.unsigned(length.toLong)
        if length > Small then values.foreach(v => element(out, v))
        else
          var i = 0
          while i < length do
            element(out, values(i))
            i += 1
    case DataType.Map(k, v)       =>
      val key   = writer(k)
      val entry = writer(v)
      (out, value) =>
        val pairs = value.asInstanceOf[Vector[Array[Any]]]
        out.unsigned(pairs.length.toLong)
        pairs.foreach { pair =>
          key(out, pair(0))
          entry(out, pair(1))
        }
    case DataType.Tuple(types)    =>
      val elements = types.iterator.map(writer).toArray
      (out, value) =>
        val elems = value.asInstanceOf[Array[Any]]
        var i     = 0
        while i < elements.length do
          elements(i)(out, elems(i))
          i += 1
    case scalar                   => Scalar.writer(scalar)
  end writer
