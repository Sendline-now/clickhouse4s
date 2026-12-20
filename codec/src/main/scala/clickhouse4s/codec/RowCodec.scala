package clickhouse4s.codec

import java.nio.charset.CharacterCodingException

import scala.deriving.Mirror
import scala.compiletime.constValueTuple

trait RowDecoder[A]:
  self =>
  def fields: Vector[Field]
  private[clickhouse4s] def positional: Boolean
  private[clickhouse4s] def value(index: Int, raw: Any): Any
  private[clickhouse4s] def construct(row: Product): A

  final def map[B](f: A => B): RowDecoder[B] = new RowDecoder[B]:
    def fields                           = self.fields
    def positional                       = self.positional
    def value(index: Int, raw: Any): Any = self.value(index, raw)
    def construct(row: Product): B       = f(self.construct(row))

  private[clickhouse4s] final def bind(header: Vector[Field], naming: String => String): Projection[A] =
    val layout  = if positional then fields else fields.map(f => f.copy(name = naming(f.name)))
    if positional && header.size != 1 && fields.head.dataType.isInstanceOf[DataType.Tuple]
    then throw CodecError("A Scala tuple expects one Tuple column. Use a case class for multiple columns")
    val names   = header.map(_.name)
    if layout.length != header.length || names.distinct.length != names.length || layout.distinctBy(_.name).length != layout.length
    then throw CodecError("Unexpected column count or duplicate column name")
    val indices = Array.tabulate(layout.length) { i =>
      val expected = layout(i)
      val j        = if positional then i else names.indexOf(expected.name)
      if j < 0 then throw CodecError(s"Missing column ${expected.name}")
      val actual   = header(j)
      if !actual.dataType.accepts(expected.dataType)
      then throw CodecError(s"${actual.name} expected ${expected.dataType.sql}, received ${actual.dataType.sql}")
      j
    }
    new Projection(this, indices, header)
  end bind

object RowDecoder:
  given single: [A] => (codec: ValueCodec[A]) => RowDecoder[A] = new RowDecoder[A]:
    val fields                           = Vector(Field("", codec.dataType))
    val positional                       = true
    def value(index: Int, raw: Any): Any = codec.decode(raw)
    def construct(row: Product): A       = row.productElement(0).asInstanceOf[A]

  inline def derived[A](using m: Mirror.ProductOf[A]): RowDecoder[A] = RowCodec.derived[A]

trait RowEncoder[A]:
  self =>
  def fields: Vector[Field]
  private[clickhouse4s] def directFields: Boolean = false
  private[clickhouse4s] def field(value: A, index: Int): Any

  final def contramap[B](f: B => A): RowEncoder[B] = new RowEncoder[B]:
    def fields                           = self.fields
    def field(value: B, index: Int): Any = self.field(f(value), index)

object RowEncoder:
  inline def derived[A](using m: Mirror.ProductOf[A]): RowEncoder[A] = RowCodec.derived[A]

trait RowCodec[A] extends RowDecoder[A], RowEncoder[A]

object RowCodec:
  inline def derived[A](using m: Mirror.ProductOf[A]): RowCodec[A] =
    product(m, constValueTuple[m.MirroredElemLabels].toArray.map(_.toString), ValueCodec.members[m.MirroredElemTypes])

  @scala.annotation.publicInBinary
  private[codec] def product[A](mirror: Mirror.ProductOf[A], names: Array[String], values: Array[ValueCodec[?]]): RowCodec[A] = new RowCodec[A]:
    val fields                           = Vector.tabulate(names.length)(i => Field(names(i), values(i).dataType))
    val positional                       = false
    override def directFields            = true
    def field(value: A, index: Int): Any = values(index).asInstanceOf[ValueCodec[Any]].encode(value.asInstanceOf[Product].productElement(index))
    def value(index: Int, raw: Any): Any = values(index).decode(raw)
    def construct(row: Product): A       = mirror.fromProduct(row)

private[clickhouse4s] abstract class Column:
  def apply(index: Int): Any

private[clickhouse4s] final class Projection[A](decoder: RowDecoder[A], indices: Array[Int], header: Vector[Field]) extends Product:
  private var columns: Array[Column]         = Array.empty
  private var offset                         = 0
  def canEqual(that: Any): Boolean           = false
  def productArity: Int                      = indices.length
  def productElement(index: Int): Any        =
    val i = indices(index)
    try decoder.value(index, columns(i)(offset))
    catch case _: CharacterCodingException => throw CodecError(s"Invalid UTF-8 in column ${header(i).name}")
  def at(data: Array[Column], index: Int): A =
    columns = data
    offset = index
    decoder.construct(this)
