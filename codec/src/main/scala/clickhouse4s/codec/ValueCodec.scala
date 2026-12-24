package clickhouse4s.codec

import java.util.UUID
import java.time.{Instant, LocalDate}
import java.net.{Inet4Address, Inet6Address}

import scala.quoted.*
import scala.compiletime.asMatchable
import scala.collection.immutable.ArraySeq

trait ValueDecoder[A]:
  def dataType: DataType
  private[clickhouse4s] def decode(value: Any): A

trait ValueEncoder[A]:
  def dataType: DataType
  private[clickhouse4s] def encode(value: A): Any

trait ValueCodec[A] extends ValueDecoder[A], ValueEncoder[A]:
  self =>
  final def emap[B](read: A => Either[String, B])(write: B => A): ValueCodec[B] =
    imap(value => read(value).fold(message => throw CodecError(message), identity))(write)

  final def imap[B](read: A => B)(write: B => A): ValueCodec[B] =
    ValueCodec.instance(dataType)(v => read(self.decode(v)), b => self.encode(write(b)))

object ValueCodec:
  private def instance[A](t: DataType)(read: Any => A, write: A => Any): ValueCodec[A] = new ValueCodec[A]:
    val dataType              = t
    def decode(value: Any): A = read(value)
    def encode(value: A): Any =
      if value == null then throw CodecError("Unexpected null")
      write(value)

  private def scalar[A](t: DataType): ValueCodec[A] = instance[A](t)(_.asInstanceOf[A], identity)

  inline def derived[A <: scala.reflect.Enum](using m: scala.deriving.Mirror.SumOf[A]): ValueCodec[A] =
    val names = scala.compiletime.constValueTuple[m.MirroredElemLabels].toArray.map(_.toString)
    val cases = scala.compiletime.summonAll[Tuple.Map[m.MirroredElemTypes, ValueOf]]
    enumCodec[A](names, cases.productIterator.map(_.asInstanceOf[ValueOf[A]].value).toVector)

  @scala.annotation.publicInBinary
  private[codec] def enumCodec[A <: scala.reflect.Enum](names: Array[String], cases: Vector[A]): ValueCodec[A] =
    val labels = names.iterator.zip(cases).toMap
    stringCodec.emap[A](text => labels.get(text).toRight("Unknown enum label"))(value => names(value.ordinal))

  given aggregateCodec: [S <: String & Singleton] => (signature: ValueOf[S]) => ValueCodec[AggregateState[S]] =
    val tpe = DataType.parse(s"AggregateFunction(${signature.value})")
    instance[AggregateState[S]](tpe)(v => new AggregateState[S](v.asInstanceOf[Bytes]), _.bytes)

  given durationCodec: ValueCodec[java.time.Duration]    = scalar(DataType.Time)
  given jsonCodec: ValueCodec[Json]                      = instance[Json](DataType.JSON)(v => Json(stringCodec.decode(v)), _.text)
  given ipv4Codec: ValueCodec[Inet4Address]              = scalar(DataType.IPv4)
  given ipv6Codec: ValueCodec[Inet6Address]              = scalar(DataType.IPv6)
  given bytesCodec: ValueCodec[Bytes]                    = scalar(DataType.FixedString(0))
  given bigIntCodec: ValueCodec[BigInt]                  = scalar(DataType.Int256)
  given byteCodec: ValueCodec[Byte]                      = scalar(DataType.Int8)
  given shortCodec: ValueCodec[Short]                    = scalar(DataType.Int16)
  given intCodec: ValueCodec[Int]                        = scalar(DataType.Int32)
  given longCodec: ValueCodec[Long]                      = scalar(DataType.Int64)
  given floatCodec: ValueCodec[Float]                    = scalar(DataType.Float32)
  given doubleCodec: ValueCodec[Double]                  = scalar(DataType.Float64)
  given boolCodec: ValueCodec[Boolean]                   = scalar(DataType.Bool)
  given stringCodec: ValueCodec[String]                  = text(false)
  val replacingUtf8: ValueCodec[String]                  = text(true)
  private def text(replace: Boolean): ValueCodec[String] =
    instance[String](DataType.String)(
      _.asMatchable match
        case bytes: Bytes => if replace then bytes.utf8Replacing else bytes.utf8
        case s: String    => s
        case _            => throw CodecError("Expected text")
      ,
      identity
    )

  def truncateInstant(precision: Int): ValueCodec[Instant] =
    require(precision >= 0 && precision <= 9)
    val unit = math.pow(10, 9 - precision).toInt
    instance[Instant](DataType.DateTime(None))(_.asInstanceOf[Instant], v => v.minusNanos(v.getNano % unit))
  given uuidCodec: ValueCodec[UUID]                        = scalar(DataType.UUID)
  given instantCodec: ValueCodec[Instant]                  = scalar(DataType.DateTime(None))
  given decimalCodec: ValueCodec[BigDecimal]               = scalar(DataType.Decimal(76, 0))
  given dateCodec: ValueCodec[LocalDate]                   = scalar(DataType.Date)
  given uint8Codec: ValueCodec[UInt8]                      = scalar(DataType.UInt8)
  given uint16Codec: ValueCodec[UInt16]                    = scalar(DataType.UInt16)
  given uint32Codec: ValueCodec[UInt32]                    = scalar(DataType.UInt32)
  given uint64Codec: ValueCodec[UInt64]                    = scalar(DataType.UInt64)

  val uint64AsLong: ValueCodec[Long] = uint64Codec.emap(_.toLongExact.left.map(_.detail))(UInt64.apply)

  given uint128Codec: ValueCodec[UInt128] = scalar(DataType.UInt128)
  given uint256Codec: ValueCodec[UInt256] = scalar(DataType.UInt256)

  given listCodec: [A] => (inner: ValueCodec[A]) => ValueCodec[List[A]] =
    instance(DataType.Array(inner.dataType))(unpacked(inner), packed(inner))

  private def unpacked[A](inner: ValueCodec[A])(raw: Any): List[A] =
    val values = raw.asInstanceOf[Vector[Any]]
    var list   = List.empty[A]
    var i      = values.length - 1
    while i >= 0 do
      list = inner.decode(values(i)) :: list
      i -= 1
    list

  private def packed[A](inner: ValueCodec[A])(values: List[A]): Vector[Any] =
    if values.isEmpty then Vector.empty
    else
      val encoded = new Array[AnyRef](values.length)
      var rest    = values
      var i       = 0
      while i < encoded.length do
        encoded(i) = inner.encode(rest.head).asInstanceOf[AnyRef]
        rest = rest.tail
        i += 1
      Vector.from(ArraySeq.unsafeWrapArray(encoded))

  given immutableMapCodec: [K, V] => (key: ValueCodec[K], value: ValueCodec[V]) => ValueCodec[Map[K, V]] =
    mapCodec[K, V].imap { pairs =>
      val map = pairs.entries.toMap
      if map.size != pairs.entries.size then throw CodecError("Duplicate keys require MapEntries")
      map
    }(map => MapEntries(map.iterator.toVector))

  given optionCodec: [A] => (inner: ValueCodec[A]) => ValueCodec[Option[A]] =
    instance(DataType.Nullable(inner.dataType))(v => if v == null then None else Some(inner.decode(v)), _.fold[Any](null)(inner.encode))

  given vectorCodec: [A] => (inner: ValueCodec[A]) => ValueCodec[Vector[A]] =
    instance(DataType.Array(inner.dataType))(_.asInstanceOf[Vector[Any]].map(inner.decode), _.map(inner.encode))

  given mapCodec: [K, V] => (key: ValueCodec[K], value: ValueCodec[V]) => ValueCodec[MapEntries[K, V]] =
    instance(DataType.Map(key.dataType, value.dataType))(
      raw => MapEntries(raw.asInstanceOf[Vector[Array[Any]]].map(pair => key.decode(pair(0)) -> value.decode(pair(1)))),
      map => map.entries.map { (k, v) => Array[Any](key.encode(k), value.encode(v)) }
    )

  inline given namedTupleCodec: [N <: Tuple, T <: NonEmptyTuple] => ValueCodec[scala.NamedTuple.NamedTuple[N, T]] =
    named[N, T](scala.compiletime.constValueTuple[N], tuple[T](members[T]))

  @scala.annotation.publicInBinary
  private[codec] def named[N <: Tuple, T <: NonEmptyTuple](names: N, underlying: ValueCodec[T]): ValueCodec[scala.NamedTuple.NamedTuple[N, T]] =
    val types  = underlying.dataType.asInstanceOf[DataType.Tuple].elements
    val fields = types.indices.map(i => Field(names.productElement(i).asInstanceOf[String], types(i))).toVector
    instance[scala.NamedTuple.NamedTuple[N, T]](DataType.NamedTuple(fields))(
      value => underlying.decode(value).asInstanceOf[scala.NamedTuple.NamedTuple[N, T]],
      value => underlying.encode(value.asInstanceOf[T])
    )

  inline given tupleCodec: [T <: NonEmptyTuple] => ValueCodec[T] = tuple[T](members[T])

  private[codec] inline def members[T <: Tuple]: Array[ValueCodec[?]] = ${ deriveMembers[T] }

  @scala.annotation.publicInBinary
  private[codec] def deriveMembers[T <: Tuple: Type](using Quotes): Expr[Array[ValueCodec[?]]] =
    val codecs = TupleTypes.collect[T].map { case '[a] =>
      Expr.summon[ValueCodec[a]].getOrElse(quotes.reflect.report.errorAndAbort(s"Missing ValueCodec[${Type.show[a]}]"))
    }
    '{ Array[ValueCodec[?]](${ Varargs(codecs) }*) }

  @scala.annotation.publicInBinary
  private[codec] def tuple[T <: Tuple](members: Array[ValueCodec[?]]): ValueCodec[T] =
    instance(DataType.Tuple(members.iterator.map(_.dataType).toVector))(
      raw =>
        val values  = raw.asInstanceOf[Array[Any]]
        val decoded = new Array[Object](members.length)
        var i       = 0
        while i < decoded.length do
          decoded(i) = members(i).decode(values(i)).asInstanceOf[Object]
          i += 1
        Tuple.fromArray(decoded).asInstanceOf[T]
      ,
      tuple => Array.tabulate[Any](members.length)(i => members(i).asInstanceOf[ValueCodec[Any]].encode(tuple.productElement(i)))
    )

private[codec] object TupleTypes:
  def collect[T <: Tuple: Type](using Quotes): List[Type[?]] =
    Type.of[T] match
      case '[EmptyTuple]   => Nil
      case '[head *: tail] => Type.of[head] :: collect[tail]
      case _               => quotes.reflect.report.errorAndAbort("Expected a concrete tuple")
