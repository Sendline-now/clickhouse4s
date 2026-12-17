package clickhouse4s.codec

import java.util.UUID
import java.time.format.DateTimeFormatter
import java.net.{Inet4Address, Inet6Address}
import java.time.{Instant, LocalDate, ZoneOffset}

import scala.quoted.*
import scala.util.NotGiven

sealed trait Parameter[A]:
  self =>
  def dataType: DataType
  private[clickhouse4s] def render(value: A): String
  private[clickhouse4s] def wire(value: A): String =
    val encoded = render(value)
    if dataType == DataType.String then Parameter.escape(encoded) else encoded
  private[codec] def element(value: A): String     = dataType.logical match
    case DataType.IPv4 | DataType.IPv6 | DataType.String | DataType.UUID | DataType.Date | DataType.Date32 | DataType.DateTime(_) | DataType.DateTime64(_, _) |
        DataType.Time | DataType.Time64(_) | DataType.JSON | DataType.FixedString(_) | DataType.Enumeration(_) =>
      Parameter.quote(render(value))
    case _ => render(value)

  final def contramap[B](f: B => A): Parameter[B] = new Parameter[B]:
    def dataType: DataType                 = self.dataType
    def render(value: B): String           = self.render(f(value))
    override def wire(value: B): String    = self.wire(f(value))
    override def element(value: B): String = self.element(f(value))

object Parameter:
  private def instance[A](t: DataType)(f: A => String): Parameter[A] = new Parameter[A]:
    def dataType         = t
    def render(value: A) = f(value)

  def custom[A](dataType: DataType)(render: A => String): Parameter[A] =
    val name = dataType.sql
    if name.contains('{') || name.contains('}') || DataType.parse(name) != dataType then throw CodecError("Invalid parameter type")
    instance(dataType)(render)

  given bytesParameter: Parameter[Bytes] = new Parameter[Bytes]:
    val dataType                               = DataType.String
    def render(value: Bytes): String           =
      if value.length > 262144 then throw CodecError("Binary parameter too large")
      val result = new StringBuilder(value.length * 4)
      val hex    = "0123456789ABCDEF"
      value.data.foreach { byte =>
        val n = byte.toInt & 255
        result.append("\\x").append(hex.charAt(n >>> 4)).append(hex.charAt(n & 15))
      }
      result.result()
    override def wire(value: Bytes): String    = render(value)
    override def element(value: Bytes): String = "'" + render(value) + "'"

  inline given tupleParameter: [T <: NonEmptyTuple] => Parameter[T] = ${ deriveTuple[T] }

  @scala.annotation.publicInBinary
  private[codec] def deriveTuple[T <: NonEmptyTuple: Type](using Quotes): Expr[Parameter[T]] =
    val params = TupleTypes.collect[T].map { case '[a] =>
      Expr.summon[Parameter[a]].getOrElse(quotes.reflect.report.errorAndAbort(s"Missing Parameter[${Type.show[a]}]"))
    }
    '{ fromTuple[T](Array[Parameter[?]](${ Varargs(params) }*)) }

  @scala.annotation.publicInBinary
  private[codec] def fromTuple[T <: NonEmptyTuple](members: Array[Parameter[?]]): Parameter[T] =
    instance[T](DataType.Tuple(members.iterator.map(_.dataType).toVector)) { tuple =>
      members.indices.iterator.map(i => members(i).asInstanceOf[Parameter[Any]].element(tuple.productElement(i))).mkString("(", ",", ")")
    }

  given ipv4Parameter: Parameter[Inet4Address] = instance(DataType.IPv4)(_.getHostAddress)
  given ipv6Parameter: Parameter[Inet6Address] = instance(DataType.IPv6)(_.getHostAddress)
  given uint128Parameter: Parameter[UInt128]   = instance(DataType.UInt128)(_.toBigInt.toString)
  given uint256Parameter: Parameter[UInt256]   = instance(DataType.UInt256)(_.toBigInt.toString)
  given bigIntParameter: Parameter[BigInt]     = instance(DataType.Int256) { value =>
    if value.bitLength >= 256 then throw CodecError("Int256 overflow")
    value.toString
  }

  given stringParameter: Parameter[String]  = instance(DataType.String)(identity)
  given boolParameter: Parameter[Boolean]   = instance(DataType.Bool)(_.toString)
  given byteParameter: Parameter[Byte]      = instance(DataType.Int8)(_.toString)
  given shortParameter: Parameter[Short]    = instance(DataType.Int16)(_.toString)
  given intParameter: Parameter[Int]        = instance(DataType.Int32)(_.toString)
  given longParameter: Parameter[Long]      = instance(DataType.Int64)(_.toString)
  given uint8Parameter: Parameter[UInt8]    = instance(DataType.UInt8)(_.toShort.toString)
  given uint16Parameter: Parameter[UInt16]  = instance(DataType.UInt16)(_.toInt.toString)
  given uint32Parameter: Parameter[UInt32]  = instance(DataType.UInt32)(_.toLong.toString)
  given uint64Parameter: Parameter[UInt64]  = instance(DataType.UInt64)(v => java.lang.Long.toUnsignedString(v.bits))
  given uuidParameter: Parameter[UUID]      = instance(DataType.UUID)(_.toString)
  given floatParameter: Parameter[Float]    = instance(DataType.Float32)(_.toString)
  given doubleParameter: Parameter[Double]  = instance(DataType.Float64)(_.toString)
  given dateParameter: Parameter[LocalDate] = instance(DataType.Date32) { day =>
    if day.getYear < 1900 || day.getYear > 2299 then throw CodecError("Date32 out of range")
    day.toString
  }

  given jsonParameter: Parameter[Json]                   = instance(DataType.JSON)(_.text)
  given durationParameter: Parameter[java.time.Duration] = duration(9)

  def duration(precision: Int): Parameter[java.time.Duration] =
    require(precision >= 0 && precision <= 9)
    instance(DataType.Time64(precision)) { value =>
      val _                    = Numbers.timeTicks(value, precision)
      val abs                  = value.abs()
      val seconds              = abs.getSeconds
      val sign                 = if value.isNegative then "-" else ""
      def pad(n: Long): String = if n < 10 then "0" + n else n.toString
      val fraction             = if precision == 0 then "" else "." + (1000000000 + abs.getNano).toString.substring(1, precision + 1)
      sign + pad(seconds / 3600) + ":" + pad(seconds / 60 % 60) + ":" + pad(seconds % 60) + fraction
    }

  def instant(precision: Int): Parameter[Instant] =
    require(precision >= 0 && precision <= 9)
    val pattern = "uuuu-MM-dd HH:mm:ss" + (if precision == 0 then "" else "." + "S" * precision)
    val format  = DateTimeFormatter.ofPattern(pattern, java.util.Locale.ROOT).withZone(ZoneOffset.UTC)
    val unit    = math.pow(10, 9 - precision).toLong
    instance(DataType.DateTime64(precision, Some("UTC"))) { value =>
      if value.getEpochSecond < -2208988800L || value.getEpochSecond >= 10413792000L || value.getNano % unit != 0
      then throw CodecError("Timestamp outside supported range or precision")
      if precision == 9 && value.isAfter(Instant.ofEpochSecond(9223372036L, 854775807)) then throw CodecError("Timestamp overflow")
      format.format(value)
    }

  def decimal(precision: Int, scale: Int): Parameter[BigDecimal] =
    require(precision >= 1 && precision <= 76 && scale >= 0 && scale <= precision)
    instance(DataType.Decimal(precision, scale)) { value =>
      exactDecimal(value, precision, scale).toPlainString
    }

  private[clickhouse4s] def exactDecimal(value: BigDecimal, precision: Int, scale: Int): java.math.BigDecimal =
    val raw   = value.bigDecimal
    if raw.signum != 0 && raw.precision.toLong - raw.scale.toLong > precision - scale then throw CodecError("Decimal overflow")
    val exact =
      try raw.setScale(scale, java.math.RoundingMode.UNNECESSARY)
      catch case _: ArithmeticException => throw CodecError("Decimal scale mismatch")
    if exact.precision > precision then throw CodecError("Decimal overflow")
    exact

  given instantParameter: Parameter[Instant]    = instant(9)
  given decimalParameter: Parameter[BigDecimal] = decimal(38, 12)

  given optionalParameter: [A] => (p: Parameter[A], ev: NotGiven[A <:< Iterable[?]]) => Parameter[Option[A]] = new Parameter[Option[A]]:
    val dataType                                   = p.dataType match
      case DataType.Array(_) | DataType.Map(_, _) | DataType.Tuple(_) | DataType.Nullable(_) => throw CodecError("Invalid nullable parameter type")
      case t                                                                                 => DataType.Nullable(t)
    def render(value: Option[A]): String           = value match
      case None    => "\\N"
      case Some(v) => p.wire(v)
    override def element(value: Option[A]): String = value.fold("NULL")(p.element)

  given seqParameter: [A] => (p: Parameter[A]) => Parameter[Seq[A]] =
    instance(DataType.Array(p.dataType))(_.iterator.map(p.element).mkString("[", ",", "]"))

  given listParameter: [A] => (p: Parameter[A]) => Parameter[List[A]]     = seqParameter[A].contramap(identity)
  given vectorParameter: [A] => (p: Parameter[A]) => Parameter[Vector[A]] = seqParameter[A].contramap(identity)

  given setParameter: [A] => (p: Parameter[A]) => Parameter[Set[A]] =
    instance(DataType.Array(p.dataType))(_.iterator.map(p.element).mkString("[", ",", "]"))

  given mapParameter: [K, V] => (k: Parameter[K], v: Parameter[V]) => Parameter[Map[K, V]] =
    instance(DataType.Map(k.dataType, v.dataType))(_.iterator.map { (key, value) => k.element(key) + ":" + v.element(value) }.mkString("{", ",", "}"))

  private[clickhouse4s] def escape(value: String): String =
    encode(value, false)

  private[clickhouse4s] def quote(value: String): String =
    encode(value, true)

  private def encode(value: String, quoted: Boolean): String =
    val result = new StringBuilder(value.length + 2)
    if quoted then result.append('\'')
    value.foreach {
      case '\'' if quoted => result.append("\\'")
      case '\\'           => result.append("\\\\")
      case '\n'           => result.append("\\n")
      case '\r'           => result.append("\\r")
      case '\t'           => result.append("\\t")
      case '\u0000'       => result.append("\\0")
      case c              => result.append(c)
    }
    if quoted then result.append('\'')
    result.result()
