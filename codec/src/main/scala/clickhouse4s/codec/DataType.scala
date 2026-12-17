package clickhouse4s.codec

import scala.annotation.tailrec

enum DataType:
  case Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Bool, String, UUID, Date, Date32
  case IPv4, IPv6, Int128, Int256, UInt128, UInt256, Nothing
  case Time, JSON
  case Time64(precision: Int)
  case NamedTuple(fields: Vector[Field])
  case Nested(fields: Vector[Field])
  case Enumeration(layout: EnumLayout)
  case FixedString(size: Int)
  case Tuple(elements: Vector[DataType])
  case Map(key: DataType, value: DataType)
  case DateTime(zone: Option[Predef.String])
  case DateTime64(precision: Int, zone: Option[Predef.String])
  case Decimal(precision: Int, scale: Int)
  case Nullable(inner: DataType)
  case LowCardinality(inner: DataType)
  case Array(inner: DataType)
  case AggregateFunction(function: Predef.String, arguments: Vector[DataType])

  private lazy val shape: DataType = this match
    case NamedTuple(fields) => Tuple(fields.map(_.dataType))
    case Nested(fields)     => Array(NamedTuple(fields))
    case _                  => this

  @tailrec final def logical: DataType = this match
    case NamedTuple(_) | Nested(_) => shape
    case LowCardinality(t)         => t.logical
    case _                         => this

  private[clickhouse4s] def hasJson: Boolean = this match
    case JSON               => true
    case Array(t)           => t.hasJson
    case Nullable(t)        => t.hasJson
    case Tuple(types)       => types.exists(_.hasJson)
    case NamedTuple(fields) => fields.exists(_.dataType.hasJson)
    case Nested(fields)     => fields.exists(_.dataType.hasJson)
    case Map(k, v)          => k.hasJson || v.hasJson
    case _                  => false

  def accepts(expected: DataType): Boolean = (logical, expected) match
    case (_, NamedTuple(expectedFields))                  =>
      this match
        case NamedTuple(actual) =>
          actual.length == expectedFields.length && actual.indices.forall { i =>
            actual(i).name == expectedFields(i).name && actual(i).dataType.accepts(expectedFields(i).dataType)
          }
        case _                  => false
    case (Nullable(Nothing), Nullable(_))                 => true
    case (Time64(_), Time)                                => true
    case (Int128, Int256)                                 => true
    case (Enumeration(_), String)                         => true
    case (FixedString(_) | String, FixedString(0))        => true
    case (Tuple(a), Tuple(b))                             => a.length == b.length && a.indices.forall(i => a(i).accepts(b(i)))
    case (Map(k, v), Map(x, y))                           => k.accepts(x) && v.accepts(y)
    case (Nullable(a), Nullable(b))                       => a.accepts(b)
    case (Array(Nothing), Array(_))                       => true
    case (Array(a), Array(b))                             => a.accepts(b)
    case (DateTime(_) | DateTime64(_, _), DateTime(None)) => true
    case (Decimal(_, _), Decimal(76, 0))                  => true
    case (Date32, Date)                                   => true
    case (a, b)                                           => a == b

  def sql: Predef.String = this match
    case AggregateFunction(function, args) => (function +: args.map(_.sql)).mkString("AggregateFunction(", ", ", ")")
    case Time64(p)                         => s"Time64($p)"
    case NamedTuple(fields)                => DataType.record("Tuple", fields)
    case Nested(fields)                    => DataType.record("Nested", fields)
    case Enumeration(layout)               => layout.sql
    case FixedString(n)                    => s"FixedString($n)"
    case Tuple(elements)                   => elements.map(_.sql).mkString("Tuple(", ", ", ")")
    case Map(k, v)                         => s"Map(${k.sql}, ${v.sql})"
    case DateTime(zone)                    => zone.fold("DateTime")(z => s"DateTime('$z')")
    case DateTime64(p, zone)               => zone.fold(s"DateTime64($p)")(z => s"DateTime64($p, '$z')")
    case Decimal(p, s)                     => s"Decimal($p, $s)"
    case Nullable(t)                       => s"Nullable(${t.sql})"
    case LowCardinality(t)                 => s"LowCardinality(${t.sql})"
    case Array(t)                          => s"Array(${t.sql})"
    case _                                 => productPrefix

object DataType:
  private def record(kind: Predef.String, fields: Vector[Field]): Predef.String =
    fields.map { f =>
      val label = if f.name.matches("[a-zA-Z_][a-zA-Z0-9_]*") then f.name else "`" + f.name.replace("\\", "\\\\").replace("`", "\\`") + "`"
      label + " " + f.dataType.sql
    }.mkString(kind + "(", ", ", ")")

  private val label       = """([A-Za-z_][A-Za-z0-9_]*|`(?:[^`\\]|\\.)+`)\s+(.+)""".r
  private val time        = """Time64\(([0-9])\)""".r
  private val fixed       = """FixedString\(([0-9]{1,8})\)""".r
  private val timestamp   = """DateTime\('([A-Za-z0-9_+./-]+)'\)""".r
  private val timestamp64 = """DateTime64\(([0-9])(?:,\s*'([A-Za-z0-9_+./-]+)')?\)""".r
  private val decimal     = """Decimal\(([0-9]{1,2}),\s*([0-9]{1,2})\)""".r

  private val scalars =
    List(
      Time,
      JSON,
      IPv4,
      IPv6,
      Int128,
      Int256,
      UInt128,
      UInt256,
      Nothing,
      Int8,
      Int16,
      Int32,
      Int64,
      UInt8,
      UInt16,
      UInt32,
      UInt64,
      Float32,
      Float64,
      Bool,
      String,
      UUID,
      Date,
      Date32,
      DateTime(None)
    ).map(t => t.sql -> t).toMap

  def parse(name: Predef.String): DataType =
    def loop(text: Predef.String, depth: Int): DataType =
      if depth > 32 then throw CodecError("Type nesting exceeds 32")
      scalars.get(text) match
        case Some(t) => return t
        case None    => ()
      text match
        case time(p)                                                              => return Time64(p.toInt)
        case fixed(n) if n.toInt > 0                                              => return FixedString(n.toInt)
        case timestamp(zone)                                                      => return DateTime(Some(zone))
        case timestamp64(p, zone)                                                 => return DateTime64(p.toInt, Option(zone))
        case decimal(p, s) if p.toInt >= 1 && p.toInt <= 76 && s.toInt <= p.toInt => return Decimal(p.toInt, s.toInt)
        case _                                                                    => ()
      val start    = text.indexOf('(')
      if start < 1 || !text.endsWith(")") then throw CodecError("Unsupported ClickHouse type")
      val args     = text.substring(start + 1, text.length - 1).trim
      def inner    = loop(args, depth + 1)
      def children = split(args).map(part => loop(part, depth + 1))
      text.substring(0, start) match
        case kind @ ("Enum8" | "Enum16") => Enumeration(EnumLayout.parse(kind, split(args)))
        case "AggregateFunction"         =>
          val parts = split(args)
          if parts.isEmpty || !parts.head.matches("[a-zA-Z][a-zA-Z0-9_]*") then throw CodecError("Invalid aggregate function")
          AggregateFunction(parts.head, parts.tail.map(arg => loop(arg, depth + 1)))
        case "SimpleAggregateFunction"   =>
          val parts = split(args)
          if parts.length != 2 || !parts.head.matches("[A-Za-z_][A-Za-z0-9_]*") then throw CodecError("Invalid SimpleAggregateFunction")
          loop(parts.last, depth + 1)
        case kind @ ("Tuple" | "Nested") =>
          val parts = split(args)
          if kind == "Tuple" && !label.matches(parts.head) then Tuple(parts.map(part => loop(part, depth + 1)))
          else
            val fields = parts.map {
              case label(raw, tpe) =>
                val name = if raw.startsWith("`") then raw.drop(1).dropRight(1).replace("\\`", "`").replace("\\\\", "\\") else raw
                Field(name, loop(tpe, depth + 1))
              case _               => throw CodecError("Expected named tuple field")
            }
            if fields.distinctBy(_.name).length != fields.length then throw CodecError("Duplicate tuple field")
            if kind == "Nested" then Nested(fields) else NamedTuple(fields)
        case "Map"                       =>
          children match
            case Vector(k, v) => Map(k, v)
            case _            => throw CodecError("Map requires two types")
        case "Nullable"                  => Nullable(inner)
        case "Array"                     => Array(inner)
        case "LowCardinality"            => LowCardinality(inner)
        case _                           => throw CodecError("Unsupported ClickHouse type")
    loop(name.trim, 0)
  end parse

  private def split(text: Predef.String): Vector[Predef.String] =
    val result = Vector.newBuilder[Predef.String]
    var depth  = 0
    var quote  = 0
    var start  = 0
    var i      = 0
    while i < text.length do
      text(i) match
        case '\\' if quote != 0                         => i += 1
        case c if quote == 0 && (c == '\'' || c == '`') => quote = c.toInt
        case c if quote != 0 && c.toInt == quote        => quote = 0
        case _ if quote != 0                            => ()
        case '('                                        => depth += 1
        case ')'                                        =>
          depth -= 1
          if depth < 0 then throw CodecError("Unmatched type delimiter")
        case ',' if depth == 0                          =>
          result += text.substring(start, i).trim
          start = i + 1
        case _                                          => ()
      i += 1
    if quote != 0 || depth != 0 then throw CodecError("Unmatched type delimiter")
    result += text.substring(start).trim
    result.result()
  end split

final case class CodecError(detail: String) extends RuntimeException(detail)

final case class Field(name: String, dataType: DataType)

opaque type Json = String

object Json:
  def apply(text: String): Json                  = text
  extension (json: Json) inline def text: String = json

opaque type UInt8 = Short

object UInt8:
  def apply(value: Int): UInt8                       =
    if value < 0 || value > 255 then throw CodecError("UInt8 out of range")
    value.toShort
  extension (value: UInt8) inline def toShort: Short = value

opaque type UInt16 = Int

object UInt16:
  def apply(value: Int): UInt16                   =
    if value < 0 || value > 65535 then throw CodecError("UInt16 out of range")
    value
  extension (value: UInt16) inline def toInt: Int = value

opaque type UInt32 = Long

object UInt32:
  def apply(value: Long): UInt32                    =
    if value < 0 || value > 0xffffffffL then throw CodecError("UInt32 out of range")
    value
  extension (value: UInt32) inline def toLong: Long = value

opaque type UInt64 = Long

object UInt64:
  val maxValue: BigInt = (BigInt(1) << 64) - 1

  def from(value: BigInt): Either[CodecError, UInt64] =
    if value < 0 || value > maxValue then Left(CodecError("UInt64 out of range"))
    else Right(value.longValue)

  def apply(value: Long): UInt64 =
    if value < 0 then throw CodecError("UInt64 out of range")
    value

  private[clickhouse4s] def fromBits(bits: Long): UInt64 = bits

  extension (value: UInt64)
    private[clickhouse4s] def bits: Long      = value
    def decimalString: String                 = java.lang.Long.toUnsignedString(value)
    def toBigInt: BigInt                      = if value >= 0 then BigInt(value) else BigInt(value & Long.MaxValue).setBit(63)
    def toLongExact: Either[CodecError, Long] =
      if value >= 0 then Right(value) else Left(CodecError("UInt64 exceeds Long.MaxValue"))

opaque type UInt128 = BigInt

object UInt128:
  def apply(value: BigInt): UInt128                      =
    if value.signum < 0 || value.bitLength > 128 then throw CodecError("UInt128 out of range")
    value
  extension (value: UInt128) inline def toBigInt: BigInt = value

opaque type UInt256 = BigInt

object UInt256:
  def apply(value: BigInt): UInt256                      =
    if value.signum < 0 || value.bitLength > 256 then throw CodecError("UInt256 out of range")
    value
  extension (value: UInt256) inline def toBigInt: BigInt = value
