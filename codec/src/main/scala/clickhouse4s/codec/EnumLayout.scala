package clickhouse4s.codec

import scala.compiletime.asMatchable

final class EnumLayout private (val sql: String, wide: Boolean, labels: Map[Int, String], values: Map[String, Int]):
  private[clickhouse4s] val default: String = labels(labels.keysIterator.min)

  private[clickhouse4s] def read(in: BinaryInput): String =
    val code = if wide then in.short().toShort.toInt else in.byte().toByte.toInt
    labels.getOrElse(code, throw CodecError("Unknown enum value"))

  private[clickhouse4s] def write(out: BinaryOutput, label: String): Unit =
    val code = values.getOrElse(label, throw CodecError("Unknown enum label"))
    if wide then out.short(code) else out.byte(code)

  override def equals(other: Any): Boolean = other.asMatchable match
    case that: EnumLayout => sql == that.sql
    case _                => false
  override def hashCode(): Int             = sql.hashCode

object EnumLayout:
  private[codec] def parse(kind: String, entries: Vector[String]): EnumLayout =
    val wide   = kind == "Enum16"
    val pairs  = entries.map { entry =>
      val equals = entry.lastIndexOf('=')
      if equals < 2 then throw CodecError("Malformed enum")
      val number = entry.substring(equals + 1).trim.toIntOption.getOrElse(throw CodecError("Invalid enum code"))
      if !number.isValidShort || (!wide && !number.isValidByte) then throw CodecError("Enum code out of range")
      val quoted = entry.substring(0, equals).trim
      if quoted.length < 2 || quoted.head != '\'' || quoted.last != '\'' then throw CodecError("Expected quoted enum label")
      number -> unescape(quoted)
    }
    val labels = pairs.toMap
    val values = pairs.iterator.map(_.swap).toMap
    if labels.size != entries.size || values.size != entries.size then throw CodecError("Duplicate enum entry")
    new EnumLayout(entries.mkString(s"$kind(", ", ", ")"), wide, labels, values)
  end parse

  private def unescape(quoted: String): String =
    val result = new StringBuilder
    var i      = 1
    while i < quoted.length - 1 do
      val ch = quoted(i)
      if ch == '\\'
      then
        i += 1
        if i == quoted.length - 1 then throw CodecError("Incomplete enum escape")
        val escaped = quoted(i) match
          case '\\' => '\\'
          case '\'' => '\''
          case 'n'  => '\n'
          case 't'  => '\t'
          case 'r'  => '\r'
          case 'b'  => '\b'
          case 'f'  => '\f'
          case '0'  => '\u0000'
          case _    => throw CodecError("Unsupported enum escape")
        result.append(escaped)
      else if ch == '\'' then throw CodecError("Invalid enum quote")
      else result.append(ch)
      i += 1
    result.result()
  end unescape
