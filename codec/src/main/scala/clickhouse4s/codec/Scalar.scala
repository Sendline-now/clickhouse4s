package clickhouse4s.codec

import java.util.UUID
import java.time.{Instant, LocalDate}
import java.net.{Inet6Address, InetAddress}

import scala.compiletime.asMatchable

private[clickhouse4s] object Scalar:
  def read(in: BinaryInput, t: DataType, stringLimit: Int): Any = t match
    case DataType.AggregateFunction(name, args) => AggregateState.read(in, name, args, stringLimit)
    case DataType.Time                          => Numbers.duration(in.int().toLong, 0)
    case DataType.Time64(p)                     => Numbers.duration(in.long(), p)
    case DataType.JSON                          => in.payload(stringLimit)
    case DataType.Bool                          => in.bool()
    case DataType.UInt8                         => in.byte().toShort
    case DataType.UInt16                        => in.short()
    case DataType.UInt32                        => in.int().toLong & 0xffffffffL
    case DataType.UInt64 | DataType.Int64       => in.long()
    case DataType.Int8                          => in.byte().toByte
    case DataType.Int16                         => in.short().toShort
    case DataType.Int32                         => in.int()
    case DataType.UInt128                       => Numbers.integer(in, 16, unsigned = true)
    case DataType.UInt256                       => Numbers.integer(in, 32, unsigned = true)
    case DataType.Int128                        => Numbers.integer(in, 16)
    case DataType.Int256                        => Numbers.integer(in, 32)
    case DataType.Float32                       => java.lang.Float.intBitsToFloat(in.int())
    case DataType.Float64                       => java.lang.Double.longBitsToDouble(in.long())
    case DataType.UUID                          => new UUID(in.long(), in.long())
    case DataType.Date                          => LocalDate.ofEpochDay(in.short().toLong)
    case DataType.Date32                        => LocalDate.ofEpochDay(in.int().toLong)
    case DataType.DateTime(_)                   => Instant.ofEpochSecond(in.int().toLong & 0xffffffffL)
    case DataType.DateTime64(p, _)              => Numbers.instant(in.long(), p)
    case DataType.Decimal(p, scale)             => Numbers.decimal(in, p, scale)
    case DataType.IPv4                          =>
      val bits = in.int()
      InetAddress.getByAddress(Array((bits >>> 24).toByte, (bits >>> 16).toByte, (bits >>> 8).toByte, bits.toByte))
    case DataType.IPv6                          => Inet6Address.getByAddress(null, Array.fill[Byte](16)(in.byte().toByte), -1)
    case DataType.Enumeration(layout)           => layout.read(in)
    case DataType.String                        => in.payload(stringLimit)
    case DataType.FixedString(n)                =>
      if n > stringLimit then throw CodecError("FixedString too large")
      in.check(n.toLong)
      new Bytes(Array.fill(n)(in.byte().toByte))
    case _                                      => throw CodecError("Unsupported scalar")
  end read

  type Writer = (BinaryOutput, Any) => Unit

  def writer(t: DataType): Writer = t match
    case DataType.Int64 | DataType.UInt64 => (out, v) => out.long(present(v).asInstanceOf[Long])
    case DataType.Int32                   => (out, v) => out.int(present(v).asInstanceOf[Int])
    case DataType.Float64                 => (out, v) => out.long(java.lang.Double.doubleToRawLongBits(present(v).asInstanceOf[Double]))
    case DataType.Bool                    => (out, v) => out.byte(if present(v).asInstanceOf[Boolean] then 1 else 0)
    case DataType.DateTime64(p, _)        => (out, v) => out.long(Numbers.ticks(present(v).asInstanceOf[Instant], p))
    case DataType.Decimal(p, scale)       => (out, v) => Numbers.write(out, present(v).asInstanceOf[BigDecimal], p, scale)
    case DataType.String | DataType.JSON  =>
      (out, v) =>
        v.asMatchable match
          case text: String => out.string(text)
          case bytes: Bytes =>
            out.unsigned(bytes.length.toLong)
            out.raw(bytes.data)
          case null         => throw CodecError("Unexpected null")
          case _            => throw CodecError("Expected String or Bytes")
    case DataType.UUID                    =>
      (out, v) =>
        val uuid = present(v).asInstanceOf[UUID]
        out.long(uuid.getMostSignificantBits)
        out.long(uuid.getLeastSignificantBits)
    case other                            => (out, v) => write(out, other, v)

  private inline def present(v: Any): Any =
    if v == null then throw CodecError("Unexpected null")
    v

  def write(out: BinaryOutput, t: DataType, v: Any): Unit =
    if v == null then throw CodecError("Unexpected null")
    t match
      case DataType.AggregateFunction(_, _)    => out.raw(v.asInstanceOf[Bytes].data)
      case DataType.UInt128 | DataType.UInt256 => Numbers.writeInteger(out, v.asInstanceOf[BigInt], if t == DataType.UInt128 then 16 else 32, unsigned = true)
      case DataType.Int128 | DataType.Int256   => Numbers.writeInteger(out, v.asInstanceOf[BigInt], if t == DataType.Int128 then 16 else 32)
      case DataType.IPv4                       =>
        val bytes = v.asInstanceOf[InetAddress].getAddress
        var i     = 3
        while i >= 0 do
          out.byte(bytes(i).toInt)
          i -= 1
      case DataType.IPv6                       => v.asInstanceOf[InetAddress].getAddress.foreach(b => out.byte(b.toInt))
      case DataType.Enumeration(layout)        => layout.write(out, v.asInstanceOf[String])
      case DataType.FixedString(size)          =>
        val bytes = v.asInstanceOf[Bytes]
        if bytes.length != size then throw CodecError(s"Expected exactly $size bytes")
        bytes.data.foreach(b => out.byte(b.toInt))
      case DataType.UInt8                      => out.byte(v.asInstanceOf[Short].toInt)
      case DataType.UInt16                     => out.short(v.asInstanceOf[Int])
      case DataType.UInt32                     => out.int(v.asInstanceOf[Long].toInt)
      case DataType.Int8                       => out.byte(v.asInstanceOf[Byte].toInt)
      case DataType.Int16                      => out.short(v.asInstanceOf[Short].toInt)
      case DataType.Int32                      => out.int(v.asInstanceOf[Int])
      case DataType.Int64 | DataType.UInt64    => out.long(v.asInstanceOf[Long])
      case DataType.Float32                    => out.int(java.lang.Float.floatToRawIntBits(v.asInstanceOf[Float]))
      case DataType.Float64                    => out.long(java.lang.Double.doubleToRawLongBits(v.asInstanceOf[Double]))
      case DataType.Bool                       => out.byte(if v.asInstanceOf[Boolean] then 1 else 0)
      case DataType.Time                       => out.int(Numbers.timeTicks(v.asInstanceOf[java.time.Duration], 0).toInt)
      case DataType.Time64(p)                  => out.long(Numbers.timeTicks(v.asInstanceOf[java.time.Duration], p))
      case DataType.String | DataType.JSON     =>
        v.asMatchable match
          case bytes: Bytes =>
            out.unsigned(bytes.length.toLong)
            out.raw(bytes.data)
          case text: String => out.string(text)
          case _            => throw CodecError("Expected String or Bytes")
      case DataType.DateTime(_)                =>
        val seconds = Numbers.ticks(v.asInstanceOf[Instant], 0)
        if seconds < 0 || seconds > 0xffffffffL then throw CodecError("DateTime out of range")
        out.int(seconds.toInt)
      case DataType.DateTime64(p, _)           => out.long(Numbers.ticks(v.asInstanceOf[Instant], p))
      case DataType.Decimal(p, scale)          => Numbers.write(out, v.asInstanceOf[BigDecimal], p, scale)
      case DataType.UUID                       =>
        val uuid = v.asInstanceOf[UUID]
        out.long(uuid.getMostSignificantBits)
        out.long(uuid.getLeastSignificantBits)
      case DataType.Date | DataType.Date32     =>
        val days = v.asInstanceOf[LocalDate].toEpochDay
        if t == DataType.Date
        then
          if days < 0 || days > 65535 then throw CodecError("Date out of range")
          out.short(days.toInt)
        else
          if days < -25567 || days > 120529 then throw CodecError("Date32 out of range")
          out.int(days.toInt)
      case _                                   => throw CodecError("Unsupported scalar")
  end write
