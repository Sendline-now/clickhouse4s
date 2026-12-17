package clickhouse4s.codec

import java.time.Instant
import java.math.BigInteger

private[clickhouse4s] object Numbers:
  private val factors = Array.iterate(1L, 10)(_ * 10L)

  def timeTicks(value: java.time.Duration, precision: Int): Long =
    val seconds = value.getSeconds
    val unit    = factors(9 - precision)
    if seconds < -3600000L || seconds >= 3600000L || seconds == -3600000L && value.getNano == 0 || value.getNano % unit != 0
    then throw CodecError("Time outside supported range or precision")
    seconds * factors(precision) + value.getNano / unit

  def duration(ticks: Long, precision: Int): java.time.Duration =
    val scale = factors(precision)
    java.time.Duration.ofSeconds(ticks / scale, ticks % scale * factors(9 - precision))

  def ticks(value: Instant, precision: Int): Long =
    val unit    = factors(9 - precision)
    val seconds = value.getEpochSecond
    if seconds < -2208988800L || seconds >= 10413792000L || value.getNano % unit != 0 then throw CodecError("Timestamp outside supported range or precision")
    try Math.addExact(Math.multiplyExact(seconds, factors(precision)), value.getNano / unit)
    catch case _: ArithmeticException => throw CodecError("Timestamp overflow")

  def instant(ticks: Long, precision: Int): Instant =
    val scale = factors(precision)
    Instant.ofEpochSecond(Math.floorDiv(ticks, scale), Math.floorMod(ticks, scale) * factors(9 - precision))

  private def width(precision: Int): Int = if precision <= 38 then 16 else 32

  def integer(in: BinaryInput, size: Int, unsigned: Boolean = false): BigInt =
    val bytes = new Array[Byte](size)
    var i     = size - 1
    while i >= 0 do
      bytes(i) = in.byte().toByte
      i -= 1
    BigInt(if unsigned then new BigInteger(1, bytes) else new BigInteger(bytes))

  def writeInteger(out: BinaryOutput, value: BigInt, size: Int, unsigned: Boolean = false): Unit =
    if unsigned && (value.signum < 0 || value.bitLength > size * 8) then throw CodecError("Unsigned integer overflow")
    if !unsigned && value.bitLength >= size * 8 then throw CodecError("Signed integer overflow")
    val bytes = value.toByteArray
    val pad   = if value.signum < 0 then 255 else 0
    var i     = 0
    while i < size do
      out.byte(if i < bytes.length then bytes(bytes.length - 1 - i).toInt else pad)
      i += 1

  def decimal(in: BinaryInput, precision: Int, scale: Int): BigDecimal =
    if precision <= 9 then BigDecimal(in.int().toLong, scale)
    else if precision <= 18 then BigDecimal(in.long(), scale)
    else BigDecimal(integer(in, width(precision)), scale)

  def write(out: BinaryOutput, value: BigDecimal, precision: Int, scale: Int): Unit =
    val unscaled = Parameter.exactDecimal(value, precision, scale).unscaledValue
    if precision <= 9 then out.int(unscaled.intValueExact())
    else if precision <= 18 then out.long(unscaled.longValueExact())
    else writeInteger(out, BigInt(unscaled), width(precision))
  end write
