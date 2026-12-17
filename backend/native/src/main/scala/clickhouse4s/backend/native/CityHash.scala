package clickhouse4s.backend.native

import java.lang.Long.rotateRight
import java.nio.{ByteBuffer, ByteOrder}

private[native] object CityHash:
  private val k0 = 0xc3a5c85c97cb3127L
  private val k1 = 0xb492b66fbe98f273L
  private val k2 = 0x9ae16a3b2f90404fL
  private val k3 = 0xc949d7c7509e6557L

  private def mix(x: Long): Long      = x ^ (x >>> 47)
  private def scramble(x: Long): Long = mix(x * k1) * k1

  private def combine(left: Long, right: Long): Long =
    val multiplier = 0x9ddfea08eb382d69L
    val first      = mix((left ^ right) * multiplier)
    mix((first ^ right) * multiplier) * multiplier

  def checksum(bytes: Array[Byte], size: Int): Array[Long] =
    val data = ByteBuffer.wrap(bytes, 0, size).order(ByteOrder.LITTLE_ENDIAN)
    if size < 8 then small(data, 0, k0, k1)
    else if size < 16 then small(data, size, data.getLong(0) ^ (size * k0), data.getLong(size - 8) ^ k1)
    else
      val seed = data.getLong(0) ^ k3
      if size < 144 then small(data, 16, seed, data.getLong(8))
      else large(data, seed, data.getLong(8))

  private def tail(data: ByteBuffer, offset: Int, size: Int): Long =
    if size == 0 then k2
    else if size < 4 then
      val pair = (data.get(offset) & 255) | ((data.get(offset + size / 2) & 255) << 8)
      val last = size + 4 * (data.get(offset + size - 1) & 255)
      mix(pair * k2 ^ last * k3) * k2
    else if size <= 8 then combine(size + (data.getInt(offset) & 0xffffffffL) * 8, data.getInt(offset + size - 4) & 0xffffffffL)
    else
      val last = data.getLong(offset + size - 8)
      combine(data.getLong(offset), rotateRight(last + size, size)) ^ last

  private def small(data: ByteBuffer, offset: Int, low: Long, high: Long): Array[Long] =
    val end    = data.limit()
    val length = end - offset
    var left   = low
    var right  = high
    var a, b   = 0L
    if length <= 16 then
      left = scramble(low)
      a = high * k1 + tail(data, offset, length)
      b = mix(left + (if length < 8 then a else data.getLong(offset)))
    else
      a = combine(data.getLong(end - 8) + k1, low)
      b = combine(high + length, a + data.getLong(end - 16))
      left += b
      var i = offset
      while i < end - 16 do
        left = k1 * (left ^ scramble(data.getLong(i)))
        a = k1 * (a ^ scramble(data.getLong(i + 8)))
        right ^= left
        b ^= a
        i += 16
    val x      = combine(left, a)
    val y      = combine(b, right)
    Array(x ^ y, combine(y, x))

  private final class Lane(var low: Long, var high: Long):
    def update(data: ByteBuffer, i: Int, seed: Long, salt: Long): Unit =
      val first = seed + data.getLong(i)
      val total = first + data.getLong(i + 8) + data.getLong(i + 16)
      val last  = data.getLong(i + 24)
      low = total + last
      high = first + rotateRight(total, 44) + rotateRight(first + last + salt, 21)

  private def large(data: ByteBuffer, low: Long, high: Long): Array[Long] =
    val length   = data.limit() - 16
    val boundary = data.limit() - length % 128
    var x        = low
    var y        = high
    var z        = length * k1
    val seed     = rotateRight(y ^ k1, 49) * k1 + data.getLong(16)
    val first    = new Lane(seed, rotateRight(seed, 42) * k1 + data.getLong(24))
    val second   = new Lane(rotateRight(y + z, 35) * k1 + x, rotateRight(x + data.getLong(104), 53) * k1)
    var pos      = 16
    while pos < boundary do
      val next = rotateRight(x + y + first.low + data.getLong(pos + 16), 37) * k1 ^ second.high
      x = rotateRight(z ^ second.low, 33)
      y = rotateRight(y + first.high + data.getLong(pos + 48), 42) * k1 ^ first.low
      z = next
      first.update(data, pos, first.high * k1, z + second.low)
      second.update(data, pos + 32, x + second.high, y)
      pos += 64
    x += rotateRight(first.low + z, 49) * k0
    y += z + rotateRight(second.low, 37) * k0
    pos = data.limit()
    while pos > boundary do
      pos -= 32
      y = rotateRight(y - x, 42) * k0 + first.high
      second.low += data.getLong(pos + 16)
      x = rotateRight(x, 49) * k0 + second.low
      second.low += first.low
      first.update(data, pos, first.low, first.high)
    val a        = combine(x, first.low)
    val b        = combine(y, second.low)
    Array(b + combine(a + first.high, second.high), combine(a + second.high, b + first.high))
  end large
