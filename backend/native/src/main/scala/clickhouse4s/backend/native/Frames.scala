package clickhouse4s.backend.native

import java.io.InputStream
import java.nio.{ByteBuffer, ByteOrder}

import net.jpountz.lz4.LZ4Factory
import com.clickhouse.data.ClickHouseCityHash

import clickhouse4s.ProtocolError
import clickhouse4s.codec.{BinaryInput, BinaryOutput}

private object Frames:
  private val codec = LZ4Factory.fastestJavaInstance()
  private val chunk = 1024 * 1024

  def write(out: BinaryOutput, raw: BinaryOutput): Unit =
    val compressor = codec.fastCompressor()
    val bytes      = new Array[Byte](9 + compressor.maxCompressedLength(math.min(chunk, raw.sizeInBytes)))
    val header     = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    bytes(0) = 0x82.toByte
    var offset     = 0
    while offset < raw.sizeInBytes do
      val size  = math.min(chunk, raw.sizeInBytes - offset)
      val total = 9 + compressor.compress(raw.bytes, offset, size, bytes, 9, bytes.length - 9)
      header.putInt(1, total).putInt(5, size)
      val hash  = ClickHouseCityHash.cityHash128(bytes, 0, total)
      out.long(hash(0))
      out.long(hash(1))
      out.checkSpace(total)
      out.write(bytes, 0, total)
      offset += size

  final class Reader(in: BinaryInput, limit: Int) extends InputStream:
    private var remaining = limit
    private var buffer    = Array.emptyByteArray
    private var index     = 0
    def consumed: Boolean = index == buffer.length

    private def advance(): Unit =
      if consumed
      then
        val low    = in.long()
        val high   = in.long()
        val method = in.byte()
        val size   = in.int()
        val raw    = in.int()
        if method != 0x82 || raw <= 0 || raw > remaining || size <= 9 then throw ProtocolError("Invalid Native LZ4 frame")
        in.check(size - 9)
        val bytes  = new Array[Byte](size)
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).put(method.toByte).putInt(size).putInt(raw)
        in.readFully(bytes, 9, size - 9)
        val hash   = ClickHouseCityHash.cityHash128(bytes, 0, size)
        if hash(0) != low || hash(1) != high then throw ProtocolError("Native checksum mismatch")
        buffer = new Array[Byte](raw)
        if codec.safeDecompressor().decompress(bytes, 9, size - 9, buffer, 0, raw) != raw then throw ProtocolError("Invalid LZ4 length")
        remaining -= raw
        index = 0

    override def read(): Int =
      advance()
      index += 1
      buffer(index - 1) & 255

    override def read(dest: Array[Byte], offset: Int, length: Int): Int =
      if length == 0 then return 0
      advance()
      val n = math.min(length, buffer.length - index)
      System.arraycopy(buffer, index, dest, offset, n)
      index += n
      n
