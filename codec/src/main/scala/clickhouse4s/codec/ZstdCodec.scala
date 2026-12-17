package clickhouse4s.codec

import java.io.InputStream

import com.github.luben.zstd.Zstd

private[clickhouse4s] object ZstdCodec:
  def checkAvailable(): Unit =
    try
      val _ = Zstd.compressBound(1)
    catch case e: LinkageError => throw IllegalStateException("ZSTD requires com.github.luben:zstd-jni on the runtime classpath", e)

  def capacity(size: Int): Int                 = Zstd.compressBound(size).toInt
  def encode(bytes: Bytes): Bytes              = new Bytes(Zstd.compress(bytes.data))
  def stream(source: InputStream): InputStream = ZstdInput.open(source)

  def compress(input: Array[Byte], offset: Int, length: Int, output: Array[Byte], start: Int): Int =
    Zstd.compressByteArray(output, start, output.length - start, input, offset, length, 3).toInt

  def decompress(input: Array[Byte], offset: Int, output: Array[Byte]): Long =
    checkAvailable()
    Zstd.decompressByteArray(output, 0, output.length, input, offset, input.length - offset)

private object ZstdInput:
  def open(source: InputStream): InputStream = new com.github.luben.zstd.ZstdInputStream(source).setLongMax(26)
