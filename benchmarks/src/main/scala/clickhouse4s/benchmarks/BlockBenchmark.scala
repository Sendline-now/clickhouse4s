package clickhouse4s.benchmarks

import java.io.InputStream

import org.openjdk.jmh.annotations.*

import clickhouse4s.codec.*
import clickhouse4s.codec.native.Block
import clickhouse4s.codec.rowbinary.{RowBinary, RowLimits}

final case class Hit(id: UInt64, path: String) derives RowCodec

@State(Scope.Thread)
@BenchmarkMode(Array(Mode.Throughput))
class BlockBenchmark:
  private val codec      = summon[RowCodec[Hit]]
  private val limit      = 8 * 1024 * 1024
  private var nativeData = Array.emptyByteArray
  private var rowData    = Array.emptyByteArray

  @Setup
  def setup(): Unit =
    val rows      = Vector.tabulate(16384)(i => Hit(UInt64(i.toLong), s"/page/${i % 64}"))
    val nativeOut = new BinaryOutput(limit)
    Block.write(nativeOut, codec.fields, codec, rows)
    nativeData = nativeOut.toByteArray
    val rowOut    = new BinaryOutput(limit)
    RowBinary.write(rowOut, codec.fields, codec, rows)
    rowData = rowOut.toByteArray
    require(nativeDecode() == rowBinaryDecode())

  @Benchmark
  @OperationsPerInvocation(16384)
  def nativeDecode(): Long =
    val block  = Block.read(new BinaryInput(new ArraySource(nativeData), limit))
    val bound  = codec.bind(block.fields, identity)
    var result = 0L
    var i      = 0
    while i < block.rows do
      val hit = bound.at(block.columns, i)
      result += hit.id.bits + hit.path.length
      i += 1
    result

  @Benchmark
  @OperationsPerInvocation(16384)
  def rowBinaryDecode(): Long =
    val rows   = new RowBinary(new ArraySource(rowData), RowLimits())
    val bound  = codec.bind(rows.fields, identity)
    var result = 0L
    while rows.hasNext do
      val hit = rows.read(bound)
      result += hit.id.bits + hit.path.length
    result

private final class ArraySource(data: Array[Byte]) extends InputStream:
  private var pos          = 0
  override def read(): Int =
    if pos == data.length then -1
    else
      pos += 1
      data(pos - 1) & 255

  override def read(dest: Array[Byte], offset: Int, length: Int): Int =
    if length == 0 then 0
    else if pos == data.length then -1
    else
      val n = length.min(data.length - pos)
      System.arraycopy(data, pos, dest, offset, n)
      pos += n
      n
