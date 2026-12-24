package clickhouse4s.benchmarks

import java.io.InputStream
import java.util.concurrent.TimeUnit

import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole

import clickhouse4s.codec.native.Block
import clickhouse4s.codec.rowbinary.{RowBinary, RowLimits}
import clickhouse4s.codec.{BinaryInput, BinaryOutput, DataType, Field, RowCodec}

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
class EventCodecBenchmark:
  import EventCodecBenchmark.*

  private val codec  = summon[RowCodec[Event]]
  private val layout = Event.Columns.map((name, kind) => Field(name, DataType.parse(kind)))
  private val events = Vector.tabulate(Rows)(n => Event.numbered(n.toLong))

  private var nativeBytes    = Array.emptyByteArray
  private var rowBinaryBytes = Array.emptyByteArray

  @Setup
  def setUp(): Unit =
    nativeBytes = writeNative().toByteArray
    rowBinaryBytes = writeRowBinary().toByteArray
    require(collect(readNative) == events, "The Native block does not read back the events it was written from")
    require(collect(readRowBinary) == events, "RowBinary does not read back the events it was written from")

  @Benchmark
  def nativeRead(blackhole: Blackhole): Unit = readNative(event => blackhole.consume(event))

  @Benchmark
  def nativeWrite(): BinaryOutput = writeNative()

  @Benchmark
  def rowBinaryRead(blackhole: Blackhole): Unit = readRowBinary(event => blackhole.consume(event))

  @Benchmark
  def rowBinaryWrite(): BinaryOutput = writeRowBinary()

  private def readNative(visit: Event => Unit): Unit =
    val block = Block.read(new BinaryInput(new ArraySource(nativeBytes), Limit))
    val bound = codec.bind(block.fields, identity)
    var row   = 0
    while row < block.rows do
      visit(bound.at(block.columns, row))
      row += 1

  private def readRowBinary(visit: Event => Unit): Unit =
    val rows  = new RowBinary(new ArraySource(rowBinaryBytes), RowLimits())
    val bound = codec.bind(rows.fields, identity)
    while rows.hasNext do visit(rows.read(bound))

  private def writeNative(): BinaryOutput =
    val out = new BinaryOutput(Limit)
    Block.write(out, layout, codec, events)
    out

  private def writeRowBinary(): BinaryOutput =
    val out = new BinaryOutput(Limit)
    RowBinary.write(out, layout, codec, events)
    out

  private def collect(read: (Event => Unit) => Unit): Vector[Event] =
    val found = Vector.newBuilder[Event]
    read(event => found.addOne(event): Unit)
    found.result()

object EventCodecBenchmark:
  val Rows  = 10000
  val Limit = 64 * 1024 * 1024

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
