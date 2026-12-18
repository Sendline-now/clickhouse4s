package clickhouse4s.benchmarks

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.compiletime.uninitialized

import cats.effect.IO
import org.openjdk.jmh.annotations.*

import clickhouse4s.runtime.cats.CatsStream
import clickhouse4s.{BatchSize, BufferConfig, BufferStats, BufferedInsert, ClickHouseClient, InsertResult, PreparedInsert}

import cats.effect.unsafe.implicits.given

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
class InsertBenchmark:
  import Live.*

  private val counter = AtomicInteger(0)
  private val rows    = singles.map(Vector(_))

  private var admin: Admin                                     = uninitialized
  private var held: Held[ClickHouseClient[IO, CatsStream[IO]]] = uninitialized
  private var client: ClickHouseClient[IO, CatsStream[IO]]     = uninitialized
  private var writer: PreparedInsert[IO, Event]                = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = Admin()
    admin.prepare()
    held = Held(ClientOps.openCats(Live.native))
    client = held.value
    writer = client.insertInto(inserted).prepare.unsafeRunSync()
    checked()

  private def checked(): Unit =
    admin.clearInserted()
    val written  = Vector(insertOneUnprepared(), insertOnePrepared(), insertTenThousandPrepared()).map(_.submittedRows)
    val small    = bufferTenThousandInBatchesOf500()
    val large    = bufferTenThousandInOneBatch()
    require(written == Vector(1L, 1L, Page.toLong), "A direct insert does not report the rows it wrote")
    require(Vector(small, large).forall(stats => stats.acknowledged == Page && stats.dropped + stats.failed + stats.unknown == 0), "A buffer loses rows")
    val expected = (singles.take(2) ++ batch ++ batch ++ batch).sortBy(_.id)
    require(admin.inserted() == expected, "The inserted events do not read back")

  @Setup(Level.Iteration)
  def clear(): Unit = admin.clearInserted()

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    held.close()
    admin.close()

  private def single(): Vector[Event] = rows((counter.getAndIncrement() & Int.MaxValue) % Singles)

  @Benchmark def insertOneUnprepared(): InsertResult            = client.insertInto(inserted).values(single()).unsafeRunSync()
  @Benchmark def insertOnePrepared(): InsertResult              = writer.values(single()).unsafeRunSync()
  @Benchmark def insertTenThousandPrepared(): InsertResult      = writer.values(batch).unsafeRunSync()
  @Benchmark def bufferTenThousandInBatchesOf500(): BufferStats = buffered(BatchSize(maxRows = 500))
  @Benchmark def bufferTenThousandInOneBatch(): BufferStats     = buffered(BatchSize(maxRows = Page))

  private def buffered(size: BatchSize): BufferStats =
    client
      .insertInto(inserted)
      .buffered(BufferConfig(capacity = 2 * Page, batch = size))
      .flatMap(buffer => offerAll(buffer, 0).flatMap(_ => buffer.close))
      .unsafeRunSync()

  private def offerAll(buffer: BufferedInsert[IO, Event], from: Int): IO[Unit] =
    if from == batch.length then IO.unit else buffer.offer(batch(from)).flatMap(_ => offerAll(buffer, from + 1))
