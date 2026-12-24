package clickhouse4s.benchmarks

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
class ClientBenchmark:
  import Live.*

  @Param(
    Array(
      "client-v2",
      "jdbc",
      "crobox",
      "clickhouse4s-native",
      "clickhouse4s-http",
      "clickhouse4s-native-zio",
      "clickhouse4s-native-rapid",
      "clickhouse4s-native-kyo",
      "clickhouse4s-native-probe-1s",
    )
  )
  var stack: String = uninitialized

  private val counter = AtomicInteger(0)

  private var admin: Admin                    = uninitialized
  private var client: ClientOps               = uninitialized
  private var singleInserts: Array[() => Any] = uninitialized
  private var pageInsert: () => Any           = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = Admin()
    admin.prepare()
    client = ClientOps.named(stack)
    singleInserts = singles.map(event => client.inserting(Vector(event))).toArray
    pageInsert = client.inserting(batch)
    checked()

  private def checked(): Unit =
    require(client.readOne(4242) == Event.numbered(4242), s"$stack does not read one event back")
    require(client.readRange(0, Page).sortBy(_.id) == Vector.tabulate(Page)(n => Event.numbered(n.toLong)), s"$stack does not read a page of events back")
    require(client.streamDurations() == durations, s"$stack does not stream every event")
    require(SiteTotals.agree(client.siteTotals(), siteTotals), s"$stack does not read the totals per site")
    admin.clearInserted()
    pageInsert(): Unit
    singleInserts(0)(): Unit
    require(admin.inserted() == (batch :+ singles(0)).sortBy(_.id), s"$stack does not write events the way they read back")

  @Setup(Level.Iteration)
  def clear(): Unit = admin.clearInserted()

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    client.close()
    admin.close()

  private def next(): Int = counter.getAndIncrement() & Int.MaxValue

  @Benchmark def readOne(): Any           = client.readOne((next() % Rows).toLong)
  @Benchmark def readTenThousand(): Any   = client.readRange(0, Page)
  @Benchmark def streamMillion(): Long    = client.streamDurations()
  @Benchmark def aggregate(): Any         = client.siteTotals()
  @Benchmark def insertOneRow(): Any      = singleInserts(next() % Singles)()
  @Benchmark def insertTenThousand(): Any = pageInsert()
