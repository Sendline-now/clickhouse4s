package clickhouse4s

import java.util.UUID
import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Executors, Semaphore, TimeUnit}

import scala.util.Using
import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{Field, RowDecoder}

private final class FakeNode(slots: Int = Int.MaxValue, work: FiniteDuration = Duration.Zero):
  val pings                                                       = new AtomicInteger()
  val executes                                                    = new AtomicInteger()
  @volatile var down                                              = false
  private val leases                                              = new Semaphore(slots)
  private def lease(timeout: FiniteDuration)(body: => Unit): Unit =
    if !leases.tryAcquire(timeout.toNanos, TimeUnit.NANOSECONDS) then throw PoolTimeout("Fake pool timeout")
    try body
    finally leases.release()

  val backend: Backend = new Backend:
    private[clickhouse4s] def open(): ConnectionPool = new ConnectionPool:
      def close(): Unit      = ()
      def session(): Session = new Session:
        def close(): Unit                                                                                                                     = ()
        def ping(timeout: FiniteDuration): Unit                                                                                               =
          pings.incrementAndGet()
          lease(timeout) {
            if down then throw IOException("Connection refused")
          }
        def execute(statement: Statement, options: QueryOptions): CommandResult                                                               =
          lease(1.minute) {
            if down then throw IOException("Connection refused")
            executes.incrementAndGet()
            Thread.sleep(work.toMillis)
          }
          CommandResult(UUID.randomUUID())
        def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, options: QueryOptions): Cursor[A]                     = ???
        def prepare[A](table: Table[A], options: QueryOptions): Vector[Field]                                                                 = ???
        def insert[A](table: Table[A], rows: Vector[A], options: InsertOptions, prepared: Option[Vector[Field]], maxBytes: Int): InsertResult = ???

final class ClusterSpec extends AnyWordSpec, Matchers:
  private val command                                    = new Statement("SELECT 1", Vector.empty)
  private def run(pool: ConnectionPool): CommandResult   = Using.resource(pool.session())(_.execute(command, QueryOptions()))
  private def eventually(condition: => Boolean): Boolean =
    val limit = 5.seconds.fromNow
    while !condition && limit.hasTimeLeft() do Thread.sleep(10)
    condition
  private def cluster(nodes: FakeNode*): Cluster         = Backend.cluster(nodes.head.backend, nodes.tail.map(_.backend)*)

  "A cluster" should {
    "check a node once per interval rather than before every operation" in {
      val node = new FakeNode
      Using.resource(cluster(node).open()) { pool =>
        (1 to 5).foreach(_ => run(pool))
      }
      node.pings.get shouldBe 1
      node.executes.get shouldBe 5
    }

    "treat a busy pool as a live node and let the operation wait for a connection" in {
      val left  = new FakeNode(slots = 1, work = 200.millis)
      val right = new FakeNode(slots = 1, work = 200.millis)
      val tasks = Executors.newFixedThreadPool(10)
      try
        Using.resource(cluster(left, right).withProbeTimeout(50.millis).open()) { pool =>
          val results = (1 to 10).map(_ => tasks.submit(() => run(pool)))
          results.foreach(_.get(30, TimeUnit.SECONDS))
        }
      finally tasks.shutdownNow(): Unit
      left.executes.get + right.executes.get shouldBe 10
      left.executes.get should be > 0
      right.executes.get should be > 0
    }

    "leave a failed node alone until a background check finds it alive again" in {
      val left  = new FakeNode
      val right = new FakeNode
      left.down = true
      Using.resource(cluster(left, right).withCheckInterval(1.second).open()) { pool =>
        (1 to 6).foreach(_ => run(pool))
        left.pings.get shouldBe 1
        right.executes.get shouldBe 6
        left.down = false
        eventually(left.pings.get >= 2) shouldBe true
        eventually { run(pool); left.executes.get > 0 } shouldBe true
      }
    }

    "suspect a node after a connection failure and check it before the next operation" in {
      val left  = new FakeNode
      val right = new FakeNode
      Using.resource(cluster(left, right).open()) { pool =>
        run(pool)
        run(pool)
        left.down = true
        val failures = (1 to 2).count(_ => scala.util.Try(run(pool)).isFailure)
        failures shouldBe 1
        (1 to 4).foreach(_ => run(pool))
        left.pings.get shouldBe 2
      }
    }

    "fail a ping when every node is unreachable" in {
      val node = new FakeNode
      node.down = true
      Using.resource(cluster(node).open()) { pool =>
        an[IOException] should be thrownBy Using.resource(pool.session())(_.ping(1.second))
      }
    }
  }
