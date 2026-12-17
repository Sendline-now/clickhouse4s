package clickhouse4s

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{Field, RowDecoder, RowEncoder}

private final case class Event(value: Int) derives RowEncoder

final class BufferSpec extends AnyWordSpec, Matchers:
  private def worker(config: BufferConfig)(send: (Vector[Event], String) => Unit): BufferWorker[Event] =
    val pool   = new WritePool(new ConnectionPool:
      def close(): Unit      = ()
      def session(): Session = new Session:
        def close(): Unit                                                                                                                     = ()
        def ping(timeout: FiniteDuration): Unit                                                                                               = fail()
        def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, options: QueryOptions): Cursor[A]                     = fail()
        def execute(statement: Statement, options: QueryOptions): CommandResult                                                               = fail()
        def prepare[A](table: Table[A], options: QueryOptions): Vector[Field]                                                                 = table.fields
        def insert[A](table: Table[A], rows: Vector[A], options: InsertOptions, prepared: Option[Vector[Field]], maxBytes: Int): InsertResult =
          send(rows.asInstanceOf[Vector[Event]], options.deduplicationToken.get)
          InsertResult(Some(UUID.randomUUID()), rows.size.toLong))
    val result = new BufferWorker(pool, Table[Event]("events"), InsertOptions(), config)
    pool.start(result)
    result

  "Buffered inserts" should {
    "never retry an ambiguous outcome unless requested and keep one token across retries" in {
      List(false, true).foreach { retry =>
        val tokens = Vector.newBuilder[String]
        val buffer = worker(BufferConfig(retryDelays = Vector(Duration.Zero), retryUnknown = retry)) { (_, token) =>
          tokens += token
          throw InsertFailure(UUID.randomUUID(), WriteOutcome.Unknown, new java.io.IOException())
        }
        buffer.offer(Event(1)) shouldBe true
        val stats  = buffer.stop()
        stats.unknown shouldBe 1
        stats.retries shouldBe (if retry then 1 else 0)
        tokens.result().distinct shouldBe Vector(stats.lastLoss.get.token.get)
        buffer.stop() shouldBe stats
      }
    }

    "classify an unwrapped transport failure after dispatch as unknown" in {
      val buffer = worker(BufferConfig(retryDelays = Vector(Duration.Zero))) { (_, _) => throw new java.io.IOException("lost acknowledgement") }
      buffer.offer(Event(1)) shouldBe true
      val stats  = buffer.stop()
      stats.unknown shouldBe 1
      stats.retries shouldBe 0
      stats.lastLoss.get.toString should not include stats.lastLoss.get.token.get
    }

    "separate full queue, deadline and closed losses" in {
      val started = new CountDownLatch(1)
      val block   = new CountDownLatch(1)
      val config  = BufferConfig(1, BatchSize(1), shutdownTimeout = 100.millis)
      val buffer  = worker(config) { (_, _) =>
        started.countDown()
        block.await()
      }
      try
        buffer.offer(Event(1)) shouldBe true
        started.await(5, TimeUnit.SECONDS) shouldBe true
        buffer.offer(Event(2)) shouldBe true
        buffer.offer(Event(3)) shouldBe false
        buffer.stats.lastLoss.get.reason shouldBe LossReason.Full
        val end = buffer.stop()
        end.unknown shouldBe 1
        end.failed shouldBe 1
        end.dropped shouldBe 1
        end.pending shouldBe 0
        buffer.offer(Event(4)) shouldBe false
        buffer.stats.lastLoss.get.reason shouldBe LossReason.Closed
      finally block.countDown()
    }

    "flush on time, retry transient rejections and report permanent failures" in {
      val delivered = new CountDownLatch(1)
      val losses    = Vector.newBuilder[BufferLoss]
      var first     = true
      val buffer    = worker(BufferConfig(flushInterval = 15.millis, retryDelays = Vector(Duration.Zero), onLoss = loss => { losses += loss; () })) { (rows, _) =>
        if first || rows.head.value == 2 then
          val code = if first then 252 else 60
          first = false
          throw InsertFailure(UUID.randomUUID(), WriteOutcome.ServerFailed, ServerError(None, code, ""))
        delivered.countDown()
      }
      buffer.offer(Event(1)) shouldBe true
      delivered.await(5, TimeUnit.SECONDS) shouldBe true
      buffer.offer(Event(2)) shouldBe true
      val stats     = buffer.stop()
      stats.acknowledged shouldBe 1
      stats.retries shouldBe 1
      stats.failed shouldBe 1
      losses.result().map(_.outcome) shouldBe Vector(WriteOutcome.ServerFailed)
    }
  }
