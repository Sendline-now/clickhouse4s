package clickhouse4s

import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{CodecError, Field, RowDecoder, RowEncoder}

import scala.jdk.CollectionConverters.given

private final case class Event(value: Int) derives RowEncoder

private final class Fatal extends scala.util.control.ControlThrowable

final class BufferSpec extends AnyWordSpec, Matchers:
  private def worker(config: BufferConfig, prepares: AtomicInteger = new AtomicInteger())(send: (Vector[Event], String) => Unit): BufferWorker[Event] =
    val pool   = new WritePool(new ConnectionPool:
      def close(): Unit      = ()
      def session(): Session = new Session:
        def close(): Unit                                                                                                                     = ()
        def ping(timeout: FiniteDuration): Unit                                                                                               = fail()
        def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, options: QueryOptions): Cursor[A]                     = fail()
        def execute(statement: Statement, options: QueryOptions): CommandResult                                                               = fail()
        def prepare[A](table: Table[A], options: QueryOptions): Vector[Field]                                                                 =
          prepares.incrementAndGet()
          table.fields
        def insert[A](table: Table[A], rows: Vector[A], options: InsertOptions, prepared: Option[Vector[Field]], maxBytes: Int): InsertResult =
          send(rows.asInstanceOf[Vector[Event]], options.deduplicationToken.get)
          InsertResult(Some(UUID.randomUUID()), rows.size.toLong))
    val result = new BufferWorker(pool, Table[Event]("events"), InsertOptions(), config)
    pool.start(result)
    result

  private def rejected(rows: Vector[Event]): Nothing =
    throw InsertFailure(UUID.randomUUID(), WriteOutcome.NotSent, CodecError(s"Column value, row 1: rejected in a batch of ${rows.size}"))

  private def eventually(condition: => Boolean): Boolean =
    val limit = 5.seconds.fromNow
    while !condition && limit.hasTimeLeft() do Thread.sleep(10)
    condition

  "Buffered inserts" should {
    "send the good rows of a batch and fail only the row the codec rejects" in {
      val prepares = new AtomicInteger()
      val sent     = new ConcurrentLinkedQueue[Int]()
      val losses   = new ConcurrentLinkedQueue[BufferLoss]()
      val buffer   = worker(BufferConfig(batch = BatchSize(10), flushInterval = 1.minute, onLoss = loss => { losses.add(loss); () }), prepares) { (rows, _) =>
        if rows.exists(_.value == 7) then rejected(rows)
        rows.foreach(row => sent.add(row.value))
      }
      (1 to 10).foreach(i => buffer.offer(Event(i)) shouldBe true)
      val stats    = buffer.stop()
      stats.acknowledged shouldBe 9
      stats.failed shouldBe 1
      stats.pending shouldBe 0
      sent.asScala.toVector.sorted shouldBe (1 to 10).filter(_ != 7)
      losses.asScala.toVector.map(loss => loss.rows -> loss.outcome) shouldBe Vector(1 -> WriteOutcome.NotSent)
      prepares.get shouldBe 1
    }

    "describe the table again once when a cached layout stops encoding, then send the batch" in {
      val prepares  = new AtomicInteger()
      val delivered = new CountDownLatch(1)
      val altered   = new AtomicBoolean()
      val buffer    = worker(BufferConfig(batch = BatchSize(1), flushInterval = 1.minute), prepares) { (rows, _) =>
        if altered.getAndSet(false) then rejected(rows)
        delivered.countDown()
      }
      buffer.offer(Event(1)) shouldBe true
      delivered.await(5, TimeUnit.SECONDS) shouldBe true
      altered.set(true)
      buffer.offer(Event(2)) shouldBe true
      val stats     = buffer.stop()
      stats.acknowledged shouldBe 2
      stats.failed shouldBe 0
      stats.retries shouldBe 0
      prepares.get shouldBe 2
    }

    "make an immediate last attempt when the buffer closes during a retry pause" in {
      val attempts = new AtomicInteger()
      val failed   = new CountDownLatch(1)
      val buffer   = worker(BufferConfig(batch = BatchSize(1), retryDelays = Vector(1.minute))) { (_, _) =>
        if attempts.incrementAndGet() == 1 then
          failed.countDown()
          throw InsertFailure(UUID.randomUUID(), WriteOutcome.ServerFailed, ServerError(None, 252, ""))
      }
      buffer.offer(Event(1)) shouldBe true
      failed.await(5, TimeUnit.SECONDS) shouldBe true
      val started  = System.nanoTime()
      val stats    = buffer.stop()
      (System.nanoTime() - started).nanos should be < 5.seconds
      stats.acknowledged shouldBe 1
      stats.retries shouldBe 1
      attempts.get shouldBe 2
    }

    "send by size when the capacity is smaller than the batch size" in {
      val delivered = new CountDownLatch(2)
      val buffer    = worker(BufferConfig(capacity = 3, batch = BatchSize(maxRows = 500), flushInterval = 1.minute)) { (rows, _) =>
        rows.size shouldBe 3
        delivered.countDown()
      }
      (1 to 3).foreach(i => buffer.offer(Event(i)) shouldBe true)
      eventually(buffer.stats.acknowledged == 3) shouldBe true
      (4 to 6).foreach(i => buffer.offer(Event(i)) shouldBe true)
      delivered.await(5, TimeUnit.SECONDS) shouldBe true
      val stats     = buffer.stop()
      stats.acknowledged shouldBe 6
      stats.dropped shouldBe 0
    }

    "account for the active batch and the queue when the worker dies of a fatal error" in {
      val started = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val losses  = new ConcurrentLinkedQueue[BufferLoss]()
      val buffer  = worker(BufferConfig(batch = BatchSize(2), onLoss = loss => { losses.add(loss); () })) { (_, _) =>
        started.countDown()
        release.await()
        throw Fatal()
      }
      buffer.offer(Event(1)) shouldBe true
      buffer.offer(Event(2)) shouldBe true
      started.await(5, TimeUnit.SECONDS) shouldBe true
      (3 to 5).foreach(i => buffer.offer(Event(i)) shouldBe true)
      release.countDown()
      eventually(buffer.stats.pending == 0) shouldBe true
      eventually(losses.asScala.count(_.reason.isInstanceOf[LossReason.Failed]) == 2) shouldBe true
      val stats   = buffer.stats
      stats.unknown shouldBe 2
      stats.failed shouldBe 3
      buffer.offer(Event(6)) shouldBe false
      buffer.stats.lastLoss.get.reason shouldBe LossReason.Closed
      losses.asScala.toVector.map(_.reason).collect { case LossReason.Failed(cause) => cause.getClass } should contain only classOf[Fatal]
      buffer.stop().pending shouldBe 0
    }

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
