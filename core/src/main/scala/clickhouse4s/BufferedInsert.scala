package clickhouse4s

import java.util.UUID
import java.util.concurrent.{TimeUnit, TimeoutException}

import scala.util.Using
import scala.util.control.NonFatal
import scala.concurrent.duration.*

import clickhouse4s.codec.{BatchOverflow, CodecError, Field}

final case class BufferConfig(
    capacity: Int = 10000,
    batch: BatchSize = BatchSize(maxRows = 500),
    flushInterval: FiniteDuration = 5.seconds,
    retryDelays: Vector[FiniteDuration] = Vector(1.second, 5.seconds, 15.seconds, 30.seconds, 60.seconds),
    retryUnknown: Boolean = false,
    shutdownTimeout: FiniteDuration = 10.seconds,
    onLoss: BufferLoss => Unit = _ => ()
):
  require(capacity > 0 && flushInterval > Duration.Zero && shutdownTimeout > Duration.Zero)
  require(retryDelays.forall(_ >= Duration.Zero))

enum LossReason:
  case Full, Closed, ShutdownTimeout
  case Failed(cause: Throwable)

  override def toString: String = productPrefix

final case class BufferLoss(rows: Int, outcome: WriteOutcome, reason: LossReason, token: Option[String]):
  override def toString: String = s"BufferLoss($rows,$outcome,$reason)"
final case class BufferStats(acknowledged: Long, dropped: Long, failed: Long, unknown: Long, pending: Long, retries: Long, lastLoss: Option[BufferLoss])

final class BufferedInsert[F[*], A] private[clickhouse4s] (worker: BufferWorker[A], runtime: Runtime[F, ?]):
  def offer(row: A): F[Boolean]                      = runtime.delay(worker.offer(row))
  def stats: F[BufferStats]                          = runtime.delay(worker.stats)
  def close: F[BufferStats]                          = runtime.blocking(worker.stop())
  private[clickhouse4s] def unsafeStats: BufferStats = worker.stats

private final class WritePool(pool: ConnectionPool) extends ConnectionPool:
  private val workers = scala.collection.mutable.Set.empty[BufferWorker[?]]
  private var closed  = false

  def session(): Session                    = pool.session()
  def start(worker: BufferWorker[?]): Unit  = synchronized {
    if closed then throw IllegalStateException("Client closed")
    worker.start()
    workers.addOne(worker)
    ()
  }
  def remove(worker: BufferWorker[?]): Unit = synchronized {
    val _ = workers.remove(worker)
  }
  def close(): Unit                         =
    val active = synchronized {
      closed = true
      workers.toVector
    }
    active.foreach(_.shutdown())
    try active.foreach(_.stop())
    finally pool.close()

private final class BufferWorker[A](owner: WritePool, table: Table[A], options: InsertOptions, config: BufferConfig):
  require(options.query.queryId.isEmpty && options.deduplicationToken.isEmpty, "Buffered inserts generate query IDs and batch tokens")
  private val queue                                           = new java.util.ArrayDeque[A]()
  private val thread                                          = new Thread(() => run(), "clickhouse4s-buffer")
  private val batchRows                                       = config.batch.maxRows.min(config.capacity)
  private var deadline                                        = Option.empty[Deadline]
  private var flushAt                                         = 0L
  private var acknowledged, dropped, failed, unknown, retries = 0L
  private var active                                          = 0
  private var lastLoss                                        = Option.empty[BufferLoss]
  private var sending                                         = Option.empty[String]
  private var dispatched                                      = 0
  private var fields                                          = Option.empty[Vector[Field]]
  private var ended                                           = false
  thread.setDaemon(true)

  def start(): Unit = thread.start()

  def stats: BufferStats = synchronized {
    BufferStats(acknowledged, dropped, failed, unknown, queue.size().toLong + active, retries, lastLoss)
  }

  private def report(loss: BufferLoss): Unit =
    try config.onLoss(loss)
    catch
      case _: InterruptedException => ()
      case NonFatal(_)             => ()

  def offer(row: A): Boolean =
    val rejection = synchronized {
      if deadline.nonEmpty || ended || queue.size() >= config.capacity then
        val reason = if deadline.nonEmpty || ended then LossReason.Closed else LossReason.Full
        dropped += 1
        lastLoss = Some(BufferLoss(1, WriteOutcome.NotSent, reason, None))
        lastLoss
      else
        if queue.isEmpty then flushAt = System.nanoTime() + config.flushInterval.toNanos
        queue.addLast(row)
        if queue.size() == 1 || queue.size() == batchRows then notifyAll()
        None
    }
    rejection.foreach(report)
    rejection.isEmpty

  def shutdown(): Unit = synchronized {
    if deadline.isEmpty then deadline = Some(config.shutdownTimeout.fromNow)
    notifyAll()
  }

  def stop(): BufferStats =
    shutdown()
    val losses = synchronized {
      val limit = deadline.get
      while !ended && limit.hasTimeLeft() && Thread.currentThread() != thread do TimeUnit.NANOSECONDS.timedWait(this, limit.timeLeft.toNanos)
      if ended || Thread.currentThread() == thread then List.empty
      else
        val losses = drain(LossReason.ShutdownTimeout)
        thread.interrupt()
        notifyAll()
        losses
    }
    losses.foreach(report)
    if Thread.currentThread() != thread then owner.remove(this)
    stats

  private def drain(reason: LossReason): List[BufferLoss] =
    ended = true
    val losses = List(
      BufferLoss(dispatched, WriteOutcome.Unknown, reason, sending),
      BufferLoss(active - dispatched, WriteOutcome.NotSent, reason, None),
      BufferLoss(queue.size(), WriteOutcome.NotSent, reason, None)
    ).filter(_.rows > 0)
    queue.clear()
    losses.foreach(account)
    active = 0
    clearDispatch()
    losses

  private def abandon(error: Throwable): Unit =
    val losses = synchronized {
      if ended then List.empty else drain(LossReason.Failed(error))
    }
    losses.foreach(report)

  private def clearDispatch(): Unit =
    sending = None
    dispatched = 0

  private def account(loss: BufferLoss): Unit =
    if loss.outcome == WriteOutcome.Unknown then unknown += loss.rows else failed += loss.rows
    lastLoss = Some(loss)

  private def take(): Vector[A] = synchronized {
    while !ended && deadline.isEmpty && (queue.isEmpty || queue.size() < batchRows && flushAt - System.nanoTime() > 0) do
      if queue.isEmpty then wait()
      else TimeUnit.NANOSECONDS.timedWait(this, flushAt - System.nanoTime())
    if ended || queue.isEmpty then Vector.empty
    else
      active = queue.size().min(batchRows)
      Vector.fill(active)(queue.removeFirst())
  }

  private def pause(delay: FiniteDuration): Unit = synchronized {
    val until = System.nanoTime() + delay.toNanos
    while !ended && deadline.isEmpty && until - System.nanoTime() > 0 do TimeUnit.NANOSECONDS.timedWait(this, until - System.nanoTime())
  }

  private def run(): Unit =
    try
      var batch = take()
      while batch.nonEmpty do
        write(batch, refreshed = false)
        batch = take()
    catch
      case error: Throwable =>
        abandon(error)
        if !error.isInstanceOf[InterruptedException] then throw error
    finally
      synchronized {
        ended = true
        notifyAll()
      }
      owner.remove(this)

  private def recordFailure(loss: BufferLoss, keepSchema: Boolean = false): Unit =
    if !keepSchema then fields = None
    val publish = synchronized {
      if !ended then
        clearDispatch()
        active -= loss.rows
        account(loss)
      !ended
    }
    if publish then report(loss)

  private def write(rows: Vector[A], refreshed: Boolean): Unit =
    val token     = UUID.randomUUID().toString
    val input     = options.copy(deduplicationToken = Some(token))
    var attempt   = 0
    var uncertain = false
    var complete  = false
    var current   = refreshed
    while !complete do
      var submitted = false
      try
        if fields.isEmpty then
          fields = Some(Using.resource(owner.session())(_.prepare(table, options.query)))
          current = true
        Using.resource(owner.session()) { session =>
          synchronized {
            if ended then throw InterruptedException()
            submitted = true
            sending = Some(token)
            dispatched = rows.length
          }
          val _ = session.insert(table, rows, input, fields, config.batch.maxBytes)
        }
        synchronized {
          if !ended then
            acknowledged += rows.length
            active -= rows.length
            clearDispatch()
        }
        complete = true
      catch
        case failure: InterruptedException                                                                             =>
          val outcome = if submitted || uncertain then WriteOutcome.Unknown else WriteOutcome.NotSent
          recordFailure(BufferLoss(rows.length, outcome, LossReason.Failed(failure), Some(token)))
          if synchronized(ended) then throw failure
          complete = true
        case InsertFailure(_, WriteOutcome.NotSent, _: CodecError) if !current && !uncertain                           =>
          synchronized { clearDispatch() }
          fields = None
        case InsertFailure(_, WriteOutcome.NotSent, _: BatchOverflow | _: CodecError) if rows.length > 1 && !uncertain =>
          synchronized { clearDispatch() }
          val (left, right) = rows.splitAt(rows.length / 2)
          write(left, current)
          write(right, current)
          complete = true
        case NonFatal(error)                                                                                           =>
          val (outcome, cause) = error match
            case failure: InsertFailure => failure.outcome                                                    -> failure.underlying
            case _                      => (if submitted then WriteOutcome.Unknown else WriteOutcome.NotSent) -> error
          uncertain ||= outcome == WriteOutcome.Unknown
          if !uncertain then synchronized { clearDispatch() }
          val retry            = outcome match
            case WriteOutcome.Unknown => config.retryUnknown
            case _                    =>
              cause match
                case e: ServerError                               => e.isTransient
                case _: java.io.IOException | _: TimeoutException => true
                case _                                            => false
          if retry && attempt < config.retryDelays.size then
            pause(config.retryDelays(attempt))
            attempt += 1
            synchronized {
              if ended then throw InterruptedException()
              retries += 1
            }
          else
            val rowError = current && error.isInstanceOf[InsertFailure] && cause.isInstanceOf[CodecError]
            val reason   = LossReason.Failed(error)
            recordFailure(BufferLoss(rows.length, if uncertain then WriteOutcome.Unknown else outcome, reason, Some(token)), keepSchema = rowError)
            complete = true
  end write
