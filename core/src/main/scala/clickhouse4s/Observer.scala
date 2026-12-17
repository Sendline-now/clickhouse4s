package clickhouse4s

import java.util.UUID

import scala.util.control.NonFatal
import scala.concurrent.duration.FiniteDuration

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{Field, RowDecoder}

enum Operation:
  case Query, Execute, Prepare, Insert, Ping

enum Completion:
  case Success, Stopped, Failed
  case WriteFailed(outcome: WriteOutcome)

final case class Observation(operation: Operation, queryId: Option[UUID], completion: Completion, rows: Long, elapsedNanos: Long)

trait Observer:
  def record(event: Observation): Unit

private final class ObservedPool(pool: ConnectionPool, observer: Observer) extends ConnectionPool:
  def session(): Session = new ObservedSession(pool.session(), observer)
  def close(): Unit      = pool.close()

private final class ObservedSession(session: Session, observer: Observer) extends Session:
  private var started   = 0L
  private var rows      = 0L
  private var operation = Operation.Ping
  private var id        = Option.empty[UUID]
  private var pending   = false

  private def start(op: Operation, queryId: Option[UUID]): Unit =
    operation = op
    id = queryId
    started = System.nanoTime()
    pending = true

  private def finish(status: Completion): Unit =
    if pending
    then
      pending = false
      try observer.record(Observation(operation, id, status, rows, System.nanoTime() - started))
      catch case NonFatal(_) => ()

  private def attempt[A](f: => A): A =
    try f
    catch
      case e: InsertFailure        =>
        finish(Completion.WriteFailed(e.outcome))
        throw e
      case e: InterruptedException =>
        finish(if operation == Operation.Insert then Completion.WriteFailed(WriteOutcome.Unknown) else Completion.Stopped)
        throw e
      case NonFatal(e)             =>
        finish(Completion.Failed)
        throw e

  private def run[A](op: Operation, queryId: Option[UUID])(body: => A): A =
    start(op, queryId)
    val result = attempt(body)
    finish(Completion.Success)
    result

  def ping(timeout: FiniteDuration): Unit = run(Operation.Ping, None)(session.ping(timeout))

  def prepare[A](table: Table[A], options: QueryOptions): Vector[Field] =
    run(Operation.Prepare, None)(session.prepare(table, options))

  def execute(statement: Statement, options: QueryOptions): CommandResult =
    val queryId = options.queryId.orElse(Some(UUID.randomUUID()))
    run(Operation.Execute, queryId)(session.execute(statement, options.copy(queryId = queryId)))

  def insert[A](table: Table[A], batch: Vector[A], options: InsertOptions, prepared: Option[Vector[Field]], maxBytes: Int): InsertResult =
    val queryId = options.query.queryId.orElse(Some(UUID.randomUUID()))
    val input   = options.copy(query = options.query.copy(queryId = queryId))
    run(Operation.Insert, queryId) {
      val receipt = session.insert(table, batch, input, prepared, maxBytes)
      rows = receipt.submittedRows
      receipt
    }

  def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, options: QueryOptions): Cursor[A] =
    val queryId = options.queryId.orElse(Some(UUID.randomUUID()))
    start(Operation.Query, queryId)
    val cursor  = attempt(session.query(statement, decoder, naming, options.copy(queryId = queryId)))
    new Cursor[A]:
      def hasNext: Boolean                 =
        val more = attempt(cursor.hasNext)
        if !more then finish(Completion.Success)
        more
      def next(): A                        =
        val row = attempt(cursor.next())
        rows += 1
        row
      def takeChunk(limit: Int): Vector[A] =
        val chunk = attempt(cursor.takeChunk(limit))
        rows += chunk.length
        chunk

  def close(): Unit =
    try session.close()
    finally finish(Completion.Stopped)
