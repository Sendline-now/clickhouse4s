package clickhouse4s

import java.util.UUID
import java.util.concurrent.TimeoutException

import scala.concurrent.duration.FiniteDuration

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{Field, RowDecoder}

trait Backend:
  self =>
  final def observed(observer: Observer): Backend = new Backend:
    def open(): ConnectionPool = new ObservedPool(self.open(), observer)

  private[clickhouse4s] def open(): ConnectionPool

object Backend:
  def cluster(first: Backend, rest: Backend*): Cluster = new Cluster(first +: rest.toVector)

private[clickhouse4s] trait ConnectionPool extends AutoCloseable:
  def session(): Session

private[clickhouse4s] trait Session extends AutoCloseable:
  def stats: SessionStats = SessionStats()
  def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, options: QueryOptions = QueryOptions()): Cursor[A]
  def execute(statement: Statement, options: QueryOptions = QueryOptions()): CommandResult
  def prepare[A](table: Table[A], options: QueryOptions): Vector[Field]
  def insert[A](
      table: Table[A],
      rows: Vector[A],
      options: InsertOptions = InsertOptions(),
      prepared: Option[Vector[Field]] = None,
      maxBytes: Int = Int.MaxValue
  ): InsertResult
  def ping(timeout: FiniteDuration): Unit

private[clickhouse4s] trait Cursor[A]:
  def totals: Option[A] = None
  def hasNext: Boolean
  def next(): A
  def takeChunk(limit: Int): Vector[A]

private[clickhouse4s] object Cursor:
  def chunk[A](cursor: Cursor[A]): Option[Vector[A]] =
    if cursor.hasNext then Some(cursor.takeChunk(512)) else None

final case class CommandResult(queryId: UUID)
final case class InsertResult(queryId: Option[UUID], submittedRows: Long)

enum WriteOutcome:
  case NotSent, ServerFailed, Unknown

final case class InsertFailure(queryId: UUID, outcome: WriteOutcome, underlying: Throwable) extends RuntimeException(s"Insert $queryId failed ($outcome)", underlying)

final case class ServerError(queryId: Option[UUID], code: Int, serverMessage: String, serverName: String = "")
    extends RuntimeException(s"ClickHouse error $code" + ServerError.name(code).fold("")(n => s" ($n)") + queryId.fold("")(id => s" for $id")):
  def codeName: Option[String]  = ServerError.name(code)
  def isTransient: Boolean      = ServerError.transient.contains(code)
  override def toString: String = getMessage

  private[clickhouse4s] def afterDispatch: WriteOutcome = if code == 319 then WriteOutcome.Unknown else WriteOutcome.ServerFailed

object ServerError:
  private val transient                       = Set(159, 202, 203, 209, 210, 241, 242, 252, 279, 285, 777, 778, 999)
  private lazy val names                      =
    val entries = new Array[String](2048)
    Option(getClass.getResourceAsStream("/clickhouse4s/error-codes.tsv")).foreach { stream =>
      scala.util.Using.resource(scala.io.Source.fromInputStream(stream, "UTF-8")) { source =>
        source.getLines().foreach { line =>
          val index = line.indexOf('\t')
          entries(line.take(index).toInt) = line.drop(index + 1)
        }
      }
    }
    entries
  private def name(code: Int): Option[String] = if code >= 0 && code < names.length then Option(names(code)) else None

final case class ProtocolError(detail: String)    extends RuntimeException(detail)
final case class CardinalityError(detail: String) extends RuntimeException(detail)

private[clickhouse4s] final class PoolTimeout(message: String) extends TimeoutException(message)
