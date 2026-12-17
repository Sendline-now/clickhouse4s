package clickhouse4s

import java.util.UUID

import scala.concurrent.duration.FiniteDuration

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{Field, RowDecoder}

trait Backend:
  self =>
  final def observed(observer: Observer): Backend = new Backend:
    def open(): ConnectionPool = new ObservedPool(self.open(), observer)

  private[clickhouse4s] def open(): ConnectionPool

private[clickhouse4s] trait ConnectionPool extends AutoCloseable:
  def session(): Session

private[clickhouse4s] trait Session extends AutoCloseable:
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
  def hasNext: Boolean
  def next(): A
  def takeChunk(limit: Int): Vector[A]

@scala.annotation.implicitNotFound("Import the stream evidence for your runtime, e.g. clickhouse4s.runtime.cats.CatsInstances.given")
trait Streamable[S[*], A]

object Streamable:
  private[clickhouse4s] def instance[S[*], A]: Streamable[S, A] = new Streamable[S, A] {}

private[clickhouse4s] trait Runtime[F[*], S[*]]:
  def blocking[A](body: => A): F[A]
  def scoped[A](pool: ConnectionPool)(body: Session => A): F[A]
  def ingest[A](source: S[A], writer: => BatchWriter[A])(using Streamable[S, A]): F[IngestSummary]
  def stream[A](pool: ConnectionPool)(body: Session => Cursor[A])(using Streamable[S, A]): S[A]

private[clickhouse4s] object Cursor:
  def chunk[A](cursor: Cursor[A]): Option[Vector[A]] =
    if cursor.hasNext then Some(cursor.takeChunk(512)) else None

final case class CommandResult(queryId: UUID)
final case class InsertResult(queryId: Option[UUID], submittedRows: Long)

enum WriteOutcome:
  case NotSent, ServerFailed, Unknown

final case class InsertFailure(queryId: UUID, outcome: WriteOutcome, underlying: Throwable) extends RuntimeException(s"Insert $queryId failed ($outcome)", underlying)

final case class ServerError(queryId: Option[UUID], code: Int, serverMessage: String, serverName: String = "")
    extends RuntimeException(s"ClickHouse error $code" + queryId.fold("")(id => s" for $id")):
  override def toString: String = getMessage

final case class ProtocolError(detail: String)    extends RuntimeException(detail)
final case class CardinalityError(detail: String) extends RuntimeException(detail)
