package clickhouse4s

import scala.concurrent.duration.*

import clickhouse4s.sql.Sql
import clickhouse4s.codec.RowDecoder

trait ClickHouseClient[F[*], S[*]]:
  def query[A](sql: Sql)(using RowDecoder[A]): Read[F, S, A]
  def execute(sql: Sql, options: QueryOptions = QueryOptions()): F[CommandResult]
  def insertInto[A](table: Table[A]): Insert[F, S, A]
  def pingOrRaise(timeout: FiniteDuration = 5.seconds): F[Unit]

private[clickhouse4s] final class Client[F[*], S[*]](pool: ConnectionPool, runtime: Runtime[F, S]) extends ClickHouseClient[F, S]:
  private val writes                                                  = new WritePool(pool)
  def query[A](sql: Sql)(using decoder: RowDecoder[A]): Read[F, S, A] = new Read(pool, runtime, sql, decoder, FieldNaming.exact)
  def execute(sql: Sql, options: QueryOptions): F[CommandResult]      = runtime.scoped(pool)(_.execute(sql.render, options))
  def insertInto[A](table: Table[A]): Insert[F, S, A]                 = new Insert(writes, runtime, table)
  def pingOrRaise(timeout: FiniteDuration): F[Unit]                   = runtime.scoped(pool)(_.ping(timeout))
  private[clickhouse4s] def close: F[Unit]                            = runtime.blocking(writes.close())

final case class QueryResult[A](rows: List[A], totals: Option[A])

final class Read[F[*], S[*], A] private[clickhouse4s] (
    pool: ConnectionPool,
    runtime: Runtime[F, S],
    sql: Sql,
    decoder: RowDecoder[A],
    naming: FieldNaming,
    options: QueryOptions = QueryOptions()
):
  private def open(session: Session): Cursor[A] = session.query(sql.render, decoder, naming, options)
  private def run[B](f: Cursor[A] => B): F[B]   = runtime.scoped(pool)(s => f(open(s)))

  def withOptions(value: QueryOptions): Read[F, S, A]         = new Read(pool, runtime, sql, decoder, naming, value)
  def withNaming(style: FieldNaming): Read[F, S, A]           = new Read(pool, runtime, sql, decoder, style, options)
  def stream(using Streamable[S, A]): S[A]                    = runtime.stream(pool)(open)
  def streamAtMost(limit: Long)(using Streamable[S, A]): S[A] = runtime.stream(pool) { session =>
    require(limit >= 0, "Negative row limit")
    new Cursor[A]:
      private lazy val underlying          = open(session)
      private var remaining                = limit
      def hasNext: Boolean                 = remaining > 0 && underlying.hasNext
      def takeChunk(limit: Int): Vector[A] =
        val rows = underlying.takeChunk(math.min(remaining, limit.toLong).toInt)
        remaining -= rows.size
        rows
      def next(): A                        =
        if !hasNext then throw new java.util.NoSuchElementException("Row limit reached")
        remaining -= 1
        underlying.next()
  }
  def first: F[Option[A]]                                     = run(c => if c.hasNext then Some(c.next()) else None)
  def option: F[Option[A]]                                    = run(unique)
  def one: F[A]                                               = run(c => unique(c).getOrElse(throw CardinalityError("Expected one row, received none")))

  private def unique(c: Cursor[A]): Option[A] =
    if !c.hasNext then None
    else
      val row = c.next()
      if c.hasNext then throw CardinalityError("Expected at most one row")
      Some(row)

  def withTotals(limit: Int = Int.MaxValue): F[QueryResult[A]] = runtime.scoped(pool) { session =>
    require(limit >= 0, "Negative row limit")
    val cursor = session.query(sql.renderWithTotals(true), decoder, naming, options)
    QueryResult(collect(cursor, limit), cursor.totals)
  }

  def all: F[List[A]]                                         = collectAtMost(Int.MaxValue)
  def collectAtMost(limit: Int): F[List[A]]                   = runtime.scoped(pool) { session =>
    require(limit >= 0, "Negative row limit")
    collect(open(session), limit)
  }
  private def collect(cursor: Cursor[A], limit: Int): List[A] = {
    val result = List.newBuilder[A]
    var n      = 0
    while cursor.hasNext do
      if n >= limit then throw CardinalityError(s"More than $limit rows")
      result += cursor.next()
      n += 1
    result.result()
  }

  def fold[B](initial: => B)(step: (B, A) => B): F[B] = run { cursor =>
    var state = initial
    while cursor.hasNext do state = step(state, cursor.next())
    state
  }

final class Insert[F[*], S[*], A] private[clickhouse4s] (pool: WritePool, runtime: Runtime[F, S], table: Table[A], options: InsertOptions = InsertOptions()):
  def withOptions(value: InsertOptions): Insert[F, S, A]                                             = new Insert(pool, runtime, table, value)
  def stream(source: S[A], batch: BatchSize = BatchSize())(using Streamable[S, A]): F[IngestSummary] =
    runtime.ingest(source, new BatchWriter(pool, table, options, batch))

  def buffered(config: BufferConfig = BufferConfig()): F[BufferedInsert[F, A]] = runtime.blocking {
    val worker = new BufferWorker(pool, table, options, config)
    pool.start(worker)
    new BufferedInsert(worker, runtime)
  }

  def prepare: F[PreparedInsert[F, A]] = runtime.scoped(pool) { session =>
    val fields = session.prepare(table, options.query)
    new PreparedInsert[F, A](
      (rows, input) =>
        if rows.isEmpty then runtime.blocking(InsertResult(None, 0L))
        else runtime.scoped(pool)(_.insert(table, rows, input, Some(fields))),
      options
    )
  }

  def values(rows: Vector[A]): F[InsertResult] =
    if rows.isEmpty then runtime.blocking(InsertResult(None, 0L))
    else runtime.scoped(pool)(_.insert(table, rows, options))

final class PreparedInsert[F[*], A] private[clickhouse4s] (submit: (Vector[A], InsertOptions) => F[InsertResult], options: InsertOptions):
  def withOptions(value: InsertOptions): PreparedInsert[F, A] = new PreparedInsert(submit, value)
  def values(rows: Vector[A]): F[InsertResult]                = submit(rows, options)
