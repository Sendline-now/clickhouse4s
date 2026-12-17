package clickhouse4s

import java.util.UUID
import java.nio.charset.StandardCharsets.UTF_8

import scala.util.Using

import clickhouse4s.codec.{BatchOverflow, Field}

final case class BatchSize(maxRows: Int = 8192, maxBytes: Int = 8 * 1024 * 1024):
  require(maxRows > 0 && maxBytes > 0 && maxBytes < Int.MaxValue)

final case class IngestSummary(submittedRows: Long, submittedBatches: Long, last: Option[InsertResult])

final case class IngestFailure(acknowledged: IngestSummary, underlying: Throwable)
    extends RuntimeException(s"Ingest stopped after ${acknowledged.submittedRows} acknowledged rows", underlying):
  def outcome: WriteOutcome = underlying match
    case failure: InsertFailure => failure.outcome
    case _                      => WriteOutcome.NotSent

private[clickhouse4s] final class BatchWriter[A](pool: ConnectionPool, table: Table[A], options: InsertOptions, val size: BatchSize):
  private var summary                            = IngestSummary(0L, 0L, None)
  private lazy val fields: Option[Vector[Field]] = Some(Using.resource(pool.session())(_.prepare(table, options.query)))
  private val buffer                             = Vector.newBuilder[A]
  private var count                              = 0

  def offer(row: A): Boolean =
    buffer += row
    count += 1
    count == size.maxRows

  def flush(): Unit =
    if count > 0
    then
      val rows = buffer.result()
      buffer.clear()
      count = 0
      submit(rows)

  def finish(): IngestSummary =
    flush()
    summary

  def failure(error: Throwable): IngestFailure = IngestFailure(summary, error)

  private def submit(rows: Vector[A]): Unit =
    val layout = fields
    val input  =
      if options.query.queryId.isEmpty && options.deduplicationToken.isEmpty then options
      else
        val suffix = s":${summary.submittedRows}:${rows.length}"
        val query  = options.query.copy(queryId = options.query.queryId.map(id => UUID.nameUUIDFromBytes((id.toString + suffix).getBytes(UTF_8))))
        val token  = options.deduplicationToken.map { value =>
          require(value.nonEmpty, "Empty deduplication token")
          value + suffix
        }
        options.copy(query = query, deduplicationToken = token)
    try
      Using.resource(pool.session()) { session =>
        val receipt = session.insert(table, rows, input, layout, size.maxBytes)
        summary = IngestSummary(Math.addExact(summary.submittedRows, receipt.submittedRows), Math.incrementExact(summary.submittedBatches), Some(receipt))
      }
    catch
      case InsertFailure(_, WriteOutcome.NotSent, _: BatchOverflow) if rows.size > 1 =>
        val (left, right) = rows.splitAt(rows.length / 2)
        submit(left)
        submit(right)
