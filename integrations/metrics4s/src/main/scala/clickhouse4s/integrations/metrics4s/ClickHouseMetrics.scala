package clickhouse4s.integrations.metrics4s

import java.util.Locale

import scala.concurrent.duration.*

import _root_.metrics4s.{Observation as Reading, *}

import clickhouse4s.{BufferStats, BufferedInsert, Completion, Observation, Observer, Operation, WriteOutcome}

enum Outcome derives LabelValue:
  case Success, Stopped, Failed, NotSent, ServerFailed, Unknown

object Outcome:
  def of(completion: Completion): Outcome = completion match
    case Completion.Success                                => Success
    case Completion.Stopped                                => Stopped
    case Completion.Failed                                 => Failed
    case Completion.WriteFailed(WriteOutcome.NotSent)      => NotSent
    case Completion.WriteFailed(WriteOutcome.ServerFailed) => ServerFailed
    case Completion.WriteFailed(WriteOutcome.Unknown)      => Unknown

enum BufferOutcome derives LabelValue:
  case Acknowledged, Dropped, Failed, Unknown

object ClickHouseMetrics:
  private given LabelValue[Operation] = LabelValue.enumerated(Operation.values)(_.toString.toLowerCase(Locale.ROOT))
  private given LabelValue[String]    = LabelValue.bounded(identity)

  val operations: CounterDef[Long, (operation: Operation, outcome: Outcome)] =
    Counter("clickhouse_operations", "ClickHouse operations by kind and outcome").labelled[(operation: Operation, outcome: Outcome)]

  val duration: HistogramDef[FiniteDuration, (operation: Operation)] =
    Histogram.seconds("clickhouse_operation_seconds", "Time of an operation, from the call to its last row", Buckets.Normal).labelled[(operation: Operation)]

  val poolWait: HistogramDef[FiniteDuration, (operation: Operation)] =
    Histogram.seconds("clickhouse_pool_wait_seconds", "Time an operation waited for a connection", Buckets.Fast).labelled[(operation: Operation)]

  val bufferRows: CounterDef[Long, (buffer: String, outcome: BufferOutcome)] =
    Counter("clickhouse_buffer_rows", "Rows of buffered inserts by what became of them").labelled[(buffer: String, outcome: BufferOutcome)]

  val bufferPending: GaugeDef[Double, (buffer: String)] =
    Gauge("clickhouse_buffer_pending_rows", "Rows a buffered insert holds in its queue or is sending").labelled[(buffer: String)]

  val bufferRetries: CounterDef[Long, (buffer: String)] =
    Counter("clickhouse_buffer_retries", "Repeated attempts of buffered insert batches").labelled[(buffer: String)]

  val definitions: List[MetricDef] = List(operations, duration, poolWait, bufferRows, bufferPending, bufferRetries)

  def observer[F[*]](using metrics: Metrics[F], F: Effect[F]): Allocated[F, Observer] =
    metrics.allocatedAll((operations, duration, poolWait)).map { (operations, duration, poolWait) =>
      val count = operations.unsafe
      val time  = duration.unsafe
      val queue = poolWait.unsafe
      new Observer:
        def record(event: Observation): Unit =
          val kind = (operation = event.operation)
          count.inc((operation = event.operation, outcome = Outcome.of(event.completion)))
          time.observe(kind, event.elapsedNanos.nanos)
          queue.observe(kind, event.poolWaitNanos.nanos)
    }

  def buffers[F[*]](buffers: (String, BufferedInsert[F, ?])*)(using Metrics[F]): Allocated[F, Unit] =
    observeBuffers(buffers.map((name, buffer) => name -> (() => buffer.unsafeStats)))

  private[metrics4s] def observeBuffers[F[*]](buffers: Seq[(String, () => BufferStats)])(using metrics: Metrics[F]): Allocated[F, Unit] =
    require(buffers.map(_._1).distinct.size == buffers.size, "Buffer names must be unique")
    metrics.observeAll(buffers.map((name, read) => name -> read()))(
      Reading(bufferRows) { (all, out) =>
        all.foreach { (name, stats) =>
          out.report((buffer = name, outcome = BufferOutcome.Acknowledged), stats.acknowledged)
          out.report((buffer = name, outcome = BufferOutcome.Dropped), stats.dropped)
          out.report((buffer = name, outcome = BufferOutcome.Failed), stats.failed)
          out.report((buffer = name, outcome = BufferOutcome.Unknown), stats.unknown)
        }
      },
      Reading(bufferPending)((all, out) => all.foreach((name, stats) => out.report((buffer = name), stats.pending.toDouble))),
      Reading(bufferRetries)((all, out) => all.foreach((name, stats) => out.report((buffer = name), stats.retries)))
    )
