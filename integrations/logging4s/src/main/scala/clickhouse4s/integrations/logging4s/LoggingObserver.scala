package clickhouse4s.integrations.logging4s

import _root_.logging4s.core.{Level, Logging, Position}

import clickhouse4s.{Completion, Observation, Observer}

object LoggingObserver:
  def apply[F[*]](logger: Logging[F])(submit: F[Unit] => Unit): Observer = new Observer:
    def record(event: Observation): Unit =
      val level = event.completion match
        case Completion.Failed | Completion.WriteFailed(_) => Level.Warn
        case _                                             => Level.Debug
      if logger.enabled(level) then
        val message =
          s"ClickHouse ${event.operation} ${event.completion} queryId=${event.queryId.fold("-")(_.toString)} rows=${event.rows} elapsedNanos=${event.elapsedNanos} errorCode=${event.errorCode.getOrElse(0)}"
        submit(logger.emit(level, message, None, Seq.empty)(using Position.unknown))
