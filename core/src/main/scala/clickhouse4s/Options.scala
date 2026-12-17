package clickhouse4s

import java.util.UUID

import scala.concurrent.duration.*

final case class QueryOptions(
    queryId: Option[UUID] = None,
    timeout: Option[FiniteDuration] = None,
    idleTimeout: Option[FiniteDuration] = None,
    maxExecutionTime: Option[FiniteDuration] = None,
    maxThreads: Option[Int] = None,
    maxBlockSize: Option[Int] = None,
    settings: Map[String, String] = Map.empty
):
  override def toString: String = s"QueryOptions($queryId,$timeout,$idleTimeout,$maxExecutionTime,$maxThreads,$maxBlockSize,settings=${settings.size})"

  private[clickhouse4s] def wireSettings: Vector[(String, String)] =
    require(timeout.forall(_ > Duration.Zero) && idleTimeout.forall(_ > Duration.Zero), "Timeout must be positive")
    val result = Vector.newBuilder[(String, String)]
    maxExecutionTime.foreach { duration =>
      require(duration.toNanos >= 1000, "max_execution_time must be at least one microsecond")
      result += "max_execution_time" -> BigDecimal(duration.toNanos, 9).bigDecimal.stripTrailingZeros.toPlainString
    }
    maxThreads.foreach { n =>
      require(n > 0, "max_threads must be positive")
      result += "max_threads" -> n.toString
    }
    maxBlockSize.foreach { n =>
      require(n > 0, "max_block_size must be positive")
      result += "max_block_size" -> n.toString
    }
    settings.foreach { (key, value) =>
      require(QueryOptions.additional.contains(key), "Unsupported or reserved ClickHouse setting")
      require(value.length <= 4096 && !value.exists(_.isControl), "Invalid ClickHouse setting")
      result += key -> value
    }
    result.result()
  end wireSettings

object QueryOptions:
  private val additional = Set(
    "enable_time_time64_type",
    "max_memory_usage",
    "log_comment",
    "final",
    "max_rows_to_read",
    "max_bytes_to_read",
    "max_result_rows",
    "max_result_bytes",
    "max_bytes_before_external_group_by",
    "max_bytes_before_external_sort",
    "max_insert_threads",
    "max_insert_block_size",
    "optimize_read_in_order",
    "optimize_move_to_prewhere",
    "use_query_cache"
  )

enum InsertMode:
  case Synchronous, AsyncWait

final case class InsertOptions(query: QueryOptions = QueryOptions(), deduplicationToken: Option[String] = None, mode: InsertMode = InsertMode.Synchronous):
  override def toString: String = s"InsertOptions($query,$mode,hasToken=${deduplicationToken.isDefined})"

  private[clickhouse4s] def settings: Vector[(String, String)] =
    val base  = query.wireSettings
    val sync  = mode match
      case InsertMode.Synchronous => Vector("async_insert" -> "0")
      case InsertMode.AsyncWait   => Vector("async_insert" -> "1", "wait_for_async_insert" -> "1")
    val extra = deduplicationToken.fold(Vector.empty[(String, String)]) { token =>
      require(token.nonEmpty && token.length <= 1024 && !token.exists(_.isControl), "Invalid deduplication token")
      val key = if mode == InsertMode.AsyncWait then "async_insert_deduplicate" else "insert_deduplicate"
      Vector(key -> "1", "insert_deduplication_token" -> token)
    }
    base ++ sync ++ extra
