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
    settings: Map[String, String] = Map.empty,
    unsafeSettings: Map[String, String] = Map.empty,
    trace: Option[TraceContext] = None
):
  def this(
      queryId: Option[UUID],
      timeout: Option[FiniteDuration],
      idleTimeout: Option[FiniteDuration],
      maxExecutionTime: Option[FiniteDuration],
      maxThreads: Option[Int],
      maxBlockSize: Option[Int],
      settings: Map[String, String]
  ) = this(queryId, timeout, idleTimeout, maxExecutionTime, maxThreads, maxBlockSize, settings, Map.empty, None)
  @scala.annotation.targetName("copy")
  @scala.annotation.publicInBinary
  private[clickhouse4s] def legacyCopy(
      queryId: Option[UUID],
      timeout: Option[FiniteDuration],
      idleTimeout: Option[FiniteDuration],
      maxExecutionTime: Option[FiniteDuration],
      maxThreads: Option[Int],
      maxBlockSize: Option[Int],
      settings: Map[String, String]
  ): QueryOptions = copy(queryId, timeout, idleTimeout, maxExecutionTime, maxThreads, maxBlockSize, settings)

  override def toString: String = s"QueryOptions($queryId,$timeout,$idleTimeout,$maxExecutionTime,$maxThreads,$maxBlockSize,settings=${settings.size})"

  private[clickhouse4s] def withDefaults(base: QueryOptions): QueryOptions =
    if base eq QueryOptions.empty then this
    else
      copy(
        timeout = timeout.orElse(base.timeout),
        idleTimeout = idleTimeout.orElse(base.idleTimeout),
        maxExecutionTime = maxExecutionTime.orElse(base.maxExecutionTime),
        maxThreads = maxThreads.orElse(base.maxThreads),
        maxBlockSize = maxBlockSize.orElse(base.maxBlockSize),
        settings = base.settings ++ settings,
        unsafeSettings = base.unsafeSettings ++ unsafeSettings
      )

  private[clickhouse4s] def validateDefaults(): Unit =
    require(queryId.isEmpty && trace.isEmpty, "Query IDs and trace context are per request")
    val _ = wireSettings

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
      if key == "readonly" then require(value == "1" || value == "2", "Expected readonly mode 1 or 2")
      if key == "cancel_http_readonly_queries_on_client_close" then require(value == "1", "Expected cancellation enabled")
      require(value.length <= 4096 && !value.exists(_.isControl), "Invalid ClickHouse setting")
      result += key -> value
    }
    unsafeSettings.foreach { (key, value) =>
      require(
        QueryOptions.key.matches(key) && !QueryOptions.reserved(key) && !QueryOptions.additional(key) &&
          !QueryOptions.prefixes.exists(key.startsWith),
        "Invalid or reserved ClickHouse setting"
      )
      require(value.length <= 4096 && !value.exists(_.isControl), "Invalid ClickHouse setting")
      result += key -> value
    }
    result.result()
  end wireSettings

object QueryOptions:
  @scala.annotation.targetName("apply")
  @scala.annotation.publicInBinary
  private[clickhouse4s] def legacyApply(
      queryId: Option[UUID],
      timeout: Option[FiniteDuration],
      idleTimeout: Option[FiniteDuration],
      maxExecutionTime: Option[FiniteDuration],
      maxThreads: Option[Int],
      maxBlockSize: Option[Int],
      settings: Map[String, String]
  ): QueryOptions = new QueryOptions(queryId, timeout, idleTimeout, maxExecutionTime, maxThreads, maxBlockSize, settings)

  private[clickhouse4s] val empty = QueryOptions()
  private val key                 = "[a-z][a-z0-9_]{0,127}".r
  private val prefixes            = List(
    "param_",
    "http_",
    "input_format_",
    "output_format_",
    "format_",
    "session_",
    "async_insert",
    "wait_for_async_insert",
    "insert_deduplication",
    "send_",
    "opentelemetry_"
  )
  private val reserved            = Set(
    "query",
    "query_id",
    "database",
    "user",
    "password",
    "quota_key",
    "role",
    "default_format",
    "format",
    "compress",
    "decompress",
    "enable_http_compression",
    "network_compression_method",
    "wait_end_of_query",
    "extremes",
    "max_threads",
    "max_execution_time",
    "max_block_size",
    "insert_deduplicate",
    "buffer_size",
    "replace_running_query",
    "result_overflow_mode",
    "skip_unavailable_shards",
    "progress",
    "stacktrace"
  )
  private val additional          = Set(
    "readonly",
    "cancel_http_readonly_queries_on_client_close",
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
