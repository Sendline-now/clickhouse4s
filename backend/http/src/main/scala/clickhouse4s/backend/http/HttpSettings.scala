package clickhouse4s.backend.http

import java.util.UUID
import java.net.{URI, URLEncoder}
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.duration.*

import clickhouse4s.{QueryOptions, Secret, TraceContext}
import clickhouse4s.sql.Statement
import clickhouse4s.codec.rowbinary.RowLimits
import clickhouse4s.codec.{BinaryOutput, Bytes, ZstdCodec}

enum HttpCompression(val encoding: String):
  case Off  extends HttpCompression("identity")
  case Gzip extends HttpCompression("gzip")
  case Zstd extends HttpCompression("zstd")

  private[http] def encode(uri: URI, headers: Vector[(String, String)], rows: BinaryOutput): HttpRequest = this match
    case Off  => new HttpRequest(uri, headers, rows.bytes, rows.sizeInBytes)
    case Zstd =>
      val packed = new Array[Byte](ZstdCodec.capacity(rows.sizeInBytes))
      new HttpRequest(uri, headers, packed, ZstdCodec.compress(rows.bytes, 0, rows.sizeInBytes, packed, 0))
    case Gzip =>
      val packed = new BinaryOutput(Int.MaxValue, initial = math.max(256, rows.sizeInBytes / 4))
      scala.util.Using.resource(new java.util.zip.GZIPOutputStream(packed))(_.write(rows.bytes, 0, rows.sizeInBytes))
      new HttpRequest(uri, headers, packed.bytes, packed.sizeInBytes)

final case class HttpSettings(
    endpoint: URI,
    database: String = "default",
    user: String = "default",
    password: Secret = Secret.empty,
    allowPlaintext: Boolean = false,
    requestTimeout: FiniteDuration = 2.minutes,
    idleTimeout: FiniteDuration = 30.seconds,
    maxConcurrent: Int = 8,
    limits: RowLimits = RowLimits(),
    connectTimeout: Option[FiniteDuration] = None,
    defaults: QueryOptions = QueryOptions.empty,
    compression: HttpCompression = HttpCompression.Off
):
  def this(
      endpoint: URI,
      database: String,
      user: String,
      password: Secret,
      allowPlaintext: Boolean,
      requestTimeout: FiniteDuration,
      idleTimeout: FiniteDuration,
      maxConcurrent: Int,
      limits: RowLimits
  ) = this(endpoint, database, user, password, allowPlaintext, requestTimeout, idleTimeout, maxConcurrent, limits, None, QueryOptions.empty, HttpCompression.Off)
  @scala.annotation.targetName("copy")
  @scala.annotation.publicInBinary
  private[clickhouse4s] def legacyCopy(
      endpoint: URI,
      database: String,
      user: String,
      password: Secret,
      allowPlaintext: Boolean,
      requestTimeout: FiniteDuration,
      idleTimeout: FiniteDuration,
      maxConcurrent: Int,
      limits: RowLimits
  ): HttpSettings = copy(endpoint, database, user, password, allowPlaintext, requestTimeout, idleTimeout, maxConcurrent, limits)

  defaults.validateDefaults()
  if compression == HttpCompression.Zstd then ZstdCodec.checkAvailable()
  require(connectTimeout.forall(_ > Duration.Zero))
  require(endpoint.getHost != null && endpoint.getRawUserInfo == null && endpoint.getRawQuery == null && endpoint.getRawFragment == null)
  require(endpoint.getScheme == "https" || allowPlaintext && endpoint.getScheme == "http")
  require(maxConcurrent > 0 && requestTimeout > Duration.Zero && idleTimeout > Duration.Zero)
  require(!user.exists(_.isControl) && !password.value.exists(_.isControl))
  override def toString: String = s"HttpSettings(${endpoint.getScheme},${endpoint.getHost})"

object HttpSettings:
  @scala.annotation.targetName("apply")
  @scala.annotation.publicInBinary
  private[clickhouse4s] def legacyApply(
      endpoint: URI,
      database: String,
      user: String,
      password: Secret,
      allowPlaintext: Boolean,
      requestTimeout: FiniteDuration,
      idleTimeout: FiniteDuration,
      maxConcurrent: Int,
      limits: RowLimits
  ): HttpSettings = new HttpSettings(endpoint, database, user, password, allowPlaintext, requestTimeout, idleTimeout, maxConcurrent, limits)

private[http] object Request:
  val format = "RowBinaryWithNamesAndTypes"

  def apply(
      settings: HttpSettings,
      id: UUID,
      statement: Statement,
      options: Vector[(String, String)],
      read: Boolean,
      insert: Option[BinaryOutput] = None,
      trace: Option[TraceContext] = None
  ): HttpRequest =
    val url                                     = new StringBuilder(settings.endpoint.toASCIIString)
    val initialLength                           = url.length
    def param(key: String, value: String): Unit =
      require(value.length <= 65536, "HTTP parameter too long")
      url.append(if url.length == initialLength then '?' else '&')
      url.append(key).append('=').append(URLEncoder.encode(value, UTF_8).replace("+", "%20"))
      require(url.length <= 65536, "HTTP target too long")
    val compress                                = settings.compression != HttpCompression.Off
    if compress then param("enable_http_compression", "1")
    param("database", settings.database)
    param("query_id", id.toString)
    param("http_write_exception_in_output_format", "0")
    param("output_format_binary_encode_types_in_binary_format", "0")
    if read then param("extremes", "0")
    if !read then param("wait_end_of_query", "1")
    if insert.nonEmpty
    then
      param("input_format_with_names_use_header", "1")
      param("input_format_with_types_use_header", "1")
      param("input_format_binary_decode_types_in_binary_format", "0")
      param("input_format_skip_unknown_fields", "0")
    options.foreach(param)
    lazy val boundary                           = "ch4s-" + UUID.randomUUID().toString
    val multipart                               = statement.parameters.nonEmpty
    val contentType                             = if multipart then s"multipart/form-data; boundary=$boundary" else "application/octet-stream"
    val headers                                 = Vector(
      "X-ClickHouse-User" -> settings.user,
      "X-ClickHouse-Key"  -> settings.password.value,
      "Content-Type"      -> contentType,
      "Accept-Encoding"   -> settings.compression.encoding
    ) ++ Option.when(compress && insert.isDefined)("Content-Encoding" -> settings.compression.encoding) ++ Option.when(read)(
      "X-ClickHouse-Format" -> format
    ) ++ trace.toVector.flatMap(t => Vector("traceparent" -> t.parent) ++ Option.when(t.state.nonEmpty)("tracestate" -> t.state))
    val uri                                     = URI.create(url.result())
    def query: Bytes                            =
      if multipart
      then
        val out                                     = new BinaryOutput(settings.limits.maxBytes)
        def part(name: String, value: String): Unit =
          out.raw(s"--$boundary\r\nContent-Disposition: form-data; name=\"$name\"\r\n\r\n".getBytes(UTF_8))
          out.raw(value.getBytes(UTF_8))
          out.short(0x0a0d)
        part("query", statement.text)
        statement.parameters.zipWithIndex.foreach { (value, i) =>
          part(s"param_ch4s$i", value)
        }
        out.raw(s"--$boundary--\r\n".getBytes(UTF_8))
        new Bytes(out.toByteArray)
      else new Bytes(statement.text.getBytes(UTF_8))
    insert match
      case Some(rows) =>
        require(rows.sizeInBytes <= settings.limits.maxBytes, "HTTP request too large")
        settings.compression.encode(uri, headers, rows)
      case None       =>
        val body = query
        require(body.length <= settings.limits.maxBytes, "HTTP request too large")
        new HttpRequest(uri, headers, body)
  end apply
