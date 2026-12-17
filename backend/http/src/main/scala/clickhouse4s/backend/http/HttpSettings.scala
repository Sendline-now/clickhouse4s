package clickhouse4s.backend.http

import java.util.UUID
import java.net.{URI, URLEncoder}
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.duration.*

import clickhouse4s.Secret
import clickhouse4s.sql.Statement
import clickhouse4s.codec.rowbinary.RowLimits
import clickhouse4s.codec.{BinaryOutput, Bytes}

final case class HttpSettings(
    endpoint: URI,
    database: String = "default",
    user: String = "default",
    password: Secret = Secret.empty,
    allowPlaintext: Boolean = false,
    requestTimeout: FiniteDuration = 2.minutes,
    idleTimeout: FiniteDuration = 30.seconds,
    maxConcurrent: Int = 8,
    limits: RowLimits = RowLimits()
):
  require(endpoint.getHost != null && endpoint.getRawUserInfo == null && endpoint.getRawQuery == null && endpoint.getRawFragment == null)
  require(endpoint.getScheme == "https" || allowPlaintext && endpoint.getScheme == "http")
  require(maxConcurrent > 0 && requestTimeout > Duration.Zero && idleTimeout > Duration.Zero)
  require(!user.exists(_.isControl) && !password.value.exists(_.isControl))
  override def toString: String = s"HttpSettings(${endpoint.getScheme},${endpoint.getHost})"

private[http] object Request:
  val format = "RowBinaryWithNamesAndTypes"

  def apply(settings: HttpSettings, id: UUID, statement: Statement, options: Vector[(String, String)], read: Boolean, insert: Option[Bytes] = None): HttpRequest =
    val url                                     = new StringBuilder(settings.endpoint.toASCIIString)
    val initialLength                           = url.length
    def param(key: String, value: String): Unit =
      require(value.length <= 65536, "HTTP parameter too long")
      url.append(if url.length == initialLength then '?' else '&')
      url.append(key).append('=').append(URLEncoder.encode(value, UTF_8).replace("+", "%20"))
      require(url.length <= 65536, "HTTP target too long")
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
      "Accept-Encoding"   -> "identity"
    ) ++ Option.when(read)("X-ClickHouse-Format" -> format)
    val body                                    =
      if multipart
      then
        val out                                     = new BinaryOutput(settings.limits.maxBytes)
        def part(name: String, value: String): Unit =
          out.raw(s"--$boundary\r\nContent-Disposition: form-data; name=\"$name\"\r\n\r\n".getBytes(UTF_8))
          out.raw(value.getBytes(UTF_8))
          out.short(0x0a0d)
        part("query", statement.text)
        statement.parameters.zipWithIndex.foreach { (value, i) =>
          require(value.length <= 1048576, "Parameter too large")
          part(s"param_ch4s$i", value)
        }
        out.raw(s"--$boundary--\r\n".getBytes(UTF_8))
        new Bytes(out.toByteArray)
      else insert.getOrElse(new Bytes(statement.text.getBytes(UTF_8)))
    require(body.length <= settings.limits.maxBytes, "HTTP request too large")
    new HttpRequest(URI.create(url.result()), headers, body)
  end apply
