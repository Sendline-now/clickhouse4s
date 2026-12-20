package clickhouse4s.backend.http.apache

import javax.net.ssl.SSLContext
import java.util.concurrent.atomic.AtomicReference
import java.io.{ByteArrayInputStream, InputStream}

import org.apache.hc.core5.util.Timeout
import org.apache.hc.core5.http.ContentType
import org.apache.hc.core5.http.ClassicHttpResponse
import org.apache.hc.client5.http.config.ConnectionConfig
import org.apache.hc.client5.http.classic.methods.HttpPost
import org.apache.hc.core5.http.io.entity.InputStreamEntity
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder
import org.apache.hc.client5.http.impl.classic.{CloseableHttpClient, HttpClients}
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder

import clickhouse4s.backend.http.*

object Apache:
  def owned(tls: Option[SSLContext] = None): ManagedTransport = new ManagedTransport:
    def acquire(settings: HttpSettings): HttpTransport & AutoCloseable =
      val config  = ConnectionConfig.custom().setConnectTimeout(Timeout.ofMilliseconds(settings.connectTimeout.getOrElse(settings.requestTimeout).toMillis.max(1))).build()
      val manager = PoolingHttpClientConnectionManagerBuilder
        .create()
        .setMaxConnTotal(settings.maxConcurrent)
        .setMaxConnPerRoute(settings.maxConcurrent)
        .setDefaultConnectionConfig(config)
      tls.foreach { context =>
        val _ = manager.setTlsSocketStrategy(ClientTlsStrategyBuilder.create().setSslContext(context).buildClassic())
      }
      val client  = HttpClients
        .custom()
        .setConnectionManager(manager.build())
        .disableAutomaticRetries()
        .disableRedirectHandling()
        .disableCookieManagement()
        .disableContentCompression()
        .build()
      new Transport(client, true)

  def borrowed(client: CloseableHttpClient): HttpTransport = new Transport(client, false)

private final class Transport(client: CloseableHttpClient, owned: Boolean) extends HttpTransport, AutoCloseable:
  def open(request: HttpRequest): HttpExchange = new Exchange(client, request)
  def close(): Unit                            = if owned then client.close()

private final class Exchange(client: CloseableHttpClient, request: HttpRequest) extends InputExchange:
  private val post   = new HttpPost(request.uri)
  private val active = new AtomicReference[ClassicHttpResponse]()

  protected def start(): (HttpResponseHead, InputStream) =
    request.headers.foreach { (name, value) => post.addHeader(name, value) }
    post.setEntity(
      new InputStreamEntity(
        new ByteArrayInputStream(request.content, 0, request.length),
        request.length.toLong,
        ContentType.parse(request.headers.find(_._1 == "Content-Type").get._2)
      )
    )
    val result  = client.executeOpen(null, post, null)
    active.set(result)
    val headers = result.getHeaders.iterator.map(header => header.getName -> header.getValue).toVector
    val body    = Option(result.getEntity).fold(InputStream.nullInputStream())(_.getContent)
    new HttpResponseHead(result.getCode, headers) -> body

  protected def cancel(): Unit =
    val _ = post.cancel()

  protected def release(): Unit = Option(active.getAndSet(null)).foreach { result =>
    try result.close()
    catch case _: java.io.IOException if isAborted => ()
  }
