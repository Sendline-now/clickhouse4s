package clickhouse4s.backend.http

import java.net.URI

import clickhouse4s.codec.Bytes

trait HttpTransport:
  def open(request: HttpRequest): HttpExchange

trait HttpExchange extends AutoCloseable:
  def response(): HttpResponseHead
  def read(maxBytes: Int): Option[Bytes]
  def abort(): Unit

trait ManagedTransport:
  def acquire(settings: HttpSettings): HttpTransport & AutoCloseable

final class HttpRequest private[http] (val uri: URI, val headers: Vector[(String, String)], private[http] val content: Array[Byte], val length: Int):
  private[http] def this(uri: URI, headers: Vector[(String, String)], body: Bytes) = this(uri, headers, body.data, body.length)

  val method: String            = "POST"
  lazy val body: Bytes          = new Bytes(if length == content.length then content else java.util.Arrays.copyOf(content, length))
  override def toString: String = s"HttpRequest(POST, $length bytes)"

final class HttpResponseHead(val status: Int, val headers: Vector[(String, String)]):
  def values(name: String): Vector[String] = headers.collect { case (key, value) if key.equalsIgnoreCase(name) => value }

  private[http] def single(name: String): Option[String] =
    values(name) match
      case Vector()      => None
      case Vector(value) => Some(value)
      case _             => throw clickhouse4s.ProtocolError(s"Duplicate $name header")

  override def toString: String = s"HttpResponseHead($status)"
