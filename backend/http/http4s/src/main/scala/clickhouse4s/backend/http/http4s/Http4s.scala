package clickhouse4s.backend.http.http4s

import fs2.{Chunk, Stream}
import cats.effect.kernel.Async
import org.http4s.client.Client
import org.typelevel.ci.CIString
import cats.effect.std.Dispatcher
import org.http4s.{Header, Headers, Method, Request, Uri}

import clickhouse4s.backend.http.fs2.Fs2Body
import clickhouse4s.backend.http.{HttpExchange, HttpRequest, HttpResponseHead, HttpTransport, StreamingExchange}

object Http4s:
  def borrowed[F[*]: Async](client: Client[F], dispatcher: Dispatcher[F]): HttpTransport = new HttpTransport:
    private val bridge                           = new Fs2Body(dispatcher)
    def open(request: HttpRequest): HttpExchange =
      new StreamingExchange[F, Stream[F, Byte], Unit](bridge):
        def send(receive: (HttpResponseHead, Stream[F, Byte]) => F[Unit]): F[Unit] =
          val headers  = request.headers.map { (k, v) => Header.Raw(CIString(k), v) }
          val outgoing = Request[F](Method.POST, Uri.unsafeFromString(request.uri.toASCIIString))
            .withEntity(Chunk.array(request.content, 0, request.length))
            .transformHeaders(_ ++ Headers(headers))
          client.run(outgoing).use { response =>
            val values = response.headers.headers.iterator.map(h => h.name.toString -> h.value).toVector
            receive(new HttpResponseHead(response.status.code, values), response.body)
          }
