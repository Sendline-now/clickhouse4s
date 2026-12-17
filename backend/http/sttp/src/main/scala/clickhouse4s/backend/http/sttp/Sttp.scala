package clickhouse4s.backend.http.sttp

import sttp.model.Uri
import sttp.capabilities.Streams
import sttp.client4.{Response, StreamBackend, asStreamAlwaysWithMetadata, emptyRequest}

import clickhouse4s.backend.http.{BodyBridge, HttpExchange, HttpRequest, HttpResponseHead, HttpTransport, StreamingExchange}

object Sttp:
  def borrowed[F[*], P](backend: StreamBackend[F, P], streams: Streams[P])(bridge: BodyBridge[F, streams.BinaryStream]): HttpTransport =
    new HttpTransport:
      def open(request: HttpRequest): HttpExchange =
        new StreamingExchange[F, streams.BinaryStream, Response[Unit]](bridge):
          def send(receive: (HttpResponseHead, streams.BinaryStream) => F[Unit]): F[Response[Unit]] =
            val origin   = Uri.unsafeParse(request.uri.toASCIIString.takeWhile(_ != '?'))
            val target   = origin.copy(querySegments = Seq(Uri.QuerySegment.Plain(request.uri.getRawQuery, identity)))
            val base     = emptyRequest.post(target).followRedirects(false).disableAutoDecompression
            val outgoing = request.headers.foldLeft(base) { case (r, (k, v)) => r.header(k, v) }
            val response = asStreamAlwaysWithMetadata[F, Unit, P](streams) { (body, metadata) =>
              val headers = metadata.headers.iterator.map(h => h.name -> h.value).toVector
              receive(new HttpResponseHead(metadata.code.code, headers), body)
            }
            outgoing.body(request.body.data).response(response).send(backend)
