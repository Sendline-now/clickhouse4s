package clickhouse4s.backend.http.sttp

import cats.effect.IO
import cats.effect.std.Dispatcher
import sttp.capabilities.fs2.Fs2Streams
import org.scalatest.wordspec.AsyncWordSpec
import cats.effect.testing.scalatest.AsyncIOSpec
import sttp.client4.httpclient.fs2.HttpClientFs2Backend

import clickhouse4s.backend.http.Http
import clickhouse4s.backend.http.fs2.Fs2Body
import clickhouse4s.testkit.http.HttpContract

final class SttpSpec extends AsyncWordSpec, AsyncIOSpec:
  "sttp" should {
    "pass the HTTP exchange contract" in {
      Dispatcher.parallel[IO].use { dispatcher =>
        HttpClientFs2Backend.resource[IO]().use { client =>
          IO.blocking {
            HttpContract.verify(settings => Http(settings, Sttp.borrowed(client, Fs2Streams[IO])(new Fs2Body(dispatcher))))
            succeed
          }
        }
      }
    }
  }
