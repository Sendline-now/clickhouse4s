package clickhouse4s.backend.http.http4s

import cats.effect.IO
import cats.effect.std.Dispatcher
import org.scalatest.wordspec.AsyncWordSpec
import cats.effect.testing.scalatest.AsyncIOSpec
import org.http4s.ember.client.EmberClientBuilder

import clickhouse4s.backend.http.Http
import clickhouse4s.testkit.http.HttpContract

final class Http4sSpec extends AsyncWordSpec, AsyncIOSpec:
  "http4s" should {
    "pass the HTTP exchange contract" in {
      Dispatcher.parallel[IO].use { dispatcher =>
        EmberClientBuilder.default[IO].build.use { client =>
          IO.blocking {
            HttpContract.verify(settings => Http(settings, Http4s.borrowed(client, dispatcher)))
            succeed
          }
        }
      }
    }
  }
