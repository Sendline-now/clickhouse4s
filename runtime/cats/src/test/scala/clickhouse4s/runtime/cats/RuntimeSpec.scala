package clickhouse4s.runtime.cats

import scala.concurrent.duration.*

import cats.effect.IO
import org.scalatest.wordspec.AsyncWordSpec
import cats.effect.testing.scalatest.AsyncIOSpec

import clickhouse4s.sql.*
import clickhouse4s.testkit.{RuntimeProbe, Scenario}
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.cats.CatsInstances.given

final class RuntimeSpec extends AsyncWordSpec, AsyncIOSpec:
  "Cats streams" should {
    Scenario.values.foreach { scenario =>
      s"release the only lease after $scenario" in {
        IO.blocking {
          RuntimeProbe.check(scenario) { (port, probe) =>
            val backend = Native(NativeSettings("127.0.0.1", port, tls = false, poolSize = 1))
            ClickHouseClientResource
              .fromBackend[IO](backend)
              .use { client =>
                val stream = client.query[Long](sql"SELECT 17").stream.evalTap(row => IO(probe.received(row)))
                val use    = scenario match
                  case Scenario.EarlyStop   => stream.take(1).compile.drain
                  case Scenario.LateFailure => stream.compile.drain.handleErrorWith(error => IO(probe.failure(error)))
                  case Scenario.Cancel      =>
                    stream.compile.drain.start.flatMap { fiber =>
                      IO.blocking(probe.awaitRequest()) *> fiber.cancel.timeout(2.seconds)
                    }
                use *> client.pingOrRaise(2.seconds)
              }
              .timeout(8.seconds)
              .unsafeRunSync()
          }
          succeed
        }
      }
    }
  }
