package clickhouse4s.runtime.zio

import scala.concurrent.duration.*

import zio.{Runtime, Unsafe, ZIO}
import org.scalatest.wordspec.AnyWordSpec

import clickhouse4s.sql.*
import clickhouse4s.testkit.{RuntimeProbe, Scenario}
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.zio.ZioInstances.given

final class RuntimeSpec extends AnyWordSpec:
  "ZIO streams" should {
    Scenario.values.foreach { scenario =>
      s"release the only lease after $scenario" in {
        RuntimeProbe.check(scenario) { (port, probe) =>
          val backend = Native(NativeSettings("127.0.0.1", port, tls = false, poolSize = 1))
          val program = ZIO.scoped {
            ClickHouseClientResource.fromBackend(backend).flatMap { client =>
              val stream = client.query[Long](sql"SELECT 17").stream.tap(row => ZIO.attempt(probe.received(row)))
              val use    = scenario match
                case Scenario.EarlyStop   => stream.take(1).runDrain
                case Scenario.LateFailure => stream.runDrain.catchAll(error => ZIO.attempt(probe.failure(error)))
                case Scenario.Cancel      =>
                  stream.runDrain.fork.flatMap { fiber =>
                    ZIO.attemptBlocking(probe.awaitRequest()) *> fiber.interrupt.unit
                  }
              use *> client.pingOrRaise(2.seconds)
            }
          }
          Unsafe.unsafe { implicit unsafe => Runtime.default.unsafe.run(program).getOrThrowFiberFailure() }
        }
        succeed
      }
    }
  }
