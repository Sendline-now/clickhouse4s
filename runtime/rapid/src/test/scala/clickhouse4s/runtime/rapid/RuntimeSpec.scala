package clickhouse4s.runtime.rapid

import scala.concurrent.duration.*

import rapid.Task
import org.scalatest.wordspec.AnyWordSpec

import clickhouse4s.sql.*
import clickhouse4s.testkit.{RuntimeProbe, Scenario}
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.rapid.RapidInstances.given

final class RuntimeSpec extends AnyWordSpec:
  "rapid streams" should {
    Scenario.values.foreach { scenario =>
      s"release the only lease after $scenario" in {
        RuntimeProbe.check(scenario) { (port, probe) =>
          val backend = Native(NativeSettings("127.0.0.1", port, tls = false, poolSize = 1))
          ClickHouseClientResource
            .fromBackend(backend) { client =>
              val read   = client.query[Long](sql"SELECT 17")
              val stream = read.stream.map(probe.received)
              val use    = scenario match
                case Scenario.EarlyStop   => read.streamAtMost(1).map(probe.received).drain
                case Scenario.LateFailure => stream.drain.handleError(error => Task(probe.failure(error)))
                case Scenario.Cancel      =>
                  stream.drain.start.flatMap { fiber =>
                    Task(probe.awaitRequest()).flatMap(_ => fiber.cancel)
                  }
              use.flatMap(_ => client.pingOrRaise(2.seconds))
            }
            .sync()
        }
        succeed
      }
    }
  }
