package clickhouse4s.runtime.ox

import scala.util.control.NonFatal
import scala.concurrent.duration.*

import ox.{forkCancellable, supervised}
import org.scalatest.wordspec.AnyWordSpec

import clickhouse4s.sql.*
import clickhouse4s.testkit.{RuntimeProbe, Scenario}
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.ox.OxInstances.given

final class RuntimeSpec extends AnyWordSpec:
  "ox flows" should {
    Scenario.values.foreach { scenario =>
      s"release the only lease after $scenario" in {
        RuntimeProbe.check(scenario) { (port, probe) =>
          supervised {
            val client = ClickHouseClientResource.fromBackend(Native(NativeSettings("127.0.0.1", port, tls = false, poolSize = 1)))
            val rows   = client.query[Long](sql"SELECT 17").stream.map(probe.received)

            scenario match
              case Scenario.EarlyStop   => rows.take(1).runDrain()
              case Scenario.LateFailure =>
                try rows.runDrain()
                catch case NonFatal(error) => probe.failure(error)
              case Scenario.Cancel      =>
                val reader = forkCancellable(rows.runDrain())
                probe.awaitRequest()
                val _      = reader.cancel()

            val _ = client.pingOrRaise(2.seconds)
          }
        }
        succeed
      }
    }
  }
