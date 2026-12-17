package clickhouse4s.runtime.kyo

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import kyo.{Abort, AllowUnsafe, Async, Duration, Fiber, KyoApp, Scope, Sync}

import clickhouse4s.sql.*
import clickhouse4s.testkit.{RuntimeProbe, Scenario}
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.kyo.KyoInstances.given

final class RuntimeSpec extends AnyWordSpec:
  private given AllowUnsafe = AllowUnsafe.embrace.danger

  "Kyo streams" should {
    Scenario.values.foreach { scenario =>
      s"release the only lease after $scenario" in {
        RuntimeProbe.check(scenario) { (port, probe) =>
          val backend            = Native(NativeSettings("127.0.0.1", port, tls = false, poolSize = 1))
          val program: KIO[Unit] = Scope.run {
            ClickHouseClientResource.fromBackend(backend).map { client =>
              val stream         = client.query[Long](sql"SELECT 17").stream
              val use: KIO[Unit] = scenario match
                case Scenario.EarlyStop   => Scope.run(stream.take(1).foreach(n => Sync.defer(probe.received(n))))
                case Scenario.LateFailure =>
                  Abort.recover[Throwable](e => Sync.defer(probe.failure(e)), e => Sync.defer(probe.failure(e))) {
                    Scope.run(stream.foreach(n => Sync.defer(probe.received(n))))
                  }
                case Scenario.Cancel      =>
                  for
                    fiber <- Fiber.initUnscoped(Scope.run(stream.run))
                    _     <- Async.sleep(Duration.fromScala(50.millis))
                    _     <- Sync.defer(probe.awaitRequest())
                    _     <- fiber.interrupt
                  yield ()
              use.andThen(client.pingOrRaise(2.seconds))
            }
          }
          Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(10.seconds))(program))
        }
        succeed
      }
    }
  }
