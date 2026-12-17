package clickhouse4s.testkit

import java.util.concurrent.{CountDownLatch, TimeUnit}

import clickhouse4s.ServerError

enum Scenario:
  case EarlyStop, LateFailure, Cancel

final class RuntimeProbe private (val scenario: Scenario):
  private val started          = new CountDownLatch(1)
  @volatile private var rows   = Vector.empty[Long]
  @volatile private var failed = false

  def received(row: Long): Unit = rows = rows :+ row

  def failure(error: Throwable): Unit = error match
    case e: ServerError if e.code == 42 => failed = true
    case _                              => throw error

  def awaitRequest(): Unit = require(started.await(4, TimeUnit.SECONDS), "No query received")

  private def script(peer: NativePeer): Unit =
    peer.request()
    started.countDown()
    if scenario != Scenario.Cancel then peer.data("n", "Int64", Some(17L))
    scenario match
      case Scenario.Cancel      =>
        peer.cancel()
        peer.expectClosed()
      case Scenario.EarlyStop   =>
        peer.cancel()
        peer.end()
        peer.ping()
      case Scenario.LateFailure =>
        peer.error(42)
        peer.ping()

object RuntimeProbe:
  def check(scenario: Scenario)(run: (Int, RuntimeProbe) => Unit): Unit =
    val probe                            = new RuntimeProbe(scenario)
    val scripts: Seq[NativePeer => Unit] = if scenario == Scenario.Cancel then Seq(probe.script, _.ping()) else Seq(probe.script)
    NativePeer.serve(scripts*) { port =>
      run(port, probe)
      require(probe.failed == (scenario == Scenario.LateFailure), "Unexpected completion")
      require(probe.rows == (if scenario == Scenario.Cancel then Vector.empty else Vector(17L)), "Unexpected prefix")
    }
