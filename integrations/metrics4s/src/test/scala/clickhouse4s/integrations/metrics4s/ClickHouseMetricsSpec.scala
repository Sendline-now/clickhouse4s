package clickhouse4s.integrations.metrics4s

import cats.effect.IO
import _root_.metrics4s.Metrics
import cats.effect.unsafe.implicits.global
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import _root_.metrics4s.testkit.MetricsTestkit

import clickhouse4s.*

import _root_.metrics4s.runtime.cats.CatsInstances.given

final class ClickHouseMetricsSpec extends AnyWordSpec, Matchers:
  "ClickHouseMetrics" should {
    "count operations by kind and outcome and time each kind" in {
      val testkit             = MetricsTestkit()
      given Metrics[IO]       = testkit.metrics[IO]
      val (observer, release) = ClickHouseMetrics.observer[IO].allocate.unsafeRunSync()
      observer.record(Observation(Operation.Insert, None, Completion.WriteFailed(WriteOutcome.Unknown), 0, 2000000))
      observer.record(Observation(Operation.Query, None, Completion.Success, 3, 1000000, stats = SessionStats(500000)))
      testkit.value(ClickHouseMetrics.operations, (operation = Operation.Insert, outcome = Outcome.Unknown)) shouldBe Some(1.0)
      testkit.value(ClickHouseMetrics.operations, (operation = Operation.Query, outcome = Outcome.Success)) shouldBe Some(1.0)
      testkit.histogram(ClickHouseMetrics.duration, (operation = Operation.Query)).map(_.sum) shouldBe Some(0.001)
      testkit.histogram(ClickHouseMetrics.poolWait, (operation = Operation.Query)).map(_.sum) shouldBe Some(0.0005)
      release.unsafeRunSync()
      testkit.value(ClickHouseMetrics.operations, (operation = Operation.Query, outcome = Outcome.Success)) shouldBe None
    }

    "read the counters of each named buffer when the registry is scraped" in {
      val testkit       = MetricsTestkit()
      given Metrics[IO] = testkit.metrics[IO]
      var current       = BufferStats(10, 1, 2, 3, 4, 5, None)
      val (_, release)  = ClickHouseMetrics.observeBuffers[IO](Seq("events" -> (() => current))).allocate.unsafeRunSync()
      testkit.value(ClickHouseMetrics.bufferRows, (buffer = "events", outcome = BufferOutcome.Acknowledged)) shouldBe Some(10.0)
      testkit.value(ClickHouseMetrics.bufferRows, (buffer = "events", outcome = BufferOutcome.Unknown)) shouldBe Some(3.0)
      testkit.value(ClickHouseMetrics.bufferPending, (buffer = "events")) shouldBe Some(4.0)
      testkit.value(ClickHouseMetrics.bufferRetries, (buffer = "events")) shouldBe Some(5.0)
      current = current.copy(acknowledged = 11, pending = 0)
      testkit.value(ClickHouseMetrics.bufferRows, (buffer = "events", outcome = BufferOutcome.Acknowledged)) shouldBe Some(11.0)
      testkit.value(ClickHouseMetrics.bufferPending, (buffer = "events")) shouldBe Some(0.0)
      release.unsafeRunSync()
    }

    "refuse two buffers with the same name" in {
      given Metrics[IO] = MetricsTestkit().metrics[IO]
      an[IllegalArgumentException] should be thrownBy ClickHouseMetrics.observeBuffers[IO](
        Seq("a" -> (() => BufferStats(0, 0, 0, 0, 0, 0, None)), "a" -> (() => BufferStats(0, 0, 0, 0, 0, 0, None)))
      )
    }
  }
