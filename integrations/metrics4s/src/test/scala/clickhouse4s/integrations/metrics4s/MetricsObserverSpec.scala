package clickhouse4s.integrations.metrics4s

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.*

final class MetricsObserverSpec extends AnyWordSpec, Matchers:
  "MetricsObserver" should {
    "record the operation and both clocks exactly once" in {
      val calls    = Vector.newBuilder[(String, Long)]
      val observer = MetricsObserver.fromUnsafe[String](
        (name, value) => { calls += name -> value; () },
        (name, elapsed) => { calls += name -> elapsed.toNanos; () },
        (name, waitTime) => { calls += name -> waitTime.toNanos; () }
      )(_.operation.toString)
      observer.record(Observation(Operation.Query, None, Completion.Success, 42, 100, stats = SessionStats(12)))
      calls.result() shouldBe Vector("Query" -> 1L, "Query" -> 100L, "Query" -> 12L)
    }
  }
