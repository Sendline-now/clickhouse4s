package clickhouse4s.integrations.logging4s

import scala.util.Try

import _root_.logging4s.core.Level
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import _root_.logging4s.core.testing.RecordingLogging

import clickhouse4s.*

final class LoggingObserverSpec extends AnyWordSpec, Matchers:
  "LoggingObserver" should {
    "respect thresholds and include the server code" in {
      val logger   = RecordingLogging[Try](Level.Warn)
      val observer = LoggingObserver(logger)(_.get)
      observer.record(Observation(Operation.Query, None, Completion.Success, 1, 10))
      observer.record(Observation(Operation.Query, None, Completion.Failed, 0, 10, errorCode = Some(60), errorType = Some("ServerError")))
      logger.recorded.map(_.level) shouldBe Vector(Level.Warn)
      logger.recorded.head.message should include("errorCode=60 errorType=ServerError")
    }

    "name the error class of a failure without a server code and never print a zero code" in {
      val logger   = RecordingLogging[Try](Level.Warn)
      val observer = LoggingObserver(logger)(_.get)
      observer.record(Observation(Operation.Insert, None, Completion.Failed, 0, 10, errorType = Some("TimeoutException")))
      logger.recorded.head.message should include("errorType=TimeoutException")
      logger.recorded.head.message should not include "errorCode"
    }
  }
