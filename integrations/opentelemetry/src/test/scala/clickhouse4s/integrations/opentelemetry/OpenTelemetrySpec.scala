package clickhouse4s.integrations.opentelemetry

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import io.opentelemetry.api.trace.{SpanContext, TraceFlags, TraceState}

final class OpenTelemetrySpec extends AnyWordSpec, Matchers:
  "OpenTelemetry" should {
    "propagate the parent and ignore invalid contexts" in {
      val trace   = "0123456789abcdef0123456789abcdef"
      val span    = "1234567890abcdef"
      val context = SpanContext.create(trace, span, TraceFlags.getSampled, TraceState.builder().put("vendor", "sample").build())
      val result  = OpenTelemetry.fromSpan(context).get
      result.parent shouldBe s"00-$trace-$span-01"
      result.state shouldBe "vendor=sample"
      OpenTelemetry.fromSpan(SpanContext.getInvalid) shouldBe None
    }
  }
