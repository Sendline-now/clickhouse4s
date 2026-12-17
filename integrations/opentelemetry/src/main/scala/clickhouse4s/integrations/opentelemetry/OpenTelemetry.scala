package clickhouse4s.integrations.opentelemetry

import io.opentelemetry.context.Context
import io.opentelemetry.api.trace.{Span, SpanContext}

import clickhouse4s.TraceContext

object OpenTelemetry:
  def capture(context: Context = Context.current()): Option[TraceContext] =
    fromSpan(Span.fromContext(context).getSpanContext)

  def fromSpan(span: SpanContext): Option[TraceContext] = Option.when(span.isValid) {
    val state = new StringBuilder
    span.getTraceState.forEach { (key, value) =>
      if state.nonEmpty then
        val _ = state.append(',')
      val _ = state.append(key).append('=').append(value)
    }
    TraceContext(span.getTraceId, span.getSpanId, span.getTraceFlags.asByte() & 255, state.result())
  }
