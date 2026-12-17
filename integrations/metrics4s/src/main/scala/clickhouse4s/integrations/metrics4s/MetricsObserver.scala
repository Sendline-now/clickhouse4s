package clickhouse4s.integrations.metrics4s

import scala.concurrent.duration.*

import _root_.metrics4s.{CounterOf, HistogramOf}

import clickhouse4s.{Observation, Observer}

object MetricsObserver:
  def apply[F[*], L](requests: CounterOf[F, Long, L], duration: HistogramOf[F, FiniteDuration, L], poolWait: HistogramOf[F, FiniteDuration, L])(
      labels: Observation => L
  ): Observer = fromUnsafe(requests.unsafe, duration.unsafe, poolWait.unsafe)(labels)

  def fromUnsafe[L](requests: CounterOf.Unsafe[Long, L], duration: HistogramOf.Unsafe[FiniteDuration, L], poolWait: HistogramOf.Unsafe[FiniteDuration, L])(
      labels: Observation => L
  ): Observer = new Observer:
    def record(event: Observation): Unit =
      val key = labels(event)
      requests.add(key, 1L)
      duration.observe(key, event.elapsedNanos.nanos)
      poolWait.observe(key, event.poolWaitNanos.nanos)
