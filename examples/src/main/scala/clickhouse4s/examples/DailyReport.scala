package clickhouse4s.examples

import java.util.UUID
import java.time.LocalDate

import cats.effect.IO

import clickhouse4s.*
import clickhouse4s.sql.*
import clickhouse4s.runtime.cats.ClickHouseClientResource
import clickhouse4s.codec.{RowDecoder, RowEncoder, UInt64}
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.cats.CatsInstances.given

object DailyReport:
  final case class View(siteId: UUID, day: LocalDate, path: String) derives RowEncoder
  final case class Daily(day: LocalDate, hits: UInt64) derives RowDecoder

  val views = Table[View]("analytics", "page_views").withNaming(FieldNaming.snakeCase)

  def report[F[*], S[*]](client: ClickHouseClient[F, S], siteId: UUID, startDay: LocalDate): Read[F, S, Daily] =
    val site = views.column(_.siteId)
    client.query[Daily](sql"""
      SELECT day, count() AS hits
      FROM $views
      PREWHERE $site = $siteId
      WHERE day >= $startDay
      GROUP BY day
      ORDER BY day
    """)

  def run(settings: NativeSettings, siteId: UUID, startDay: LocalDate, batch: Vector[View]): IO[Vector[Daily]] =
    ClickHouseClientResource.fromBackend[IO](Native(settings)).use { client =>
      for
        _      <- client.insertInto(views).values(batch)
        result <- report(client, siteId, startDay).stream.take(31).compile.toVector
      yield result
    }
