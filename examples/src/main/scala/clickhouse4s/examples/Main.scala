package clickhouse4s.examples

import cats.effect.{IO, IOApp}

import clickhouse4s.sql.*
import clickhouse4s.codec.{UInt64, RowDecoder}
import clickhouse4s.runtime.cats.ClickHouseClientResource
import clickhouse4s.backend.native.{Native, NativeSettings}

import clickhouse4s.runtime.cats.CatsInstances.given

final case class NumberRow(number: UInt64) derives RowDecoder

object Main extends IOApp.Simple:
  def run: IO[Unit] =
    val settings = NativeSettings("127.0.0.1", port = 9000, tls = false)
    val size     = UInt64(5)

    ClickHouseClientResource.fromBackend[IO](Native(settings)).use { client =>
      client
        .query[NumberRow](sql"SELECT number FROM numbers($size) ORDER BY number")
        .stream
        .evalMap(row => IO.println(row.number.decimalString))
        .compile
        .drain
    }
