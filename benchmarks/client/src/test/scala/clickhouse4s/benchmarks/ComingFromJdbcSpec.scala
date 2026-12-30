package clickhouse4s.benchmarks

import java.util.UUID
import java.nio.file.{Files, Path}

import cats.effect.IO
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

// format: off
object ComingFromJdbcSpec:

  object WithDoobie:
    import java.time.Instant
    import org.typelevel.doobie.*
    import org.typelevel.doobie.implicits.*
    import org.typelevel.doobie.implicits.javatimedrivernative.*

    final case class Visit(
        at: Instant,
        site: String,
        visitor: UUID,
        duration: Long,
        referrer: Option[String],
    )

    given Meta[UUID] =
      Meta.Advanced.other[UUID]("UUID")

    import com.zaxxer.hikari.HikariConfig
    import org.typelevel.doobie.hikari.HikariTransactor
    import org.typelevel.doobie.util.transactor.Strategy

    def connect[A](url: String, password: String)(program: Transactor[IO] => IO[A]): IO[A] =
      val config = HikariConfig()
      config.setJdbcUrl(url)
      config.setUsername("default")
      config.setPassword(password)

      HikariTransactor
        .fromHikariConfig[IO](config)
        .map(Transactor.strategy.set(_, Strategy.void))
        .use(program)

    def create(xa: Transactor[IO]) =
      sql"""
        CREATE TABLE visits (
          at DateTime64(3),
          site LowCardinality(String),
          visitor UUID,
          duration UInt32,
          referrer Nullable(String)
        ) ENGINE = MergeTree ORDER BY (site, at)
      """.update.run.transact(xa)

    def insert(xa: Transactor[IO], rows: Vector[Visit]) =
      Update[Visit](
        """INSERT INTO visits
             (at, site, visitor, duration, referrer)
           VALUES (?, ?, ?, ?, ?)"""
      ).updateMany(rows).transact(xa)

    def find(xa: Transactor[IO], site: String, since: Instant) =
      sql"""
        SELECT at, site, visitor, duration, referrer
        FROM visits
        WHERE site = $site AND at >= $since
        ORDER BY at DESC
        LIMIT 10
      """.query[Visit].to[List].transact(xa)

    def search(xa: Transactor[IO], name: String, since: Option[Instant]) =
      val where = Fragments.whereAndOpt(
        Some(fr"site = $name"),
        since.map(time => fr"at >= $time"),
      )
      val select =
        fr"SELECT count() FROM visits" ++ where

      select.query[Long].unique.transact(xa)

    final case class Total(site: String, visits: Long)

    def totals(xa: Transactor[IO]) =
      sql"""
        SELECT site, count() FROM visits
        GROUP BY site ORDER BY site
        SETTINGS max_threads = 4
      """.query[Total].to[List].transact(xa)

    def longest(xa: Transactor[IO]) =
      sql"SELECT duration FROM visits"
        .query[Long]
        .stream
        .transact(xa)
        .fold(0L)(_ max _)
        .compile
        .lastOrError
  end WithDoobie

  object WithJdbc:
    import java.time.Instant
    import java.sql.Connection

    import scala.util.Using

    final case class Visit(at: Instant, site: String, visitor: UUID, duration: Long, referrer: Option[String])

    def sites(connection: Connection, since: Instant): List[String] =
      Using.resource(
        connection.prepareStatement(
          "SELECT DISTINCT site FROM visits WHERE at >= ?"
        )
      ) { statement =>
        statement.setObject(1, since)
        Using.resource(statement.executeQuery()) { rows =>
          Iterator
            .continually(rows)
            .takeWhile(_.next())
            .map(_.getString("site"))
            .toList
        }
      }

    def insert(connection: Connection, rows: Vector[Visit]): Int =
      Using.resource(
        connection.prepareStatement(
          """INSERT INTO visits
               (at, site, visitor, duration, referrer)
             VALUES (?, ?, ?, ?, ?)"""
        )
      ) { statement =>
        rows.foreach { row =>
          statement.setObject(1, row.at)
          statement.setString(2, row.site)
          statement.setObject(3, row.visitor)
          statement.setLong(4, row.duration)
          statement.setString(5, row.referrer.orNull)
          statement.addBatch()
        }
        statement.executeBatch().length
      }
  end WithJdbc

  object After:
    import java.time.Instant

    import clickhouse4s.*
    import clickhouse4s.sql.*
    import clickhouse4s.codec.*
    import clickhouse4s.backend.native.*
    import clickhouse4s.runtime.cats.*
    import clickhouse4s.runtime.cats.CatsInstances.given

    type Client = ClickHouseClient[IO, CatsStream[IO]]

    final case class Visit(
        at: Instant,
        site: String,
        visitor: UUID,
        duration: UInt32,
        referrer: Option[String],
    ) derives RowCodec

    val visits = Table[Visit]("visits")
    val site   = visits.column(_.site)
    val at     = visits.column(_.at)

    def connect[A](host: String, port: Int, password: String)(program: Client => IO[A]): IO[A] =
      val settings = NativeSettings(
        host = host,
        port = port,
        user = "default",
        password = Secret(password),
        tls = false,
      )

      ClickHouseClientResource
        .fromBackend[IO](Native(settings))
        .use(program)

    def create(client: Client) =
      client.execute(sql"""
        CREATE TABLE visits (
          at DateTime64(3),
          site LowCardinality(String),
          visitor UUID,
          duration UInt32,
          referrer Nullable(String)
        ) ENGINE = MergeTree ORDER BY (site, at)
      """)

    def insert(client: Client, rows: Vector[Visit]) =
      client.insertInto(visits).values(rows)

    def find(client: Client, site: String, since: Instant) =
      client.query[Visit](sql"""
        SELECT at, site, visitor, duration, referrer
        FROM visits
        WHERE site = $site AND at >= $since
        ORDER BY at DESC
        LIMIT 10
      """).all

    def search(client: Client, name: String, since: Option[Instant]) =
      val where = Sql.and(
        site.equalTo(name),
        since.map(time => at >= time).toList*
      )
      val select =
        sql"SELECT count() FROM $visits WHERE $where"

      client.query[UInt64](select).one

    final case class Total(site: String, visits: UInt64)
        derives RowDecoder

    def totals(client: Client) =
      client.query[Total](sql"""
        SELECT site, count() AS visits FROM visits
        GROUP BY site ORDER BY site
      """)
        .withOptions(QueryOptions(maxThreads = Some(4)))
        .all

    def longest(client: Client) =
      client
        .query[UInt32](sql"SELECT duration FROM visits")
        .stream
        .map(_.toLong)
        .fold(0L)(_ max _)
        .compile
        .lastOrError

    def sites(client: Client, since: Instant): IO[List[String]] =
      client
        .query[String](sql"""
          SELECT DISTINCT site FROM visits
          WHERE at >= $since
        """)
        .all
  end After

  object Snippets:
    import cats.syntax.all.*
    import java.time.{Instant, LocalDateTime, ZoneId}

    import clickhouse4s.*
    import clickhouse4s.sql.*
    import clickhouse4s.codec.*
    import clickhouse4s.backend.native.*
    import clickhouse4s.runtime.cats.*

    import org.typelevel.doobie.Transactor

    type Client = ClickHouseClient[IO, CatsStream[IO]]

    def together(transactor: cats.effect.Resource[IO, Transactor[IO]], settings: NativeSettings)(program: (Transactor[IO], Client) => IO[Unit]) =
      (transactor, ClickHouseClientResource.fromBackend[IO](Native(settings))).tupled.use { (xa, client) =>
        program(xa, client)
      }

    def count(client: Client) =
      given ValueCodec[Long] = ValueCodec.uint64AsLong
      client.query[Long](sql"SELECT count() FROM visits").one

    object Local:
      val zone = ZoneId.of("Asia/Tokyo")

      given ValueCodec[LocalDateTime] =
        summon[ValueCodec[Instant]].imap(LocalDateTime.ofInstant(_, zone))(_.atZone(zone).toInstant)

    object Waiting:
      val options = InsertOptions(mode = InsertMode.AsyncWait)
  end Snippets
  // format: on

  private val spec  = Path.of("benchmarks", "client", "src", "test", "scala", "clickhouse4s", "benchmarks", "ComingFromJdbcSpec.scala")
  private val guide = Path.of("docs", "coming-from-jdbc.md")

  private def lines(text: String): List[String] = text.linesIterator.map(_.trim).filter(_.nonEmpty).toList

  private def program(name: String): List[String] =
    lines(Files.readString(spec)).dropWhile(_ != s"object $name:").takeWhile(_ != s"end $name")

  private def examples(label: String): List[String] =
    raw"(?s)```scala$label\r?\n(.*?)```".r.findAllMatchIn(Files.readString(guide)).map(_.group(1)).toList

  private def missing(label: String, name: String): List[String] =
    examples(label).flatMap(_.split(raw"\r?\n\s*\r?\n")).filterNot(part => program(name).containsSlice(lines(part)))

end ComingFromJdbcSpec

final class ComingFromJdbcSpec extends AnyWordSpec, Matchers:
  import ComingFromJdbcSpec.{examples, missing}

  "the guide's examples" should {

    "come in pairs" in {
      examples(" doobie") should not be empty
      examples(" jdbc") should not be empty
      examples(" clickhouse4s") should have size (examples(" doobie").size + examples(" jdbc").size).toLong
    }

    "be the Doobie code compiled here" in {
      missing(" doobie", "WithDoobie") shouldBe empty
    }

    "be the JDBC code compiled here" in {
      missing(" jdbc", "WithJdbc") shouldBe empty
    }

    "be the clickhouse4s code compiled here" in {
      missing(" clickhouse4s", "After") shouldBe empty
    }

    "have every other Scala block compiled here too" in {
      examples("") should not be empty
      missing("", "Snippets") shouldBe empty
    }
  }
