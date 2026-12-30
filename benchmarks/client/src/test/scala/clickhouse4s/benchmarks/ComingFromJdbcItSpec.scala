package clickhouse4s.benchmarks

import java.net.{InetSocketAddress, URI}
import java.util.concurrent.atomic.AtomicInteger
import java.util.{Collections, TimeZone, UUID}
import java.time.{Instant, LocalDate, LocalDateTime}

import scala.util.Using
import scala.concurrent.duration.*

import cats.syntax.all.*
import cats.effect.IO
import com.sun.net.httpserver.HttpServer
import org.scalatest.BeforeAndAfterAll
import cats.effect.unsafe.implicits.global
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import org.testcontainers.utility.DockerImageName
import org.testcontainers.containers.GenericContainer

import clickhouse4s.*
import clickhouse4s.codec.*
import clickhouse4s.backend.http.apache.Apache
import clickhouse4s.backend.http.{Http, HttpSettings}
import clickhouse4s.backend.native.{Native, NativeSettings}
import clickhouse4s.runtime.cats.{CatsStream, ClickHouseClientResource}

import clickhouse4s.runtime.cats.CatsInstances.given

import scala.jdk.CollectionConverters.given

object ComingFromJdbcItSpec:

  final class Server extends GenericContainer[Server](DockerImageName.parse("clickhouse/clickhouse-server:26.3.86.10"))

  type Client = ClickHouseClient[IO, CatsStream[IO]]

  val Moment: Instant = Instant.parse("2026-01-15T10:20:30.123Z")

  enum Status derives ValueCodec:
    case Open, Closed

  final case class Kinds(
      id: Long,
      second: Instant,
      tokyo: Instant,
      millis: Instant,
      nanos: Instant,
      day: LocalDate,
      price: BigDecimal,
      key: UUID,
      status: Status,
      name: String,
      note: Option[Int],
      small: UInt8,
      medium: UInt32,
      large: UInt64,
      tags: Vector[String],
      counts: Map[String, Long],
  ) derives RowCodec

  object Kinds:
    val table = Table[Kinds]("kinds")

    val ddl = """CREATE TABLE kinds (
      id Int64, second DateTime, tokyo DateTime('Asia/Tokyo'), millis DateTime64(3), nanos DateTime64(9, 'UTC'), day Date,
      price Decimal(18, 4), key UUID, status Enum8('Open' = 1, 'Closed' = 2), name LowCardinality(String), note Nullable(Int32),
      small UInt8, medium UInt32, large UInt64, tags Array(String), counts Map(String, Int64)
    ) ENGINE = MergeTree ORDER BY id"""

    val columns = ddl.linesIterator.drop(1).mkString.takeWhile(_ != ')')

    val unsigned = BigDecimal("18446744073709551615")

    def row(id: Long, note: Option[Int]): Kinds =
      val whole = Moment.truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
      Kinds(
        id,
        whole,
        whole,
        Moment,
        Moment.plusNanos(456789),
        LocalDate.of(2026, 1, 15),
        BigDecimal("12.3450"),
        UUID.fromString("0198924f-aa8f-4784-a267-387186fd5ca6"),
        Status.Closed,
        "it's a \\ name",
        note,
        UInt8(200),
        UInt32(4000000000L),
        UInt64.from(unsigned.toBigInt).toOption.get,
        Vector("a", "b'c"),
        Map("x" -> 1L, "y" -> 2L),
      )

  object Old:
    import org.typelevel.doobie.*
    import org.typelevel.doobie.implicits.*
    import org.typelevel.doobie.implicits.javatimedrivernative.*

    type JavaMap = java.util.Map[String, java.lang.Long]

    given Meta[UUID]          = Meta.Advanced.other[UUID]("UUID")
    given Meta[JavaMap]       = Meta.Advanced.other[JavaMap]("Map(String, Int64)")
    given Meta[Array[String]] = Meta.Advanced.array[String]("String", "Array(String)")

    final case class Row(
        id: Long,
        second: Instant,
        tokyo: Instant,
        millis: Instant,
        nanos: Instant,
        day: LocalDate,
        price: BigDecimal,
        key: UUID,
        status: String,
        name: String,
        note: Option[Int],
        small: Int,
        medium: Long,
        large: BigDecimal,
        tags: Array[String],
        counts: JavaMap,
    )

    def from(row: Kinds): Row = Row(
      row.id,
      row.second,
      row.tokyo,
      row.millis,
      row.nanos,
      row.day,
      row.price,
      row.key,
      row.status.toString,
      row.name,
      row.note,
      row.small.toShort.toInt,
      row.medium.toLong,
      BigDecimal(row.large.toBigInt),
      row.tags.toArray,
      row.counts.view.mapValues(Long.box).toMap.asJava,
    )

    def comparable(row: Row): List[Any] =
      row.productIterator.map {
        case values: Array[?]         => values.toList
        case map: java.util.Map[?, ?] => map.asScala.toMap
        case other                    => other
      }.toList

    private val names = "id, second, tokyo, millis, nanos, day, price, key, status, name, note, small, medium, large, tags, counts"

    def insert(row: Row): ConnectionIO[Int]                        = Update[Row](s"INSERT INTO kinds ($names) VALUES (${List.fill(16)("?").mkString(", ")})").run(row)
    def read(id: Long): ConnectionIO[Row]                          = (Fragment.const(s"SELECT $names FROM kinds WHERE id =") ++ fr0"$id").query[Row].unique
    def one[A: Read](sql: String): ConnectionIO[A]                 = Fragment.const(sql).query[A].unique
    def run(sql: String): ConnectionIO[Int]                        = Fragment.const(sql).update.run
    def batch(sql: String, ids: List[Long])                        = Update[Long](sql).updateMany(ids)
    def take(sql: String, n: Long): fs2.Stream[ConnectionIO, Long] = Fragment.const(sql).query[Long].stream.take(n)

    def local(id: Long, value: LocalDateTime): ConnectionIO[LocalDateTime] =
      sql"INSERT INTO moments (id, at) VALUES ($id, $value)".update.run *> sql"SELECT at FROM moments WHERE id = $id".query[LocalDateTime].unique

    def moment(id: Long): ConnectionIO[Instant] = sql"SELECT at FROM moments WHERE id = $id".query[Instant].unique

    def loose(id: Long, at: Instant, price: BigDecimal, count: Option[Long]): ConnectionIO[Int] =
      sql"INSERT INTO strict (id, at, price, count) VALUES ($id, $at, $price, $count)".update.run

    def strict(id: Long): ConnectionIO[(Instant, BigDecimal, Long)] = sql"SELECT at, price, count FROM strict WHERE id = $id".query[(Instant, BigDecimal, Long)].unique

    object ThroughTimestamp:
      import org.typelevel.doobie.implicits.legacy.instant.JavaTimeInstantMeta as throughTimestamp

      def write(id: Long, value: Instant): ConnectionIO[Int] =
        given Put[Instant] = throughTimestamp.put
        sql"INSERT INTO moments (id, at) VALUES ($id, $value)".update.run

      def read(id: Long): ConnectionIO[Instant] = sql"SELECT at FROM moments WHERE id = $id".query[Instant](using Read.fromGet(using throughTimestamp.get)).unique

  end Old

end ComingFromJdbcItSpec

final class ComingFromJdbcItSpec extends AnyWordSpec, Matchers, BeforeAndAfterAll:
  import ComingFromJdbcItSpec.*
  import clickhouse4s.sql.{Sql, sql}

  import org.typelevel.doobie.Transactor
  import org.typelevel.doobie.implicits.*
  import org.typelevel.doobie.hikari.HikariTransactor
  import org.typelevel.doobie.util.transactor.Strategy

  private val server   = new Server().withEnv("CLICKHOUSE_USER", "default").withEnv("CLICKHOUSE_PASSWORD", "test").withExposedPorts(Int.box(9000), Int.box(8123))
  private val jvmZone  = TimeZone.getDefault
  private val password = Secret("test")

  private lazy val url            = s"jdbc:clickhouse://${server.getHost}:${server.getMappedPort(8123)}/default"
  private lazy val nativeSettings = NativeSettings(server.getHost, server.getMappedPort(9000).intValue, password = password, tls = false)
  private lazy val native         = Native(nativeSettings)
  private lazy val http           =
    Http(HttpSettings(URI.create(s"http://${server.getHost}:${server.getMappedPort(8123)}/"), password = password, allowPlaintext = true), Apache.owned())

  override protected def beforeAll(): Unit =
    super.beforeAll()
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"))
    server.start()
    doobie { xa =>
      List(
        Kinds.ddl,
        "CREATE TABLE moments (id Int64, at DateTime) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE strict (id Int64, at DateTime64(3), price Decimal(18, 4), count UInt32) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE source (id Int64) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE copies (id Int64) ENGINE = MergeTree ORDER BY id",
        "CREATE MATERIALIZED VIEW copying TO copies AS SELECT id FROM source",
      ).traverse_(ddl => Old.run(ddl).transact(xa))
    }

  override protected def afterAll(): Unit =
    try server.stop()
    finally
      TimeZone.setDefault(jvmZone)
      super.afterAll()

  private def config: HikariConfig =
    val config = HikariConfig()
    config.setJdbcUrl(url)
    config.setUsername("default")
    config.setPassword("test")
    config

  private def doobie[A](body: Transactor[IO] => IO[A]): A =
    HikariTransactor.fromHikariConfig[IO](config).map(Transactor.strategy.set(_, Strategy.void)).use(body).unsafeRunSync()

  private def clickhouse[A](backend: Backend)(body: Client => IO[A]): A = ClickHouseClientResource.fromBackend[IO](backend).use(body).unsafeRunSync()

  private def slow(tag: String, seconds: Int) = s"SELECT /* $tag */ count() FROM system.numbers WHERE number % 7 = 8 SETTINGS max_execution_time = $seconds"

  private def running(tag: String): IO[Long] = IO.blocking {
    doobie(xa => Old.one[Long](s"SELECT count() FROM system.processes WHERE query LIKE '%$tag%' AND query NOT LIKE '%system.processes%'").transact(xa))
  }

  private def started(tag: String): IO[Unit]        = waitFor(running(tag).map(_ == 1L))
  private def waitFor(check: IO[Boolean]): IO[Unit] = check.flatMap(done => if done then IO.unit else IO.sleep(50.millis) *> waitFor(check)).timeout(10.seconds)

  "the side-by-side programs" should {
    import ComingFromJdbcSpec.{After, WithDoobie, WithJdbc}

    val visitor = UUID.randomUUID()
    val later   = Moment.plusSeconds(60)

    "return the same rows, each reading what the other wrote" in {
      val old   = Vector(WithDoobie.Visit(Moment, "docs", visitor, 40, None), WithDoobie.Visit(later, "docs", visitor, 4000000000L, Some("search")))
      val plain = WithJdbc.Visit(Moment, "blog", visitor, 7, Some("mail"))
      val fresh = After.Visit(later, "blog", visitor, UInt32(9L), None)

      val (stored, theirs) = WithDoobie
        .connect(url, "test") { xa =>
          for
            _      <- WithDoobie.create(xa)
            stored <- WithDoobie.insert(xa, old)
            _      <- After.connect(server.getHost, server.getMappedPort(9000).intValue, "test")(After.insert(_, Vector(fresh)))
            _      <- IO.blocking(Using.resource(java.sql.DriverManager.getConnection(url, "default", "test"))(WithJdbc.insert(_, Vector(plain, plain))))
            docs   <- WithDoobie.find(xa, "docs", Moment)
            blog   <- WithDoobie.find(xa, "blog", Moment)
            count  <- WithDoobie.search(xa, "docs", Some(later))
            all    <- WithDoobie.search(xa, "docs", None)
            totals <- WithDoobie.totals(xa)
            max    <- WithDoobie.longest(xa)
          yield stored -> (docs, blog, count, all, totals.map(t => t.site -> t.visits), max)
        }
        .unsafeRunSync()

      val ours = After
        .connect(server.getHost, server.getMappedPort(9000).intValue, "test") { client =>
          def same(row: After.Visit) = WithDoobie.Visit(row.at, row.site, row.visitor, row.duration.toLong, row.referrer)
          for
            docs   <- After.find(client, "docs", Moment)
            blog   <- After.find(client, "blog", Moment)
            count  <- After.search(client, "docs", Some(later))
            all    <- After.search(client, "docs", None)
            totals <- After.totals(client)
            max    <- After.longest(client)
            _      <- client.execute(sql"DROP TABLE visits")
            _      <- After.create(client)
          yield (docs.map(same), blog.map(same), count.toBigInt.toLong, all.toBigInt.toLong, totals.map(t => t.site -> t.visits.toBigInt.toLong), max)
        }
        .unsafeRunSync()

      stored shouldBe 2
      theirs._1 shouldBe old.reverse.toList
      theirs._2 should have size 3
      ours shouldBe theirs
    }

    "agree on the plain JDBC query" in {
      val since = Moment
      val found = Using.resource(java.sql.DriverManager.getConnection(url, "default", "test")) { connection =>
        val _ = WithJdbc.insert(connection, Vector(WithJdbc.Visit(Moment, "docs", visitor, 1, None)))
        WithJdbc.sites(connection, since)
      }
      After.connect(server.getHost, server.getMappedPort(9000).intValue, "test")(After.sites(_, since)).unsafeRunSync() shouldBe found
      found shouldBe List("docs")
    }
  }

  "the stored values" should {

    "be the same whichever library writes them, and readable by the other" in {
      val rows = Vector(Kinds.row(1, None), Kinds.row(2, Some(7)))
      doobie { xa =>
        val text = (id: Long) => Old.one[String](s"SELECT toString(tuple(* EXCEPT (id))) FROM kinds WHERE id = $id").transact(xa)
        IO.blocking {
          clickhouse(native) { client =>
            for
              _      <- rows.traverse_(row => Old.insert(Old.from(row)).transact(xa))
              _      <- client.insertInto(Kinds.table).values(rows.map(row => row.copy(id = row.id + 10)))
              pairs  <- List(1L, 2L).traverse(id => (text(id), text(id + 10)).tupled)
              ours   <- client.query[Kinds](sql"SELECT * FROM kinds WHERE id < 10 ORDER BY id").all
              theirs <- List(11L, 12L).traverse(id => Old.read(id).transact(xa))
            yield
              pairs.foreach((theirs, ours) => ours shouldBe theirs)
              ours shouldBe rows.toList
              theirs.map(Old.comparable) shouldBe rows.map(row => Old.comparable(Old.from(row.copy(id = row.id + 10)))).toList
          }
        }
      }
    }

    "move by the JVM's time zone when a LocalDateTime or a Timestamp was used" in {
      val wall = LocalDateTime.of(2026, 1, 15, 19, 20, 30)
      val at   = Instant.parse("2026-01-15T10:20:30Z")
      doobie { xa =>
        for
          back   <- Old.local(1, wall).transact(xa)
          stored <- Old.moment(1).transact(xa)
          _      <- Old.ThroughTimestamp.write(2, at).transact(xa)
          right  <- Old.moment(2).transact(xa)
          moved  <- Old.ThroughTimestamp.read(2).transact(xa)
        yield
          stored shouldBe at
          back shouldBe LocalDateTime.of(2026, 1, 15, 10, 20, 30)
          right shouldBe at
          moved shouldBe at.minusSeconds(9 * 3600)
      }
    }

    "come back as the LocalDateTime that was written once the codec names the zone" in {
      import ComingFromJdbcSpec.Snippets.Local.given
      clickhouse(native) { client =>
        client.query[LocalDateTime](sql"SELECT at FROM moments WHERE id = 1").one.map(_ shouldBe LocalDateTime.of(2026, 1, 15, 19, 20, 30))
      }
    }
  }

  "values that do not fit the column" should {
    final case class Strict(id: Long, at: Instant, price: BigDecimal, count: Option[UInt32]) derives RowCodec
    final case class Exact(id: Long, at: Instant, price: BigDecimal, count: UInt32) derives RowCodec

    val nanos = Moment.plusNanos(456789)
    val zero  = UInt32(0L)

    "be cut or replaced over JDBC" in {
      val stored = doobie { xa =>
        Old.loose(1, nanos, BigDecimal("1.23456"), None).transact(xa) *> Old.strict(1).transact(xa)
      }
      stored shouldBe (Moment, BigDecimal("1.2345"), 0L)
    }

    "fail in clickhouse4s before the rows are sent" in {
      val exact   = Table[Exact]("strict")
      val results = clickhouse(native) { client =>
        List(
          client.insertInto(exact).values(Vector(Exact(2, nanos, BigDecimal(1), zero))).attempt,
          client.insertInto(exact).values(Vector(Exact(2, Moment, BigDecimal("1.23456"), zero))).attempt,
          client.insertInto(Table[Strict]("strict")).values(Vector(Strict(2, Moment, BigDecimal(1), None))).attempt,
        ).sequence
      }
      results.foreach {
        case Left(failure: InsertFailure) =>
          failure.outcome shouldBe WriteOutcome.NotSent
          failure.underlying shouldBe a[CodecError]
        case other                        => fail(s"Expected InsertFailure, received $other")
      }
    }

    "be cut in clickhouse4s when the codec says so" in {
      given ValueCodec[Instant] = ValueCodec.truncateInstant(3)
      final case class Cut(id: Long, at: Instant, price: BigDecimal, count: UInt32) derives RowCodec
      clickhouse(native) { client =>
        client.insertInto(Table[Cut]("strict")).values(Vector(Cut(3, nanos, BigDecimal(1), zero))) *>
          client.query[Exact](sql"SELECT * FROM strict WHERE id = 3").one.map(_.at shouldBe Moment)
      }
    }
  }

  "reading" should {
    final case class Named(a: UInt8, b: UInt8) derives RowDecoder

    "go by position in Doobie and by name in clickhouse4s" in {
      doobie(xa => Old.one[(Int, Int)]("SELECT 2 AS b, 1 AS a").transact(xa)) shouldBe (2, 1)
      val row = clickhouse(native)(_.query[Named](sql"SELECT 2 AS b, 1 AS a").one)
      (row.a.toShort.toInt, row.b.toShort.toInt) shouldBe (1, 2)
    }

    "convert numbers in Doobie and check the type in clickhouse4s, even without rows" in {
      doobie(xa => Old.one[Long]("SELECT toUInt64(5)").transact(xa)) shouldBe 5L
      doobie(xa => Old.one[Int]("SELECT 1.5").transact(xa)) shouldBe 1
      doobie(xa => Old.one[Long]("SELECT toUInt64(18446744073709551615)").transact(xa).attempt).isLeft shouldBe true
      clickhouse(native) { client =>
        for
          count  <- client.query[Long](sql"SELECT count() FROM moments").one.attempt
          empty  <- client.query[Long](sql"SELECT toInt32(1) WHERE 0").option.attempt
          option <- client.query[Int](sql"SELECT toNullable(toInt32(1))").one.attempt
          long   <- ComingFromJdbcSpec.Snippets.count(client).attempt
        yield
          count.left.toOption.get shouldBe a[CodecError]
          empty.left.toOption.get shouldBe a[CodecError]
          option.left.toOption.get shouldBe a[CodecError]
          long.isRight shouldBe true
      }
    }

    "report the same server error code" in {
      doobie(xa => Old.one[Int]("SELECT 1 FROM absent").transact(xa).attempt) match
        case Left(error: java.sql.SQLException) => error.getErrorCode shouldBe 60
        case other                              => fail(s"Expected SQLException, received $other")
      clickhouse(native)(_.query[Int](sql"SELECT 1 FROM absent").one.attempt) match
        case Left(error: ServerError) => error.code shouldBe 60
        case other                    => fail(s"Expected ServerError, received $other")
    }
  }

  "transactions" should {

    "be refused by the driver, so Doobie's default strategy fails" in {
      val failure = HikariTransactor.fromHikariConfig[IO](config).use(xa => Old.one[Int]("SELECT 1").transact(xa)).attempt.unsafeRunSync()
      failure.left.toOption.get shouldBe a[java.sql.SQLFeatureNotSupportedException]
    }

    "not roll back an earlier insert, even when the driver is told to ignore them" in {
      val lenient = config
      lenient.addDataSourceProperty("jdbc_ignore_unsupported_values", "true")
      val left    = HikariTransactor
        .fromHikariConfig[IO](lenient)
        .use { xa =>
          (Old.run("INSERT INTO moments (id) VALUES (77)") *> Old.run("INSERT INTO absent VALUES (1)")).transact(xa).attempt *>
            Old.one[Long]("SELECT count() FROM moments WHERE id = 77").transact(xa)
        }
        .unsafeRunSync()
      left shouldBe 1L
    }
  }

  "cancellation" should {

    "wait for the query to end in Doobie" in {
      val took = doobie { xa =>
        for
          fiber <- Old.one[Long](slow("old", 4)).transact(xa).start
          _     <- started("old")
          took  <- fiber.cancel.timed.map(_._1)
        yield took
      }
      took should be > 2.seconds
    }

    "stop the query on the server over Native" in {
      val left = clickhouse(native) { client =>
        for
          fiber <- client.query[UInt64](Sql.unsafeRaw(slow("native", 20))).one.start
          _     <- started("native")
          took  <- fiber.cancel.timed.map(_._1)
          _     <- waitFor(running("native").map(_ == 0L))
        yield took
      }
      left should be < 2.seconds
    }

    "return at once over HTTP and leave the query running" in {
      val (took, left) = clickhouse(http) { client =>
        for
          fiber <- client.query[UInt64](Sql.unsafeRaw(slow("http", 5))).one.start
          _     <- started("http")
          took  <- fiber.cancel.timed.map(_._1)
          _     <- IO.sleep(1.second)
          left  <- running("http")
        yield took -> left
      }
      took should be < 2.seconds
      left shouldBe 1L
    }

    "make an early stop read the whole result in Doobie and not in clickhouse4s" in {
      val finished = (tag: String) =>
        s"SELECT count() FROM system.query_log WHERE type = 'QueryFinish' AND result_rows = 50000000 AND query LIKE '%$tag%' AND query NOT LIKE '%query_log%'"
      doobie(xa => Old.take("SELECT /* old_stop */ number FROM numbers(50000000)", 3).transact(xa).compile.toList) shouldBe List(0L, 1L, 2L)
      clickhouse(native)(_.query[UInt64](sql"SELECT /* new_stop */ number FROM numbers(50000000)").streamAtMost(3).compile.toList) should have size 3
      doobie { xa =>
        Old.run("SYSTEM FLUSH LOGS").transact(xa) *> (Old.one[Long](finished("old_stop")).transact(xa), Old.one[Long](finished("new_stop")).transact(xa)).tupled
      } shouldBe (1L, 0L)
    }
  }

  "inserts" should {
    final case class Source(id: Long) derives RowCodec
    val source  = Table[Source]("source")
    val flushes = "SELECT count() FROM system.asynchronous_insert_log WHERE table = 'source'"

    "follow the server's async_insert over JDBC and turn it off in clickhouse4s" in {
      val (default, before, old, ours, waiting) = doobie { xa =>
        val count = Old.run("SYSTEM FLUSH LOGS").transact(xa) *> Old.one[Long](flushes).transact(xa)
        IO.blocking {
          clickhouse(native) { client =>
            for
              default <- Old.one[String]("SELECT value FROM system.settings WHERE name = 'async_insert'").transact(xa)
              before  <- count
              _       <- Old.batch("INSERT INTO source (id) VALUES (?)", List(1, 2, 3)).transact(xa)
              old     <- count
              _       <- client.insertInto(source).values(Vector(Source(4)))
              ours    <- count
              _       <- client.insertInto(source).withOptions(ComingFromJdbcSpec.Snippets.Waiting.options).values(Vector(Source(5)))
              waiting <- count
            yield (default, before, old, ours, waiting)
          }
        }
      }
      default shouldBe "1"
      old shouldBe before + 1
      ours shouldBe old
      waiting shouldBe ours + 1
    }

    "count zero rows in updateMany when a view writes too, and the submitted rows in clickhouse4s" in {
      doobie(xa => Old.batch("INSERT INTO source (id) SETTINGS async_insert = 0 VALUES (?)", List(1, 2, 3)).transact(xa)) shouldBe 0
      clickhouse(native)(_.insertInto(source).values(Vector(Source(1), Source(2), Source(3)))).submittedRows shouldBe 3L
    }

    "be sent four times by the driver when the server is overloaded, and once by clickhouse4s" in {
      val requests = new AtomicInteger()
      val overload = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      overload.createContext(
        "/",
        exchange =>
          val body = "Code: 252. DB::Exception: Too many parts. (TOO_MANY_PARTS)".getBytes
          val sent = new String(exchange.getRequestBody.readAllBytes()) + exchange.getRequestURI
          if sent.contains("INSERT") || sent.contains("DESCRIBE") then requests.incrementAndGet(): Unit
          exchange.getResponseHeaders.put("X-ClickHouse-Exception-Code", Collections.singletonList("252"))
          exchange.sendResponseHeaders(500, body.length.toLong)
          exchange.getResponseBody.write(body)
          exchange.close()
      )
      overload.start()
      try
        val port  = overload.getAddress.getPort
        Using.resource(java.sql.DriverManager.getConnection(s"jdbc:clickhouse://127.0.0.1:$port/default", "default", "test")) { connection =>
          an[java.sql.SQLException] should be thrownBy connection.createStatement().executeUpdate("INSERT INTO source (id) VALUES (1)")
        }
        requests.getAndSet(0) shouldBe 4
        val alone = Http(HttpSettings(URI.create(s"http://127.0.0.1:$port/"), allowPlaintext = true), Apache.owned())
        clickhouse(alone)(_.execute(sql"INSERT INTO source (id) SELECT 1").attempt).isLeft shouldBe true
        requests.get shouldBe 1
      finally overload.stop(0)
    }
  }

  "the pools" should {
    "hold ten connections in Hikari and eight in clickhouse4s by default" in {
      Using.resource(new HikariDataSource(config))(_.getMaximumPoolSize) shouldBe 10
      nativeSettings.poolSize shouldBe 8
    }
  }

end ComingFromJdbcItSpec
