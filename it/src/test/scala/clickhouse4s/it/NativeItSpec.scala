package clickhouse4s.it

import java.net.URI
import java.security.KeyStore
import java.nio.file.{Files, Path}
import javax.net.ssl.{SSLContext, TrustManagerFactory}
import java.security.cert.{CertificateFactory, X509Certificate}

import java.util.UUID
import scala.util.Using
import java.time.{Instant, LocalDate}
import java.net.{InetAddress, Inet4Address, Inet6Address}

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.std.Dispatcher
import sttp.capabilities.fs2.Fs2Streams
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.http4s.ember.client.EmberClientBuilder
import org.testcontainers.utility.DockerImageName
import org.testcontainers.containers.GenericContainer
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import org.scalatest.{BeforeAndAfterAllConfigMap, ConfigMap}

import clickhouse4s.*
import clickhouse4s.sql.*
import clickhouse4s.codec.*
import clickhouse4s.backend.http.sttp.Sttp
import clickhouse4s.backend.http.fs2.Fs2Body
import clickhouse4s.backend.http.apache.Apache
import clickhouse4s.backend.http.http4s.Http4s
import clickhouse4s.backend.http.{Http, HttpSettings, HttpCompression}
import clickhouse4s.runtime.cats.ClickHouseClientResource
import clickhouse4s.backend.native.{Compression, Native, NativeSettings}

import clickhouse4s.runtime.kyo.KyoInstances.given
import clickhouse4s.runtime.zio.ZioInstances.given
import clickhouse4s.runtime.cats.CatsInstances.given
import clickhouse4s.runtime.rapid.RapidInstances.given

private enum Status derives ValueCodec:
  case Open, Closed
private final case class States(
    c: AggregateState["count"],
    s: AggregateState["sum, UInt64"],
    a: AggregateState["avg, UInt64"],
    m: AggregateState["min, UInt64"],
    u: AggregateState["uniqExact, UInt64"]
) derives RowCodec
private final case class Action(status: Status, at: Instant) derives RowCodec
private final case class Grouped(k: Int, n: UInt64) derives RowDecoder
private final case class BinaryValue(value: Bytes) derives RowEncoder
private final case class EnumValue(value: String) derives RowCodec
private final case class Spans(trace: String, queries: UInt64) derives RowDecoder
private final case class Details(pair: (Int, String), items: Vector[(Int, String)], elapsed: java.time.Duration, precise: java.time.Duration, doc: Json) derives RowCodec

private final case class Extended(
    addr: Inet4Address,
    addr6: Inet6Address,
    raw: Bytes,
    wide: BigInt,
    wider: BigInt,
    u128: UInt128,
    u256: UInt256,
    labels: MapEntries[String, Int],
    pair: (Int, String, Option[LocalDate]),
    state: String,
    code: UInt16
) derives RowCodec
private final case class View(siteId: UUID, day: LocalDate, path: String) derives RowEncoder
private final case class Daily(day: LocalDate, hits: UInt64) derives RowDecoder
private final case class Payment(created: Instant, processed: Instant, amount: BigDecimal) derives RowCodec
private final case class Entry(id: UInt64, text: Option[String], numbers: Vector[Int]) derives RowCodec

private final class Server(tag: String) extends GenericContainer[Server](DockerImageName.parse(s"clickhouse/clickhouse-server:$tag"))

final class NativeItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAllConfigMap:
  private var configMap     = ConfigMap.empty
  private val versions      = List("26.3" -> "26.3.86.10", "26.8" -> "26.8.79.8")
  private var servers       = List.empty[Server]
  private var httpEndpoints = Map.empty[String, HttpSettings]
  private var endpoints     = Map.empty[String, NativeSettings]

  override protected def beforeAll(config: ConfigMap): Unit =
    super.beforeAll(config)
    configMap = config
    versions.foreach { (line, tag) =>
      val settings = config.get(s"port$line") match
        case Some(value) =>
          httpEndpoints = httpEndpoints.updated(line, HttpSettings(URI.create(s"http://127.0.0.1:${config(s"httpPort$line")}/"), allowPlaintext = true))
          NativeSettings("127.0.0.1", value.toString.toInt, tls = false, poolSize = 1)
        case None        =>
          val server = new Server(tag)
          servers = server :: servers
          server.withEnv("CLICKHOUSE_USER", "default").withEnv("CLICKHOUSE_PASSWORD", "test").withExposedPorts(Int.box(9000), Int.box(8123))
          server.start()
          httpEndpoints = httpEndpoints.updated(
            line,
            HttpSettings(URI.create(s"http://${server.getHost}:${server.getMappedPort(8123)}/"), password = Secret("test"), allowPlaintext = true)
          )
          NativeSettings(server.getHost, server.getMappedPort(9000).intValue(), password = Secret("test"), tls = false, poolSize = 1)
      endpoints = endpoints.updated(line, settings)
    }

  override protected def afterAll(config: ConfigMap): Unit =
    try servers.foreach(_.stop())
    finally super.afterAll(config)

  "Native mutual TLS" should {
    "present the configured client certificate and still check the server hostname" in {
      configMap.get("mtlsPort") match
        case None       => cancel("Set mtlsPort and mtlsDir to test client authentication")
        case Some(port) =>
          val dir                            = Path.of(configMap("mtlsDir").toString)
          val ca                             = dir.resolve("ca.pem")
          val cert                           = Using.resource(Files.newInputStream(ca))(stream => CertificateFactory.getInstance("X.509").generateCertificate(stream).asInstanceOf[X509Certificate])
          val context                        = io.netty.handler.ssl.SslContextBuilder
            .forClient()
            .trustManager(cert)
            .keyManager(dir.resolve("client.pem").toFile, dir.resolve("client.key").toFile)
            .build()
          val tcp                            = NativeSettings("127.0.0.1", port.toString.toInt, connectTimeout = Some(4.seconds))
          def ping(settings: NativeSettings) = ClickHouseClientResource.fromBackend[IO](Native(settings)).use(_.pingOrRaise())
          for
            missing <- ping(tcp.copy(trustedCertificates = Vector(cert))).attempt
            wrong   <- ping(tcp.copy(host = "localhost", sslContext = Some(context))).attempt
            _       <- ping(tcp.copy(sslContext = Some(context)))
          yield
            missing.isLeft shouldBe true
            wrong.isLeft shouldBe true
    }
  }

  versions.foreach { (line, _) =>
    def resource = ClickHouseClientResource.fromBackend[IO](Native(endpoints(line)))

    val lateQuery = sql"""SELECT toInt64(throwIf(number = 500000)) AS n FROM numbers(1000000)
        SETTINGS max_threads = 1, max_block_size = 1000"""

    def checkRuntimes(backend: Backend): IO[org.scalatest.Assertion] =
      val table                             = Table[Entry]("runtimes_" + UUID.randomUUID().toString.replace("-", ""))
      val rows                              = Vector(Entry(UInt64(42), Some("a"), Vector.empty), Entry(UInt64(43), None, Vector(1, 2)))
      val select                            = sql"SELECT * FROM $table ORDER BY id"
      val invalid                           = sql"SELECT absent_column FROM $table"
      val seen                              = new java.util.concurrent.atomic.AtomicBoolean()
      def observe(n: Long): Unit            = if n == 0L then seen.set(true)
      def checkLate(error: Throwable): Unit =
        require(seen.getAndSet(false), "Expected a prefix before failure")
        error match
          case server: ServerError => require(server.code == 395)
          case other               => throw other

      def checkFailure(error: Throwable): Unit = error match
        case server: ServerError => require(server.code == 47 && server.serverName == "DB::Exception")
        case other               => throw other

      def zioRun = IO.fromFuture(IO(zio.Unsafe.unsafe { unsafe ?=>
        zio.Runtime.default.unsafe.runToFuture(zio.ZIO.scoped {
          clickhouse4s.runtime.zio.ClickHouseClientResource.fromBackend(backend).flatMap { client =>
            for
              _      <- client.insertInto(table).stream(zio.stream.ZStream.fromIterable(rows), BatchSize(1))
              result <- client.query[Entry](select).stream.runCollect
              late   <- client.query[Long](lateQuery).stream.map(observe).runDrain.either
              _      <- zio.ZIO.attempt(checkLate(late.left.toOption.get))
              error  <- client.query[UInt8](invalid).one.either
              _      <- zio.ZIO.attempt(checkFailure(error.left.toOption.get))
            yield result.toVector
          }
        })
      }))

      def rapidRun = IO.blocking {
        clickhouse4s.runtime.rapid.ClickHouseClientResource
          .fromBackend(backend) { client =>
            for
              _       <- client.insertInto(table).stream(rapid.Stream(rows*), BatchSize(1))
              result  <- client.query[Entry](select).stream.toList
              late    <- client.query[Long](lateQuery).stream.map(observe).drain.attempt
              failure <- client.query[UInt8](invalid).one.attempt
            yield
              checkLate(late.failed.get)
              checkFailure(failure.failed.get)
              result.toVector
          }
          .sync()
      }

      def oxRun = IO.blocking {
        import scala.util.Try
        import ox.{flow, supervised}
        import clickhouse4s.runtime.ox.OxInstances.given

        supervised {
          val client  = clickhouse4s.runtime.ox.ClickHouseClientResource.fromBackend(backend)
          val _       = client.insertInto(table).stream(flow.Flow.fromIterable(rows), BatchSize(1))
          val result  = client.query[Entry](select).stream.runToList()
          val late    = Try(client.query[Long](lateQuery).stream.map(observe).runDrain())
          val failure = Try(client.query[UInt8](invalid).one)
          checkLate(late.failed.get)
          checkFailure(failure.failed.get)
          result.toVector
        }
      }

      def kyoRun = IO.blocking {
        import kyo.{Abort, AllowUnsafe, Duration, KyoApp, Result, Scope, Sync}
        given AllowUnsafe                                        = AllowUnsafe.embrace.danger
        val program: clickhouse4s.runtime.kyo.KIO[Vector[Entry]] = Scope.run {
          clickhouse4s.runtime.kyo.ClickHouseClientResource.fromBackend(backend).map { client =>
            for
              _       <- client.insertInto(table).stream(kyo.Stream.init(rows), BatchSize(1))
              result  <- Scope.run(client.query[Entry](select).stream.run)
              late    <- Abort.run[Throwable](Scope.run(client.query[Long](lateQuery).stream.foreach(n => Sync.defer(observe(n)))))
              failure <- Abort.run[Throwable](client.query[UInt8](invalid).one)
            yield
              late match
                case Result.Failure(error) => checkLate(error)
                case _                     => fail("Expected a late error")
              failure match
                case Result.Failure(error) => checkFailure(error)
                case _                     => fail("Expected server failure")
              result.toVector
          }
        }
        Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(15.seconds))(program))
      }

      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        val truncate = client.execute(sql"TRUNCATE TABLE $table")
        client
          .execute(sql"CREATE TABLE $table (id UInt64, text Nullable(String), numbers Array(Int32)) ENGINE=Memory")
          .flatMap { _ =>
            for
              writer    <- client.insertInto(table).prepare
              _         <- writer.values(rows.take(1))
              _         <- writer.values(rows.drop(1))
              failed    <- client.query[UInt8](invalid).one.attempt
              _         <- IO(checkFailure(failed.left.toOption.get))
              fromCats  <- client.query[Entry](select).stream.compile.toVector
              _         <- truncate
              fromZio   <- zioRun
              _         <- truncate
              fromRapid <- rapidRun
              _         <- truncate
              fromKyo   <- kyoRun
              _         <- truncate
              fromOx    <- oxRun
            yield List(fromCats, fromZio, fromRapid, fromKyo, fromOx) shouldBe List.fill(5)(rows)
          }
          .guarantee(client.execute(sql"DROP TABLE $table").void)
      }

    def parameters(backend: Backend): IO[org.scalatest.Assertion] =
      val instant = Instant.parse("2026-03-19T12:13:14.123456789Z")
      val day     = LocalDate.of(1960, 2, 29)
      val price   = BigDecimal("123456789.123400")
      val ratio   = 0.125
      val texts   = Vector(Some("a','b"), None, Some("\\N"), Some("a\tb\n"), Some(""))
      val ids     = Vector(Some(UUID.randomUUID()), None)
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        for
          actualTime  <- client.query[Instant](sql"SELECT $instant").one
          actualDay   <- client.query[LocalDate](sql"SELECT $day").one
          actualPrice <- client.query[BigDecimal](sql"SELECT $price").one
          actualRatio <- client.query[Double](sql"SELECT $ratio").one
          actualTexts <- client.query[Vector[Option[String]]](sql"SELECT $texts").one
          actualIds   <- client.query[Vector[Option[UUID]]](sql"SELECT $ids").one
        yield
          actualTime shouldBe instant
          actualDay shouldBe day
          actualPrice shouldBe price
          actualRatio shouldBe ratio
          actualTexts shouldBe texts
          actualIds shouldBe ids
      }

    def tokens(backend: Backend): IO[org.scalatest.Assertion] =
      val table                  = Table[View]("tokens_" + UUID.randomUUID().toString.replace("-", "")).withNaming(FieldNaming.snakeCase)
      val rows                   = Vector(View(UUID.randomUUID(), LocalDate.EPOCH, "token"))
      val token                  = UUID.randomUUID().toString
      val id                     = UUID.randomUUID()
      def options(queryId: UUID) = InsertOptions(QueryOptions(queryId = Some(queryId)), Some(token))
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        client
          .execute(sql"""CREATE TABLE $table (site_id UUID, day Date, path String, tmp String EPHEMERAL)
            ENGINE=MergeTree ORDER BY day SETTINGS non_replicated_deduplication_window=100""")
          .flatMap { _ =>
            for
              first  <- client.insertInto(table).withOptions(options(id)).values(rows)
              second <- client.insertInto(table).withOptions(options(UUID.randomUUID())).values(rows)
              count  <- client.query[UInt64](sql"SELECT count() FROM $table").one
            yield
              first.queryId shouldBe Some(id)
              second.submittedRows shouldBe 1
              count shouldBe UInt64(1)
          }
          .guarantee(client.execute(sql"DROP TABLE $table").void)
      }

    def extended(backend: Backend): IO[org.scalatest.Assertion] =
      val table = Table[Extended]("extended_" + UUID.randomUUID().toString.replace("-", ""))
      val row   = Extended(
        InetAddress.getByName("192.0.2.17").asInstanceOf[Inet4Address],
        InetAddress.getByName("2001:db8::7").asInstanceOf[Inet6Address],
        Bytes(Array[Byte](0, -1, 1, 0)),
        -(BigInt(1) << 127),
        (BigInt(1) << 255) - 1,
        UInt128((BigInt(1) << 128) - 1),
        UInt256((BigInt(1) << 256) - 1),
        MapEntries(Vector("x" -> 1, "x" -> 2)),
        (2, "pair", Some(LocalDate.EPOCH)),
        "a,b",
        UInt16(60000)
      )
      val rows  = Vector(row, row.copy(labels = MapEntries(Vector.empty), pair = (3, "", None), state = "done", code = UInt16(0)))
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        client
          .execute(sql"""CREATE TABLE $table (
            addr IPv4, addr6 IPv6, raw FixedString(4), wide Int128, wider Int256, u128 UInt128, u256 UInt256,
            labels Map(String, Int32), pair Tuple(Int32, String, Nullable(Date)), state Enum16('a,b' = -1, 'done' = 315), code LowCardinality(UInt16)
          ) ENGINE=Memory SETTINGS allow_suspicious_low_cardinality_types=1""")
          .flatMap { _ =>
            for
              _     <- client.insertInto(table).values(rows)
              found <- client.query[Extended](sql"SELECT * FROM $table ORDER BY code DESC").all
              ip    <- client.query[String](sql"SELECT toString(addr) FROM $table LIMIT 1").one
              n     <- client.query[Option[String]](sql"SELECT NULL").one
            yield
              found shouldBe rows.toList
              ip shouldBe "192.0.2.17"
              n shouldBe None
          }
          .guarantee(client.execute(sql"DROP TABLE $table").void)
      }

    def timestamps(backend: Backend): IO[org.scalatest.Assertion] =
      val table = Table[Payment]("payments_" + UUID.randomUUID().toString.replace("-", ""))
      val row   = Payment(Instant.ofEpochSecond(4000000000L), Instant.parse("1969-12-31T23:59:59.123456Z"), BigDecimal("-1234567890123456789012.3400"))
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        client
          .execute(sql"CREATE TABLE $table (created DateTime('UTC'), processed DateTime64(6, 'UTC'), amount Decimal(30, 4)) ENGINE=Memory")
          .flatMap { _ =>
            for
              failed <- client.insertInto(table).values(Vector(row.copy(amount = BigDecimal("0.00001")))).attempt
              _      <- client.insertInto(table).values(Vector(row))
              found  <- client.query[Payment](sql"SELECT * FROM $table").one
            yield
              failed.left.toOption.get.asInstanceOf[InsertFailure].outcome shouldBe WriteOutcome.NotSent
              found shouldBe row
              found.amount.scale shouldBe 4
          }
          .guarantee(client.execute(sql"DROP TABLE $table").void)
      }

    def nullableRows(backend: Backend): IO[org.scalatest.Assertion] =
      val table = Table[Entry]("data_" + UUID.randomUUID().toString.replace("-", ""))
      val rows  = Vector(Entry(UInt64(1), None, Vector.empty), Entry(UInt64.from(UInt64.maxValue).toOption.get, Some("✓"), Vector(1, -2)))
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        client
          .execute(sql"CREATE TABLE $table (id UInt64, text Nullable(String), numbers Array(Int32)) ENGINE=Memory")
          .flatMap { _ =>
            for
              _     <- client.insertInto(table).withOptions(InsertOptions(mode = InsertMode.AsyncWait)).values(rows)
              found <- client.query[Entry](sql"SELECT * FROM $table ORDER BY id").stream.compile.toVector
            yield found shouldBe rows
          }
          .guarantee(client.execute(sql"DROP TABLE $table").void)
      }

    def lateFailure(backend: Backend): IO[org.scalatest.Assertion] =
      val query = lateQuery
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        val seen = new java.util.concurrent.atomic.AtomicInteger()
        client.query[Long](query).stream.chunks.evalMap(chunk => IO(seen.addAndGet(chunk.size))).compile.drain.attempt.map { outcome =>
          seen.get() should be > 0
          outcome.left.toOption.get.asInstanceOf[ServerError].code shouldBe 395
        }
      }

    def boundaries(backend: Backend): IO[org.scalatest.Assertion] =
      val ids     = Vector.fill(2000)(UUID.randomUUID())
      val bytes   = Bytes(Array[Byte](-1, 0, 65))
      val options = QueryOptions(timeout = Some(10.seconds), idleTimeout = Some(750.millis))
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        for
          size       <- client.query[UInt64](sql"SELECT length($ids) AS n").one
          special    <- client.query[String](sql"SELECT ${"quote'\\\t\\N"} AS v").one
          empty      <- client.query[String](sql"SELECT 'none' WHERE 0").all
          binary     <- client.query[Bytes](sql"SELECT $bytes AS payload").one
          pair       <- client.query[(Int, String)](sql"SELECT ${(42, "it's")} AS pair").one
          aggregate  <- client.query[UInt64](sql"SELECT CAST(1 AS SimpleAggregateFunction(sum, UInt64)) AS n").one
          raw        <- client.query[Bytes](sql"SELECT unhex('FF0041') AS agent").one
          failed     <- client.query[String](sql"SELECT unhex('FF0041') AS agent").one.attempt
          none       <- client.query[Option[String]](sql"SELECT NULL").one
          emptyArray <- client.query[List[Int]](sql"SELECT []").one
          parsed     <-
            client.query[UInt64](sql"SELECT toUInt64(getSetting('max_memory_usage'))").withOptions(QueryOptions(settings = Map("max_memory_usage" -> "100000000"))).one
          values     <- client.query[List[Int]](sql"SELECT ${List(1, 2)} AS numbers").one
          mapping    <- client.query[Map[String, Int]](sql"SELECT ${Map("x" -> 42)} AS pairs").one
          wide       <- client.query[UInt256](sql"SELECT ${UInt256(BigInt(1) << 254)} AS n").one
          slow       <- client.query[UInt8](sql"SELECT sleep(1)").withOptions(options).one
          n           = configMap.get("streamRows").fold(100000L)(_.toString.toLong)
          count      <- client.query[UInt64](sql"SELECT number FROM numbers(${UInt64(n)})").stream.compile.count
          _          <- client.pingOrRaise()
        yield
          size shouldBe UInt64(2000)
          special shouldBe "quote'\\\t\\N"
          empty shouldBe List.empty[String]
          binary shouldBe bytes
          pair shouldBe (42 -> "it's")
          aggregate shouldBe UInt64(1)
          raw shouldBe bytes
          failed.left.toOption.get shouldBe a[CodecError]
          failed.left.toOption.get.getMessage should include("agent")
          none shouldBe None
          slow shouldBe UInt8(0)
          emptyArray shouldBe List.empty[Int]
          parsed shouldBe UInt64(100000000)
          values shouldBe List(1, 2)
          mapping shouldBe Map("x" -> 42)
          wide.toBigInt shouldBe (BigInt(1) << 254)
          count shouldBe n
      }

    def allHttp(backend: Backend): IO[org.scalatest.Assertion] =
      httpCheck(backend) *> checkRuntimes(backend) *> parameters(backend) *> extended(backend) *> timestamps(backend) *> nullableRows(backend) *> tokens(
        backend
      ) *> boundaries(backend) *> lateFailure(backend)

    def httpCheck(backend: Backend): IO[org.scalatest.Assertion] =
      val table = Table[Entry]("http_" + UUID.randomUUID().toString.replace("-", ""))
      val text  = "Привет +?%\t'\\N"
      val rows  = Vector(Entry(UInt64(1), Some(text), Vector(1, 2)), Entry(UInt64(2), None, Vector.empty))
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        client
          .execute(sql"CREATE TABLE $table (id UInt64, text Nullable(String), numbers Array(Int32)) ENGINE=Memory")
          .flatMap { _ =>
            for
              _        <- client.pingOrRaise()
              receipt  <- client.insertInto(table).values(rows)
              found    <- client.query[Entry](sql"SELECT * FROM $table ORDER BY id").stream.compile.toVector
              filtered <- client.query[UInt64](sql"SELECT id FROM $table WHERE text=$text").one
              error    <- client.query[UInt8](sql"SELECT missing_column").one.attempt
              early    <- client.query[UInt64](sql"SELECT number FROM numbers(100000)").first
              _        <- client.pingOrRaise()
            yield
              receipt.submittedRows shouldBe 2
              found shouldBe rows
              filtered shouldBe UInt64(1)
              error.left.toOption.get shouldBe a[ServerError]
              early shouldBe Some(UInt64(0))
          }
          .guarantee(client.execute(sql"DROP TABLE $table").void)
      }

    def details(backend: Backend): IO[org.scalatest.Assertion] =
      val table = Table[Details]("details_" + UUID.randomUUID().toString.replace("-", ""))
      val row   = Details(42 -> "test", Vector(1 -> "a", 2 -> "b"), java.time.Duration.ofSeconds(-1), java.time.Duration.ofMillis(-1250), Json("""{"a":1}"""))
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        client
          .execute(sql"""CREATE TABLE $table (pair Tuple(x Int32, y String), items Nested(x Int32, y String), elapsed Time, precise Time64(3), doc JSON)
                          ENGINE = Memory SETTINGS flatten_nested = 0""")
          .flatMap { _ =>
            (for
              _      <- client.insertInto(table).values(Vector(row))
              result <- client.query[Details](sql"SELECT * FROM $table").one
              first  <- client.query[UInt64](sql"SELECT number FROM numbers(10)").first
              _      <- client.pingOrRaise()
            yield
              first shouldBe Some(UInt64(0))
              result shouldBe row
            ).guarantee(client.execute(sql"DROP TABLE $table").void)
          }
      }

    def batches(backend: Backend): IO[org.scalatest.Assertion] =
      val table    = Table[Entry]("ingest_" + UUID.randomUUID().toString.replace("-", ""))
      val rows     = Vector.tabulate(5)(i => Entry(UInt64(i.toLong), Some("x" * 120), Vector(i)))
      val events   = new java.util.concurrent.ConcurrentLinkedQueue[Observation]()
      val observed = backend.observed { event =>
        events.add(event)
        if event.operation == Operation.Ping then throw IllegalStateException("observer failed")
      }
      ClickHouseClientResource.fromBackend[IO](observed).use { client =>
        val source = fs2.Stream.emits(rows).covary[IO]
        val insert = client.insertInto(table).withOptions(InsertOptions(QueryOptions(queryId = Some(UUID.randomUUID())), Some("stream-token")))
        val failed = source.take(3) ++ fs2.Stream.raiseError[IO](IllegalStateException("upstream"))
        for
          empty  <- insert.stream(fs2.Stream.empty)
          _      <- IO(require(empty.submittedRows == 0 && events.isEmpty))
          _      <- client.execute(sql"CREATE TABLE $table (id UInt64, text Nullable(String), numbers Array(Int32)) ENGINE=Memory")
          result <- (for
                      success <- insert.stream(source, BatchSize(5, 330))
                      _       <- IO(require(success.submittedRows == 5 && success.submittedBatches == 5))
                      partial <- client.insertInto(table).stream(failed, BatchSize(2)).attempt
                      error    = partial.left.toOption.get.asInstanceOf[IngestFailure]
                      _       <- IO(require(error.acknowledged.submittedRows == 2 && error.underlying.getMessage == "upstream"))
                      large   <- insert.stream(source.take(1), BatchSize(2, 32)).attempt
                      _       <- IO(require(large.left.toOption.get.asInstanceOf[IngestFailure].outcome == WriteOutcome.NotSent))
                      started <- cats.effect.Deferred[IO, Unit]
                      paused   = source.take(1) ++ fs2.Stream.eval(started.complete(())).drain ++ fs2.Stream.never[IO]
                      fiber   <- insert.stream(paused, BatchSize(2)).start
                      _       <- started.get.timeout(5.seconds) *> fiber.cancel.timeout(2.seconds)
                      saved   <- client.query[Entry](sql"SELECT * FROM $table ORDER BY id").all
                      _       <- client.pingOrRaise()
                    yield
                      import scala.jdk.CollectionConverters.*
                      val inserts = events.iterator().asScala.filter(e => e.operation == Operation.Insert && e.completion == Completion.Success).toList
                      inserts.flatMap(_.queryId).distinct.size shouldBe 6
                      inserts.map(_.rows).sum shouldBe 7
                      saved shouldBe (rows ++ rows.take(2)).sortBy(_.id.toBigInt).toList
                    ).guarantee(client.execute(sql"DROP TABLE $table").void)
        yield result
      }

    def regressions(backend: Backend): IO[org.scalatest.Assertion] =
      val suffix             = UUID.randomUUID().toString.replace("-", "")
      val binary             = Table[BinaryValue]("binary_" + suffix)
      val enums              = Table[EnumValue]("enums_" + suffix)
      val view               = Table[EnumValue]("waited_" + suffix)
      val labels             = (1 to 300).map(i => s"'long_enum_label_$i' = $i").mkString(", ")
      val enumType           = Sql.unsafeRaw(s"Enum16($labels)")
      val row                = EnumValue("long_enum_label_300")
      val quiet              = QueryOptions(timeout = Some(5.seconds), idleTimeout = Some(200.millis))
      val bad                = BinaryValue(Bytes(Array[Byte](-1, -2)))
      final case class Label(value: String)
      given Parameter[Label] = Parameter.custom(DataType.parse("Enum8('a' = 1, 'b' = 2)"))(_.value)
      val values             = Vector(Label("a"), Label("b"))
      val pair               = (Label("b"), 7)
      ClickHouseClientResource.fromBackend[IO](backend).use { client =>
        for
          error    <- client.query[Int](sql"SELECT toInt32(concat(unhex('ff'), 'abc'))").one.attempt
          _        <- IO(require(error.left.toOption.get.asInstanceOf[ServerError].code == 6))
          cte      <- client.query[UInt8](sql"WITH totals AS (SELECT 1 AS x) SELECT x FROM totals").one
          array    <- client.query[Vector[String]](sql"SELECT $values").one
          tuple    <- client.query[(String, Int)](sql"SELECT $pair").one
          _        <- client.execute(sql"SELECT sleep(0.45)", quiet)
          _        <- client.execute(sql"CREATE TABLE $binary (value String, CONSTRAINT ascii CHECK isValidUTF8(value)) ENGINE=Memory")
          rejected <- client.insertInto(binary).values(Vector(bad)).attempt.guarantee(client.execute(sql"DROP TABLE $binary").void)
          _        <- client.execute(sql"CREATE TABLE $enums (value $enumType) ENGINE=MergeTree ORDER BY tuple()")
          result   <- (for
                        _      <- client.execute(sql"CREATE MATERIALIZED VIEW $view ENGINE=Memory AS SELECT value, sleepEachRow(0.5) AS waited FROM $enums")
                        count  <- (client.insertInto(enums).withOptions(InsertOptions(quiet)).values(Vector(row)) *>
                                    client.query[UInt64](sql"SELECT count() FROM $view").one).guarantee(client.execute(sql"DROP TABLE $view").void)
                        _      <- IO(require(count == UInt64(1)))
                        _      <- client.execute(sql"CHECK TABLE $enums")
                        result <- client.query[EnumValue](sql"SELECT value FROM $enums").one
                      yield result).guarantee(client.execute(sql"DROP TABLE $enums").void)
        yield
          val failure = rejected.left.toOption.get.asInstanceOf[InsertFailure]
          failure.outcome shouldBe WriteOutcome.ServerFailed
          failure.underlying.asInstanceOf[ServerError].code shouldBe 469
          cte shouldBe UInt8(1)
          array shouldBe Vector("a", "b")
          tuple shouldBe ("b" -> 7)
          result shouldBe row
      }
    end regressions

    def cancellation(backend: Backend, http: Boolean): IO[org.scalatest.Assertion] =
      val settings = if http then Map("readonly" -> "2", "cancel_http_readonly_queries_on_client_close" -> "1") else Map.empty[String, String]
      resource.use { monitor =>
        ClickHouseClientResource.fromBackend[IO](backend).use { client =>
          def probe(timeout: Boolean): IO[Unit] =
            val id                                     = UUID.randomUUID()
            val key                                    = id.toString
            val options                                = QueryOptions(
              queryId = Some(id),
              timeout = Some(if timeout then 1200.millis else 12.seconds),
              maxThreads = Some(1),
              maxBlockSize = Some(1),
              settings = settings
            )
            val read                                   = client.query[UInt64](sql"SELECT sum(sleepEachRow(0.08)) FROM numbers(125)").withOptions(options).one
            def awaitState(running: Boolean): IO[Unit] =
              monitor.query[UInt64](sql"SELECT count() FROM system.processes WHERE query_id = $key").one.flatMap { count =>
                if count == UInt64(if running then 1L else 0L) then IO.unit
                else IO.sleep(60.millis) *> IO.defer(awaitState(running))
              }
            read.attempt.start.bracket { fiber =>
              for
                _ <- awaitState(true).timeout(2.seconds)
                _ <-
                  if timeout
                  then
                    fiber.joinWithNever.timeout(3.seconds).flatMap { result =>
                      IO(require(result.left.toOption.exists(_.isInstanceOf[java.util.concurrent.TimeoutException]), s"Expected timeout, got $result"))
                    }
                  else fiber.cancel.timeout(2.seconds)
                _ <- awaitState(false).timeout(4.seconds)
              yield ()
            }(_.cancel)
          client.pingOrRaise() *> probe(false) *> probe(true) *> client.pingOrRaise().as(succeed)
        }
      }
    end cancellation

    def features(backend: Backend): IO[org.scalatest.Assertion] =
      val events   = new java.util.concurrent.ConcurrentLinkedQueue[Observation]()
      val observed = backend.observed(event => { events.add(event); () })
      val table    = Table[Action]("events_" + UUID.randomUUID().toString.replace("-", ""))
      val action   = Action(Status.Open, Instant.ofEpochMilli(1234567))
      val trace    = TraceContext("abcdef01234567890123456789abcdef", "123456789abcdef0")
      ClickHouseClientResource.fromBackend[IO](observed).use { client =>
        val settings = QueryOptions(maxThreads = Some(3), unsafeSettings = Map("join_algorithm" -> "hash"), trace = Some(trace))
        val count    = {
          given ValueCodec[Long] = ValueCodec.uint64AsLong
          client.query[Long](sql"SELECT count() FROM $table").one
        }
        val duration = java.time.Duration.ofMillis(1500)
        val json     = Json("""{"ok":true}""")
        for
          threads   <- client.query[UInt64](sql"SELECT toUInt64(getSetting('max_threads'))").one
          other     <- client.query[UInt64](sql"SELECT toUInt64(getSetting('max_threads'))").withOptions(settings).one
          _         <- client.execute(sql"CREATE TABLE $table (status Enum8('Open'=1,'Closed'=2), at DateTime64(3)) ENGINE=MergeTree ORDER BY at")
          writer     = client.insertInto(table)
          bad       <- writer.values(Vector(action, action.copy(at = Instant.ofEpochSecond(1, 1234)))).attempt
          _         <- writer.values(Vector(action))
          _         <- writer.values(Vector(action))
          buffer    <- writer.buffered(BufferConfig(batch = BatchSize(2)))
          _         <- buffer.offer(action)
          _         <- buffer.offer(action)
          _         <- buffer.offer(action)
          stats     <- buffer.close
          total     <- count
          _         <- client.execute(sql"INSERT INTO $table SELECT 'Open', toDateTime64(1,3) FROM numbers(3)")
          found     <- client.query[Action](sql"SELECT * FROM $table ORDER BY at DESC LIMIT 1").one
          elapsed   <- client.query[java.time.Duration](sql"SELECT $duration").withOptions(QueryOptions(settings = Map("enable_time_time64_type" -> "1"))).one
          ok        <- client.query[UInt8](sql"SELECT toUInt8(($json).ok)").one
          composite <- client.query[Int](sql"SELECT toInt32(length(${Vector(json)}) + (${(json, 1)}).2)").one
          _         <- client.execute(sql"DROP TABLE $table")
          error     <- client.query[Action](sql"SELECT * FROM $table").one.attempt
        yield
          threads shouldBe UInt64(2)
          other shouldBe UInt64(3)
          val detail = bad.left.toOption.get.getCause.getMessage
          detail should include("Column at, row 2")
          detail should include("truncateInstant(3)")
          stats.acknowledged shouldBe 3
          total shouldBe 5L
          found shouldBe action
          elapsed shouldBe duration
          ok shouldBe UInt8(1)
          composite shouldBe 2
          error.left.toOption.get.getMessage should include("UNKNOWN_TABLE")
          events.peek().stats.capacity should be > 0
          events.peek().stats.inUse should be > 0
          events.stream().anyMatch(_.errorCode.contains(60)) shouldBe true
          events.stream().anyMatch(_.stats.readRows > 0) shouldBe true
          events.stream().anyMatch(_.stats.writtenRows > 0) shouldBe true
      }

    s"Features $line" should {
      val defaults = QueryOptions(maxThreads = Some(2))
      "fail over before dispatch" in {
        val failed  = Native(endpoints(line).copy(port = 1))
        val backend = Backend.cluster(failed, Native(endpoints(line)))
        ClickHouseClientResource.fromBackend[IO](backend).use { client =>
          client.query[Int](sql"SELECT toInt32(42)").one.map(_ shouldBe 42)
        }
      }
      "serve a burst longer than the probe timeout on two single-connection nodes" in {
        val node    = endpoints(line).copy(poolSize = 1)
        val backend = Backend.cluster(Native(node), Native(node))
        ClickHouseClientResource.fromBackend[IO](backend).use { client =>
          IO.parSequenceN(10)(List.fill(10)(client.query[UInt8](sql"SELECT sleep(2)").one)).map(_ shouldBe List.fill(10)(UInt8(0)))
        }
      }
      "join server spans to the caller's trace over Native and HTTP" in {
        val traceId = UUID.randomUUID().toString.replace("-", "")
        val trace   = TraceContext(traceId, "0123456789abcdef")
        val ids     = List(UUID.randomUUID(), UUID.randomUUID())
        val keys    = ids.map(_.toString).toVector

        def traced(backend: Backend, id: UUID): IO[Int] = ClickHouseClientResource.fromBackend[IO](backend).use { client =>
          client.query[Int](sql"SELECT toInt32(1)").withOptions(QueryOptions(queryId = Some(id), trace = Some(trace))).one
        }

        for
          _     <- traced(Native(endpoints(line)), ids.head)
          _     <- traced(Http(httpEndpoints(line), Apache.owned()), ids(1))
          found <- resource.use { client =>
                     client.execute(sql"SYSTEM FLUSH LOGS") *>
                       client
                         .query[Spans](
                           sql"""SELECT replaceAll(toString(trace_id), '-', '') AS trace, uniqExact(attribute['clickhouse.query_id']) AS queries
                            FROM system.opentelemetry_span_log WHERE has($keys, attribute['clickhouse.query_id']) GROUP BY trace_id"""
                         )
                         .all
                   }
        yield found shouldBe List(Spans(traceId, UInt64(2)))
      }
      "keep writing after compatible ALTERs, from a cache, a sample and a buffer" in {
        def altered(backend: Backend): IO[org.scalatest.Assertion] = ClickHouseClientResource.fromBackend[IO](backend).use { client =>
          val table = Table[EnumValue]("labels_" + UUID.randomUUID().toString.replace("-", ""))
          val write = client.insertInto(table)
          val count = {
            given ValueCodec[Long] = ValueCodec.uint64AsLong
            client.query[Long](sql"SELECT count() FROM $table").one
          }

          def sent(buffer: BufferedInsert[IO, EnumValue]): IO[Unit] =
            buffer.stats.flatMap(stats => if stats.acknowledged > 0 then IO.unit else IO.sleep(20.millis) *> sent(buffer))

          for
            _      <- client.execute(sql"CREATE TABLE $table (value Enum8('a' = 1)) ENGINE=MergeTree ORDER BY tuple()")
            _      <- write.values(Vector(EnumValue("a")))
            buffer <- write.buffered(BufferConfig(batch = BatchSize(1), flushInterval = 50.millis))
            _      <- buffer.offer(EnumValue("a"))
            _      <- sent(buffer).timeout(10.seconds)
            _      <- client.execute(sql"ALTER TABLE $table MODIFY COLUMN value Enum8('a' = 1, 'b' = 2)")
            _      <- write.values(Vector(EnumValue("a")))
            _      <- client.execute(sql"ALTER TABLE $table MODIFY COLUMN value Enum8('a' = 1, 'b' = 2, 'c' = 3)")
            _      <- write.values(Vector(EnumValue("c")))
            _      <- buffer.offer(EnumValue("c"))
            stats  <- buffer.close
            total  <- count
            _      <- client.execute(sql"DROP TABLE $table")
          yield
            stats.acknowledged shouldBe 2
            stats.failed shouldBe 0
            total shouldBe 5L
        }

        val cached = endpoints(line).copy(poolSize = 2, schemaCache = Some(clickhouse4s.backend.native.SchemaCache()))
        altered(Native(cached)) *> altered(Http(httpEndpoints(line), Apache.owned()))
      }
      "round-trip aggregation states via Native and HTTP" in {
        def states(backend: Backend) = ClickHouseClientResource.fromBackend[IO](backend).use { client =>
          val table = Table[States]("states_" + UUID.randomUUID().toString.replace("-", ""))
          for
            _    <- client.execute(sql"""CREATE TABLE $table (c AggregateFunction(count), s AggregateFunction(sum, UInt64), a AggregateFunction(avg, UInt64),
              m AggregateFunction(min, UInt64), u AggregateFunction(uniqExact, UInt64)) ENGINE=Memory""")
            rows <- client
                      .query[States](sql"""SELECT countState() c, sumState(number) s, avgState(number) a, minState(number) m, uniqExactState(number) u
              FROM numbers(300) GROUP BY number % 2""")
                      .all
            _    <- client.insertInto(table).values(rows.toVector)
            ok   <- client
                      .query[Int](sql"""SELECT toInt32(countMerge(c)=300 AND sumMerge(s)=44850 AND avgMerge(a)=149.5 AND minMerge(m)=0 AND uniqExactMerge(u)=300)
              FROM $table""")
                      .one
            _    <- client.execute(sql"DROP TABLE $table")
          yield ok shouldBe 1
        }
        states(Native(endpoints(line))) *> states(Http(httpEndpoints(line), Apache.owned()))
      }
      "read totals separately" in resource.use { client =>
        client.query[Grouped](sql"SELECT toInt32(number % 2) AS k, count() AS n FROM numbers(6) GROUP BY k WITH TOTALS").withTotals().map { result =>
          result.rows.size shouldBe 2
          result.totals shouldBe Some(Grouped(0, UInt64(6)))
        }
      }
      "use Native options, encoders and buffered inserts" in {
        features(
          Native(
            endpoints(line)
              .copy(defaults = defaults, compression = clickhouse4s.backend.native.Compression.Zstd, schemaCache = Some(clickhouse4s.backend.native.SchemaCache()))
          )
        )
      }
      "handle compressed responses and inserts with borrowed clients" in {
        Dispatcher.parallel[IO].use { dispatcher =>
          EmberClientBuilder.default[IO].build.use { owner =>
            features(Http(httpEndpoints(line).copy(defaults = defaults, compression = HttpCompression.Gzip), Http4s.borrowed(owner, dispatcher)))
          } *> HttpClientFs2Backend.resource[IO]().use { owner =>
            val settings = httpEndpoints(line).copy(defaults = defaults, compression = HttpCompression.Zstd)
            features(Http(settings, Sttp.borrowed(owner, Fs2Streams[IO])(new Fs2Body(dispatcher))))
          }
        }
      }
      "use HTTP options, encoders and buffered inserts" in {
        features(Http(httpEndpoints(line).copy(defaults = defaults, compression = HttpCompression.Zstd), Apache.owned())) *>
          features(Http(httpEndpoints(line).copy(defaults = defaults, compression = HttpCompression.Gzip), Apache.owned()))
      }
    }

    s"Patch $line" should {
      "handle binary errors, wide enums, quiet commands and composite parameters over Native" in {
        regressions(Native(endpoints(line)))
      }
      "handle binary errors, wide enums, quiet commands and composite parameters over HTTP" in {
        regressions(Http(httpEndpoints(line), Apache.owned()))
      }
      "consume the status from a synchronous KILL of a running test query" in {
        def kill(backend: Backend) =
          val id  = UUID.randomUUID()
          val key = id.toString
          resource.use { target =>
            ClickHouseClientResource.fromBackend[IO](backend).use { client =>
              val options           = QueryOptions(queryId = Some(id), maxThreads = Some(1), maxBlockSize = Some(1))
              val read              = target.query[UInt64](sql"SELECT sum(sleepEachRow(0.08)) FROM numbers(125)").withOptions(options).one
              def started: IO[Unit] =
                client.query[UInt64](sql"SELECT count() FROM system.processes WHERE query_id = $key").one.flatMap { count =>
                  if count == UInt64(1) then IO.unit else IO.sleep(60.millis) *> IO.defer(started)
                }
              read.attempt.start.bracket { fiber =>
                for
                  _      <- started.timeout(3.seconds)
                  _      <- client.execute(sql"KILL QUERY WHERE query_id = $key SYNC")
                  result <- fiber.joinWithNever.timeout(3.seconds)
                yield result.left.toOption.get.asInstanceOf[ServerError].code shouldBe 394
              }(_.cancel)
            }
          }
        kill(Native(endpoints(line))) *> kill(Http(httpEndpoints(line), Apache.owned()))
      }
      "drain distributed DDL status rows on both transports" in {
        configMap.get("testCluster") match
          case None       => cancel("Supply testCluster to run distributed DDL")
          case Some(name) =>
            val cluster               = Sql.unsafeRaw(Identifier.of(name.toString).quoted)
            def ddl(backend: Backend) =
              val table = Table[BinaryValue]("ddl_" + UUID.randomUUID().toString.replace("-", ""))
              ClickHouseClientResource.fromBackend[IO](backend).use { client =>
                client
                  .execute(sql"CREATE TABLE $table ON CLUSTER $cluster (value String) ENGINE=Memory")
                  .flatMap(_ => client.query[UInt64](sql"SELECT count() FROM $table").one)
                  .guarantee(client.execute(sql"DROP TABLE IF EXISTS $table ON CLUSTER $cluster").void)
                  .map(_ shouldBe UInt64(0))
              }
            ddl(Native(endpoints(line))) *> ddl(Http(httpEndpoints(line), Apache.owned()))
      }
      "remove cancelled and timed out Native reads from system.processes" in {
        cancellation(Native(endpoints(line)), false)
      }
      "remove cancelled and timed out Apache reads from system.processes" in {
        cancellation(Http(httpEndpoints(line), Apache.owned()), true)
      }
      "remove cancelled and timed out http4s reads from system.processes" in {
        Dispatcher.parallel[IO].use { dispatcher =>
          EmberClientBuilder.default[IO].build.use { owner =>
            cancellation(Http(httpEndpoints(line), Http4s.borrowed(owner, dispatcher)), true)
          }
        }
      }
      "remove cancelled and timed out sttp reads from system.processes" in {
        Dispatcher.parallel[IO].use { dispatcher =>
          HttpClientFs2Backend.resource[IO]().use { owner =>
            cancellation(Http(httpEndpoints(line), Sttp.borrowed(owner, Fs2Streams[IO])(new Fs2Body(dispatcher))), true)
          }
        }
      }
    }

    s"Release $line" should {
      "batch streams and preserve acknowledged prefixes" in {
        batches(Native(endpoints(line))) *> batches(Http(httpEndpoints(line), Apache.owned()))
      }
      "propagate a late sttp error once" in {
        Dispatcher.parallel[IO].use { dispatcher =>
          HttpClientFs2Backend.resource[IO]().use { owner =>
            val backend = Http(httpEndpoints(line), Sttp.borrowed(owner, Fs2Streams[IO])(new Fs2Body(dispatcher)))
            lateFailure(backend)
          }
        }
      }
      "round trip new types with LZ4" in {
        details(Native(endpoints(line).copy(compression = Compression.Lz4)))
      }
      "round trip new types over HTTP" in {
        details(Http(httpEndpoints(line), Apache.owned()))
      }
      "verify HTTPS trust and hostname" in {
        configMap.get(s"httpsPort$line") match
          case None       => cancel("Set httpsPort and cert for this server")
          case Some(port) =>
            val file     = Path.of(configMap(s"cert$line").toString)
            val cert     = Using.resource(Files.newInputStream(file))(CertificateFactory.getInstance("X.509").generateCertificate)
            val store    = KeyStore.getInstance(KeyStore.getDefaultType)
            store.load(null, null)
            store.setCertificateEntry("server", cert)
            val managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
            managers.init(store)
            val context  = SSLContext.getInstance("TLS")
            context.init(null, managers.getTrustManagers, null)
            val settings = HttpSettings(URI.create(s"https://127.0.0.1:$port/"))
            ClickHouseClientResource.fromBackend[IO](Http(settings, Apache.owned())).use(_.pingOrRaise()).attempt.flatMap { result =>
              result.isLeft shouldBe true
              details(Http(settings, Apache.owned(Some(context))))
            }
      }
    }

    s"Access $line" should {
      "verify server access and configured readonly, TLS and legacy endpoints" in {
        val user                                                = configMap.get("readUser").map(_.toString)
        val tcp                                                 = endpoints(line)
        val http                                                = httpEndpoints(line)
        val native                                              = user.fold(tcp)(name => tcp.copy(user = name))
        val web                                                 = user.fold(http)(name => http.copy(user = name))
        def read(backend: Backend): IO[org.scalatest.Assertion] =
          ClickHouseClientResource.fromBackend[IO](backend).use { client =>
            client.query[UInt8](sql"SELECT 1").one.map(_ shouldBe UInt8(1))
          }

        val tls    = configMap.get(s"tlsPort$line").fold(IO.unit) { port =>
          val file = Path.of(configMap(s"cert$line").toString)
          val cert =
            Using.resource(Files.newInputStream(file))(stream => CertificateFactory.getInstance("X.509").generateCertificate(stream).asInstanceOf[X509Certificate])
          read(Native(native.copy(port = port.toString.toInt, tls = true, trustedCertificate = Some(cert)))).void
        }
        val legacy = configMap.get("legacyPort").fold(IO.unit) { port =>
          val old = HttpSettings(URI.create(s"http://127.0.0.1:$port/"), allowPlaintext = true)
          read(Http(old, Apache.owned())).attempt.map { result =>
            val error = result.left.toOption.get
            error shouldBe a[ProtocolError]
            error.getMessage should include("25.12")
            ()
          }
        }
        tls *> legacy *> read(Native(native)) *> read(Http(web, Apache.owned())) *> Dispatcher.parallel[IO].use { dispatcher =>
          EmberClientBuilder.default[IO].build.use { owner =>
            read(Http(web, Http4s.borrowed(owner, dispatcher)))
          } *> HttpClientFs2Backend.resource[IO]().use { owner =>
            read(Http(web, Sttp.borrowed(owner, Fs2Streams[IO])(new Fs2Body(dispatcher))))
          }
        }
      }
    }

    s"HTTP $line" should {
      "check the Apache HTTP adapter" in {
        val backend = Http(httpEndpoints(line), Apache.owned())
        allHttp(backend)
      }
      "check the http4s HTTP adapter" in {
        Dispatcher.parallel[IO].use { dispatcher =>
          EmberClientBuilder.default[IO].build.use { owner =>
            val backend = Http(httpEndpoints(line), Http4s.borrowed(owner, dispatcher))
            allHttp(backend)
          }
        }
      }
      "check the sttp HTTP adapter" in {
        Dispatcher.parallel[IO].use { dispatcher =>
          HttpClientFs2Backend.resource[IO]().use { owner =>
            val backend = Http(httpEndpoints(line), Sttp.borrowed(owner, Fs2Streams[IO])(new Fs2Body(dispatcher)))
            allHttp(backend)
          }
        }
      }
    }

    s"Native $line" should {
      "check binary strings, large bindings and slow aggregations" in {
        boundaries(Native(endpoints(line))) *> lateFailure(Native(endpoints(line)))
      }
      "ping and bind scalar values on a reused connection" in {
        val text = "O'Reilly\tПривет\\N\n"
        val max  = UInt64.from(UInt64.maxValue).toOption.get
        resource.use { client =>
          for
            _       <- client.pingOrRaise()
            version <- client.query[String](sql"SELECT version()").one
            echoed  <- client.query[String](sql"SELECT $text").one
            number  <- client.query[UInt64](sql"SELECT $max").one
            array   <- client.query[Vector[String]](sql"SELECT ${Vector(text, "")}").one
          yield
            version should startWith(line + ".")
            echoed shouldBe text
            number.toBigInt shouldBe UInt64.maxValue
            array shouldBe Vector(text, "")
        }
      }

      "preserve nullable values and narrow unsigned types" in {
        val none = Option.empty[String]
        val some = Option("\\N")
        resource.use { client =>
          for
            empty   <- client.query[Option[String]](sql"SELECT $none").one
            present <- client.query[Option[String]](sql"SELECT $some").one
            small   <- client.query[UInt8](sql"SELECT ${UInt8(255)}").one
            medium  <- client.query[UInt16](sql"SELECT ${UInt16(65535)}").one
            large   <- client.query[UInt32](sql"SELECT ${UInt32(4294967295L)}").one
          yield
            empty shouldBe None
            present shouldBe some
            small.toShort shouldBe 255
            medium.toInt shouldBe 65535
            large.toLong shouldBe 4294967295L
        }
      }

      "use the same reusable query from a scoped ZIO stream" in {
        val run = zio.ZIO.scoped {
          clickhouse4s.runtime.zio.ClickHouseClientResource.fromBackend(Native(endpoints(line))).flatMap { client =>
            val read = client.query[UInt64](sql"SELECT number FROM numbers(10)")
            read.stream.take(1).runCollect *> read.fold(0L)((acc, n) => acc + n.toLongExact.toOption.get)
          }
        }
        IO.fromFuture(IO(zio.Unsafe.unsafe { unsafe ?=> zio.Runtime.default.unsafe.runToFuture(run) })).map(_ shouldBe 45L)
      }

      "cancel a blocked read and reacquire the only lease" in {
        resource.use { client =>
          for
            read    <- client.query[UInt8](sql"SELECT sleep(2)").one.start
            _       <- IO.sleep(200.millis)
            _       <- read.cancel.timeout(1.second)
            _       <- client.pingOrRaise()
            outcome <- read.join
          yield outcome.isCanceled shouldBe true
        }
      }

      "refuse implicit type defaults unless the writer opts in" in {
        val table = Table[View]("omission_" + UUID.randomUUID().toString.replace("-", "")).withNaming(FieldNaming.snakeCase)
        val rows  = Vector(View(UUID.randomUUID(), LocalDate.EPOCH, "test"))
        resource.use { client =>
          client
            .execute(sql"CREATE TABLE $table (site_id UUID, day Date, path String, extra Nullable(String)) ENGINE=Memory")
            .flatMap { _ =>
              for
                skipped  <- client.insertInto(table).values(Vector.empty)
                failure  <- client.insertInto(table).values(rows).attempt
                before   <- client.query[UInt64](sql"SELECT count() FROM $table").one
                inserted <- client.insertInto(table.allowOmitted("extra")).values(rows)
              yield
                skipped shouldBe InsertResult(None, 0)
                failure.left.toOption.get.asInstanceOf[InsertFailure].outcome shouldBe WriteOutcome.NotSent
                before shouldBe UInt64(0)
                inserted.submittedRows shouldBe 1L
            }
            .guarantee(client.execute(sql"DROP TABLE $table").void)
        }
      }

      "allocate a fresh query ID per execution and resolve typed identifiers" in {
        resource.use { client =>
          val query  = client.query[String](sql"SELECT initialQueryID()").one
          val table  = Table[View]("default", "unused").withNaming(FieldNaming.snakeCase)
          val column = table.column(_.siteId)
          val id     = UUID.randomUUID()
          val filter = column.equalTo(id)
          for
            first  <- query
            second <- query
            found  <- client.query[UUID](sql"SELECT $column FROM (SELECT $id AS site_id) WHERE $filter").one
          yield
            first should not be empty
            second should not be first
            found shouldBe id
        }
      }

      "bind UTC, exact decimals, old dates and nullable array elements" in {
        parameters(Native(endpoints(line)))
      }

      "send typed query settings and refuse to silently discard totals" in {
        val id      = UUID.randomUUID()
        val options = QueryOptions(queryId = Some(id), maxThreads = Some(1), maxExecutionTime = Some(10.seconds), maxBlockSize = Some(128))
        resource.use { client =>
          for
            actualId <- client.query[String](sql"SELECT initialQueryID()").withOptions(options).one
            size     <- client.query[UInt64](sql"SELECT toUInt64(getSetting('max_block_size'))").withOptions(options).one
            totals   <- client.query[UInt64](sql"SELECT number FROM numbers(3) GROUP BY number WITH TOTALS").all.attempt
            _        <- client.pingOrRaise()
          yield
            actualId shouldBe id.toString
            size shouldBe UInt64(128)
            totals.left.toOption.get shouldBe a[ProtocolError]
        }
      }

      "deduplicate an explicitly resubmitted batch with a shared token and distinct query IDs" in {
        tokens(Native(endpoints(line)))
      }

      "round trip addresses, fixed bytes, wide integers, duplicate keys, tuples and numeric dictionaries" in {
        extended(Native(endpoints(line)))
      }

      "write and stream the same batch in every runtime" in {
        checkRuntimes(Native(endpoints(line)))
      }

      "validate empty headers and distinguish zero, one and many" in {
        resource.use { client =>
          val empty = sql"SELECT number FROM numbers(0)"
          val plan  = client.query[UInt64](sql"SELECT number FROM numbers(3)")
          for
            wrong   <- client.query[Long](empty).all.attempt
            noRows  <- client.query[UInt64](empty).one.attempt
            more    <- plan.option.attempt
            prefix  <- plan.first
            limited <- plan.collectAtMost(2).attempt
            all     <- plan.all
          yield
            wrong.left.toOption.get shouldBe a[CodecError]
            noRows.left.toOption.get shouldBe a[CardinalityError]
            more.left.toOption.get shouldBe a[CardinalityError]
            limited.left.toOption.get shouldBe a[CardinalityError]
            prefix shouldBe Some(UInt64(0))
            all shouldBe List(UInt64(0), UInt64(1), UInt64(2))
        }
      }

      "release the only lease on early stop and server failure" in {
        resource.use { client =>
          for
            first <- client.query[UInt64](sql"SELECT number FROM numbers(100000) SETTINGS max_block_size=64").stream.take(1).compile.toList
            error <- client.query[String](sql"SELECT no_such_column").one.attempt
            _     <- client.pingOrRaise()
          yield
            first shouldBe List(UInt64(0))
            error.left.toOption.get shouldBe a[ServerError]
        }
      }

      "insert a named subset, read the report and reuse the connection" in {
        val table = Table[View]("default", "views_" + UUID.randomUUID().toString.replace("-", "")).withNaming(FieldNaming.snakeCase)
        val site  = UUID.randomUUID()
        val day   = LocalDate.of(2026, 2, 4)
        val rows  = Vector(View(site, day, "/"), View(site, day, "/about"))
        resource.use { client =>
          client
            .execute(sql"CREATE TABLE $table (site_id UUID, day Date, path LowCardinality(String), ingested_at DateTime DEFAULT now()) ENGINE=Memory")
            .flatMap { _ =>
              for
                receipt <- client.insertInto(table).values(rows)
                report  <- client.query[Daily](sql"SELECT count() AS hits, day FROM $table WHERE site_id=$site AND day=$day GROUP BY day").one
                paths   <- client.query[String](sql"SELECT path FROM $table ORDER BY path").all
                _       <- client.pingOrRaise()
              yield
                receipt.submittedRows shouldBe 2L
                report shouldBe Daily(day, UInt64(2))
                paths shouldBe List("/", "/about")
            }
            .guarantee(client.execute(sql"DROP TABLE $table").void)
        }
      }

      "round trip UTC seconds, negative fractional timestamps and exact decimals" in {
        timestamps(Native(endpoints(line)))
      }

      "round trip nullable fields, unsigned values and variable arrays" in {
        nullableRows(Native(endpoints(line)))
      }
    }
  }
