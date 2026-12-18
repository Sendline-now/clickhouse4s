package clickhouse4s.benchmarks

import java.net.URI
import java.util.concurrent.{CompletableFuture, TimeUnit}

import scala.concurrent.duration.FiniteDuration

import cats.effect.IO

import clickhouse4s.sql.*
import clickhouse4s.backend.http.apache.Apache
import clickhouse4s.backend.http.{Http, HttpSettings}
import clickhouse4s.{Backend, ClickHouseClient, Table}
import clickhouse4s.backend.native.{Native, NativeSettings}
import clickhouse4s.runtime.cats.{CatsStream, ClickHouseClientResource}

import cats.effect.unsafe.implicits.given
import clickhouse4s.runtime.cats.CatsInstances.given

object Live:
  val Host       = "127.0.0.1"
  val NativePort = 9000
  val HttpPort   = 8123
  val Rows       = 1000000
  val Page       = 10000
  val Singles    = 1000

  val select: Sql   = sql"SELECT id, at, site, path, referrer, visitor, device, duration, revenue, bounced, location, tags FROM bench.events"
  val totals: Sql   = sql"SELECT site, count() AS views, sum(revenue) AS revenue, avg(duration) AS duration FROM bench.events GROUP BY site ORDER BY site"
  val Select        = select.render.text
  val Totals        = totals.render.text
  val InsertColumns = Event.Columns.map(_._1).mkString(", ")

  val events   = Table[Event]("bench", "events")
  val inserted = Table[Event]("bench", "inserted")

  val batch   = Vector.tabulate(Page)(n => Event.numbered(Rows.toLong + n))
  val singles = Vector.tabulate(Singles)(n => Event.numbered(Rows.toLong + Page + n))

  lazy val durations: Long                = Iterator.range(0, Rows).map(n => Event.numbered(n.toLong).duration.toLong).sum
  lazy val siteTotals: Vector[SiteTotals] = SiteTotals.of(Iterator.range(0, Rows).map(n => Event.numbered(n.toLong)))

  def native: Backend = Native(NativeSettings(Host, port = NativePort, tls = false))
  def http: Backend   = Http(HttpSettings(URI.create(s"http://$Host:$HttpPort/"), allowPlaintext = true), Apache.owned())

  def nativeProbingAfter(idle: FiniteDuration): Backend = Native(NativeSettings(Host, port = NativePort, tls = false, probeAfter = idle))

  def ddl(table: String, settings: String): String =
    Event.Columns
      .map((name, kind) => s"$name $kind")
      .mkString(s"CREATE TABLE IF NOT EXISTS bench.$table (", ", ", s") ENGINE = MergeTree ORDER BY id$settings")

end Live

final class Held[C](open: (C => Unit, CompletableFuture[Unit]) => Unit):
  private val opened  = CompletableFuture[C]()
  private val closing = CompletableFuture[Unit]()
  private val thread  = Thread(() =>
    try open(client => opened.complete(client): Unit, closing)
    catch case error: Throwable => opened.completeExceptionally(error): Unit
  )
  thread.setDaemon(true)
  thread.start()

  val value: C = opened.get(2, TimeUnit.MINUTES)

  def close(): Unit =
    closing.complete(()): Unit
    thread.join(TimeUnit.MINUTES.toMillis(1))

final class Admin:
  private val held   = Held[ClickHouseClient[IO, CatsStream[IO]]] { (give, closing) =>
    ClickHouseClientResource
      .fromBackend[IO](Live.native)
      .use(client =>
        IO.blocking {
          give(client)
          closing.get()
        }
      )
      .unsafeRunSync()
  }
  private val client = held.value

  def prepare(): Unit =
    execute(sql"CREATE DATABASE IF NOT EXISTS bench")
    execute(Sql.unsafeRaw(Live.ddl("events", "")))
    execute(Sql.unsafeRaw(Live.ddl("inserted", " SETTINGS parts_to_delay_insert = 1000000, parts_to_throw_insert = 1000000")))
    if client.query[Long](sql"SELECT toInt64(count()) FROM bench.events").one.unsafeRunSync() != Live.Rows
    then
      execute(sql"TRUNCATE TABLE bench.events")
      val rows = fs2.Stream.range(0L, Live.Rows.toLong).map(Event.numbered).covary[IO]
      client.insertInto(Live.events).stream(rows).unsafeRunSync(): Unit
      execute(sql"OPTIMIZE TABLE bench.events FINAL")

  def clearInserted(): Unit = execute(sql"TRUNCATE TABLE bench.inserted")

  def inserted(): Vector[Event] =
    val read = sql"SELECT id, at, site, path, referrer, visitor, device, duration, revenue, bounced, location, tags FROM bench.inserted ORDER BY id"
    client.query[Event](read).all.unsafeRunSync().toVector

  def close(): Unit = held.close()

  private def execute(statement: Sql): Unit = client.execute(statement).unsafeRunSync(): Unit

end Admin
