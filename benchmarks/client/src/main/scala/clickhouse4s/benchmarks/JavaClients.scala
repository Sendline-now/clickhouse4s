package clickhouse4s.benchmarks

import java.util.UUID
import java.time.Instant
import java.sql.{Connection, PreparedStatement, ResultSet}

import scala.util.Using

import com.clickhouse.client.api.Client
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader

import clickhouse4s.benchmarks.clients.ClientV2Event

import scala.jdk.CollectionConverters.given

object JavaValues:
  def location(value: Any): Location =
    val parts: Seq[Any] = value match
      case values: Array[?]                 => values.toSeq
      case values: java.util.List[?]        => values.asScala.toSeq
      case struct: java.sql.Struct          => struct.getAttributes.toSeq
      case tuple: com.clickhouse.data.Tuple => tuple.getValues.toSeq
      case other                            => throw IllegalStateException(s"Unexpected tuple $other")
    Location(parts(0).toString, parts(1).toString, number(parts(2)), number(parts(3)))

  def strings(value: Any): List[String] =
    value match
      case values: Array[?]          => values.iterator.map(_.toString).toList
      case values: java.util.List[?] => values.asScala.iterator.map(_.toString).toList
      case array: java.sql.Array     => strings(array.getArray)
      case other                     => throw IllegalStateException(s"Unexpected array $other")

  private def number(value: Any): Double =
    value match
      case n: java.lang.Number => n.doubleValue
      case other               => throw IllegalStateException(s"Unexpected number $other")

  def only[A](found: Seq[A]): A =
    if found.length == 1 then found.head else throw IllegalStateException(s"Expected one row, received ${found.length}")

final class ClientV2Ops extends ClientOps:
  import JavaValues.*

  private val client = new Client.Builder()
    .addEndpoint(s"http://${Live.Host}:${Live.HttpPort}")
    .setUsername("default")
    .setPassword("")
    .setDefaultDatabase("bench")
    .compressServerResponse(false)
    .build()
  client.register(classOf[ClientV2Event], client.getTableSchema("inserted", "bench"))

  def readOne(id: Long): Event =
    only(fold(s"${Live.Select} WHERE id = {id:Int64}", Map("id" -> Long.box(id)))(Vector.empty[Event])(_ :+ _))

  def readRange(from: Long, until: Long): Seq[Event] =
    val params = Map("from" -> Long.box(from), "until" -> Long.box(until))
    fold(s"${Live.Select} WHERE id >= {from:Int64} AND id < {until:Int64}", params)(Vector.newBuilder[Event])(_ += _).result()

  def streamDurations(): Long = fold(Live.Select, Map.empty)(0L)(_ + _.duration)

  def siteTotals(): Seq[SiteTotals] =
    Using.resource(client.query(Live.Totals).get()) { response =>
      val reader = client.newBinaryFormatReader(response)
      val found  = Vector.newBuilder[SiteTotals]
      while reader.hasNext do
        reader.next(): Unit
        found += SiteTotals(reader.getString("site"), reader.getLong("views"), BigDecimal(reader.getBigDecimal("revenue")), reader.getDouble("duration"))
      found.result()
    }

  def inserting(events: Vector[Event]): () => Any =
    val rows = events.map(ClientV2Ops.from).asJava
    () => Using.resource(client.insert("inserted", rows).get())(_.getWrittenRows)

  def close(): Unit = client.close()

  private def fold[B](sql: String, params: Map[String, AnyRef])(zero: B)(step: (B, Event) => B): B =
    Using.resource(client.query(sql, params.asJava).get()) { response =>
      val reader = client.newBinaryFormatReader(response)
      var state  = zero
      while reader.hasNext do
        reader.next(): Unit
        state = step(state, event(reader))
      state
    }

  private def event(reader: ClickHouseBinaryFormatReader): Event =
    Event(
      id = reader.getLong("id"),
      at = reader.getInstant("at"),
      site = reader.getString("site"),
      path = reader.getString("path"),
      referrer = reader.getString("referrer"),
      visitor = reader.getUUID("visitor"),
      device = reader.getString("device"),
      duration = reader.getInteger("duration"),
      revenue = BigDecimal(reader.getBigDecimal("revenue")),
      bounced = reader.getBoolean("bounced"),
      location = location(reader.getTuple("location")),
      tags = strings(reader.getList[AnyRef]("tags")),
    )

end ClientV2Ops

object ClientV2Ops:
  def from(event: Event): ClientV2Event =
    ClientV2Event(
      event.id,
      event.at,
      event.site,
      event.path,
      event.referrer,
      event.visitor,
      event.device,
      event.duration,
      event.revenue.bigDecimal,
      event.bounced,
      List[AnyRef](event.location.country, event.location.city, Double.box(event.location.latitude), Double.box(event.location.longitude)).asJava,
      event.tags.asJava,
    )

final class JdbcOps extends ClientOps:
  import JavaValues.*

  private val pool =
    val config = HikariConfig()
    config.setJdbcUrl(s"jdbc:clickhouse://${Live.Host}:${Live.HttpPort}/bench")
    config.setUsername("default")
    config.setPassword("")
    config.addDataSourceProperty("compress", "false")
    HikariDataSource(config)

  private val Insert = s"INSERT INTO bench.inserted (${Live.InsertColumns}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"

  def readOne(id: Long): Event =
    only(query(s"${Live.Select} WHERE id = ?", _.setLong(1, id))(Vector.empty[Event])((found, rows) => found :+ event(rows)))

  def readRange(from: Long, until: Long): Seq[Event] =
    val bind = (statement: PreparedStatement) =>
      statement.setLong(1, from)
      statement.setLong(2, until)
    query(s"${Live.Select} WHERE id >= ? AND id < ?", bind)(Vector.newBuilder[Event])((found, rows) => found += event(rows)).result()

  def streamDurations(): Long = query(Live.Select, _ => ())(0L)((sum, rows) => sum + event(rows).duration)

  def siteTotals(): Seq[SiteTotals] =
    query(Live.Totals, _ => ())(Vector.newBuilder[SiteTotals]) { (found, rows) =>
      found += SiteTotals(rows.getString("site"), rows.getLong("views"), BigDecimal(rows.getBigDecimal("revenue")), rows.getDouble("duration"))
    }.result()

  def inserting(events: Vector[Event]): () => Any = () =>
    Using.resource(pool.getConnection()) { connection =>
      Using.resource(connection.prepareStatement(Insert)) { statement =>
        if events.length == 1
        then
          bind(connection, statement, events.head)
          statement.executeUpdate()
        else
          events.foreach { event =>
            bind(connection, statement, event)
            statement.addBatch()
          }
          statement.executeBatch().length
      }
    }

  def close(): Unit = pool.close()

  private def query[B](sql: String, bind: PreparedStatement => Unit)(zero: B)(step: (B, ResultSet) => B): B =
    Using.resource(pool.getConnection()) { connection =>
      Using.resource(connection.prepareStatement(sql)) { statement =>
        bind(statement)
        Using.resource(statement.executeQuery()) { rows =>
          var state = zero
          while rows.next() do state = step(state, rows)
          state
        }
      }
    }

  private def event(rows: ResultSet): Event =
    Event(
      id = rows.getLong("id"),
      at = rows.getObject("at", classOf[Instant]),
      site = rows.getString("site"),
      path = rows.getString("path"),
      referrer = rows.getString("referrer"),
      visitor = rows.getObject("visitor", classOf[UUID]),
      device = rows.getString("device"),
      duration = rows.getInt("duration"),
      revenue = BigDecimal(rows.getBigDecimal("revenue")),
      bounced = rows.getBoolean("bounced"),
      location = location(rows.getObject("location")),
      tags = strings(rows.getArray("tags")),
    )

  private def bind(connection: Connection, statement: PreparedStatement, event: Event): Unit =
    val place = event.location
    statement.setLong(1, event.id)
    statement.setObject(2, event.at)
    statement.setString(3, event.site)
    statement.setString(4, event.path)
    statement.setString(5, event.referrer)
    statement.setObject(6, event.visitor)
    statement.setString(7, event.device)
    statement.setInt(8, event.duration)
    statement.setBigDecimal(9, event.revenue.bigDecimal)
    statement.setBoolean(10, event.bounced)
    statement.setObject(
      11,
      connection.createStruct(JdbcOps.LocationType, Array[AnyRef](place.country, place.city, Double.box(place.latitude), Double.box(place.longitude)))
    )
    statement.setObject(12, connection.createArrayOf("String", event.tags.toArray[AnyRef]))

end JdbcOps

object JdbcOps:
  val LocationType = "Tuple(country String, city String, latitude Float64, longitude Float64)"
