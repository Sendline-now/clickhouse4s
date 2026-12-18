package clickhouse4s.benchmarks

import java.util.UUID
import java.time.Instant

import clickhouse4s.codec.{RowCodec, RowDecoder, ValueCodec}

final case class Location(country: String, city: String, latitude: Double, longitude: Double)

object Location:
  private type Columns = (country: String, city: String, latitude: Double, longitude: Double)

  given codec: ValueCodec[Location] =
    summon[ValueCodec[Columns]].imap(place => Location(place.country, place.city, place.latitude, place.longitude)) { place =>
      (country = place.country, city = place.city, latitude = place.latitude, longitude = place.longitude)
    }

final case class Event(
    id: Long,
    at: Instant,
    site: String,
    path: String,
    referrer: String,
    visitor: UUID,
    device: String,
    duration: Int,
    revenue: BigDecimal,
    bounced: Boolean,
    location: Location,
    tags: List[String],
) derives RowCodec

object Event:
  val Columns: Vector[(String, String)] = Vector(
    "id"       -> "Int64",
    "at"       -> "DateTime64(3, 'UTC')",
    "site"     -> "LowCardinality(String)",
    "path"     -> "String",
    "referrer" -> "String",
    "visitor"  -> "UUID",
    "device"   -> "LowCardinality(String)",
    "duration" -> "Int32",
    "revenue"  -> "Decimal(12, 2)",
    "bounced"  -> "Bool",
    "location" -> "Tuple(country String, city String, latitude Float64, longitude Float64)",
    "tags"     -> "Array(String)",
  )

  private val Start   = Instant.parse("2026-11-01T00:00:00Z").toEpochMilli
  private val Sites   = Vector("shop.example.com", "blog.example.com", "docs.example.com", "app.example.com", "help.example.com", "news.example.com")
  private val Devices = Vector("desktop", "mobile", "tablet")
  private val Places  = Vector(
    Location("NL", "Amsterdam", 52.3676, 4.9041),
    Location("DE", "Berlin", 52.52, 13.405),
    Location("US", "New York", 40.7128, -74.006),
    Location("JP", "Tokyo", 35.6762, 139.6503),
    Location("BR", "São Paulo", -23.5505, -46.6333),
  )

  def numbered(n: Long): Event =
    Event(
      id = n,
      at = Instant.ofEpochMilli(Start + n * 2591L),
      site = Sites((n % Sites.size).toInt),
      path = s"/articles/${n % 5000}/comments",
      referrer = if n % 3 == 0 then "https://www.google.com/" else s"https://news.example.org/item/${n % 997}",
      visitor = UUID(0x5e4d11e0L + n / 7, Long.MinValue | n),
      device = Devices((n % Devices.size).toInt),
      duration = (n % 600000).toInt,
      revenue = BigDecimal(n % 100000, 2),
      bounced = (n & 3) == 0,
      location = Places((n % Places.size).toInt),
      tags = if n % 2 == 0 then List("organic", s"campaign-${n % 12}", "returning") else List("organic", s"campaign-${n % 12}"),
    )

final case class SiteTotals(site: String, views: Long, revenue: BigDecimal, duration: Double)

object SiteTotals:
  given decoder: RowDecoder[SiteTotals] =
    given ValueCodec[Long] = ValueCodec.uint64AsLong
    RowDecoder.derived

  def of(events: Iterator[Event]): Vector[SiteTotals] =
    val views    = scala.collection.mutable.TreeMap.empty[String, Long]
    val revenue  = scala.collection.mutable.Map.empty[String, BigDecimal]
    val duration = scala.collection.mutable.Map.empty[String, Long]
    events.foreach { event =>
      views.update(event.site, views.getOrElse(event.site, 0L) + 1)
      revenue.update(event.site, revenue.getOrElse(event.site, BigDecimal(0)) + event.revenue)
      duration.update(event.site, duration.getOrElse(event.site, 0L) + event.duration)
    }
    views.toVector.map((site, count) => SiteTotals(site, count, revenue(site), duration(site).toDouble / count))

  def agree(found: Seq[SiteTotals], expected: Seq[SiteTotals]): Boolean =
    found.length == expected.length && found.zip(expected).forall { (a, b) =>
      a.site == b.site && a.views == b.views && a.revenue == b.revenue && math.abs(a.duration - b.duration) <= 1e-9 * b.duration
    }
