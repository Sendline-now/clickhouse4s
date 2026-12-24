package clickhouse4s.benchmarks

import java.util.UUID
import java.time.Instant

import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

import spray.json.*
import org.apache.pekko.stream.Materializer
import com.crobox.clickhouse.ClickhouseClient
import com.typesafe.config.{Config, ConfigFactory}
import com.crobox.clickhouse.internal.QuerySettings

object CroboxFormats extends DefaultJsonProtocol:
  given instantFormat: JsonFormat[Instant] = new JsonFormat[Instant]:
    def write(at: Instant): JsValue  = JsString(at.toString)
    def read(json: JsValue): Instant =
      json match
        case JsString(text) => Instant.parse(text)
        case other          => deserializationError(s"Expected a timestamp, received $other")

  given uuidFormat: JsonFormat[UUID] = new JsonFormat[UUID]:
    def write(id: UUID): JsValue  = JsString(id.toString)
    def read(json: JsValue): UUID =
      json match
        case JsString(text) => UUID.fromString(text)
        case other          => deserializationError(s"Expected a UUID, received $other")

  given locationFormat: RootJsonFormat[Location]     = jsonFormat4(Location.apply)
  given eventFormat: RootJsonFormat[Event]           = jsonFormat12(Event.apply)
  given siteTotalsFormat: RootJsonFormat[SiteTotals] = jsonFormat4(SiteTotals.apply)

final class CroboxOps extends ClientOps:
  import CroboxFormats.given

  private val client = CroboxClient(
    ConfigFactory
      .parseString(s"""
        |crobox.clickhouse.client {
        |  connection.host = "${Live.Host}"
        |  connection.port = ${Live.HttpPort}
        |  settings.custom {
        |    output_format_json_quote_64bit_integers = 0
        |    date_time_output_format = "iso"
        |    date_time_input_format = "best_effort"
        |  }
        |}
        |""".stripMargin)
      .withFallback(ConfigFactory.load())
  )

  private val writes = QuerySettings(QuerySettings.AllQueries)

  def readOne(id: Long): Event = JavaValues.only(lines(s"${Live.Select} WHERE id = $id").map(_.parseJson.convertTo[Event]).toVector)

  def readRange(from: Long, until: Long): Seq[Event] =
    lines(s"${Live.Select} WHERE id >= $from AND id < $until").map(_.parseJson.convertTo[Event]).toVector

  def streamDurations(): Long =
    val sum = client.source(s"${Live.Select} FORMAT JSONEachRow").runFold(0L)((sum, line) => sum + line.parseJson.convertTo[Event].duration)(using client.materializer)
    Await.result(sum, 10.minutes)

  def siteTotals(): Seq[SiteTotals] = lines(Live.Totals).map(_.parseJson.convertTo[SiteTotals]).toVector

  def inserting(events: Vector[Event]): () => Any = () =>
    val body = events.iterator.map(_.toJson.compactPrint).mkString("\n")
    await(client.execute("INSERT INTO bench.inserted FORMAT JSONEachRow", body)(using writes))

  def close(): Unit = client.terminate()

  private def lines(sql: String): Iterator[String] = await(client.query(s"$sql FORMAT JSONEachRow")).linesIterator.filter(_.nonEmpty)

  private def await[A](result: Future[A]): A = Await.result(result, 1.minute)

end CroboxOps

private final class CroboxClient(settings: Config) extends ClickhouseClient(Some(settings)):
  val materializer: Materializer = Materializer(system)

  def terminate(): Unit = Await.result(system.terminate(), 1.minute): Unit
