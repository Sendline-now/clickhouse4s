package clickhouse4s.testkit.http

import java.io.IOException
import java.net.{InetSocketAddress, URI}
import java.util.concurrent.TimeoutException
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import com.sun.net.httpserver.{HttpExchange, HttpServer}

import scala.util.Using
import scala.concurrent.duration.*

import clickhouse4s.*
import clickhouse4s.sql.*
import clickhouse4s.backend.http.HttpSettings
import clickhouse4s.codec.{BinaryOutput, RowDecoder, RowEncoder, UInt8}

object HttpContract:
  private val tag      = "abcdefghijklmnop"
  private val message  = "Code: 252. DB::Exception: late failure\n"
  private val envelope = s"\r\n__exception__\r\n$tag\r\n$message${message.getBytes(UTF_8).length} $tag\r\n__exception__\r\n"
  private val header   = Array[Byte](1, 1, 110, 5, 85, 73, 110, 116, 56)

  private final case class Sample(n: UInt8) derives RowEncoder

  def verify(make: HttpSettings => Backend): Unit =
    verifyReads(make)
    verifyWrites(make)

  private def verifyWrites(make: HttpSettings => Backend): Unit =
    val requests = new AtomicInteger()
    val server   = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 4)
    server.createContext(
      "/write",
      exchange =>
        try
          val body = new String(exchange.getRequestBody.readAllBytes(), UTF_8)
          requests.incrementAndGet() match
            case 1     =>
              require(body.startsWith("CREATE TABLE"))
              exchange.sendResponseHeaders(200, -1)
            case 2     =>
              require(body.startsWith("DESCRIBE TABLE"))
              val out = new BinaryOutput(512)
              out.unsigned(3)
              List("name", "type", "default_type", "String", "String", "String", "n", "UInt8", "").foreach(out.string)
              exchange.getResponseHeaders.add("X-ClickHouse-Format", "RowBinaryWithNamesAndTypes")
              exchange.getResponseHeaders.add("X-ClickHouse-Exception-Tag", tag)
              exchange.sendResponseHeaders(200, out.sizeInBytes.toLong)
              out.writeTo(exchange.getResponseBody)
            case 3     =>
              require(body.startsWith("INSERT INTO") && body.last.toInt == 42)
              Thread.sleep(350)
              exchange.sendResponseHeaders(200, -1)
            case 4     =>
              exchange.getResponseHeaders.add("X-ClickHouse-Exception-Code", "252")
              val data = message.getBytes(UTF_8)
              exchange.sendResponseHeaders(500, data.length.toLong)
              exchange.getResponseBody.write(data)
            case 5     =>
              exchange.getResponseHeaders.add("X-ClickHouse-Exception-Code", "319")
              val data = "Code: 319. DB::Exception: Unknown status of the insert\n".getBytes(UTF_8)
              exchange.sendResponseHeaders(500, data.length.toLong)
              exchange.getResponseBody.write(data)
            case 6     => exchange.sendResponseHeaders(502, -1)
            case 7     => ()
            case 8 | 9 =>
              val data = ("host\t0\n" + (if requests.get() == 9 then envelope else "")).getBytes(UTF_8)
              exchange.getResponseHeaders.add("X-ClickHouse-Exception-Tag", tag)
              exchange.sendResponseHeaders(200, data.length.toLong)
              exchange.getResponseBody.write(data)
            case _     => throw IllegalStateException("Unexpected retry")
        finally exchange.close()
    )
    server.start()
    val settings = HttpSettings(URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/write"), allowPlaintext = true, maxConcurrent = 1)
    try
      Using.resource(make(settings).open()) { pool =>
        val table                               = Table[Sample]("samples")
        val options                             = InsertOptions(QueryOptions(timeout = Some(5.seconds), idleTimeout = Some(200.millis)), Some("private-key"))
        Using.resource(pool.session())(_.execute(sql"CREATE TABLE samples (n UInt8) ENGINE=Memory".render))
        val prepared                            = Using.resource(pool.session())(_.prepare(table, options.query))
        def write()                             = Using.resource(pool.session())(_.insert(table, Vector(Sample(UInt8(42))), options, Some(prepared)))
        def check(expected: WriteOutcome): Unit =
          val failure = scala.util.Try(write()).failed.get.asInstanceOf[InsertFailure]
          require(failure.outcome == expected, s"Expected $expected, received ${failure.outcome} (${failure.underlying})")
          require(!failure.underlying.toString.contains("private-key"))
          if expected == WriteOutcome.ServerFailed then require(failure.underlying.asInstanceOf[ServerError].code == 252)

        require(write().submittedRows == 1)
        check(WriteOutcome.ServerFailed)
        val unknown   = scala.util.Try(write()).failed.get.asInstanceOf[InsertFailure]
        require(unknown.outcome == WriteOutcome.Unknown, s"Expected an unknown outcome for error 319, received ${unknown.outcome}")
        require(unknown.underlying.asInstanceOf[ServerError].code == 319)
        check(WriteOutcome.Unknown)
        check(WriteOutcome.Unknown)
        def command() = Using.resource(pool.session())(_.execute(sql"CHECK TABLE samples".render))
        val _         = command()
        require(scala.util.Try(command()).failed.get.asInstanceOf[ServerError].code == 252)
        require(requests.get() == 9)
        server.stop(0)
        check(WriteOutcome.NotSent)
      }
    finally server.stop(0)
  end verifyWrites

  private def verifyReads(make: HttpSettings => Backend): Unit =
    val requests = new AtomicInteger()
    val server   = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 4)
    server.createContext("/test", exchange => reply(exchange, requests.incrementAndGet()))
    server.start()
    try
      val endpoint = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/test")
      val backend  = make(HttpSettings(endpoint, allowPlaintext = true, maxConcurrent = 1))
      Using.resource(backend.open()) { pool =>
        def run[A](consume: Cursor[UInt8] => A, options: QueryOptions = QueryOptions()): A =
          Using.resource(pool.session()) { session =>
            val value   = "a +?%"
            val sqlText = sql"SELECT $value"
            consume(session.query(sqlText.render, summon[RowDecoder[UInt8]], FieldNaming.exact, options))
          }
        def failure[A](work: => A): Throwable                                              =
          scala.util.Try(work).failed.get

        val late    = run { cursor =>
          require(cursor.next().toShort == 42)
          failure(cursor.hasNext)
        }
        require(late.isInstanceOf[ServerError] && late.asInstanceOf[ServerError].code == 252)
        require(failure(run(_.hasNext)).isInstanceOf[ProtocolError])
        require(failure(run(_.hasNext)).isInstanceOf[IOException])
        require(failure(run(_.hasNext)).isInstanceOf[IOException])
        run { cursor =>
          require(cursor.next().toShort == 42)
          require(!cursor.hasNext)
        }
        val started = System.nanoTime()
        val stalled = failure(run(_.hasNext, QueryOptions(idleTimeout = Some(350.millis))))
        require(stalled.isInstanceOf[TimeoutException], s"Unexpected inactivity failure ${stalled.getClass}")
        require(stalled.getMessage.contains("idle"))
        require((System.nanoTime() - started).nanos < 2.seconds)
        run(
          { cursor =>
            require(cursor.next().toShort == 42)
            require(!cursor.hasNext)
          },
          QueryOptions(timeout = Some(5.seconds), idleTimeout = Some(250.millis))
        )
        run { cursor =>
          val first = Cursor.chunk(cursor).get
          require(first.length > 1 && first.length <= 512)
          var count = first.length
          while cursor.hasNext do count += Cursor.chunk(cursor).get.length
          require(count == 2001)
        }
        require(requests.get() == 8, "Unexpected HTTP replay or redirect")
      }
    finally server.stop(0)
  end verifyReads

  private def reply(exchange: HttpExchange, index: Int): Unit =
    try
      val target  = exchange.getRequestURI.getRawQuery
      val body    = new String(exchange.getRequestBody.readAllBytes(), UTF_8)
      require(exchange.getRequestMethod == "POST")
      require(exchange.getRequestHeaders.getFirst("Content-Type").startsWith("multipart/form-data;"))
      require(!target.contains("param_ch4s0") && body.contains("name=\"param_ch4s0\"\r\n\r\na +?%\r\n"))
      require(body.contains("SELECT {ch4s0:String}"))
      val headers = exchange.getResponseHeaders
      headers.add("X-ClickHouse-Format", "RowBinaryWithNamesAndTypes")
      if index != 2 then headers.add("X-ClickHouse-Exception-Tag", tag)
      if index == 3 then headers.add("Location", "/test")
      val status  = if index == 3 then 307 else if index == 4 then 503 else 200
      if index == 7 then Thread.sleep(450)
      exchange.sendResponseHeaders(status, 0)
      val out     = exchange.getResponseBody
      out.write(header)
      if index == 6
      then
        out.flush()
        Thread.sleep(750)
      out.write(42)
      if index == 8 then out.write(Array.fill[Byte](2000)(11))
      if index == 1
      then
        envelope.getBytes(UTF_8).foreach { b =>
          out.write(b.toInt)
          out.flush()
        }
    catch case _: IOException if index == 6 => ()
    finally exchange.close()
  end reply
