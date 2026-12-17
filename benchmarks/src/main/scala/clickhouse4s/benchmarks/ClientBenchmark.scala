package clickhouse4s.benchmarks

import java.net.URI

import scala.util.Using

import cats.effect.IO
import org.openjdk.jmh.annotations.*
import cats.effect.unsafe.implicits.global
import com.clickhouse.client.api.{Client as JavaClient}

import clickhouse4s.sql.*
import clickhouse4s.backend.http.apache.Apache
import clickhouse4s.backend.http.{Http, HttpSettings}
import clickhouse4s.runtime.cats.ClickHouseClientResource
import clickhouse4s.backend.native.{Native, NativeSettings}

@State(Scope.Thread)
@BenchmarkMode(Array(Mode.Throughput))
class ClientBenchmark:
  @Param(Array("9000")) var nativePort: Int = 9000
  @Param(Array("8123")) var httpPort: Int   = 8123
  private val query                         = sql"SELECT toInt64(number) AS n FROM numbers(16384) SETTINGS max_threads = 1"
  private val text                          = query.render.text
  private var nativeRead: IO[Long]          = scala.compiletime.uninitialized
  private var httpRead: IO[Long]            = scala.compiletime.uninitialized
  private var reference: JavaClient         = scala.compiletime.uninitialized
  private var release                       = IO.unit

  @Setup
  def setup(): Unit =
    val address   = URI.create(s"http://127.0.0.1:$httpPort")
    val tcp       = Native(NativeSettings("127.0.0.1", nativePort, tls = false, poolSize = 1))
    val web       = Http(HttpSettings(address, allowPlaintext = true, maxConcurrent = 1), Apache.owned())
    val clients   = for
      native     <- ClickHouseClientResource.fromBackend[IO](tcp)
      http       <- ClickHouseClientResource.fromBackend[IO](web)
      javaClient <- cats.effect.Resource.fromAutoCloseable(IO.blocking {
                      new JavaClient.Builder()
                        .addEndpoint(address.toString)
                        .setUsername("default")
                        .setPassword("")
                        .setMaxConnections(1)
                        .setMaxRetries(0)
                        .compressServerResponse(false)
                        .compressClientRequest(false)
                        .build()
                    })
    yield (native, http, javaClient)
    val allocated = clients.evalTap { (tcpClient, webClient, javaClient) =>
      IO.blocking {
        nativeRead = tcpClient.query[Long](query).fold(0L)(_ + _)
        httpRead = webClient.query[Long](query).fold(0L)(_ + _)
        reference = javaClient
        val expected = 16384L * 16383L / 2
        require(nativeTcp() == expected && apacheHttp() == expected && javaHttp() == expected)
      }
    }
    release = allocated.allocated.unsafeRunSync()._2

  @Benchmark
  def nativeTcp(): Long = nativeRead.unsafeRunSync()

  @Benchmark
  def apacheHttp(): Long = httpRead.unsafeRunSync()

  @Benchmark
  def javaHttp(): Long =
    Using.resource(reference.queryRecords(text).get()) { result =>
      val rows = result.iterator()
      var sum  = 0L
      while rows.hasNext do sum += rows.next().getLong("n")
      sum
    }

  @TearDown
  def teardown(): Unit = release.unsafeRunSync()
