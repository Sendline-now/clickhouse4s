package clickhouse4s.backend.native

import java.io.EOFException
import java.net.{InetAddress, ServerSocket, SocketTimeoutException}
import java.util.concurrent.{CompletableFuture, TimeUnit}

import scala.util.Using
import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.*
import clickhouse4s.sql.*
import clickhouse4s.codec.*
import clickhouse4s.testkit.NativePeer
import clickhouse4s.codec.native.Block

private final case class NumberRow(n: Long) derives RowEncoder
private final case class LabelRow(label: String) derives RowEncoder

final class ProtocolSpec extends AnyWordSpec, Matchers:
  private val Silence = -2
  private val Cancel  = 3

  private def peer(revision: Int)(server: NativePeer => Unit)(client: Session => org.scalatest.Assertion): org.scalatest.Assertion =
    Using.resource(new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) { listener =>
      listener.setSoTimeout(5000)
      val task     = CompletableFuture.runAsync { () =>
        Using.resource(listener.accept()) { socket =>
          socket.setSoTimeout(5000)
          val remote = new NativePeer(socket)
          remote.hello(revision)
          server(remote)
        }
      }
      val settings = NativeSettings("127.0.0.1", listener.getLocalPort, tls = false, poolSize = 1, timeout = 4.seconds)
      try
        Using.resource(Native(settings).open()) { pool =>
          Using.resource(pool.session())(client)
        }
      finally
        val _ = task.get(6, TimeUnit.SECONDS)
    }

  "Native packet loop" should {
    "reuse a cached description and invalidate it before submitting a mismatched sample" in {
      def upload(remote: NativePeer): Unit =
        remote.request()
        remote.data("n", "Int64", None)
        require(remote.in.unsigned() == 2L && remote.in.string().isEmpty)
        require(Block.read(remote.in).rows == 1)
        remote.endData()
        remote.end()
      NativePeer.serve(
        remote => {
          remote.describe()
          upload(remote)
          remote.ping()
          upload(remote)
          remote.ping()
          remote.request()
          remote.data("n", "Int32", None)
          remote.expectClosed()
        },
        remote => {
          remote.describe()
          upload(remote)
        }
      ) { port =>
        val settings = NativeSettings("127.0.0.1", port, tls = false, poolSize = 1, schemaCache = Some(SchemaCache()))
        Using.resource(Native(settings).open()) { pool =>
          val table   = Table[NumberRow]("events")
          def write() = Using.resource(pool.session())(_.insert(table, Vector(NumberRow(1L))))
          write().submittedRows shouldBe 1
          write().submittedRows shouldBe 1
          intercept[InsertFailure](write()).outcome shouldBe WriteOutcome.NotSent
          write().submittedRows shouldBe 1
        }
      }
    }

    "attribute timestamps inside arrays to the containing row" in {
      final case class Event(times: Vector[java.time.Instant]) derives RowEncoder
      val fields = Vector(Field("times", DataType.Array(DataType.DateTime64(3, None))))
      val rows   = Vector(Event(Vector.empty), Event(Vector(java.time.Instant.EPOCH, java.time.Instant.ofEpochSecond(1, 1))), Event(Vector.empty))
      val error  = intercept[CodecError](Block.write(new BinaryOutput(1024), fields, summon[RowEncoder[Event]], rows))
      error.detail should include("Column times, row 2")
      error.detail should include("truncateInstant(3)")
    }

    "drain command rows across a silent interval and propagate a late failure" in {
      peer(54460) { remote =>
        remote.request()
        remote.data("n", "Int64", None)
        Thread.sleep(400)
        remote.data("n", "Int64", Some(1L))
        remote.error(42)
      } { session =>
        val options = QueryOptions(idleTimeout = Some(150.millis), timeout = Some(3.seconds))
        intercept[ServerError](session.execute(sql"CHECK TABLE events".render, options)).code shouldBe 42
      }
    }

    "apply the idle timeout while waiting for query rows" in {
      peer(54460) { remote =>
        remote.request()
        remote.cancel()
        remote.expectClosed()
      } { session =>
        val options = QueryOptions(idleTimeout = Some(200.millis), timeout = Some(4.seconds))
        val cursor  = session.query(sql"SELECT 1".render, summon[RowDecoder[Long]], FieldNaming.exact, options)
        a[java.util.concurrent.TimeoutException] should be thrownBy cursor.hasNext
      }
    }

    "reuse the socket after a complete insert rejection with binary error text" in {
      NativePeer.serve({ remote =>
        remote.describe()
        remote.request()
        remote.data("n", "Int64", None)
        require(remote.in.unsigned() == 2L && remote.in.string().isEmpty)
        require(Block.read(remote.in).rows == 1)
        remote.endData()
        Thread.sleep(400)
        remote.out.unsigned(2)
        remote.out.int(469)
        remote.out.string("DB::Exception")
        remote.out.unsigned(2)
        remote.out.byte(255)
        remote.out.byte(254)
        remote.out.unsigned(1)
        remote.out.byte(255)
        remote.out.byte(0)
        remote.flush()
        remote.ping()
      }) { port =>
        Using.resource(Native(NativeSettings("127.0.0.1", port, tls = false, poolSize = 1)).open()) { pool =>
          val opts    = InsertOptions(QueryOptions(idleTimeout = Some(200.millis), timeout = Some(3.seconds)))
          val failure = intercept[InsertFailure] {
            Using.resource(pool.session())(_.insert(Table[NumberRow]("events"), Vector(NumberRow(1L)), opts))
          }
          failure.outcome shouldBe WriteOutcome.ServerFailed
          val server  = failure.underlying.asInstanceOf[ServerError]
          server.code shouldBe 469
          server.serverMessage shouldBe "\uFFFD\uFFFD"
          Using.resource(pool.session())(_.ping(2.seconds))
        }
      }
    }

    "check LZ4 frame checksums and both byte limits" in {
      val raw                                                    = new BinaryOutput(1100000)
      raw.raw(Array.tabulate[Byte](1050000)(i => (i % 71).toByte))
      val encoded                                                = new BinaryOutput(1100000)
      Frames.write(encoded, raw)
      def reader(size: Int, limit: Int = 1100000): Frames.Reader =
        new Frames.Reader(new BinaryInput(new java.io.ByteArrayInputStream(encoded.toByteArray), limit), size)
      val decoded                                                = reader(raw.sizeInBytes)
      decoded.readNBytes(raw.sizeInBytes) shouldBe raw.toByteArray
      decoded.consumed shouldBe true
      a[ProtocolError] should be thrownBy reader(1024).read()
      a[CodecError] should be thrownBy reader(1100000, 26).read()
      encoded.bytes(0) = (encoded.bytes(0) ^ 1).toByte
      a[ProtocolError] should be thrownBy reader(1100000).read()
    }

    "discard a connection when the server never acknowledges Cancel" in {
      NativePeer.serve(
        { remote =>
          remote.request()
          remote.data("n", "Int64", Some(1L))
          remote.cancel()
          remote.expectClosed()
        },
        _.ping()
      ) { port =>
        val settings = NativeSettings("127.0.0.1", port, tls = false, poolSize = 1, cancelTimeout = 100.millis)
        Using.resource(Native(settings).open()) { pool =>
          Using.resource(pool.session()) { session =>
            session.query(sql"SELECT 1".render, summon[RowDecoder[Long]], FieldNaming.exact).next() shouldBe 1L
          }
          Using.resource(pool.session())(_.ping(2.seconds))
        }
      }
    }

    "reconnect once before dispatch when the server closed an idle connection" in {
      NativePeer.serve(
        _.ping(),
        { remote =>
          remote.request()
          remote.end()
        }
      ) { port =>
        val settings = NativeSettings("127.0.0.1", port, tls = false, poolSize = 1)
        Using.resource(Native(settings).open()) { pool =>
          Using.resource(pool.session())(_.ping(2.seconds))
          val id     = java.util.UUID.randomUUID()
          val result = Using.resource(pool.session())(_.execute(sql"OPTIMIZE TABLE events".render, QueryOptions(queryId = Some(id))))
          result.queryId shouldBe id
        }
      }
    }

    "skip the extra ping on a warm lease and keep profile defaults" in {
      NativePeer.serve({ remote =>
        (1 to 2).foreach { _ =>
          remote.request()
          require(!remote.settings.contains("send_profile_events"))
          remote.end()
        }
      }) { port =>
        val settings = NativeSettings("127.0.0.1", port, tls = false, poolSize = 1, probeAfter = 10.seconds)
        Using.resource(Native(settings).open()) { pool =>
          (1 to 2).foreach { _ =>
            Using.resource(pool.session())(_.execute(sql"OPTIMIZE TABLE events".render))
          }
        }
      }
    }

    "allow continuous progress beyond the inactivity timeout" in {
      peer(54460) { remote =>
        remote.request()
        (0 until 30).foreach { _ =>
          Thread.sleep(50)
          remote.progress()
        }
        remote.end()
      } { session =>
        val result = session.execute(sql"OPTIMIZE TABLE events".render, QueryOptions(idleTimeout = Some(1.second), timeout = Some(5.seconds)))
        result.queryId should not be null
      }
    }

    "enforce the wall budget even with progress and a separate inactivity bound" in {
      peer(54460) { remote =>
        remote.request()
        remote.socket.setSoTimeout(60)
        val patience = 4.seconds.fromNow
        var packet   = Silence
        while packet == Silence && patience.hasTimeLeft() do
          try packet = remote.socket.getInputStream.read()
          catch case _: SocketTimeoutException => remote.progress()
        require(packet == Cancel)
        remote.socket.setSoTimeout(5000)
        remote.expectClosed()
      } { session =>
        val error = intercept[java.util.concurrent.TimeoutException] {
          session.execute(sql"OPTIMIZE TABLE events".render, QueryOptions(timeout = Some(500.millis), idleTimeout = Some(2.seconds)))
        }
        error should not be null
      }
    }

    "report unsupported totals and extremes" in {
      List(7, 8).foreach { packet =>
        peer(54460) { remote =>
          remote.request()
          remote.out.unsigned(packet.toLong)
          remote.flush()
        } { session =>
          a[ProtocolError] should be thrownBy session.query(sql"SELECT 1".render, summon[RowDecoder[Long]], FieldNaming.exact).hasNext
        }
      }
    }

    "send insert-only settings on the write and preserve an uncertain server failure" in {
      val id      = java.util.UUID.randomUUID()
      val query   = QueryOptions(queryId = Some(id), maxBlockSize = Some(128), maxThreads = Some(2), maxExecutionTime = Some(1500.millis))
      val options = InsertOptions(query, Some("batch-1"), InsertMode.AsyncWait)
      peer(54460) { remote =>
        remote.describe()
        remote.settings.contains("insert_deduplication_token") shouldBe false
        remote.request()
        remote.queryId shouldBe id.toString
        remote.settings("max_block_size") shouldBe "128"
        remote.settings("max_execution_time") shouldBe "1.5"
        remote.settings("max_threads") shouldBe "2"
        remote.settings("async_insert") shouldBe "1"
        remote.settings("wait_for_async_insert") shouldBe "1"
        remote.settings("insert_deduplication_token") shouldBe "batch-1"
        remote.data("n", "Int64", None)
        remote.in.unsigned() shouldBe 2L
        remote.in.string() shouldBe ""
        Block.read(remote.in).rows shouldBe 1
        remote.endData()
        remote.error(252)
      } { session =>
        val error = intercept[InsertFailure](session.insert(Table[NumberRow]("numbers"), Vector(NumberRow(1L)), options))
        error.queryId shouldBe id
        error.outcome shouldBe WriteOutcome.ServerFailed
        error.underlying.asInstanceOf[ServerError].serverName shouldBe "Exception"
      }
    }

    "send the trace ID high half first, the way the server reads a UUID" in {
      val trace = TraceContext("0123456789abcdef0011223344556677", "8899aabbccddeeff")
      peer(54460) { remote =>
        remote.request()
        remote.trace shouldBe Some("0123456789abcdef0011223344556677-8899aabbccddeeff")
        remote.data("n", "Int64", Some(1L))
        remote.end()
      } { session =>
        val cursor = session.query(sql"SELECT 1".render, summon[RowDecoder[Long]], FieldNaming.exact, QueryOptions(trace = Some(trace)))
        cursor.next() shouldBe 1L
        cursor.hasNext shouldBe false
      }
    }

    "report an unknown outcome when the server cannot tell whether an insert was written" in {
      peer(54460) { remote =>
        remote.describe()
        remote.request()
        remote.data("n", "Int64", None)
        remote.in.unsigned() shouldBe 2L
        remote.in.string() shouldBe ""
        Block.read(remote.in).rows shouldBe 1
        remote.endData()
        remote.error(319)
      } { session =>
        val error = intercept[InsertFailure](session.insert(Table[NumberRow]("numbers"), Vector(NumberRow(1L))))
        error.outcome shouldBe WriteOutcome.Unknown
        error.underlying.asInstanceOf[ServerError].code shouldBe 319
      }
    }

    "encode with the live insert sample when a cached schema is stale but the model still fits it" in {
      def upload(remote: NativePeer, tpe: String): DataType =
        remote.request()
        remote.data("label", tpe, None)
        remote.in.unsigned() shouldBe 2L
        remote.in.string() shouldBe ""
        val block = Block.read(remote.in)
        block.rows shouldBe 1
        remote.endData()
        remote.end()
        block.fields.head.dataType

      val changed = DataType.parse("Enum8('a' = 1, 'b' = 2)")
      NativePeer.serve { remote =>
        remote.describe("label", "String")
        upload(remote, "String") shouldBe DataType.String
        remote.ping()
        upload(remote, "Enum8('a' = 1, 'b' = 2)") shouldBe changed
        remote.ping()
        upload(remote, "Enum8('a' = 1, 'b' = 2)") shouldBe changed
        ()
      } { port =>
        val settings = NativeSettings("127.0.0.1", port, tls = false, poolSize = 1, schemaCache = Some(SchemaCache()))
        Using.resource(Native(settings).open()) { pool =>
          val table   = Table[LabelRow]("labels")
          def write() = Using.resource(pool.session())(_.insert(table, Vector(LabelRow("a"))))
          write().submittedRows shouldBe 1
          write().submittedRows shouldBe 1
          write().submittedRows shouldBe 1
        }
      }
    }

    "describe the table again when a row no longer encodes with a cached schema" in {
      def upload(remote: NativePeer, tpe: String): Unit =
        remote.request()
        remote.data("label", tpe, None)
        remote.in.unsigned() shouldBe 2L
        remote.in.string() shouldBe ""
        Block.read(remote.in).rows shouldBe 1
        remote.endData()
        remote.end()

      NativePeer.serve { remote =>
        remote.describe("label", "Enum8('a' = 1)")
        upload(remote, "Enum8('a' = 1)")
        remote.ping()
        remote.describe("label", "Enum8('a' = 1, 'b' = 2)")
        upload(remote, "Enum8('a' = 1, 'b' = 2)")
      } { port =>
        val settings = NativeSettings("127.0.0.1", port, tls = false, poolSize = 1, schemaCache = Some(SchemaCache()))
        Using.resource(Native(settings).open()) { pool =>
          val table = Table[LabelRow]("labels")
          Using.resource(pool.session())(_.insert(table, Vector(LabelRow("a")))).submittedRows shouldBe 1
          Using.resource(pool.session())(_.insert(table, Vector(LabelRow("b")))).submittedRows shouldBe 1
        }
      }
    }

    "reuse a synchronized channel before opening a second one" in {
      Using.resource(new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) { listener =>
        listener.setSoTimeout(5000)
        val task     = CompletableFuture.runAsync { () =>
          Using.resource(listener.accept()) { socket =>
            socket.setSoTimeout(5000)
            val remote = new NativePeer(socket)
            remote.hello(54460)
            (1 to 3).foreach { _ =>
              remote.in.unsigned() shouldBe 4L
              remote.out.unsigned(4)
              remote.flush()
            }
          }
        }
        val settings = NativeSettings("127.0.0.1", listener.getLocalPort, tls = false, poolSize = 3)
        Using.resource(Native(settings).open()) { pool =>
          (1 to 3).foreach(_ => Using.resource(pool.session())(_.ping(4.seconds)))
        }
        task.get(5, TimeUnit.SECONDS)
        task.isCompletedExceptionally shouldBe false
      }
    }

    "deliver a prefix before reporting a late server exception on revision 54459" in {
      peer(54459) { remote =>
        remote.request()
        remote.data("n", "Int64", Some(17L))
        remote.out.unsigned(3)
        (0 until 5).foreach(_ => remote.out.unsigned(0))
        remote.out.unsigned(2)
        remote.out.int(42)
        remote.out.string("Exception")
        remote.out.string("secret")
        remote.out.string("")
        remote.out.byte(0)
        remote.flush()
      } { session =>
        val cursor  = session.query(sql"SELECT 17".render, summon[RowDecoder[Long]], FieldNaming.exact)
        cursor.next() shouldBe 17L
        val failure = intercept[ServerError](cursor.hasNext)
        failure.code shouldBe 42
        failure.toString should not include "secret"
      }
    }

    "require EndOfStream even at an exact block boundary" in {
      peer(54460) { remote =>
        remote.request()
        remote.data("n", "Int64", Some(4L))
      } { session =>
        val cursor = session.query(sql"SELECT 4".render, summon[RowDecoder[Long]], FieldNaming.exact)
        cursor.next() shouldBe 4L
        an[EOFException] should be thrownBy cursor.hasNext
      }
    }

    "reject a same-width schema change before the first row byte" in {
      peer(54460) { remote =>
        remote.describe()
        remote.request()
        remote.data("n", "UInt64", None)
        remote.socket.getInputStream.read() shouldBe -1
        ()
      } { session =>
        val error = intercept[InsertFailure](session.insert(Table[NumberRow]("numbers"), Vector(NumberRow(1L))))
        error.outcome shouldBe WriteOutcome.NotSent
      }
    }

    "report an unknown outcome on lost acknowledgement without replay" in {
      peer(54460) { remote =>
        remote.describe()
        remote.request()
        remote.data("n", "Int64", None)
        remote.in.unsigned() shouldBe 2L
        remote.in.string() shouldBe ""
        val payload = Block.read(remote.in)
        payload.rows shouldBe 1
        payload.columns(0)(0) shouldBe 71L
        remote.endData()
      } { session =>
        val error = intercept[InsertFailure](session.insert(Table[NumberRow]("numbers"), Vector(NumberRow(71L))))
        error.outcome shouldBe WriteOutcome.Unknown
        error.underlying shouldBe an[EOFException]
      }
    }
  }
