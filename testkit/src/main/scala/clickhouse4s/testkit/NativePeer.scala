package clickhouse4s.testkit

import java.net.{InetAddress, ServerSocket, Socket}
import java.util.concurrent.{CompletableFuture, TimeUnit}

import scala.util.Using

import clickhouse4s.codec.native.Block
import clickhouse4s.codec.{BinaryInput, BinaryOutput}

object NativePeer:
  def serve[A](sessions: (NativePeer => Unit)*)(run: Int => A): A =
    Using.resource(new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) { listener =>
      listener.setSoTimeout(6000)
      val task   = CompletableFuture.runAsync { () =>
        sessions.foreach { script =>
          Using.resource(listener.accept()) { socket =>
            socket.setSoTimeout(6000)
            val remote = new NativePeer(socket)
            remote.hello(54460)
            script(remote)
          }
        }
      }
      val result = run(listener.getLocalPort)
      task.get(8, TimeUnit.SECONDS)
      result
    }

final class NativePeer(val socket: Socket):
  val in  = new BinaryInput(socket.getInputStream, 65536)
  val out = new BinaryOutput(65536)

  def flush(): Unit =
    out.writeTo(socket.getOutputStream)
    socket.getOutputStream.flush()
    out.reset()

  def hello(revision: Int): Unit =
    require(in.unsigned() == 0L)
    in.string()
    in.unsigned()
    in.unsigned()
    require(in.unsigned() == 54460L)
    in.string()
    in.string()
    in.string()
    out.unsigned(0)
    out.string("ClickHouse")
    out.unsigned(26)
    out.unsigned(3)
    out.unsigned(revision.toLong)
    out.string("UTC")
    out.string("peer")
    out.unsigned(1)
    flush()
    require(in.string() == "")
    ()

  private var lastId                = ""
  private var lastSettings          = Map.empty[String, String]
  private var lastTrace             = Option.empty[String]
  def queryId: String               = lastId
  def settings: Map[String, String] = lastSettings
  def trace: Option[String]         = lastTrace

  def request(): Unit =
    require(in.unsigned() == 1L)
    val id  = in.string()
    lastId = id
    require(in.byte() == 1)
    in.string()
    require(in.string() == id)
    in.string()
    in.long()
    require(in.byte() == 1)
    in.string()
    in.string()
    in.string()
    in.unsigned()
    in.unsigned()
    in.unsigned()
    in.string()
    in.unsigned()
    in.unsigned()
    lastTrace =
      if in.byte() == 0 then None
      else
        val high = in.long()
        val low  = in.long()
        val span = in.long()
        in.string()
        in.byte()
        Some(f"$high%016x$low%016x-$span%016x")
    (0 until 3).foreach(_ => in.unsigned())
    lastSettings = Map.empty
    var key = in.string()
    while key.nonEmpty do
      in.unsigned()
      lastSettings = lastSettings.updated(key, in.string())
      key = in.string()
    require(in.string() == "")
    require(in.unsigned() == 2L)
    require(in.unsigned() == 0L)
    in.string()
    require(in.string() == "")
    endData()

  def endData(): Unit =
    require(in.unsigned() == 2L)
    require(in.string() == "")
    require(Block.read(in).fields.isEmpty)
    ()

  def data(name: String, tpe: String, value: Option[Long]): Unit =
    out.unsigned(1)
    out.string("")
    Block.header(out, 1, value.size)
    out.string(name)
    out.string(tpe)
    out.byte(0)
    value.foreach(out.long)
    flush()

  def describe(): Unit = describe("n", "Int64")

  def describe(name: String, tpe: String): Unit =
    request()
    out.unsigned(1)
    out.string("")
    Block.header(out, 3, 1)
    List("name" -> name, "type" -> tpe, "default_type" -> "").foreach { (key, value) =>
      out.string(key)
      out.string("String")
      out.byte(0)
      out.string(value)
    }
    out.unsigned(5)
    flush()

  def ping(): Unit =
    require(in.unsigned() == 4L)
    out.unsigned(4)
    flush()

  def progress(): Unit =
    out.unsigned(3)
    (0 until 6).foreach(_ => out.unsigned(0))
    flush()

  def error(code: Int): Unit =
    out.unsigned(2)
    out.int(code)
    out.string("Exception")
    out.string("server details")
    out.string("")
    out.byte(0)
    flush()

  def end(): Unit =
    out.unsigned(5)
    flush()

  def cancel(): Unit = require(in.unsigned() == 3L)

  def expectClosed(): Unit =
    try require(socket.getInputStream.read() == -1)
    catch case _: java.net.SocketException => ()
