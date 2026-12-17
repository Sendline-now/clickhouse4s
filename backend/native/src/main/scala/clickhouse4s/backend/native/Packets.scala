package clickhouse4s.backend.native

import java.util.UUID

import clickhouse4s.sql.Statement
import clickhouse4s.codec.native.Block
import clickhouse4s.{ProtocolError, ServerError}
import clickhouse4s.codec.{BinaryInput, BinaryOutput, Parameter}

private object Packets:
  private val name    = "ClickHouse clickhouse4s"
  private val maximum = 54460
  private val minimum = 54459

  private def version(out: BinaryOutput): Unit =
    out.string(name)
    out.unsigned(1)
    out.unsigned(0)
    out.unsigned(maximum)

  def hello(socket: NativeSocket, settings: NativeSettings): Int =
    val out      = new BinaryOutput(65536)
    out.unsigned(0)
    version(out)
    out.string(settings.database)
    out.string(settings.user)
    out.string(settings.password.value)
    socket.send(out)
    val in       = socket.in
    in.unsigned() match
      case 0 => ()
      case 2 => throw error(in, None)
      case _ => throw ProtocolError("Expected ServerHello")
    in.string(1024)
    in.count(Int.MaxValue)
    in.count(Int.MaxValue)
    val revision = math.min(in.count(Int.MaxValue), maximum)
    if revision < minimum then throw ProtocolError(s"Unsupported revision $revision")
    in.string(1024)
    in.string(4096)
    in.count(Int.MaxValue)
    val addendum = new BinaryOutput(256)
    addendum.string("")
    socket.send(addendum)
    revision
  end hello

  private def error(in: BinaryInput, id: Option[UUID], depth: Int = 0): ServerError =
    if depth >= 8 then throw ProtocolError("Invalid exception chain")
    val code       = in.int()
    val serverName = in.string(4096)
    val message    = in.string(1048576)
    in.string(1048576)
    if in.bool()
    then
      val _ = error(in, id, depth + 1)
    ServerError(id, code, message, serverName)

  def ping(socket: NativeSocket): Unit =
    val out = new BinaryOutput(256)
    out.unsigned(4)
    socket.send(out)
    socket.in.resetLimit()
    socket.in.unsigned() match
      case 4 => ()
      case 2 => throw error(socket.in, None)
      case _ => throw ProtocolError("Expected Pong")

  def query(id: UUID, user: String, statement: Statement, settings: Vector[(String, String)], compression: Compression): BinaryOutput =
    val out     = new BinaryOutput(4194304)
    val queryId = id.toString
    out.unsigned(1)
    out.string(queryId)
    out.byte(1)
    out.string(user)
    out.string(queryId)
    out.string("0.0.0.0:0")
    out.long(0L)
    out.byte(1)
    out.string("")
    out.string("")
    version(out)
    out.string("")
    out.unsigned(0)
    out.unsigned(0)
    out.byte(0)
    out.unsigned(0)
    out.unsigned(0)
    out.unsigned(0)
    settings.foreach { (key, value) =>
      out.string(key)
      out.unsigned(1)
      out.string(value)
    }
    out.string("")
    out.string("")
    out.unsigned(2)
    out.unsigned(if compression == Compression.Lz4 then 1 else 0)
    out.string(statement.text)
    statement.parameters.zipWithIndex.foreach { (value, i) =>
      if value.length > 1048576 then throw ProtocolError("Parameter too large")
      out.string(s"ch4s$i")
      out.unsigned(2)
      out.string(Parameter.quote(value))
    }
    out.string("")
    endData(out, compression)
    out
  end query

  def cancel(socket: NativeSocket): Unit =
    val out = new BinaryOutput(1)
    out.unsigned(3)
    socket.send(out)

  private val empty =
    val raw = new BinaryOutput(256)
    Block.header(raw, 0, 0)
    raw

  private lazy val compressedEnd =
    val out = new BinaryOutput(256)
    Frames.write(out, empty)
    out

  def endData(out: BinaryOutput, compression: Compression): Unit =
    out.unsigned(2)
    out.string("")
    val raw = if compression == Compression.Lz4 then compressedEnd else empty
    out.checkSpace(raw.sizeInBytes)
    out.write(raw.bytes, 0, raw.sizeInBytes)

  private def read(socket: NativeSocket): Block =
    if socket.compression == Compression.Off then Block.read(socket.in, socket.limits)
    else
      val frames = new Frames.Reader(socket.in, socket.limits.maxBytes)
      val block  = Block.read(new BinaryInput(frames, socket.limits.maxBytes), socket.limits)
      if !frames.consumed then throw ProtocolError("Trailing data in compressed block")
      block

  def next(socket: NativeSocket, id: UUID): Option[Block] =
    val in = socket.in
    while true do
      socket.checkDeadline()
      in.resetLimit()
      in.unsigned() match
        case 1       =>
          in.string(4096)
          val block = read(socket)
          if block.fields.nonEmpty then return Some(block)
        case 2       => throw error(in, Some(id))
        case 3       =>
          var i = if socket.revision >= 54460 then 6 else 5
          while i > 0 do
            in.unsigned()
            i -= 1
        case 5       => return None
        case 6       =>
          in.unsigned()
          in.unsigned()
          in.unsigned()
          in.bool()
          in.unsigned()
          val _ = in.bool()
        case 7       => throw ProtocolError("WITH TOTALS requires a side result API")
        case 8       => throw ProtocolError("Extremes require a side result API")
        case 10 | 14 =>
          in.string(4096)
          val _ = Block.read(in, socket.limits)
        case 11      =>
          in.string(4096)
          val _ = in.string()
        case packet  => throw ProtocolError(s"Unsupported server packet $packet")
    throw ProtocolError("Unreachable state")
  end next
