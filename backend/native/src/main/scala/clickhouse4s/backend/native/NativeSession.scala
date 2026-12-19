package clickhouse4s.backend.native

import java.util.UUID
import java.io.IOException
import java.util.concurrent.TimeoutException

import scala.util.control.NonFatal
import scala.concurrent.duration.*

import clickhouse4s.*
import clickhouse4s.sql.Statement
import clickhouse4s.codec.native.Block
import clickhouse4s.codec.{BinaryOutput, CodecError, Field, Projection, RowDecoder}

private final class NativeSession(pool: NativePool) extends Session:
  private var waitNanos             = 0L
  private var usage                 = 0
  private var current               = Option.empty[NativeSocket]
  override def stats: SessionStats  =
    current.fold(SessionStats(waitNanos, usage, settings.poolSize)) { socket =>
      SessionStats(waitNanos, usage, settings.poolSize, socket.readRows, socket.readBytes, socket.writtenRows, socket.writtenBytes)
    }
  private var lease: Option[Slot]   = None
  private var reusable              = false
  private var reading: Option[UUID] = None
  private var boundary              = false
  private val settings              = pool.settings

  private def acquire(deadline: Deadline, idle: FiniteDuration, pingOnly: Boolean = false): NativeSocket =
    require(lease.isEmpty && idle > Duration.Zero)
    val before                = System.nanoTime()
    val slot                  = try pool.take(deadline)
    finally waitNanos = System.nanoTime() - before
    usage = slot.inUse
    lease = Some(slot)
    def fresh(): NativeSocket =
      slot.socket.foreach(_.close())
      val socket = new NativeSocket(pool, deadline)
      slot.socket = Some(socket)
      socket.connect()
      socket.configure(deadline, idle)
      if pingOnly then Packets.ping(socket)
      socket

    val age = System.nanoTime() - slot.idleSince
    slot.socket match
      case Some(socket) if socket.active && age < settings.maxIdleTime.toNanos && age < settings.probeAfter.toNanos && !pingOnly =>
        socket.configure(deadline, idle)
        socket
      case Some(socket) if socket.active && age < settings.maxIdleTime.toNanos                                                   =>
        socket.configure(deadline, idle.min(2.seconds))
        try
          Packets.ping(socket)
          socket.configure(deadline, idle)
          socket
        catch case _: IOException | _: TimeoutException if deadline.hasTimeLeft() => fresh()
      case _                                                                                                                     => fresh()
  end acquire

  private def nextBlock(socket: NativeSocket, id: UUID): Option[Block] =
    boundary = false
    try
      val result = Packets.next(socket, id)
      boundary = true
      reusable = result.isEmpty
      result
    catch
      case e: ServerError =>
        reusable = true
        throw e

  private def stop(socket: NativeSocket, id: UUID): Unit =
    try
      socket.configure(settings.cancelTimeout.fromNow, settings.cancelTimeout)
      Packets.cancel(socket)
      if boundary
      then
        socket.in.bound(8 * 1024 * 1024)
        try
          while Packets.next(socket, id).nonEmpty do ()
          reusable = true
        catch case _: ServerError => reusable = true
        finally socket.in.unbound()
    catch
      case _: InterruptedException => Thread.currentThread().interrupt()
      case NonFatal(_)             => ()

  def close(): Unit =
    lease.foreach { slot =>
      lease = None
      if !reusable then reading.foreach(id => slot.socket.foreach(stop(_, id)))
      if !reusable
      then
        slot.socket.foreach(_.close())
        slot.socket = None
      pool.release(slot)
    }

  def ping(timeout: FiniteDuration): Unit =
    require(timeout > Duration.Zero)
    acquire(timeout.fromNow, timeout, pingOnly = true)
    reusable = true

  private def start(id: UUID, statement: Statement, options: QueryOptions, json: Boolean = false): NativeSocket =
    val deadline = options.timeout.getOrElse(settings.requestTimeout).fromNow
    val params   = if json then options.wireSettings :+ ("output_format_native_write_json_as_string" -> "1") else options.wireSettings
    val request  = Packets.query(id, settings.user, statement, params, settings.compression, options.trace)
    val socket   = acquire(deadline, options.idleTimeout.getOrElse(settings.timeout))
    socket.resetStats()
    current = Some(socket)
    socket.send(request)
    socket

  def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, inputOptions: QueryOptions): Cursor[A] =
    val options = inputOptions.withDefaults(settings.defaults)
    val id      = options.queryId.getOrElse(UUID.randomUUID())
    val socket  = start(id, statement, options, decoder.fields.exists(_.dataType.hasJson))
    reading = Some(id)
    boundary = true
    socket.allowTotals = statement.totals
    new NativeCursor(socket, decoder, naming, () => nextBlock(socket, id))

  def execute(statement: Statement, inputOptions: QueryOptions): CommandResult =
    val options = inputOptions.withDefaults(settings.defaults)
    val id      = options.queryId.getOrElse(UUID.randomUUID())
    val socket  = start(id, statement, options)
    reading = Some(id)
    socket.useRequestDeadline()
    while nextBlock(socket, id).nonEmpty do ()
    CommandResult(id)

  private def describe[A](table: Table[A], options: QueryOptions): (NativeSocket, Vector[Field]) =
    val id     = UUID.randomUUID()
    val socket = start(id, new Statement(s"DESCRIBE TABLE ${table.name.quoted}", Vector.empty), options)
    socket -> InsertSchema.read(socket, id, table)

  def prepare[A](table: Table[A], inputOptions: QueryOptions): Vector[Field] =
    val options = inputOptions.withDefaults(settings.defaults)
    val _       = table.target
    val fields  = describe(table, options)._2
    reusable = true
    pool.schemas.foreach(_.update(table, fields))
    fields

  private def encode[A](table: Table[A], rows: Vector[A], fields: Vector[Field], maxBytes: Int): BinaryOutput =
    val limit = settings.limits.maxBytes.min(maxBytes)
    val plain = settings.compression == Compression.Off
    val data  = if plain then BinaryOutput.sized(limit, maxBytes < Int.MaxValue, fields, rows.length) else new BinaryOutput(limit, maxBytes < Int.MaxValue)
    data.unsigned(2)
    data.string("")
    if plain then Block.write(data, fields, table.encoder, rows, settings.limits)
    else
      val raw = BinaryOutput.sized(limit, maxBytes < Int.MaxValue, fields, rows.length)
      Block.write(raw, fields, table.encoder, rows, settings.limits)
      Frames.write(data, raw, settings.compression)
    Packets.endData(data, settings.compression)
    data

  def insert[A](table: Table[A], rows: Vector[A], inputOptions: InsertOptions, prepared: Option[Vector[Field]], maxBytes: Int): InsertResult =
    val options = inputOptions.copy(query = inputOptions.query.withDefaults(settings.defaults))
    val id      = options.query.queryId.getOrElse(UUID.randomUUID())
    var sent    = false
    try
      val writeSettings = options.settings
      if rows.length > settings.limits.maxRows && maxBytes < Int.MaxValue then throw new clickhouse4s.codec.BatchOverflow
      require(rows.length <= settings.limits.maxRows, "Batch too large")
      val sql           = new Statement(s"INSERT INTO ${table.target} VALUES", Vector.empty)
      val known         = prepared.orElse(pool.schemas.flatMap(_.get(table)))
      val early         = known.flatMap { layout =>
        try Some(layout -> encode(table, rows, layout, maxBytes))
        catch case _: CodecError if prepared.isEmpty => None
      }
      val described     = if early.isEmpty then Some(describe(table, options.query)) else None
      val fields        = early.fold(described.get._2)(_._1)
      val encoded       = early.fold(encode(table, rows, fields, maxBytes))(_._2)
      val request       = Packets.query(id, settings.user, sql, writeSettings, settings.compression, options.query.trace)
      val socket        = described match
        case Some((existing, _)) => existing
        case None                =>
          val deadline = options.query.timeout.getOrElse(settings.requestTimeout).fromNow
          acquire(deadline, options.query.idleTimeout.getOrElse(settings.timeout))
      socket.resetStats()
      current = Some(socket)
      socket.send(request)
      val sample        = Packets.next(socket, id).getOrElse(throw ProtocolError("Expected insert sample"))
      val changed       = sample.fields != fields
      if sample.rows != 0 || changed && (described.isDefined || !table.accepts(sample.fields)) then throw CodecError("Insert sample differs from DESCRIBE")
      val data          = if changed then encode(table, rows, sample.fields, maxBytes) else encoded
      if described.isDefined || changed then pool.schemas.foreach(_.update(table, sample.fields))
      socket.checkDeadline()
      sent = true
      socket.send(data)
      socket.useRequestDeadline()
      if nextBlock(socket, id).nonEmpty then throw ProtocolError("Unexpected result after insert")
      InsertResult(Some(id), rows.length.toLong)
    catch
      case e: ServerError =>
        pool.schemas.foreach(_.forget(table))
        throw InsertFailure(id, if sent then e.afterDispatch else WriteOutcome.NotSent, e)
      case NonFatal(e)    =>
        pool.schemas.foreach(_.forget(table))
        throw InsertFailure(id, if sent then WriteOutcome.Unknown else WriteOutcome.NotSent, e)
  end insert

private final class NativeCursor[A](socket: NativeSocket, decoder: RowDecoder[A], naming: FieldNaming, fetch: () => Option[Block]) extends Cursor[A]:
  private var summary                   = Option.empty[A]
  override def totals: Option[A]        = summary
  private var fields                    = Vector.empty[Field]
  private var projection: Projection[A] = scala.compiletime.uninitialized
  private var block: Block              = scala.compiletime.uninitialized
  private var index                     = 0
  private var done                      = false

  def takeChunk(limit: Int): Vector[A] = Vector.fill(math.min(limit, available))(next())

  private def available: Int = if block == null then 0 else block.rows - index

  def hasNext: Boolean =
    if !done then socket.checkDeadline()
    while !done && available == 0 do
      fetch() match
        case None       =>
          if fields.isEmpty then throw ProtocolError("Missing result header")
          socket.totals.foreach { block =>
            if block.rows != 1 || block.fields != fields then throw ProtocolError("Invalid totals block")
            summary = Some(projection.at(block.columns, 0))
          }
          socket.totals = None
          done = true
        case Some(next) =>
          if fields.isEmpty
          then
            fields = next.fields
            projection = decoder.bind(fields, naming.apply)
          else if next.fields != fields then throw CodecError("Result header changed")
          block = next
          index = 0
    !done

  def next(): A =
    if !hasNext then throw new java.util.NoSuchElementException("End of result")
    val row = projection.at(block.columns, index)
    index += 1
    row
