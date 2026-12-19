package clickhouse4s.backend.http

import java.util.UUID
import java.io.{IOException, InputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicBoolean
import java.net.{ConnectException, NoRouteToHostException, UnknownHostException}
import java.util.concurrent.{ScheduledThreadPoolExecutor, Semaphore, TimeUnit, TimeoutException}

import scala.concurrent.duration.*
import scala.util.control.NonFatal

import clickhouse4s.*
import clickhouse4s.sql.Statement
import clickhouse4s.codec.rowbinary.RowBinary
import clickhouse4s.codec.{BinaryOutput, Bytes, CodecError, Field, RowDecoder}

object Http:
  def apply(settings: HttpSettings, transport: HttpTransport): Backend = new Backend:
    def open(): ConnectionPool = new HttpPool(settings, transport, () => ())

  def apply(settings: HttpSettings, managed: ManagedTransport): Backend = new Backend:
    def open(): ConnectionPool =
      val transport = managed.acquire(settings)
      new HttpPool(settings, transport, () => transport.close())

private final class TransportFailure(val beforeConnect: Boolean) extends IOException(
      if beforeConnect then "HTTP connection failed before dispatch" else "HTTP exchange failed"
    )

private object TransportFailure:
  def protect[A](body: => A): A =
    try body
    catch
      case e: TransportFailure => throw e
      case _: TimeoutException => throw TimeoutException("HTTP transport timeout")
      case NonFatal(e)         =>
        @scala.annotation.tailrec
        def refused(cause: Throwable, depth: Int): Boolean = cause match
          case _: ConnectException | _: NoRouteToHostException | _: UnknownHostException => true
          case _ if depth > 0 && cause.getCause != null                                  => refused(cause.getCause, depth - 1)
          case _                                                                         => false
        throw new TransportFailure(refused(e, 12))

private final class HttpPool(val settings: HttpSettings, val transport: HttpTransport, release: () => Unit) extends ConnectionPool:
  private val closed = new AtomicBoolean()
  private val timers = new ScheduledThreadPoolExecutor(1)
  timers.setRemoveOnCancelPolicy(true)
  private val leases = new Semaphore(settings.maxConcurrent, true)

  def session(): Session =
    if closed.get() then throw IllegalStateException("Client closed")
    new HttpSession(this)

  def acquire(deadline: Deadline): Unit =
    if !leases.tryAcquire(deadline.timeLeft.toNanos, TimeUnit.NANOSECONDS) then throw PoolTimeout("HTTP pool timeout")

  def inUse: Int       = settings.maxConcurrent - leases.availablePermits()
  def giveBack(): Unit = leases.release()

  def await[A](handle: HttpExchange, deadline: Deadline, idle: Option[FiniteDuration])(op: => A): A =
    val budget        = deadline.timeLeft
    if budget <= Duration.Zero then throw TimeoutException("HTTP request deadline exceeded")
    val limit         = idle.fold(budget)(_.min(budget))
    val owner         = Thread.currentThread()
    val expires       = limit.fromNow
    val active        = new AtomicBoolean(true)
    val tick          = limit.min(25.millis).toNanos
    val alarm         = timers.scheduleAtFixedRate(
      new Runnable:
        def run(): Unit =
          if (owner.isInterrupted || expires.isOverdue()) && active.compareAndSet(true, false) then handle.abort()
      ,
      tick,
      tick,
      TimeUnit.NANOSECONDS
    )
    def check(): Unit =
      if !active.compareAndSet(true, false) || expires.isOverdue()
      then
        if owner.isInterrupted then throw InterruptedException("HTTP exchange interrupted")
        throw TimeoutException(if limit < budget then "HTTP response body idle timeout" else "HTTP request deadline exceeded")
    try
      val result =
        try TransportFailure.protect(op)
        catch
          case NonFatal(error) =>
            check()
            throw error
      check()
      result
    finally
      active.set(false)
      val _ = alarm.cancel(false)

  def close(): Unit =
    if closed.compareAndSet(false, true)
    then
      timers.shutdown()
      release()

private final class HttpSession(pool: HttpPool) extends Session:
  private val settings             = pool.settings
  private var waitNanos            = 0L
  private var usage                = 0
  private var summary              = Option.empty[String]
  override def stats: SessionStats =
    val measurements = SessionStats(waitNanos, usage, settings.maxConcurrent)
    summary.fold(measurements) { json =>
      def counter(name: String): Long =
        val key   = "\"" + name + "\""
        val index = json.indexOf(key)
        if index < 0 then 0L
        else json.substring(index + key.length).dropWhile(c => c == ':' || c == '"' || c.isWhitespace).takeWhile(_.isDigit).toLongOption.getOrElse(0L)
      measurements.copy(
        readRows = counter("read_rows"),
        readBytes = counter("read_bytes"),
        writtenRows = counter("written_rows"),
        writtenBytes = counter("written_bytes")
      )
    }

  private var acquired  = false
  private var completed = false
  private var decoded   = Option.empty[InputStream]
  private var exchange  = Option.empty[HttpExchange]
  private var deadline  = settings.requestTimeout.fromNow
  private var idle      = settings.idleTimeout

  private def begin(options: QueryOptions): Unit =
    require(!acquired, "Session already started")
    deadline = options.timeout.getOrElse(settings.requestTimeout).fromNow
    idle = options.idleTimeout.getOrElse(settings.idleTimeout)
    require(idle > Duration.Zero)
    val before = System.nanoTime()
    try pool.acquire(deadline)
    finally
      waitNanos = System.nanoTime() - before
      usage = pool.inUse
    acquired = true

  private def release(): Unit =
    val stream  = decoded
    decoded = None
    val current = exchange
    exchange = None
    current.foreach { handle =>
      try
        if !completed then TransportFailure.protect(handle.abort())
      finally
        try stream.foreach(_.close())
        finally TransportFailure.protect(handle.close())
    }

  def close(): Unit =
    try release()
    finally
      if acquired
      then
        acquired = false
        pool.giveBack()

  private def start(request: HttpRequest, id: UUID, sent: () => Unit = () => ()): (HttpResponseHead, InputStream) =
    val handle = TransportFailure.protect(pool.transport.open(request))
    exchange = Some(handle)
    completed = false
    if deadline.isOverdue() then throw TimeoutException("HTTP request deadline exceeded")
    val head   =
      try pool.await(handle, deadline, None)(handle.response())
      catch
        case e: TransportFailure if e.beforeConnect => throw e
        case NonFatal(e)                            =>
          sent()
          throw e
    sent()
    summary = head.single("X-ClickHouse-Summary").filter(_.length <= 16384)
    val source = new BodySource(max => pool.await(handle, deadline, Some(idle))(handle.read(max)))
    val body   = head.single("Content-Encoding").map(_.toLowerCase(java.util.Locale.ROOT)).getOrElse("identity") match
      case "identity"                                            => source
      case encoding if encoding == settings.compression.encoding =>
        val stream = if encoding == "gzip" then new java.util.zip.GZIPInputStream(source, 32768)
        else clickhouse4s.codec.ZstdCodec.stream(source)
        val input  = new java.io.BufferedInputStream(stream, 32768):
          override def available(): Int = count - pos
        decoded = Some(input)
        input
      case _                                                     => throw ProtocolError("Unsupported HTTP content encoding")
    val code   = head.single("X-ClickHouse-Exception-Code")
    if code.isDefined || head.status != 200
    then
      code.flatMap(_.toIntOption) match
        case Some(n) => throw HttpError(id, n, new String(body.readNBytes(16384), UTF_8))
        case None    => throw IOException(s"Unexpected ClickHouse HTTP status ${head.status}")
    head -> body
  end start

  private def readBody(request: HttpRequest, id: UUID): CheckedBody =
    val (head, body) = start(request, id)
    if !head.single("X-ClickHouse-Format").contains(Request.format) then throw ProtocolError("Unexpected response format")
    val tag          = head
      .single("X-ClickHouse-Exception-Tag")
      .getOrElse(
        throw ProtocolError("Missing X-ClickHouse-Exception-Tag. HTTP reads require ClickHouse 25.12+ and an unfiltered response header")
      )
    new CheckedBody(body, tag, id)

  def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, inputOptions: QueryOptions): Cursor[A] =
    if statement.totals then throw ProtocolError("WITH TOTALS requires Native TCP")
    val options    = inputOptions.withDefaults(settings.defaults)
    val id         = options.queryId.getOrElse(UUID.randomUUID())
    val params     = if decoder.fields.exists(_.dataType.hasJson) then options.wireSettings :+ ("output_format_binary_write_json_as_string" -> "1") else options.wireSettings
    val request    = Request(settings, id, statement, params, read = true, trace = options.trace)
    begin(options)
    val input      = readBody(request, id)
    val rows       = new RowBinary(input, settings.limits)
    val projection = decoder.bind(rows.fields, naming.apply)
    new Cursor[A]:
      def hasNext: Boolean                 =
        if !completed
        then
          if deadline.isOverdue() then throw TimeoutException("HTTP request deadline exceeded")
          completed = !rows.hasNext
        !completed
      def takeChunk(limit: Int): Vector[A] =
        val chunk = Vector.newBuilder[A]
        chunk += next()
        var size  = 1
        while size < limit && input.buffered {
            chunk += rows.read(projection)
            ()
          }
        do size += 1
        chunk.result()
      def next(): A                        =
        if !hasNext then throw new java.util.NoSuchElementException("End of result")
        rows.read(projection)

  def ping(timeout: FiniteDuration): Unit =
    val cursor = query(new Statement("SELECT toInt32(1)", Vector.empty), summon[RowDecoder[Int]], FieldNaming.exact, QueryOptions(timeout = Some(timeout)))
    if !cursor.hasNext || cursor.next() != 1 || cursor.hasNext then throw ProtocolError("Invalid HTTP ping response")

  private def empty(body: InputStream): Unit =
    if body.read() != -1 then throw ProtocolError("Unexpected result for command")
    completed = true

  def execute(statement: Statement, inputOptions: QueryOptions): CommandResult =
    val options      = inputOptions.withDefaults(settings.defaults)
    val id           = options.queryId.getOrElse(UUID.randomUUID())
    val request      = Request(settings, id, statement, options.wireSettings, read = false, trace = options.trace)
    begin(options)
    val (head, body) = start(request, id)
    head.single("X-ClickHouse-Exception-Tag") match
      case None      => empty(body)
      case Some(tag) =>
        val input = new CheckedBody(body, tag, id)
        while input.read() != -1 do ()
        completed = true
    CommandResult(id)

  private def describe[A](table: Table[A], options: QueryOptions): Vector[Field] =
    val metadataId                = UUID.randomUUID()
    val describe                  = new Statement(s"DESCRIBE TABLE ${table.name.quoted}", Vector.empty)
    val request                   = Request(settings, metadataId, describe, options.wireSettings, read = true, trace = options.trace)
    val metadata                  = new RowBinary(readBody(request, metadataId), settings.limits)
    val schema                    = new InsertSchema(table)
    def column(name: String): Int =
      val index = metadata.fields.indexWhere(_.name == name)
      if index < 0 then throw CodecError(s"Missing DESCRIBE column $name")
      index
    val nameIndex                 = column("name")
    val kindIndex                 = column("default_type")
    val typeIndex                 = column("type")
    while metadata.hasNext do
      metadata.advance()
      schema.add(metadata(nameIndex).asInstanceOf[Bytes].utf8, metadata(kindIndex).asInstanceOf[Bytes].utf8, metadata(typeIndex).asInstanceOf[Bytes].utf8)
    completed = true
    release()
    schema.result()
  end describe

  def prepare[A](table: Table[A], inputOptions: QueryOptions): Vector[Field] =
    val options = inputOptions.withDefaults(settings.defaults)
    val _       = table.target
    begin(options)
    describe(table, options)

  def insert[A](table: Table[A], rows: Vector[A], inputOptions: InsertOptions, prepared: Option[Vector[Field]], maxBytes: Int): InsertResult =
    val options = inputOptions.copy(query = inputOptions.query.withDefaults(settings.defaults))
    val id      = options.query.queryId.getOrElse(UUID.randomUUID())
    var sent    = false
    try
      val params = if table.encoder.fields.exists(_.dataType.hasJson) then options.settings :+ ("input_format_binary_read_json_as_string" -> "1") else options.settings
      val prefix = s"INSERT INTO ${table.target} FORMAT ${Request.format}\n"
      val fields = prepared.getOrElse {
        begin(options.query)
        describe(table, options.query)
      }
      val out    = BinaryOutput.sized(settings.limits.maxBytes.min(maxBytes), maxBytes < Int.MaxValue, fields, rows.length)
      out.raw(prefix.getBytes(UTF_8))
      RowBinary.write(out, fields, table.encoder, rows)
      val write  = Request(settings, id, new Statement("", Vector.empty), params, read = false, insert = Some(new Bytes(out.toByteArray)), trace = options.query.trace)
      if !acquired then begin(options.query)
      empty(start(write, id, sent = () => sent = true)._2)
      release()
      InsertResult(Some(id), rows.length.toLong)
    catch
      case e: ServerError => throw InsertFailure(id, if sent then e.afterDispatch else WriteOutcome.NotSent, e)
      case NonFatal(e)    => throw InsertFailure(id, if sent then WriteOutcome.Unknown else WriteOutcome.NotSent, e)
  end insert

private final class BodySource(load: Int => Option[Bytes]) extends InputStream:
  private var bytes                     = Array.emptyByteArray
  private var pos                       = 0
  private var done                      = false
  private var checkpoint                = 0
  override def markSupported(): Boolean = true
  override def mark(limit: Int): Unit   = checkpoint = pos
  override def reset(): Unit            = pos = checkpoint
  override def available(): Int         = bytes.length - pos

  override def read(): Int =
    if !done && pos == bytes.length
    then
      load(32768) match
        case Some(chunk) =>
          if chunk.length == 0 || chunk.length > 32768 then throw ProtocolError("Invalid transport chunk")
          bytes = chunk.data
          pos = 0
        case None        => done = true
    if done then -1
    else
      pos += 1
      bytes(pos - 1) & 255

  override def read(dest: Array[Byte], offset: Int, length: Int): Int =
    if length == 0 then return 0
    val b     = read()
    if b < 0 then return -1
    dest(offset) = b.toByte
    val count = math.min(length - 1, available())
    System.arraycopy(bytes, pos, dest, offset + 1, count)
    pos += count
    count + 1
