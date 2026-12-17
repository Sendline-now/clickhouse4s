package clickhouse4s.backend.native

import java.io.{IOException, InputStream}
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit, TimeoutException}

import scala.concurrent.duration.*

import io.netty.bootstrap.Bootstrap
import io.netty.handler.ssl.SslHandler
import io.netty.util.concurrent.Future
import io.netty.buffer.{ByteBuf, Unpooled}
import io.netty.channel.socket.nio.NioSocketChannel
import io.netty.channel.{Channel, ChannelHandlerContext, ChannelInboundHandlerAdapter, ChannelInitializer, ChannelOption}

import clickhouse4s.codec.{BinaryInput, BinaryOutput}

private final class NativeSocket(pool: NativePool, initial: Deadline) extends AutoCloseable:
  private val settings                               = pool.settings
  private val connectTimeout                         = settings.connectTimeout.getOrElse(settings.timeout)
  private val inbox                                  = new Inbox
  private val connection                             = new Bootstrap()
    .group(pool.group)
    .channel(classOf[NioSocketChannel])
    .option(ChannelOption.AUTO_READ, java.lang.Boolean.FALSE)
    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, Int.box(connectTimeout.toMillis.toInt))
    .handler(new ChannelInitializer[Channel]:
      def initChannel(ch: Channel): Unit =
        pool.tls.foreach { ssl =>
          val handler    = ssl.newHandler(ch.alloc(), settings.host, settings.port)
          val parameters = handler.engine().getSSLParameters
          parameters.setEndpointIdentificationAlgorithm("HTTPS")
          handler.engine().setSSLParameters(parameters)
          handler.setHandshakeTimeoutMillis(connectTimeout.toMillis)
          val _          = ch.pipeline().addLast(handler)
        }
        val _ = ch.pipeline().addLast(inbox))
    .connect(settings.host, settings.port)
  private val channel                                = connection.channel()
  private val source                                 = new Source(channel, inbox, initial, settings.timeout)
  val in                                             = new BinaryInput(source, settings.limits.maxBytes)
  val compression                                    = settings.compression
  var readRows, readBytes, writtenRows, writtenBytes = 0L
  var allowTotals                                    = false
  var totals                                         = Option.empty[clickhouse4s.codec.native.Block]
  def resetStats(): Unit                             =
    allowTotals = false
    totals = None
    readRows = 0
    readBytes = 0
    writtenRows = 0
    writtenBytes = 0
  var revision                                       = 0

  val limits                                                    = settings.limits
  def configure(deadline: Deadline, idle: FiniteDuration): Unit =
    source.deadline = deadline
    source.idle = idle

  def checkDeadline(): Unit = source.checkDeadline()

  def useRequestDeadline(): Unit = source.idle = source.deadline.timeLeft

  private def await(future: Future[?]): Unit =
    if !future.await(source.waitNanos, TimeUnit.NANOSECONDS) then throw TimeoutException("Native I/O timeout")
    if !future.isSuccess then throw IOException("Native I/O failed", future.cause())
    checkDeadline()

  def connect(): Unit =
    configure(initial.timeLeft.min(connectTimeout).fromNow, connectTimeout)
    await(connection)
    if settings.tls then await(channel.pipeline().get(classOf[SslHandler]).handshakeFuture())
    revision = Packets.hello(this, settings)

  def send(out: BinaryOutput): Unit =
    checkDeadline()
    await(channel.writeAndFlush(Unpooled.wrappedBuffer(out.bytes, 0, out.sizeInBytes)))
  def active: Boolean               = channel.isActive
  def close(): Unit                 =
    val _ = channel.close()

private enum Event:
  case Bytes(data: Array[Byte])
  case Continue, End
  case Failure(error: Throwable)

private final class Inbox extends ChannelInboundHandlerAdapter:
  val queue                                                            = new LinkedBlockingQueue[Event]()
  override def channelRead(ctx: ChannelHandlerContext, msg: Any): Unit =
    val buf = msg.asInstanceOf[ByteBuf]
    try
      val bytes = new Array[Byte](buf.readableBytes())
      buf.readBytes(bytes)
      queue.put(Event.Bytes(bytes))
    finally
      val _ = buf.release()

  override def channelReadComplete(ctx: ChannelHandlerContext): Unit               = queue.put(Event.Continue)
  override def channelInactive(ctx: ChannelHandlerContext): Unit                   = queue.put(Event.End)
  override def exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable): Unit =
    queue.put(Event.Failure(cause))
    val _ = ctx.close()

private final class Source(channel: Channel, inbox: Inbox, var deadline: Deadline, var idle: FiniteDuration) extends InputStream:
  private var current = Array.emptyByteArray
  private var pos     = 0
  private var demand  = true

  def checkDeadline(): Unit =
    if deadline.isOverdue() then throw TimeoutException("Native request deadline exceeded")

  def waitNanos: Long =
    checkDeadline()
    math.min(deadline.timeLeft.toNanos, idle.toNanos)

  private def ready(): Boolean =
    while pos == current.length do
      if demand
      then
        channel.read()
        demand = false
      val event = inbox.queue.poll(waitNanos, TimeUnit.NANOSECONDS)
      if event == null then throw TimeoutException("Timed out reading Native response")
      event match
        case Event.Bytes(data)    =>
          current = data
          pos = 0
        case Event.Continue       => demand = true
        case Event.End            => return false
        case Event.Failure(cause) => throw IOException("Native channel failed", cause)
    true

  override def read(): Int =
    if !ready() then -1
    else
      pos += 1
      current(pos - 1) & 255

  override def read(buffer: Array[Byte], start: Int, length: Int): Int =
    if length == 0 then 0
    else if !ready() then -1
    else
      val amount = math.min(length, current.length - pos)
      System.arraycopy(current, pos, buffer, start, amount)
      pos += amount
      amount
