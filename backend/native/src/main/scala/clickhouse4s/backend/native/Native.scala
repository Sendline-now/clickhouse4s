package clickhouse4s.backend.native

import java.util.concurrent.TimeUnit
import java.security.cert.X509Certificate
import java.util.concurrent.TimeoutException
import java.util.concurrent.locks.ReentrantLock

import scala.concurrent.duration.*

import io.netty.channel.nio.NioIoHandler
import io.netty.handler.ssl.SslContextBuilder
import io.netty.channel.MultiThreadIoEventLoopGroup

import clickhouse4s.codec.native.BlockLimits
import clickhouse4s.{Backend, ConnectionPool, Secret, Session}

enum Compression:
  case Off, Lz4

final case class NativeSettings(
    host: String,
    port: Int = 9440,
    database: String = "default",
    user: String = "default",
    password: Secret = Secret.empty,
    tls: Boolean = true,
    poolSize: Int = 8,
    timeout: FiniteDuration = 30.seconds,
    trustedCertificate: Option[X509Certificate] = None,
    requestTimeout: FiniteDuration = 2.minutes,
    maxIdleTime: FiniteDuration = 1.minute,
    limits: BlockLimits = BlockLimits(),
    probeAfter: FiniteDuration = Duration.Zero,
    compression: Compression = Compression.Off,
    cancelTimeout: FiniteDuration = 500.millis
):
  require(cancelTimeout > Duration.Zero)
  require(probeAfter >= Duration.Zero && requestTimeout > Duration.Zero && maxIdleTime > Duration.Zero)
  require(tls || trustedCertificate.isEmpty)
  require(host.nonEmpty && port > 0 && port <= 65535 && poolSize > 0 && poolSize <= 4096)
  require(timeout.toMillis > 0 && timeout.toMillis <= Int.MaxValue)
  override def toString: String = s"NativeSettings($host,$port,tls=$tls,poolSize=$poolSize)"

final class Native(settings: NativeSettings) extends Backend:
  private[clickhouse4s] def open(): ConnectionPool = new NativePool(settings)

private final class Slot:
  var idleSince: Long              = 0L
  var socket: Option[NativeSocket] = None

private final class NativePool(val settings: NativeSettings) extends ConnectionPool:
  val tls                      = Option.when(settings.tls) {
    val builder = SslContextBuilder.forClient().endpointIdentificationAlgorithm("HTTPS")
    settings.trustedCertificate.foreach(cert => builder.trustManager(cert))
    builder.build()
  }
  val group                    = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory())
  private val lock             = new ReentrantLock(true)
  private val available        = lock.newCondition()
  private val slots            = Array.fill(settings.poolSize)(new Slot)
  private var free             = slots.length
  @volatile private var closed = false

  def session(): Session =
    ensureOpen()
    new NativeSession(this)

  private def ensureOpen(): Unit =
    if closed then throw IllegalStateException("Client closed")

  def take(deadline: Deadline): Slot =
    ensureOpen()
    lock.lockInterruptibly()
    try
      while free == 0 && !closed do
        if !available.await(deadline.timeLeft.toNanos, TimeUnit.NANOSECONDS)
        then throw TimeoutException("Native pool timeout")
      ensureOpen()
      free -= 1
      slots(free)
    finally lock.unlock()

  def release(slot: Slot): Unit =
    lock.lock()
    try
      if !closed
      then
        slot.idleSince = System.nanoTime()
        slots(free) = slot
        free += 1
        available.signal()
    finally lock.unlock()
    if closed then slot.socket.foreach(_.close())

  def close(): Unit =
    lock.lock()
    try
      if closed then return
      closed = true
      available.signalAll()
    finally lock.unlock()
    val _ = group.shutdownGracefully(0L, 2L, TimeUnit.SECONDS).syncUninterruptibly()
