package clickhouse4s.backend.native

import java.util.concurrent.TimeUnit
import java.security.cert.X509Certificate
import java.util.concurrent.TimeoutException
import java.util.concurrent.locks.ReentrantLock

import scala.concurrent.duration.*

import io.netty.channel.nio.NioIoHandler
import io.netty.handler.ssl.{SslContext, SslContextBuilder}
import io.netty.channel.MultiThreadIoEventLoopGroup

import clickhouse4s.codec.native.BlockLimits
import clickhouse4s.{Backend, ConnectionPool, QueryOptions, Secret, Session}

enum Compression:
  case Off, Lz4, Zstd

final case class SchemaCache(capacity: Int = 256, ttl: FiniteDuration = 1.minute):
  require(capacity > 0 && ttl > Duration.Zero)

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
    cancelTimeout: FiniteDuration = 500.millis,
    connectTimeout: Option[FiniteDuration] = None,
    defaults: QueryOptions = QueryOptions.empty,
    trustedCertificates: Vector[X509Certificate] = Vector.empty,
    sslContext: Option[SslContext] = None,
    schemaCache: Option[SchemaCache] = None
):
  def this(
      host: String,
      port: Int,
      database: String,
      user: String,
      password: Secret,
      tls: Boolean,
      poolSize: Int,
      timeout: FiniteDuration,
      trustedCertificate: Option[X509Certificate],
      requestTimeout: FiniteDuration,
      maxIdleTime: FiniteDuration,
      limits: BlockLimits,
      probeAfter: FiniteDuration,
      compression: Compression,
      cancelTimeout: FiniteDuration
  ) = this(
    host,
    port,
    database,
    user,
    password,
    tls,
    poolSize,
    timeout,
    trustedCertificate,
    requestTimeout,
    maxIdleTime,
    limits,
    probeAfter,
    compression,
    cancelTimeout,
    None,
    QueryOptions.empty,
    Vector.empty,
    None,
    None
  )
  @scala.annotation.targetName("copy")
  @scala.annotation.publicInBinary
  private[clickhouse4s] def legacyCopy(
      host: String,
      port: Int,
      database: String,
      user: String,
      password: Secret,
      tls: Boolean,
      poolSize: Int,
      timeout: FiniteDuration,
      trustedCertificate: Option[X509Certificate],
      requestTimeout: FiniteDuration,
      maxIdleTime: FiniteDuration,
      limits: BlockLimits,
      probeAfter: FiniteDuration,
      compression: Compression,
      cancelTimeout: FiniteDuration
  ): NativeSettings =
    copy(host, port, database, user, password, tls, poolSize, timeout, trustedCertificate, requestTimeout, maxIdleTime, limits, probeAfter, compression, cancelTimeout)

  require(cancelTimeout > Duration.Zero)
  require(probeAfter >= Duration.Zero && requestTimeout > Duration.Zero && maxIdleTime > Duration.Zero)
  defaults.validateDefaults()
  if compression == Compression.Zstd then clickhouse4s.codec.ZstdCodec.checkAvailable()
  require(connectTimeout.forall(t => t.toMillis > 0 && t.toMillis <= Int.MaxValue))
  require(tls || trustedCertificate.isEmpty && trustedCertificates.isEmpty && sslContext.isEmpty)
  require(sslContext.forall(_.isClient) && (sslContext.isEmpty || trustedCertificate.isEmpty && trustedCertificates.isEmpty))
  require(host.nonEmpty && port > 0 && port <= 65535 && poolSize > 0 && poolSize <= 4096)
  require(timeout.toMillis > 0 && timeout.toMillis <= Int.MaxValue)
  override def toString: String = s"NativeSettings($host,$port,tls=$tls,poolSize=$poolSize)"

object NativeSettings:
  @scala.annotation.targetName("apply")
  @scala.annotation.publicInBinary
  private[clickhouse4s] def legacyApply(
      host: String,
      port: Int,
      database: String,
      user: String,
      password: Secret,
      tls: Boolean,
      poolSize: Int,
      timeout: FiniteDuration,
      trustedCertificate: Option[X509Certificate],
      requestTimeout: FiniteDuration,
      maxIdleTime: FiniteDuration,
      limits: BlockLimits,
      probeAfter: FiniteDuration,
      compression: Compression,
      cancelTimeout: FiniteDuration
  ): NativeSettings = new NativeSettings(
    host,
    port,
    database,
    user,
    password,
    tls,
    poolSize,
    timeout,
    trustedCertificate,
    requestTimeout,
    maxIdleTime,
    limits,
    probeAfter,
    compression,
    cancelTimeout
  )

final class Native(settings: NativeSettings) extends Backend:
  private[clickhouse4s] def open(): ConnectionPool = new NativePool(settings)

private final class Slot:
  var inUse                        = 0
  var idleSince: Long              = 0L
  var socket: Option[NativeSocket] = None

private final class NativePool(val settings: NativeSettings) extends ConnectionPool:
  val tls                      = Option.when(settings.tls) {
    settings.sslContext.getOrElse {
      val builder = SslContextBuilder.forClient().endpointIdentificationAlgorithm("HTTPS")
      val chain   = settings.trustedCertificate.toVector ++ settings.trustedCertificates
      if chain.nonEmpty then
        val _ = builder.trustManager(chain*)
      builder.build()
    }
  }
  val schemas                  = settings.schemaCache.map(new SchemaStore(_))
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
      slots(free).inUse = slots.length - free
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

private final class SchemaStore(config: SchemaCache):
  import clickhouse4s.Table
  import clickhouse4s.codec.Field

  private val cache                                        = scala.collection.mutable.LinkedHashMap.empty[Table[?], (Deadline, Vector[Field])]
  def get(table: Table[?]): Option[Vector[Field]]          = synchronized {
    cache.get(table).collect { case (expiry, fields) if expiry.hasTimeLeft() => fields }
  }
  def update(table: Table[?], fields: Vector[Field]): Unit = synchronized {
    cache.remove(table)
    if cache.size >= config.capacity then
      val _ = cache.remove(cache.head._1)
    cache.update(table, config.ttl.fromNow -> fields)
  }
  def forget(table: Table[?]): Unit                        = synchronized {
    val _ = cache.remove(table)
  }
