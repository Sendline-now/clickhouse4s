package clickhouse4s

import java.io.IOException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger

import scala.util.Using
import scala.util.control.NonFatal
import scala.concurrent.duration.*

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{Field, RowDecoder}

final class Cluster private[clickhouse4s] (nodes: Vector[Backend], probeTimeout: FiniteDuration = 1.second) extends Backend:
  require(probeTimeout > Duration.Zero)
  def withProbeTimeout(timeout: FiniteDuration): Cluster = new Cluster(nodes, timeout)

  private[clickhouse4s] def open(): ConnectionPool =
    var pools = Vector.empty[ConnectionPool]
    try
      nodes.foreach(node => pools :+= node.open())
      new ClusterPool(pools, probeTimeout)
    catch
      case NonFatal(error) =>
        pools.foreach { pool =>
          try pool.close()
          catch case NonFatal(other) => error.addSuppressed(other)
        }
        throw error

private final class ClusterPool(pools: Vector[ConnectionPool], probeTimeout: FiniteDuration) extends ConnectionPool:
  private val next       = new AtomicInteger()
  def session(): Session = new RoutingSession(pools, Math.floorMod(next.getAndIncrement(), pools.size), probeTimeout)
  def close(): Unit      =
    Using.Manager { use => pools.foreach(pool => use(pool)) }.get

private final class RoutingSession(pools: Vector[ConnectionPool], start: Int, probeTimeout: FiniteDuration) extends Session:
  private var lease                = Option.empty[Session]
  private var probing              = 0L
  override def stats: SessionStats =
    val counters = lease.fold(SessionStats())(_.stats)
    counters.copy(poolWaitNanos = counters.poolWaitNanos + probing)

  private def select(deadline: Option[Deadline]): ConnectionPool =
    val before = System.nanoTime()
    try
      var i = 0
      while i < pools.length do
        val pool   = pools((start + i) % pools.length)
        val budget = deadline.fold(probeTimeout)(_.timeLeft.min(probeTimeout))
        if budget <= Duration.Zero then throw TimeoutException("Cluster selection timeout")
        try
          Using.resource(pool.session())(_.ping(budget))
          return pool
        catch case _: IOException | _: TimeoutException if i + 1 < pools.length => i += 1
      throw IllegalStateException("Empty cluster")
    finally probing = System.nanoTime() - before

  private def route[A](options: QueryOptions)(f: (Session, QueryOptions) => A): A =
    val deadline  = options.timeout.map(_.fromNow)
    val pool      = select(deadline)
    val remaining = deadline.map(_.timeLeft)
    if remaining.exists(_ <= Duration.Zero) then throw TimeoutException("Cluster selection timeout")
    val session   = pool.session()
    lease = Some(session)
    f(session, options.copy(timeout = remaining))

  def ping(timeout: FiniteDuration): Unit                                                                                               =
    val _ = select(Some(timeout.fromNow))
  def prepare[A](table: Table[A], options: QueryOptions): Vector[Field]                                                                 = route(options)(_.prepare(table, _))
  def execute(statement: Statement, options: QueryOptions): CommandResult                                                               = route(options)(_.execute(statement, _))
  def query[A](statement: Statement, decoder: RowDecoder[A], naming: FieldNaming, options: QueryOptions): Cursor[A]                     =
    route(options)(_.query(statement, decoder, naming, _))
  def insert[A](table: Table[A], rows: Vector[A], options: InsertOptions, prepared: Option[Vector[Field]], maxBytes: Int): InsertResult =
    try route(options.query)((session, query) => session.insert(table, rows, options.copy(query = query), prepared, maxBytes))
    catch
      case NonFatal(error) if lease.isEmpty =>
        throw InsertFailure(options.query.queryId.getOrElse(java.util.UUID.randomUUID()), WriteOutcome.NotSent, error)
  def close(): Unit                                                                                                                     = lease.foreach(_.close())
