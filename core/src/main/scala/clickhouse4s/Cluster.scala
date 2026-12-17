package clickhouse4s

import java.io.IOException
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{ScheduledThreadPoolExecutor, TimeUnit, TimeoutException}

import scala.util.Using
import scala.util.control.NonFatal
import scala.concurrent.duration.*

import clickhouse4s.sql.Statement
import clickhouse4s.codec.{Field, RowDecoder}

final class Cluster private[clickhouse4s] (nodes: Vector[Backend], probeTimeout: FiniteDuration = 1.second, checkInterval: FiniteDuration = 5.seconds) extends Backend:
  require(probeTimeout > Duration.Zero && checkInterval > Duration.Zero)
  def withProbeTimeout(timeout: FiniteDuration): Cluster   = new Cluster(nodes, timeout, checkInterval)
  def withCheckInterval(interval: FiniteDuration): Cluster = new Cluster(nodes, probeTimeout, interval)

  private[clickhouse4s] def open(): ConnectionPool =
    var pools = Vector.empty[ConnectionPool]
    try
      nodes.foreach(node => pools :+= node.open())
      new ClusterPool(pools, probeTimeout, checkInterval)
    catch
      case NonFatal(error) =>
        pools.foreach { pool =>
          try pool.close()
          catch case NonFatal(other) => error.addSuppressed(other)
        }
        throw error

private final class ClusterNode(val pool: ConnectionPool):
  @volatile var checkedAt = 0L
  @volatile var checked   = false
  @volatile var down      = false
  val probing             = new AtomicBoolean()

private final class ClusterPool(pools: Vector[ConnectionPool], val probeTimeout: FiniteDuration, checkInterval: FiniteDuration) extends ConnectionPool:
  private val next             = new AtomicInteger()
  private val nodes            = pools.map(new ClusterNode(_))
  private val timer            = new ScheduledThreadPoolExecutor(
    1,
    (task: Runnable) => {
      val thread = new Thread(task, "clickhouse4s-cluster")
      thread.setDaemon(true)
      thread
    }
  )
  @volatile private var closed = false

  def session(): Session = new RoutingSession(this, nodes, Math.floorMod(next.getAndIncrement(), nodes.size))

  def recent(node: ClusterNode): Boolean = node.checked && System.nanoTime() - node.checkedAt < checkInterval.toNanos

  def alive(node: ClusterNode): Unit =
    node.checkedAt = System.nanoTime()
    node.checked = true
    node.down = false

  def suspect(node: ClusterNode): Unit = node.checked = false

  def failed(node: ClusterNode): Unit =
    node.checked = false
    node.down = true
    schedule(node)

  def probe(node: ClusterNode, timeout: FiniteDuration): Unit = Using.resource(node.pool.session())(_.ping(timeout))

  private def schedule(node: ClusterNode): Unit =
    if !closed && node.probing.compareAndSet(false, true) then
      try
        val _ = timer.schedule((() => check(node)): Runnable, checkInterval.toNanos, TimeUnit.NANOSECONDS)
      catch case NonFatal(_) => node.probing.set(false)

  private def check(node: ClusterNode): Unit =
    val healthy =
      try
        probe(node, probeTimeout)
        true
      catch
        case _: PoolTimeout => true
        case NonFatal(_)    => false
    node.probing.set(false)
    if healthy then alive(node)
    else if node.down then schedule(node)

  def close(): Unit =
    closed = true
    val _ = timer.shutdownNow()
    Using.Manager { use => pools.foreach(pool => use(pool)) }.get

private object RoutingSession:
  def unreachable(error: Throwable): Boolean = error match
    case _: PoolTimeout                       => false
    case _: IOException | _: TimeoutException => true
    case failure: InsertFailure               => unreachable(failure.underlying)
    case _                                    => false

private final class RoutingSession(cluster: ClusterPool, nodes: Vector[ClusterNode], start: Int) extends Session:
  private var lease                = Option.empty[Session]
  private var probing              = 0L
  override def stats: SessionStats =
    val counters = lease.fold(SessionStats())(_.stats)
    counters.copy(poolWaitNanos = counters.poolWaitNanos + probing)

  private def budget(deadline: Option[Deadline]): FiniteDuration =
    val left = deadline.fold(cluster.probeTimeout)(_.timeLeft.min(cluster.probeTimeout))
    if left <= Duration.Zero then throw TimeoutException("Cluster selection timeout")
    left

  private def select(deadline: Option[Deadline], forced: Boolean): ClusterNode =
    val before     = System.nanoTime()
    val rotated    = Vector.tabulate(nodes.length)(i => nodes((start + i) % nodes.length))
    val candidates = rotated.filterNot(_.down) ++ rotated.filter(_.down)
    try
      var i      = 0
      var chosen = Option.empty[ClusterNode]
      while chosen.isEmpty do
        val node = candidates(i)
        if !forced && cluster.recent(node) then chosen = Some(node)
        else
          try
            cluster.probe(node, budget(deadline))
            cluster.alive(node)
            chosen = Some(node)
          catch
            case _: PoolTimeout if !forced               =>
              chosen = Some(node)
            case error: (IOException | TimeoutException) =>
              if !error.isInstanceOf[PoolTimeout] then cluster.failed(node)
              if i + 1 == candidates.length then throw error
              i += 1
      chosen.get
    finally probing = System.nanoTime() - before
  end select

  private def route[A](options: QueryOptions)(f: (Session, QueryOptions) => A): A =
    val deadline  = options.timeout.map(_.fromNow)
    val node      = select(deadline, forced = false)
    val remaining = deadline.map(_.timeLeft)
    if remaining.exists(_ <= Duration.Zero) then throw TimeoutException("Cluster selection timeout")
    val session   = node.pool.session()
    lease = Some(session)
    try
      val result = f(session, options.copy(timeout = remaining))
      cluster.alive(node)
      result
    catch
      case NonFatal(error) =>
        if RoutingSession.unreachable(error) then cluster.suspect(node)
        throw error

  def ping(timeout: FiniteDuration): Unit                                                                                               =
    val _ = select(Some(timeout.fromNow), forced = true)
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
