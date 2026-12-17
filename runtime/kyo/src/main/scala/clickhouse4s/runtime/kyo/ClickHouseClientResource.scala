package clickhouse4s.runtime.kyo

import java.util.concurrent.{CompletableFuture, ExecutorService, Executors}

import kyo.*
import kyo.Sync

import clickhouse4s.{Backend, BatchWriter, IngestSummary, Client, ClickHouseClient, ConnectionPool, Cursor, Runtime, Session, Streamable}

object ClickHouseClientResource:
  def fromBackend(backend: Backend): ClickHouseClient[KIO, KStream] < (Scope & Sync & Async & Abort[Throwable]) =
    Scope.acquireRelease(Sync.defer(Executors.newCachedThreadPool()))(executor => Sync.defer(executor.shutdown())).map { executor =>
      val runtime = new KyoRuntime(executor)
      Scope.acquireRelease(Sync.defer(Abort.catching(new Client(backend.open(), runtime))))(_.close)
    }

private final class KyoRuntime(executor: ExecutorService) extends Runtime[KIO, KStream]:
  def delay[A](body: => A): KIO[A] = Sync.defer(Abort.catching(body))

  def blocking[A](body: => A): KIO[A] =
    Sync.acquireReleaseWith(Sync.defer(new Job[A]))(job => Sync.defer(job.cancel())) { job =>
      Sync.defer {
        executor.execute(() => job.run(body))
        Async.fromCompletableFuture(job.result)
      }
    }

  def scoped[A](pool: ConnectionPool)(body: Session => A): KIO[A] =
    Sync.acquireReleaseWith(Sync.defer(Abort.catching(pool.session())))(s => Sync.defer(s.close()))(s => blocking(body(s)))

  def ingest[A](source: KStream[A], writer: => BatchWriter[A])(using evidence: Streamable[KStream, A]): KIO[IngestSummary] =
    given Tag[Emit[Chunk[A]]] = evidence match
      case t: StreamTag[A @unchecked] => t.tag
      case _                          => throw IllegalArgumentException("Missing Kyo stream tag")
    Sync.defer {
      val batch = writer
      Abort.recover[Throwable](e => Abort.fail(batch.failure(e)), e => Abort.fail(batch.failure(e))) {
        Scope
          .run(
            source.foreach(row =>
              Sync.defer {
                if batch.offer(row) then blocking(batch.flush()) else ()
              }
            )
          )
          .map(_ => blocking(batch.finish()))
      }
    }

  def stream[A](pool: ConnectionPool)(body: Session => Cursor[A])(using evidence: Streamable[KStream, A]): KStream[A] =
    given Tag[Emit[Chunk[A]]] = evidence match
      case t: StreamTag[A @unchecked] => t.tag
      case _                          => throw IllegalArgumentException("Missing Kyo stream tag")
    val opened                = Scope.acquireRelease(Sync.defer(Abort.catching(pool.session())))(s => Sync.defer(s.close())).map { session =>
      blocking(body(session)).map { cursor =>
        Stream[A, Async & Abort[Throwable]] {
          Sync.ensure(Sync.defer(session.close())) {
            Loop.foreach {
              blocking(Cursor.chunk(cursor)).map {
                case None       => Loop.done
                case Some(rows) => Emit.valueWith(Chunk.from(rows))(Loop.continue)
              }
            }
          }
        }
      }
    }
    Stream.unwrap(opened)

private final class Job[A]:
  val result                         = new CompletableFuture[A]()
  private var worker: Option[Thread] = None
  private var cancelled              = false

  def run(body: => A): Unit =
    val active = synchronized {
      if !cancelled then worker = Some(Thread.currentThread())
      !cancelled
    }
    if active
    then
      try
        val value = body
        finish()
        val _     = result.complete(value)
      catch
        case e: Throwable =>
          finish()
          val _ = result.completeExceptionally(e)

  private def finish(): Unit = synchronized {
    worker = None
    notifyAll()
  }

  def cancel(): Unit = synchronized {
    cancelled = true
    worker.foreach(_.interrupt())
    while worker.nonEmpty do wait()
  }
