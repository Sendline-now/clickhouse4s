package clickhouse4s.runtime.zio

import zio.stream.ZStream
import zio.{Scope, Task, ZIO}

import clickhouse4s.*

object ClickHouseClientResource:
  def fromBackend(backend: Backend): ZIO[Scope, Throwable, ClickHouseClient[Task, ZioStream]] =
    ZIO.acquireRelease(ZIO.attemptBlocking(new Client(backend.open(), ZioRuntime)))(_.close.orDie)

private object ZioRuntime extends Runtime[Task, ZioStream]:
  def delay[A](body: => A): Task[A]                                = ZIO.attempt(body)
  def blocking[A](body: => A): Task[A]                             = ZIO.attemptBlocking(body)
  def scoped[A](pool: ConnectionPool)(body: Session => A): Task[A] =
    ZIO.acquireReleaseWith(ZIO.attempt(pool.session()))(s => blocking(s.close()).orDie)(s => ZIO.attemptBlockingInterrupt(body(s)))

  def ingest[A](source: ZioStream[A], writer: => BatchWriter[A])(using Streamable[ZioStream, A]): Task[IngestSummary] =
    ZIO.suspendSucceed {
      val batch   = writer
      val consume = source
        .rechunk(batch.size.maxRows)
        .runForeachChunk(chunk =>
          ZIO.attemptBlockingInterrupt {
            chunk.foreach(row => if batch.offer(row) then batch.flush())
          }
        )
      (consume *> ZIO.attemptBlockingInterrupt(batch.finish())).mapError(batch.failure)
    }

  def stream[A](pool: ConnectionPool)(body: Session => Cursor[A])(using Streamable[ZioStream, A]): ZioStream[A] =
    ZStream.acquireReleaseWith(ZIO.attempt(pool.session()))(s => blocking(s.close()).orDie).flatMap { session =>
      ZStream.fromZIO(ZIO.attemptBlockingInterrupt(body(session))).flatMap { cursor =>
        ZStream.repeatZIOOption(ZIO.attemptBlockingInterrupt(Cursor.chunk(cursor)).some).flattenIterables
      }
    }
