package clickhouse4s.runtime.cats

import fs2.Stream
import cats.effect.kernel.{Async, Resource}

import clickhouse4s.*

object ClickHouseClientResource:
  def fromBackend[F[*]](backend: Backend)(using F: Async[F]): Resource[F, ClickHouseClient[F, CatsStream[F]]] =
    Resource.make(F.blocking(new Client(backend.open(), new CatsRuntime[F])))(_.close)

private final class CatsRuntime[F[*]](using F: Async[F]) extends Runtime[F, CatsStream[F]]:
  def delay[A](body: => A): F[A]                                = F.delay(body)
  def blocking[A](body: => A): F[A]                             = F.blocking(body)
  def scoped[A](pool: ConnectionPool)(body: Session => A): F[A] =
    F.bracket(F.delay(pool.session()))(s => F.interruptibleMany(body(s)))(s => F.blocking(s.close()))

  def ingest[A](source: Stream[F, A], writer: => BatchWriter[A])(using Streamable[CatsStream[F], A]): F[IngestSummary] =
    F.flatMap(F.delay(writer)) { batch =>
      val consume = source
        .chunkN(batch.size.maxRows)
        .evalMap(chunk =>
          F.interruptibleMany {
            chunk.foreach(row => if batch.offer(row) then batch.flush())
          }
        )
        .compile
        .drain
      F.handleErrorWith(F.flatMap(consume)(_ => F.interruptibleMany(batch.finish())))(e => F.raiseError(batch.failure(e)))
    }

  def stream[A](pool: ConnectionPool)(body: Session => Cursor[A])(using Streamable[CatsStream[F], A]): Stream[F, A] =
    Stream.bracket(F.delay(pool.session()))(s => F.blocking(s.close())).flatMap { session =>
      Stream.eval(F.interruptibleMany(body(session))).flatMap { cursor =>
        Stream.repeatEval(F.interruptibleMany(Cursor.chunk(cursor))).unNoneTerminate.flatMap(Stream.emits)
      }
    }
