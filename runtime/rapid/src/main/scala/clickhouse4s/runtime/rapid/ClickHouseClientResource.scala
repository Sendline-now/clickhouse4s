package clickhouse4s.runtime.rapid

import scala.util.Using

import rapid.{Stream, Task}

import clickhouse4s.*

object ClickHouseClientResource:
  def fromBackend[A](backend: Backend)(use: ClickHouseClient[Task, RapidStream] => Task[A]): Task[A] =
    Task(new Client(backend.open(), RapidRuntime)).flatMap { client =>
      Task.defer(use(client)).guarantee(client.close)
    }

private object RapidRuntime extends Runtime[Task, RapidStream]:
  def delay[A](body: => A): Task[A]                                = Task(body)
  def blocking[A](body: => A): Task[A]                             = Task(body)
  def scoped[A](pool: ConnectionPool)(body: Session => A): Task[A] = Task(Using.resource(pool.session())(body))

  def ingest[A](source: Stream[A], writer: => BatchWriter[A])(using Streamable[RapidStream, A]): Task[IngestSummary] =
    Task.defer {
      val batch = writer
      source
        .chunk(batch.size.maxRows)
        .evalForeach(chunk =>
          Task {
            chunk.foreach(row => if batch.offer(row) then batch.flush())
          }
        )
        .drain
        .flatMap(_ => Task(batch.finish()))
        .handleError(e => Task(throw batch.failure(e)))
    }

  def stream[A](pool: ConnectionPool)(body: Session => Cursor[A])(using Streamable[RapidStream, A]): Stream[A] =
    Stream.fromIteratorManaged[A](Task(new ManagedIterator(pool.session(), body))) {
      case iterator: ManagedIterator[?] => Task(iterator.close())
      case _                            => Task.pure(())
    }

private final class ManagedIterator[A](session: Session, open: Session => Cursor[A]) extends Iterator[A], AutoCloseable:
  private lazy val cursor = open(session)
  def hasNext: Boolean    = cursor.hasNext
  def next(): A           = cursor.next()
  def close(): Unit       = session.close()
