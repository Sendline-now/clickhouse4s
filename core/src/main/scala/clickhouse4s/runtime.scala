package clickhouse4s

type Effect[F[*]]             = bridge4s.AsyncEffect[F]
type Streamable[S[*], A]      = bridge4s.streams.Streamable[S, A]
type StreamBridge[F[*], S[*]] = bridge4s.streams.StreamBridge[F, S]

private[clickhouse4s] final class Runtime[F[*], S[*]](using F: Effect[F], S: StreamBridge[F, S]):
  def delay[A](body: => A): F[A]    = F.delay(body)
  def blocking[A](body: => A): F[A] = F.blocking(body)

  def scoped[A](pool: ConnectionPool)(body: Session => A): F[A] =
    F.bracket(F.delay(pool.session()))(session => F.interruptible(body(session)))(session => F.blocking(session.close()))

  def ingest[A](source: S[A], writer: => BatchWriter[A])(using Streamable[S, A]): F[IngestSummary] =
    F.flatMap(F.delay(writer)) { batch =>
      val offered = S.foldChunks(source, batch.size.maxRows, ()) { (_, chunk) =>
        F.interruptible(chunk.foreach(row => if batch.offer(row) then batch.flush()))
      }

      F.handleErrorWith(F.flatMap(offered)(_ => F.interruptible(batch.finish())))(error => F.raiseError(batch.failure(error)))
    }

  def stream[A](pool: ConnectionPool)(body: Session => Cursor[A])(using Streamable[S, A]): S[A] =
    S.unfoldChunks(F.delay(new Runtime.Reading(pool.session(), body)))((reading, _) => F.blocking(reading.close()))(reading => F.interruptible(reading.chunk()))

private[clickhouse4s] object Runtime:

  private final class Reading[A](session: Session, open: Session => Cursor[A]):
    private lazy val cursor = open(session)

    def chunk(): Option[Vector[A]] = Cursor.chunk(cursor)
    def close(): Unit              = session.close()
