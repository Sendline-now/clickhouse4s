package clickhouse4s.backend.http.fs2

import java.io.InputStream
import java.util.concurrent.CompletableFuture

import scala.concurrent.Future

import fs2.{Chunk, Stream}
import cats.effect.kernel.Async
import cats.effect.std.Dispatcher

import clickhouse4s.backend.http.BodyBridge

final class Fs2Body[F[*]](dispatcher: Dispatcher[F])(using F: Async[F]) extends BodyBridge[F, Stream[F, Byte]]:
  def use(body: Stream[F, Byte])(consume: InputStream => CompletableFuture[Unit]): F[Unit] =
    F.flatMap(F.delay(new ChunkInput)) { input =>
      def hand(chunk: Chunk[Byte]): F[Unit] =
        F.async { resume =>
          F.delay {
            input.offer(BodyEvent.Data(chunk, () => resume(Right(()))))
            Some(F.unit)
          }
        }
      val feed                              = body.chunks.filter(_.nonEmpty).evalMap(hand).compile.drain
      val produce                           = F.flatMap(F.attempt(feed))(result => F.delay(input.finish(result)))
      val wait                              = F.guarantee(F.fromCompletableFuture(F.delay(consume(input))), F.delay(input.closed()))
      F.background(produce).surround(wait)
    }

  def start[A](program: F[A]): (Future[A], () => Future[Unit]) = dispatcher.unsafeToFutureCancelable(program)
