package clickhouse4s.backend.http.fs2

import java.util.concurrent.CompletableFuture
import java.io.{FilterInputStream, InputStream}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.Future

import fs2.Stream
import cats.effect.kernel.Async
import cats.effect.std.Dispatcher

import clickhouse4s.backend.http.BodyBridge

final class Fs2Body[F[*]](dispatcher: Dispatcher[F])(using F: Async[F]) extends BodyBridge[F, Stream[F, Byte]]:
  def use(body: Stream[F, Byte])(consume: InputStream => CompletableFuture[Unit]): F[Unit] =
    val failure = new AtomicReference[Throwable]()
    val guarded = body.handleErrorWith(error => Stream.eval(F.delay(failure.set(error))).drain)
    fs2.io.toInputStreamResource(guarded).use { input =>
      val checked = new FilterInputStream(input):
        private def check(n: Int): Int                                  =
          if n < 0 && failure.get() != null then throw failure.get()
          n
        override def read(): Int                                        = check(super.read())
        override def read(buffer: Array[Byte], start: Int, n: Int): Int = check(super.read(buffer, start, n))
      F.fromCompletableFuture(F.delay(consume(checked)))
    }

  def start[A](program: F[A]): (Future[A], () => Future[Unit]) = dispatcher.unsafeToFutureCancelable(program)
