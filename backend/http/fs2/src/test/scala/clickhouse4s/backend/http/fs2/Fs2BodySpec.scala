package clickhouse4s.backend.http.fs2

import java.io.{IOException, InputStream}
import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.*

import cats.effect.IO
import fs2.{Chunk, Stream}
import cats.effect.std.Dispatcher
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec
import cats.effect.testing.scalatest.AsyncIOSpec

final class Fs2BodySpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private def consumed[A](body: Stream[IO, Byte])(read: InputStream => A): IO[A] =
    Dispatcher.parallel[IO].use { dispatcher =>
      IO.deferred[Either[Throwable, A]].flatMap { result =>
        val done = new CompletableFuture[Unit]()
        val use  = new Fs2Body(dispatcher).use(body) { input =>
          dispatcher.unsafeRunAndForget(IO.blocking(read(input)).attempt.flatMap(result.complete) >> IO(done.complete(())))
          done
        }
        use >> result.get.rethrow
      }
    }

  "Fs2Body" should {
    "hand every byte over in order and then end the stream" in {
      val bytes = Vector.tabulate(5000)(i => (i % 251).toByte)
      val body  = Stream.emits(bytes).chunkLimit(700).flatMap(Stream.chunk) ++ Stream.chunk(Chunk.empty)
      consumed(body.covary[IO])(_.readAllBytes().toVector).asserting(_ shouldBe bytes)
    }

    "raise the body's own failure after the bytes that arrived before it" in {
      val body = Stream.emits(List[Byte](1, 2)) ++ Stream.raiseError[IO](new IOException("reset"))
      consumed(body) { input =>
        val first = List(input.read(), input.read())
        first -> intercept[IOException](input.read()).getMessage
      }.asserting(_ shouldBe (List(1, 2) -> "reset"))
    }

    "pull a chunk only after the reader has used the previous one" in {
      IO.ref(0)
        .flatMap { pulled =>
          Dispatcher.parallel[IO].use { dispatcher =>
            val body  = Stream.range(0, 100).evalMap(i => pulled.update(_ + 1).as(i.toByte))
            val never = new CompletableFuture[Unit]()
            new Fs2Body(dispatcher).use(body)(_ => never).background.surround(IO.sleep(200.millis) >> pulled.get)
          }
        }
        .asserting(_ shouldBe 1)
    }

    "always wake a blocked reader when the exchange is cancelled" in {
      Dispatcher
        .parallel[IO]
        .use { dispatcher =>
          val once = IO.deferred[Either[Throwable, Int]].flatMap { result =>
            IO.deferred[Unit].flatMap { reading =>
              val use = new Fs2Body(dispatcher).use(Stream.never[IO]) { input =>
                dispatcher.unsafeRunAndForget(reading.complete(()) >> IO.blocking(input.read()).attempt.flatMap(result.complete))
                new CompletableFuture[Unit]()
              }
              use.start.flatMap(fiber => reading.get >> fiber.cancel) >> result.get.timeout(10.seconds)
            }
          }
          once.parReplicateA(500)
        }
        .asserting(_.forall(_.left.exists(_.isInstanceOf[IOException])) shouldBe true)
    }
  }
