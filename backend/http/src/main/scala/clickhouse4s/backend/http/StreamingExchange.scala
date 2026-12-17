package clickhouse4s.backend.http

import java.io.InputStream
import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.*
import scala.util.{Failure, Success}
import scala.concurrent.{Await, ExecutionContext, Future}

trait BodyBridge[F[*], B]:
  def use(body: B)(consume: InputStream => CompletableFuture[Unit]): F[Unit]
  def start[A](program: F[A]): (Future[A], () => Future[Unit])

private[http] abstract class StreamingExchange[F[*], B, R](bridge: BodyBridge[F, B]) extends InputExchange:
  private val ready             = new CompletableFuture[(HttpResponseHead, InputStream)]()
  private val done              = new CompletableFuture[Unit]()
  @volatile private var running = Option.empty[(Future[R], () => Future[Unit])]

  protected def send(receive: (HttpResponseHead, B) => F[Unit]): F[R]

  protected final def start(): (HttpResponseHead, InputStream) =
    val task = bridge.start(send { (head, body) =>
      bridge.use(body) { input =>
        ready.complete(head -> input)
        done
      }
    })
    running = Some(task)
    task._1.onComplete {
      case Failure(error) =>
        val _ = ready.completeExceptionally(error)
      case Success(_)     =>
        val _ = ready.completeExceptionally(IllegalStateException("Missing response body"))
    }(using ExecutionContext.parasitic)
    if isAborted then cancel()
    try ready.get()
    catch case e: java.util.concurrent.ExecutionException => throw e.getCause

  protected final def cancel(): Unit =
    ready.cancel(false)
    running.foreach { task =>
      val _ = task._2()
    }

  protected final def release(): Unit =
    done.complete(())
    running.foreach { task =>
      if !isAborted
      then
        val _ = Await.result(task._1, 5.seconds)
    }
