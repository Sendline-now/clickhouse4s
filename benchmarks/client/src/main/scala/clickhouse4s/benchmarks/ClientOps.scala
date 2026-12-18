package clickhouse4s.benchmarks

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.*

import cats.effect.IO
import rapid.Task as RapidTask
import zio.{Runtime, Task, Unsafe, ZIO}
import kyo.{AllowUnsafe, Async, Duration as KyoDuration, KyoApp, Scope as KyoScope, Sync as KyoSync}

import clickhouse4s.sql.*
import clickhouse4s.runtime.zio.ZioStream
import clickhouse4s.runtime.cats.CatsStream
import clickhouse4s.runtime.rapid.RapidStream
import clickhouse4s.runtime.kyo.{KIO, KStream}
import clickhouse4s.{Backend, ClickHouseClient, Streamable}
import clickhouse4s.runtime.zio.ClickHouseClientResource as ZioResource
import clickhouse4s.runtime.kyo.ClickHouseClientResource as KyoResource
import clickhouse4s.runtime.cats.ClickHouseClientResource as CatsResource
import clickhouse4s.runtime.rapid.ClickHouseClientResource as RapidResource

import cats.effect.unsafe.implicits.given
import clickhouse4s.runtime.zio.ZioInstances.given
import clickhouse4s.runtime.kyo.KyoInstances.given
import clickhouse4s.runtime.cats.CatsInstances.given
import clickhouse4s.runtime.rapid.RapidInstances.given

trait ClientOps:
  def readOne(id: Long): Event
  def readRange(from: Long, until: Long): Seq[Event]
  def streamDurations(): Long
  def siteTotals(): Seq[SiteTotals]
  def inserting(events: Vector[Event]): () => Any
  def close(): Unit

object ClientOps:
  private given AllowUnsafe = AllowUnsafe.embrace.danger

  type Run[F[*]]                = [A] => F[A] => A
  private type Sum[F[*], S[*]]  = S[Event] => F[Long]
  private type Open[F[*], S[*]] = (ClickHouseClient[F, S] => Unit, CompletableFuture[Unit]) => Unit

  val runCats: Run[IO]                 = [A] => (io: IO[A]) => io.unsafeRunSync()
  private val runZio: Run[Task]        = [A] => (task: Task[A]) => Unsafe.unsafe(u ?=> Runtime.default.unsafe.run(task).getOrThrow())
  private val runRapid: Run[RapidTask] = [A] => (task: RapidTask[A]) => task.sync()
  private val runKyo: Run[KIO]         = [A] => (io: KIO[A]) => KyoSync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(1.hour))(io))

  private val sumCats: Sum[IO, CatsStream[IO]]      = _.compile.fold(0L)(_ + _.duration)
  private val sumZio: Sum[Task, ZioStream]          = _.runFold(0L)(_ + _.duration)
  private val sumRapid: Sum[RapidTask, RapidStream] = _.fold(0L)((sum, event) => RapidTask.pure(sum + event.duration))
  private val sumKyo: Sum[KIO, KStream]             = stream => KyoScope.run(stream.fold(0L)(_ + _.duration))

  def named(stack: String): ClientOps =
    stack match
      case "client-v2"                    => ClientV2Ops()
      case "jdbc"                         => JdbcOps()
      case "crobox"                       => CroboxOps()
      case "clickhouse4s-native"          => clickhouse4s(openCats(Live.native), runCats, sumCats)
      case "clickhouse4s-http"            => clickhouse4s(openCats(Live.http), runCats, sumCats)
      case "clickhouse4s-native-zio"      => clickhouse4s(openZio(Live.native), runZio, sumZio)
      case "clickhouse4s-native-rapid"    => clickhouse4s(openRapid(Live.native), runRapid, sumRapid)
      case "clickhouse4s-native-kyo"      => clickhouse4s(openKyo(Live.native), runKyo, sumKyo)
      case "clickhouse4s-native-probe-1s" => clickhouse4s(openCats(Live.nativeProbingAfter(1.second)), runCats, sumCats)

  def openCats(backend: => Backend): Open[IO, CatsStream[IO]] = (give, closing) =>
    CatsResource
      .fromBackend[IO](backend)
      .use(client =>
        IO.blocking {
          give(client)
          closing.get()
        }
      )
      .unsafeRunSync()

  private def openZio(backend: => Backend): Open[Task, ZioStream] = (give, closing) =>
    runZio(ZIO.scoped(ZioResource.fromBackend(backend).flatMap { client =>
      ZIO.attemptBlocking {
        give(client)
        closing.get()
      }
    }))

  private def openRapid(backend: => Backend): Open[RapidTask, RapidStream] = (give, closing) =>
    RapidResource
      .fromBackend(backend) { client =>
        RapidTask {
          give(client)
          closing.get()
        }
      }
      .sync()

  private def openKyo(backend: => Backend): Open[KIO, KStream] = (give, closing) =>
    val held: KIO[Unit] = KyoScope.run {
      KyoResource.fromBackend(backend).map(client => KyoSync.defer(give(client)).map(_ => Async.fromCompletableFuture(closing)))
    }
    runKyo(held)

  private def clickhouse4s[F[*], S[*]](open: Open[F, S], run: Run[F], sum: Sum[F, S])(using Streamable[S, Event]): ClientOps =
    new ClientOps:
      private val held   = Held(open)
      private val client = held.value
      private val writer = run(client.insertInto(Live.inserted).prepare)

      def readOne(id: Long): Event                       = run(client.query[Event](Live.select ++ sql" WHERE id = $id").one)
      def readRange(from: Long, until: Long): Seq[Event] = run(client.query[Event](Live.select ++ sql" WHERE id >= $from AND id < $until").all)
      def streamDurations(): Long                        = run(sum(client.query[Event](Live.select).stream))
      def siteTotals(): Seq[SiteTotals]                  = run(client.query[SiteTotals](Live.totals).all)
      def inserting(events: Vector[Event]): () => Any    = () => run(writer.values(events))
      def close(): Unit                                  = held.close()

end ClientOps
