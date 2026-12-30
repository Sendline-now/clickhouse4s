# HTTP adapters

[← back to the README](../README.md) · [all guides](README.md)

Use one of the adapters below with the same [runtime factory](runtimes.md) as Native.
The Apache example creates a pool owned by the ClickHouse client.

```scala
import java.net.URI

import cats.effect.IO

import clickhouse4s.backend.http.apache.Apache
import clickhouse4s.backend.http.{Http, HttpSettings}
import clickhouse4s.runtime.cats.ClickHouseClientResource

val settings = HttpSettings(URI.create("https://db.example.org:8443"))
val backend  = Http(settings, Apache.owned())
val health   = ClickHouseClientResource.fromBackend[IO](backend).use(_.pingOrRaise())
```

`Apache.borrowed(client)` uses an existing Apache HttpClient 5 pool. All borrowed clients must outlive
the ClickHouse client. Configure them to disable redirects, automatic retries, transparent decompression
and URL logging. Bound SQL values travel in a multipart body. The URI still contains settings, including any deduplication
token. Never log it. Transport failures expose a sanitized message.

## http4s

Use `http4s` with your own `Client[IO]`. Keep the dispatcher alive until all exchanges finish.
The following snippets reuse `settings`, `IO`, `Http` and the factory above.

```scala
import cats.effect.std.Dispatcher
import org.http4s.client.Client

import clickhouse4s.backend.http.http4s.Http4s

def check(owner: Client[IO]): IO[Unit] =
  Dispatcher.parallel[IO].use { dispatcher =>
    val http = Http(settings, Http4s.borrowed(owner, dispatcher))
    ClickHouseClientResource.fromBackend[IO](http).use(_.pingOrRaise())
  }
```

http4s's Ember client holds the connection of a cancelled or timed out response for about five seconds before it gives
the slot back. If the server may stall, give Ember more connections than `maxConcurrent`.

## sttp

Use `sttp` with a streaming backend and a bridge for its stream type. This example also needs the
fs2 bridge and the fs2 backend of sttp:

```scala
libraryDependencies ++= Seq(
  "now.sendline"                  %% "clickhouse4s-sttp"     % "1.1.0",
  "now.sendline"                  %% "clickhouse4s-http-fs2" % "1.1.0",
  "com.softwaremill.sttp.client4" %% "fs2"                   % "4.2.0",
)
```

```scala
import cats.effect.std.Dispatcher
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.httpclient.fs2.HttpClientFs2Backend

import clickhouse4s.backend.http.sttp.Sttp
import clickhouse4s.backend.http.fs2.Fs2Body

val sttpHealth = Dispatcher.parallel[IO].use { dispatcher =>
  HttpClientFs2Backend.resource[IO]().use { owner =>
    val transport = Sttp.borrowed(owner, Fs2Streams[IO])(new Fs2Body(dispatcher))
    ClickHouseClientResource.fromBackend[IO](Http(settings, transport)).use(_.pingOrRaise())
  }
}
```

The supplied http4s and sttp/fs2 integrations need Cats Effect and a live dispatcher even with ZIO,
Kyo, rapid or ox as the application runtime. Apache has no such dependency.

## Settings and limits

`HttpSettings` accepts a URI with a host and optional path. Pass `database`, `user` and `password`
separately. Wrap the password in `clickhouse4s.Secret`. For local tests use `HttpSettings(URI.create("http://127.0.0.1:8123"), allowPlaintext = true)`.

* `maxConcurrent` defaults to 8. The owned Apache pool uses the same limit per route and overall.
* The request budget defaults to two minutes including the wait for HTTP headers. After headers arrive,
  each body read has a 30-second idle timeout by default, bounded by the remaining request budget.
  A streaming pull decodes up to 512 rows from buffered data. A partial row waits for the next pull.
* `RowLimits` defaults to 64 MiB for the request body and for each decoded row, 4,096 columns,
  8 MiB per string and 1,048,576 nested elements per row. A column name or type can take up to 1 MiB. The encoded request URI is limited to 65,536 characters.
* HTTP reads target ClickHouse 25.12 or newer. The server must return `RowBinaryWithNamesAndTypes` and the ClickHouse exception tag on reads.
  A proxy must preserve these headers. A late exception can fail a stream after HTTP 200.

`Apache.owned()` uses `HttpSettings.connectTimeout` for connection establishment. It defaults to
`requestTimeout`. Configure connect timeouts on borrowed clients directly.

## Compression

Set `compression = HttpCompression.Gzip` or `HttpCompression.Zstd` in `HttpSettings` to compress
insert bodies and negotiate compressed responses. The default is `HttpCompression.Off`.
SQL and multipart parameters remain uncompressed. Limits on input rows apply after decompression.
Keep automatic decompression disabled on the HTTP client. ZSTD needs the [optional JNI dependency](connecting.md#compression).

## Cancelling a read

A timeout or cancellation closes the client exchange. By default ClickHouse can keep running the
query. Set `maxExecutionTime` for a server-side limit. To have the server also watch for a closed
HTTP connection, opt in on the read.

```scala
import scala.concurrent.duration.*

import clickhouse4s.QueryOptions

val options = QueryOptions(
  timeout = Some(15.seconds),
  maxExecutionTime = Some(10.seconds),
  settings = Map(
    "readonly" -> "2",
    "cancel_http_readonly_queries_on_client_close" -> "1"
  )
)

val result = read.withOptions(options).all
```

Mode 2 restricts writes while allowing per-query settings. On both tested 26.x versions, setting the
cancellation flag alone left a POST running for a user in mode 0. A locked readonly profile can reject
these settings. In that case configure cancellation in the server profile.

These are read settings. Pass them to the read with `withOptions`, as above. Do not put them in the
client `defaults`: defaults apply to every operation, including inserts and DDL, and `readonly = 2`
makes those fail. A proxy can keep its upstream
connection open after the client disconnects. The client never sends an automatic `KILL QUERY`.

## HTTPS

Pass `Apache.owned(Some(context))` to use a dedicated `javax.net.ssl.SSLContext` with a private CA.
Keep hostname verification enabled. With borrowed transports configure TLS on the application client.

## Custom adapters

Implement [HttpTransport and HttpExchange](../backend/http/src/main/scala/clickhouse4s/backend/http/Transport.scala).
`open` creates a cold handle. `response()` sends once. `read(n)` returns up to `n` bytes or `None` at EOF.
Both run on the runtime's blocking worker. A shared deadline timer can call `abort()` concurrently.
It must return promptly and unblock any pending response or read. Make `abort()` and `close()` idempotent. Preserve the supplied
encoded URI, headers and body bytes. Run the [adapter tests](testing.md#test-a-transport) before using it.
