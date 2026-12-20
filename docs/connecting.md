# Connecting

[← back to the README](../README.md) · [all guides](README.md)

Create one client per application and share it across queries. A health check makes the first connection
explicit. This example uses the JVM trust store and reads the password from the environment.

```scala
import cats.effect.IO

import clickhouse4s.Secret
import clickhouse4s.runtime.cats.ClickHouseClientResource
import clickhouse4s.backend.native.{Native, NativeSettings}

val settings = NativeSettings(
  host = "db.example.org",
  database = "analytics",
  user = "reader",
  password = Secret(sys.env("CLICKHOUSE_PASSWORD"))
)

val health = ClickHouseClientResource.fromBackend[IO](Native(settings)).use(_.pingOrRaise())
```

## Native settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `port`, `tls` | `9440`, `true` | Verify certificate chain and hostname before authentication |
| `trustedCertificate` | `None` | Supply an `X509Certificate` to trust a private certificate |
| `database`, `user`, `password` | `default`, `default`, empty | Credentials for this client |
| `poolSize` | `8` | Maximum concurrent Native connections, one operation per connection |
| `probeAfter` | Zero | Probe on every reuse by default. A positive duration skips probes on younger idle sockets |
| `maxIdleTime` | 1 minute | Discard a pooled connection this old on checkout |
| `timeout` | 30 seconds | Default inactivity timeout |
| `connectTimeout` | `None` | TCP, TLS and Native handshake budget, defaults to `timeout` |
| `requestTimeout` | 2 minutes | Overall request budget |

For plaintext loopback set **both** `port = 9000` and `tls = false`. A TLS failure ends the
attempt. The client never switches to plaintext on its own.

Use `trustedCertificates = Vector(root, intermediate)` for a private chain. To present a client
certificate, supply a client-side Netty context instead. Hostname verification remains enabled.

```scala
import java.io.File
import io.netty.handler.ssl.SslContextBuilder

val context = SslContextBuilder.forClient()
  .trustManager(new File("ca.pem"))
  .keyManager(new File("client.pem"), new File("client.key"))
  .build()
val secure = Native(settings.copy(sslContext = Some(context)))
```

## Multiple hosts

```scala
import clickhouse4s.Backend
import scala.concurrent.duration.*

val cluster = Backend.cluster(
  Native(settings),
  Native(settings.copy(host = "db2.example.org"))
).withProbeTimeout(1.second).withCheckInterval(5.seconds)
```

Pass `cluster` to the same client factory. Each node owns a separate pool. Selection starts at
successive nodes in round-robin order.

* A node that answered within the check interval (`withCheckInterval`, 5 seconds by default) is used
  without a probe. Any successful operation counts as an answer.
* Otherwise the client pings it first, within the probe timeout (1 second by default).
* A ping that fails with an I/O error or a timeout marks the node down, and the next node is tried.
  A down node is skipped and pinged in the background once per check interval until it answers.
  When every node is down, the client still tries them in order.
* A full pool is not a failure. If the ping cannot get a connection within the probe timeout, the
  operation still goes to that node and waits for a connection within its own budget.
* An operation that fails with an I/O error or a timeout does not move to another node. The next
  operation pings that node first.
* `pingOrRaise()` always pings. It succeeds on the first node that answers.

An explicit query timeout includes selection. Without it, allow one probe timeout per node in
addition to the chosen backend's request budget. The operation itself runs on one node. Use
equivalent replicas with matching schemas and deduplication behaviour.

## Health and reuse

`pingOrRaise()` has a five-second default budget. Before using a pooled socket the client checks
its age and probes it with Ping once `probeAfter` has elapsed. Skipping a probe saves a round trip
and can expose the next operation to an undetected remote close. An I/O failure or timeout during the probe permits one fresh connection
within the original budget, before dispatch. On early exit Native sends Cancel. At a complete
packet boundary it drains up to 8 MiB within `cancelTimeout` (500 ms by default). A terminal response
allows reuse. An interrupted packet, an unfinished upload or a failed drain retires the socket.

For a slow aggregation, adjust the [query budget](queries.md#options). Progress packets refresh the
inactivity timer while reading rows. The overall deadline stays fixed. After dispatching a command
or sending the complete insert payload, Native waits for completion until that deadline. A fully
received server rejection after upload also permits reuse.

## Compression

Set `compression = clickhouse4s.backend.native.Compression.Lz4` or `Compression.Zstd` in `NativeSettings` to compress
data blocks in both directions. Compression defaults to `Compression.Off`. The client checks frame
sizes and checksums before decompression. TLS settings are independent.

For ZSTD on either transport, add the optional runtime dependency to your application.

```scala
libraryDependencies += "com.github.luben" % "zstd-jni" % "1.5.7-29"
```

## Block limits

`NativeSettings.limits` takes `clickhouse4s.codec.native.BlockLimits`. The defaults allow 64 MiB of
encoded bytes, 256 MiB of estimated decoded storage, 1,048,576 rows, 4,096 columns and 8 MiB per string.
Column names and type declarations each have a separate 1 MiB limit within the block budget.
The decoded budget estimates column storage. Application objects and concurrent queries also consume
heap. Select fewer columns or split large writes before raising limits.

See [HTTP adapters](http.md) for the HTTP pool and row limits.
