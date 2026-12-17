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
| `requestTimeout` | 2 minutes | Overall request budget |

For plaintext loopback set **both** `port = 9000` and `tls = false`. A TLS failure ends the
attempt. The client never switches to plaintext on its own.

## Health and reuse

`pingOrRaise()` has a five-second default budget. Before using a pooled socket the client checks
its age and probes it with Ping once `probeAfter` has elapsed. Skipping a probe saves a round trip
and can expose the next operation to an undetected remote close. An I/O failure or timeout during the probe permits one fresh connection
within the original budget, before dispatch. On early exit Native sends Cancel. At a complete
packet boundary it drains up to 8 MiB within `cancelTimeout` (500 ms by default). A terminal response
allows reuse. An interrupted packet, an unfinished upload or a failed drain retires the socket.

For a slow aggregation, adjust the [query budget](queries.md#options). Progress packets refresh the
inactivity timer. They do not extend the overall deadline.

## Compression

Set `compression = clickhouse4s.backend.native.Compression.Lz4` in `NativeSettings` to compress
data blocks in both directions. Compression defaults to `Compression.Off`. The client checks frame
sizes and checksums before decompression. TLS settings are independent.

## Block limits

`NativeSettings.limits` takes `clickhouse4s.codec.native.BlockLimits`. The defaults allow 64 MiB of
encoded bytes, 256 MiB of estimated decoded storage, 1,048,576 rows, 4,096 columns and 8 MiB per string.
The decoded budget estimates column storage. Application objects and concurrent queries also consume
heap. Select fewer columns or split large writes before raising limits.

See [HTTP adapters](http.md) for the HTTP pool and row limits.
