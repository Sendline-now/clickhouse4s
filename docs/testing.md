# Testing

[← back to the README](../README.md) · [all guides](README.md)

In a checkout of this repository, run the local suites with JDK 25. They bind loopback ports and require no ClickHouse
installation.

```sh
sbt "testFull; examples/compile"
```

`testFull` forces sbt to run the tests again. For a narrower check, use
`sbt "native/testOnly *ProtocolSpec"` or `sbt "cats/testOnly *RuntimeSpec"`.

## Test a transport

Add `"now.sendline" %% "clickhouse4s-http-testkit" % "0.2.0" % Test` to your dependencies. The shared HTTP script exercises encoding,
redirects, delayed headers, stalled reads, a late failure inside a successful response, metadata,
commands, batch writes, refusal before connect and broken acknowledgements. Here is the
Apache adapter check.

```scala
import clickhouse4s.backend.http.Http
import clickhouse4s.backend.http.apache.Apache
import clickhouse4s.testkit.http.HttpContract

HttpContract.verify(settings => Http(settings, Apache.owned()))
```

Use [NativePeer](../testkit/src/main/scala/clickhouse4s/testkit/NativePeer.scala) for a scripted packet
sequence. [RuntimeProbe](../testkit/src/main/scala/clickhouse4s/testkit/RuntimeProbe.scala) checks early
stop, late failure and cancellation with one pool slot. See the [Cats Effect suite](../runtime/cats/src/test/scala/clickhouse4s/runtime/cats/RuntimeSpec.scala).
These fixtures exercise protocol behavior. Use a real server for SQL semantics.

## Integration tests

With Docker running, let Testcontainers start both server versions.

```sh
sbt "it/test"
```

Alternatively, use two disposable local servers accepting the default user without a password.
Pass the Native and HTTP port for each version.

```sh
sbt "it/testOnly *NativeItSpec -- -Dport26.8=19208 -Dport26.3=19203 -DhttpPort26.8=18208 -DhttpPort26.3=18203"
```

[NativeItSpec](../it/src/test/scala/clickhouse4s/it/NativeItSpec.scala) creates and drops randomly named
tables in `default`. It exercises Native TCP and each HTTP adapter with all four runtimes.
Additional ScalaTest options enable checks against externally managed servers.

| Option | Check |
| --- | --- |
| `-DreadUser=reader` | Run `SELECT 1` through all transports with an existing readonly account |
| `-DtlsPort26.3=19303 -Dcert26.3=/path/to/cert.pem` | Check Native TLS with a public certificate for the loopback address. Repeat with suffix `26.8` |
| `-DhttpsPort26.3=18303 -Dcert26.3=/path/to/cert.pem` | Verify Apache HTTPS with a local self-signed server certificate for 127.0.0.1. Repeat for 26.8 |
| `-DtestCluster=local_test` | Run distributed DDL against a dedicated test cluster with this name on both versions |
| `-DmtlsPort=19443 -DmtlsDir=/path/to/certs` | Verify Native client authentication with `ca.pem`, `client.pem` and `client.key` against a server requiring mTLS. Use a server certificate valid for 127.0.0.1 only |
| `-DlegacyPort=18205` | Expect a protocol failure from a local 25.8 HTTP endpoint |
| `-DstreamRows=10000000` | Count ten million streamed rows on each transport in Cats Effect |

Use `-z Features` for totals, replica selection, aggregate states, compression, options, observations and buffered inserts.

Use `-z Patch` to check command results, silent inserts, binary exceptions, long types, custom
parameters and cancellation. The suite checks `system.processes` for its own query IDs and uses
`KILL QUERY` only against a query started by the test. The DDL scenario needs `testCluster`.

Use `-z Release` with the integration command to select the streaming, LZ4, new type, HTTPS and
late sttp failure scenarios. The HTTPS case needs the matching certificate and port options.

See [Compatibility](../COMPATIBILITY.md) for the tested versions.
