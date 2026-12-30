# Compatibility

[← back to the README](README.md) · [all guides](docs/README.md)

## Build and runtime

| Component | Version |
| --- | --- |
| sbt | 2.1.4 |
| Build JDK | 25 |
| Scala | 3.9.0 for library modules, 3.10.1 for integration tests |
| Java | Java 17 class files. `clickhouse4s-rapid` and `clickhouse4s-ox` need JDK 21, because both run on virtual threads, and `clickhouse4s-kyo` needs JDK 25 |
| Runtimes | cats-effect 3.7.2 with fs2 3.16.0, ZIO 2.1.28, Kyo 1.0.0-RC7, rapid 2.10.0, ox 1.1.3 |
| HTTP adapters | Apache HttpClient 5.7, http4s 0.23.39, sttp 4.2.0 |

[Dependencies.scala](project/Dependencies.scala) has the exact versions. CI runs the tests on JDK 17 and 21 for every
module that supports them, and the whole build on JDK 25.

## ClickHouse versions

| Version | Native TCP | Apache HTTP | http4s | sttp |
| --- | --- | --- | --- | --- |
| 26.3.86.10 | Passed | Passed | Passed | Passed |
| 26.8.79.8 | Passed | Passed | Passed | Passed |

Each cell covers a batch insert, streamed read, server error and a failure after partial results on
every runtime over plaintext loopback. The late-failure check requires a nonempty prefix followed
by error 395. The http4s and sttp fixtures use a Cats Effect dispatcher for transport even when the
application uses a different runtime. Additional Cats Effect tests cover a readonly account, binary strings,
large parameters, delayed headers, late stream errors and streams of ten million rows per transport.
Native TLS was exercised on both servers using local certificates. Apache HTTPS also passed on both versions with a trusted local certificate and rejected the untrusted certificate.

The HTTP support floor is **ClickHouse 25.12 with `X-ClickHouse-Exception-Tag`**. The header is
mandatory to detect exceptions after HTTP 200. A 25.8.33.6 server without the header failed
explicitly with `ProtocolError` as expected. The two 26.x builds above are the tested positive cases.

[Testing](docs/testing.md) explains how to rerun the matrix. See [Row codecs](docs/codecs.md) for
the type mappings and [Roadmap](ROADMAP.md) for unsupported features.

## What the artifacts promise

* `versionScheme := "semver-spec"` describes the contract of published artifacts.
* Binary compatibility is checked by [MiMa](https://github.com/lightbend/mima) on every CI build. `1.0.0` is the
  baseline. A break waits for the next major release.
* `clickhouse4s-kyo` sits outside that promise while Kyo is on a release candidate (`1.0.0-RC7`).
* A project on Scala 3.9 or newer can use the library. One on Scala 3.3 LTS cannot, because TASTy is not forward
  compatible.

## Upgrading from 0.2.x to 1.0.0

Recompile. Code that calls the client needs no edit, and the imports of the instances are the same. The effects and streams
come from the new dependency [bridge4s](https://github.com/Sendline-now/bridge4s), and `clickhouse4s.Streamable` is the one of bridge4s.

## Migrating from 0.1.0 to 0.2.0

Upgrade all clickhouse4s modules together. `mimaReportBinaryIssues` passes against 0.1.0 for every module
that 0.1.0 published. The breaks below are in source, product shape and behaviour.

* Existing constructor, `apply` and `copy` signatures remain available for `NativeSettings`,
  `HttpSettings`, `QueryOptions` and `Observation`. Their product arities changed. Replace positional
  extractor patterns and constructor function values with named field access and explicit lambdas.
  Recompile code that relies on product shape or derived serializers.
* Exhaustive matches on `Compression` and `DataType` need cases for `Zstd` and `AggregateFunction`.
  The optional integration artifacts have no 0.1.0 baseline.
* Error 319 (`UNKNOWN_STATUS_OF_INSERT`) after dispatch is now `WriteOutcome.Unknown`, not
  `ServerFailed`. Code that retries only `ServerFailed` will no longer retry it. Reconcile such a
  batch before writing it again.
* `Observation` has a new `errorType` field. Code that builds an `Observation` by position must name
  its arguments.
* Use `ServerError.code` instead of parsing exception strings. Parameter overflow now raises
  `IllegalArgumentException` on either transport. `execute` consumes status rows, so use `query` to
  inspect per-host outcomes. Silent commands and insert acknowledgements use `requestTimeout`.
* Native no longer brings in `clickhouse-data`. Declare it directly if the application imports it.
  Add `zstd-jni` explicitly to use [ZSTD](docs/connecting.md#compression). Compression, schema caching and buffered writes require opt-in.

## Release history

* `1.0.0` is the first stable release; the runtimes come from bridge4s. See the [changelog](CHANGELOG.md#100).
* `0.2.3` makes reads and HTTP inserts cheaper; binary compatible with 0.2.0, 0.2.1 and 0.2.2. See the
  [changelog](CHANGELOG.md#023).
* `0.2.2` makes inserts cheaper; binary compatible with 0.2.0 and 0.2.1. See the [changelog](CHANGELOG.md#022).
* `0.2.1` updates dependencies; binary compatible with 0.2.0. See the [changelog](CHANGELOG.md#021).
* `0.2.0` adds multiple hosts, buffered inserts, schema caching, compression, trace context and the
  logging4s, metrics4s and OpenTelemetry modules. See the [changelog](CHANGELOG.md#020).
* `0.1.0` is the first release.
