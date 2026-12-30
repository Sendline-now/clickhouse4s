# Contributing to clickhouse4s

[← back to the README](README.md)

## Documentation

| Where | What belongs there |
| --- | --- |
| [README](README.md) | Quick start, short tour, runtime and transport choices, modules |
| [Guides](docs/README.md) | One page per task, with a working example, defaults and failure cases |
| [Design](DESIGN.md), [Compatibility](COMPATIBILITY.md), [Benchmarks](BENCHMARKS.md), [Roadmap](ROADMAP.md), [Changelog](CHANGELOG.md) | Decisions, tested versions, measurements, gaps and release history |

Add each new guide to both indexes and link back to the README from the top. Keep the quick start in
sync with [Main.scala](examples/src/main/scala/clickhouse4s/examples/Main.scala).

## Build and test

Use JDK 25 and sbt 2.1.2. In a Windows shell use `sbt.bat --jvm-client` if needed.

```sh
sbt "compile; testFull; examples/compile"
sbt "scalafmtCheckAll; scalafmtSbtCheck; it/Test/scalafmtCheck; benchmarks/scalafmtCheck; clientBenchmarks/scalafmtCheck"
sbt "it/Test/compile; benchmarks/compile; clientBenchmarks/compile"
```

Run `sbt "core/testOnly *SqlSpec"` to check one suite. Format the changed module with, for example,
`sbt "core/scalafmt; core/Test/scalafmt"`. The [integration suite](docs/testing.md#integration-tests)
uses Docker or two local test servers. Run it for changes that affect the wire format, queries or writes.

## Where to make a change

| Area | Source | Check |
| --- | --- | --- |
| SQL, options, table selectors | [core](core/src/main/scala/clickhouse4s) | `core/testFull` |
| Type mapping, row derivation | [codec](codec/src/main/scala/clickhouse4s/codec) | `codec/testFull` |
| Column blocks and row bytes | [codec/native](codec/native), [codec/rowbinary](codec/rowbinary) | `codecNative/testFull`, `codecRowBinary/testFull` |
| TCP, TLS and pooling | [backend/native](backend/native) | `native/testFull` |
| HTTP and adapters | [backend/http](backend/http) | `http/testFull` and each adapter's suite |
| Effect and stream lifetimes | [runtime](runtime) | `cats/testFull`, `zio/testFull`, `kyo/testFull`, `rapid/testFull`, `ox/testFull` |
| Shared protocol checks | [testkit](testkit) and [testkit/http](testkit/http) | [Testing](docs/testing.md) |
| Examples and live servers | [examples](examples), [it](it) | `examples/compile`, `it/test` |
| Time and allocation | [benchmarks](benchmarks), the competitors in [benchmarks/client](benchmarks/client) | [Benchmarks](BENCHMARKS.md) |

## Adding support

* **A ClickHouse type.** Define the logical mapping and parser, then check Native and RowBinary reads
  and writes. Exercise nullability, empty columns and out-of-range values. SQL parameter binding is a
  separate decision.
* **An HTTP adapter.** Preserve the encoded request and the owner's lifetime. Run `HttpContract.verify`
  and add the adapter to the integration matrix.
* **A runtime.** Implement scoped effects and streams, then exercise early exit, late failure and
  cancellation with `RuntimeProbe`. Verify that the next operation can acquire the only pool slot.

## Before opening a pull request

* Keep public types independent of optional transports and runtimes.
* Include a regression test for the behavior you changed. Run the affected suites and format checks.
* Update the relevant guide, examples and [changelog](CHANGELOG.md).
* Remove credentials, raw query parameters and customer data from reproductions.

Please follow the [code of conduct](CODE_OF_CONDUCT.md) and report vulnerabilities [privately](SECURITY.md).

## sbt projects

The artifact is `clickhouse4s-` and the name in the second column.

| sbt project | Artifact | Directory |
| --- | --- | --- |
| `core`, `codec` | `core`, `codec` | `core`, `codec` |
| `codecNative`, `codecRowBinary` | `codec-native`, `codec-rowbinary` | `codec/native`, `codec/rowbinary` |
| `native` | `native` | `backend/native` |
| `http`, `httpApache`, `httpFs2`, `http4s`, `sttp` | `http`, `http-apache`, `http-fs2`, `http4s`, `sttp` | `backend/http` |
| `cats`, `zio`, `kyo`, `rapid`, `ox` | the same | `runtime` |
| `logging4s`, `metrics4s`, `opentelemetry` | the same | `integrations` |
| `testkit`, `httpTestkit` | `testkit`, `http-testkit` | `testkit`, `testkit/http` |

## Releasing

1. In one pull request, set the version in `build.sbt` and in the install snippets, and add a section to
   [CHANGELOG.md](CHANGELOG.md).
2. After the merge, tag that commit on `main` with the version: `v` and the number, as in `v0.2.0`.
3. The [Release](.github/workflows/release.yml) workflow checks the tag, runs CI again, including the integration
   tests, and then waits for a maintainer to approve the `maven-central` environment.
4. After the approval it signs the artifacts and publishes them to Maven Central. A published version cannot be
   replaced or deleted.
