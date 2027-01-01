# Changelog

[← back to the README](README.md) · [compatibility](COMPATIBILITY.md)

## Unreleased

### Changed

* ZIO 2.2.0, logging4s 7.3.0 and metrics4s 3.1.0.

## 1.1.0

Binary compatible with `1.0.0`.

### Added

* **`clickhouse4s-ox`, a fifth runtime.** On [ox](https://ox.softwaremill.com) a query inside a `supervised` scope returns
  its rows, and `stream` is an `ox.flow.Flow`. Needs JDK 21. See [Runtimes](docs/runtimes.md#ox).

## 1.0.0

The first stable release. Breaks now wait for the next major version. Not binary compatible with `0.2.x`: recompile. See
[Upgrading from 0.2.x to 1.0.0](COMPATIBILITY.md#upgrading-from-02x-to-100).

### Changed

* The effects and streams of all runtimes come from [bridge4s](https://github.com/Sendline-now/bridge4s) `1.0.0`.

### Dependencies

* lz4-java 1.17.1, sttp 4.2.0, cats-effect 3.7.2 and bridge4s 1.0.0. The optional zstd-jni is tested with 1.6.0-3. The
  build uses sbt 2.1.4.

## 0.2.3

A patch release. Binary compatible with 0.2.0, 0.2.1 and 0.2.2, which MiMa checks.

### Changed

* **Reading rows allocates a fifth to a quarter less memory, and rows read over HTTP decode a fifth faster.** A column
  of a Native block is read without an object for each row index, and an array, a tuple and a `List` field are built
  without a collection in between. Over HTTP a column is read by a reader picked once for its type, where every value
  was matched against the type, and a whole integer is taken from the stream at once and not byte by byte. The numbers
  are in [BENCHMARKS.md](BENCHMARKS.md).
* **An HTTP insert sends the rows from the buffer they were encoded into.** It copied the batch first. With gzip or
  zstd the rows are compressed from that buffer. The Apache and http4s adapters send it as it is; the sttp adapter and
  a transport of your own still get a copy from `HttpRequest.body`.
* Apache HttpClient 5.7.

### Added

* `HttpRequest.length`, the size of the body in bytes.

## 0.2.2

A patch release. Binary compatible with 0.2.0 and 0.2.1, which MiMa checks.

### Changed

* **A batch insert allocates about a third of the memory it did, and takes less time.** A column is written by a
  writer picked once for its type, where every value was matched against the type. The rows of a column are read
  without an object for each index, a `List` field is encoded without a builder, and the buffer for the batch is sized
  from the table's columns before the first row is written. The numbers are in [BENCHMARKS.md](BENCHMARKS.md).
* A `LowCardinality` column tells `0.0` from `-0.0` when it builds its dictionary. They were written as one value.

## 0.2.1

A patch release. Binary compatible with 0.2.0, which MiMa checks.

### Dependencies

* lz4-java 1.16.0, Apache HttpClient 5.6.6, ZIO 2.1.28, opentelemetry-api 1.69.1, logging4s 7.2.1 and metrics4s 2.1.2.
  The optional zstd-jni is tested with 1.5.7-29. The build uses sbt 2.1.3.

## 0.2.0

### Added

* Per-client defaults, explicit unsafe settings, independent connection budgets and Native mTLS.
* [Multiple hosts](docs/connecting.md#multiple-hosts) with `Backend.cluster`. A node that answered recently is used
  without a ping, a node that fails a ping is skipped and checked in the background, and a full pool is not taken for a
  failed node.
* [Buffered inserts](docs/inserts.md#buffer-events) with a bounded queue. They report dropped, failed and unconfirmed
  rows, fail a row the codec rejects without losing the rest of its batch, and try once more at once when closed during
  a retry pause. Repeating an unknown outcome requires explicit opt-in.
* Native schema caching. After DDL that the model still fits, such as a longer enum, writes describe the table again or
  use the insert sample instead of failing.
* HTTP reads can opt into [server cancellation on disconnect](docs/http.md#cancelling-a-read).
* Typed comparisons, `Sql.or`, enum derivation, validating codecs, checked `UInt64` counts, Duration and JSON parameters.
* Native totals and [typed aggregate states](docs/codecs.md#aggregate-states) for supported layouts.
* Native ZSTD, HTTP gzip and ZSTD, bulk reads of fixed-width numeric columns and an internal Native checksum.
* Pool and server counters in observations, with the ClickHouse error code and the error class name.
* Optional modules: logging4s, OpenTelemetry trace context on Native and HTTP, and metrics4s with
  [ready metric definitions](docs/observing.md#logging4s-and-metrics4s) for operations and buffers.

### Changed

* Error 319 (`UNKNOWN_STATUS_OF_INSERT`) after dispatch is reported as `WriteOutcome.Unknown` on both transports. It
  was `ServerFailed`.
* `execute` drains command results on both protocols. Use `query` to inspect status rows.
* Quiet commands and insert acknowledgements on Native use the remaining request deadline.
* Write errors include column and row. Server errors include symbolic names and a transient flag.
* `clickhouse-data` is now test-only for Native.

### Fixed

* Native preserves server errors containing invalid UTF-8 and reuses synchronized sockets after an insert rejection.
* Column names and type declarations can occupy up to 1 MiB each.
* SQL accepts a CTE named `totals`, quotes custom text-like parameters in collections and checks the same parameter
  length on both transports.

See [migration notes](COMPATIBILITY.md#migrating-from-010-to-020).

## 0.1.0

First public release.

### Added

* Native TCP with TLS, a bounded pool, health checks, per-query timeouts, Cancel with a bounded drain and optional LZ4.
* HTTP with RowBinary and adapters for Apache HttpClient, http4s and sttp. Headers and body have separate timeouts, and
  an error after the first rows is recognised.
* Clients for cats-effect, ZIO, Kyo and rapid with streaming reads.
* Typed SQL bindings, case class selectors and derived row codecs, including wide models.
* Batch, prepared and streaming inserts with query IDs, deduplication tokens and explicit write outcomes.
* Codecs for named tuples, unflattened `Nested` columns, `Time`, `Time64`, unsigned 128 and 256-bit integers, plain JSON
  and binary strings.
* Operation observers for timings and outcomes, without SQL values.
* A testkit with a scripted Native server, runtime checks and the contract for an HTTP adapter.

[Roadmap](ROADMAP.md) lists what is missing.
