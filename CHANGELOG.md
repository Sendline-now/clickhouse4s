# Changelog

[← back to the README](README.md) · [compatibility](COMPATIBILITY.md)

## Unreleased

* Native preserves server errors containing invalid UTF-8 and reuses synchronized sockets after an insert rejection.
* Quiet commands and insert acknowledgements on Native use the remaining request deadline.
* `execute` drains command results on both protocols. Use `query` to inspect status rows.
* Column names and type declarations can occupy up to 1 MiB each.
* SQL accepts a CTE named `totals`, quotes custom text-like parameters in collections and checks the same parameter length on both transports.
* HTTP reads can opt into [server cancellation on disconnect](docs/http.md#cancelling-a-read).
* [Buffered inserts](docs/inserts.md#buffer-events) bound queued rows and report dropped, failed and unconfirmed writes. Repeating an unknown outcome requires explicit opt-in.
* Added per-client defaults, explicit unsafe settings, independent connection budgets, Native mTLS, schema caching and multi-host routing.
* Added typed comparisons, `Sql.or`, enum derivation, validating codecs, checked `UInt64` counts, Duration and JSON parameters.
* Added Native totals and [typed aggregate states](docs/codecs.md#aggregate-states) for supported layouts.
* Write errors include column and row. Server errors include symbolic names and a transient flag.
* Added Native ZSTD, HTTP gzip and ZSTD, bulk reads of fixed-width numeric columns and an internal Native checksum. `clickhouse-data` is now test-only for Native.
* Added pool and server counters, error codes and optional logging4s, metrics4s and OpenTelemetry modules.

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
