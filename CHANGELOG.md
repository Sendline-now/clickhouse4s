# Changelog

[← back to the README](README.md) · [compatibility](COMPATIBILITY.md)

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
