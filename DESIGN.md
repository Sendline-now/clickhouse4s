# Design notes

[← back to the README](README.md) · [all guides](docs/README.md)

The common operation is a parameterized query that returns a typed stream. The client owns the wire
protocol, the application chooses how to run it, and a row codec connects Scala types to the result
header. [DailyReport](examples/src/main/scala/clickhouse4s/examples/DailyReport.scala) shows these
pieces in one place.

## Why Native TCP comes first

ClickHouse sends typed column blocks and supplies a sample header before a Native insert. That lets
the client check a live schema before uploading a batch. It also makes the client responsible for
protocol revisions, flow control, authentication and clean connection reuse.

Each operation leases one channel. An idle channel can have gone away while no reads were pending.
A Ping before reuse detects that case. Reconnecting before dispatch is safe. After sending data, a
lost acknowledgement leaves the write outcome unknown.

## Why HTTP is separate

An HTTP deployment may already have a proxy, TLS configuration and connection pool. The HTTP module
builds a single request and interprets ClickHouse's response. The adapter handles the network exchange.
This keeps URL encoding, RowBinary decoding and late exceptions consistent across Apache, http4s and sttp.
Applications can provide [another adapter](docs/http.md#custom-adapters).

## What the compiler knows

The compiler checks direct case class selectors, the types accepted by column helpers and the
availability of codecs and parameters. String interpolation preserves SQL fragments and binds values
separately. The server owns SQL syntax and the actual table schema. A result can change between two
calls, so every execution binds the decoder to the returned names and types.

## Where the runtime comes in

`ClickHouseClient[F, S]` exposes effects for single results and the application's stream type for reads.
The runtime adapter brackets a session and turns cursor pulls into stream elements. Transport modules
can therefore share protocol handling across all four runtimes. An early stop releases the lease.
Native sends Cancel on early exit and reuses the connection after a bounded drain reaches a terminal packet.

## Why writes have outcomes

ClickHouse can fail after accepting part of an insert. A receipt counts submitted rows. A failure records
what the client knows about dispatch. Applications own the decision to retry because only they know
the logical batch identity and the table's deduplication policy. See [Write outcomes](docs/errors.md#write-outcomes).

## The wire protocols

- **Native TCP** speaks protocol revisions 54459 and 54460. The first is the oldest with typed query parameters. The
  range stays below sparse serialization and chunked packets, and an unknown packet fails the query, because its length
  is not known and it cannot be skipped.
- **A pooled connection** is checked with Ping before it is reused. The client may open one fresh connection at that
  point, because nothing has been sent. A submitted request is never sent again.
- **HTTP reads** require the `X-ClickHouse-Exception-Tag` header. ClickHouse can append an error to a response that
  already said 200, and in a binary format that error could be read as rows. The tag is what tells them apart, so a
  response without it is refused before the first row.
- **HTTP over a client of your own** goes through a small exchange interface: one attempt, no redirects, a response
  that can be aborted from another thread. `clickhouse4s-http-testkit` checks an adapter against it.

## Rejected alternatives

- **The official Java client as the HTTP layer.** Version 0.11.3 does not pass the exception tag on to its caller.
- **Buffering every result on the server** with `wait_end_of_query`. It would avoid late errors at the price of the time
  to the first row. The client uses it only for commands and inserts.
- **Retrying inserts.** Only the application knows the identity of a batch and the deduplication rules of its table.
