# Errors

[← back to the README](../README.md) · [all guides](README.md)

Match on the error type. This Cats Effect example preserves the failure while recording only the
server code and query ID.

```scala
import cats.effect.IO

import clickhouse4s.ServerError
import clickhouse4s.sql.*

val result = client.query[Int](sql"SELECT toInt32(1)").one.onError {
  case error: ServerError => IO.println(error.getMessage)
}
```

## Read failures

| Failure | What to check |
| --- | --- |
| `ServerError` | `code` and `queryId` identify the server failure and request |
| `clickhouse4s.codec.CodecError` | Column names, nullability, type widths and precision |
| `CardinalityError` | The row count requested by `one`, `option` or `collectAtMost` |
| `ProtocolError` | A missing header, unexpected packet or unsupported result such as extremes |
| `IllegalArgumentException` | Invalid options or rejected SQL fragments |
| `java.util.concurrent.TimeoutException` | Request budget, inactivity and pool contention |
| `java.io.IOException` | Transport interruption or an unexpected HTTP status |

A late server error can follow valid rows, including in an HTTP 200 response. Treat a consumed prefix as
partial data. A side effect already performed for a row will remain visible if the stream subsequently fails.

## Write outcomes

When a batch fails, inspect `InsertFailure.queryId`, `outcome` and `underlying`. A failure during
`prepare` happens before there is a batch to submit.

| `WriteOutcome` | What is known | Next step |
| --- | --- | --- |
| `NotSent` | The row payload was never submitted | Fix the cause before trying again |
| `ServerFailed` | The server reported an error after dispatch | Check for partial writes, including dependent views |
| `Unknown` | The acknowledgement is missing or unusable, or the server answered with error 319 | Reconcile the logical batch against stored data |

Neither a reported error nor a lost connection guarantees rollback. Direct writes never replay a batch. [Buffered inserts](inserts.md#buffer-events) have a separate retry policy.
See [Insert options](inserts.md#set-options-per-batch) for query IDs and deduplication tokens.

## What is safe to log

`ServerError.getMessage` includes a known symbolic name such as `UNKNOWN_TABLE`. `codeName` is
empty for unknown codes. `isTransient` identifies resource pressure and temporary availability
failures. Reconcile writes separately. `getMessage` and `toString` omit server text. `serverName` and `serverMessage` can include
sensitive details. Invalid UTF-8 in a server message becomes the replacement character. A Native
insert rejected by the server still reports `ServerFailed` after the payload was sent. Error 319
(`UNKNOWN_STATUS_OF_INSERT`) means the server itself does not know whether the rows were written, so
both transports report it as `Unknown`. HTTP extracts the exception name when supplied by the server. The message can
still vary between versions. Transport failures hide the raw request URI and underlying exception. Inspect them only in a trusted context. Avoid logging
cause chains, SQL bindings, HTTP URLs, credentials and tokens. See [Security](../SECURITY.md).
