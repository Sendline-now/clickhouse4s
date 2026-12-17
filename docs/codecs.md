# Row codecs

[← back to the README](../README.md) · [all guides](README.md)

Derive only the directions your model needs. This daily aggregate can be read by name even when the
query returns `hits` before `day`.

```scala
import java.time.LocalDate

import clickhouse4s.sql.*
import clickhouse4s.codec.*

final case class Daily(day: LocalDate, hits: UInt64) derives RowDecoder

val report = client.query[Daily](sql"SELECT count() AS hits, day FROM page_views GROUP BY day")
```

## Derivation and naming

`RowDecoder` reads a result, `RowEncoder` writes a batch and `RowCodec` does both. The decoder checks
the header before emitting rows. Extra columns, missing fields, duplicate names and incompatible types
fail with `CodecError`. An `Option` field expects a nullable column to be present.

A scalar decoder such as `client.query[UInt64](...)` accepts a single column with any label.
For a case class use aliases, or set `withNaming(FieldNaming.snakeCase)` on the read or table.
Set it separately for reads and writes. See [DailyReport.scala](../examples/src/main/scala/clickhouse4s/examples/DailyReport.scala).

## Type mappings

| ClickHouse | Scala |
| --- | --- |
| `Int8`, `Int16`, `Int32`, `Int64` | `Byte`, `Short`, `Int`, `Long` |
| `Int128`, `Int256` | `BigInt` |
| `UInt8`, `UInt16`, `UInt32`, `UInt64`, `UInt128`, `UInt256` | Same names from `clickhouse4s.codec` |
| `Float32`, `Float64`, `Bool` | `Float`, `Double`, `Boolean` |
| `String`, `Enum8`, `Enum16` | `String`, with enum labels as text |
| `FixedString(n)` | `Bytes` containing exactly `n` bytes |
| `UUID` | `java.util.UUID` |
| `IPv4`, `IPv6` | `java.net.Inet4Address`, `java.net.Inet6Address` |
| `Date`, `Date32` | `java.time.LocalDate` |
| `DateTime`, `DateTime64` | `java.time.Instant` |
| `Time`, `Time64(p)` | `java.time.Duration`, including negative values |
| `JSON` | `Json`, a UTF-8 document with a `.text` accessor |
| `Tuple(x Int32, y String)` | `(x: Int, y: String)` or `(Int, String)` |
| `Nested(x Int32, y String)` | `Vector[(x: Int, y: String)]` with `flatten_nested = 0` |
| `Decimal(p, s)` | `BigDecimal` |
| `Nullable(T)` | `Option[A]`, including `None` for `Nullable(Nothing)` |
| `Array(T)` | `Vector[A]` or `List[A]` |
| `Map(K, V)` | `MapEntries[K, V]` preserves order and duplicate keys. `Map[K, V]` rejects duplicate keys |
| `Tuple(T1, T2, ...)` | A positional Scala tuple in one column |
| `LowCardinality(T)` | The underlying supported scalar type |

Timestamps and decimals must fit the destination precision. See [SQL parameters](sql.md#parameter-types)
for the separate defaults used when binding values.

Named tuple labels and order must match. Ordinary tuples use position. For flattened Nested columns
select the component arrays individually. Use `Json("""{"a":1}""")` to write a document. ClickHouse
validates it and may normalize the text. The client requests JSON string serialization for plain
`JSON` columns. Typed paths and custom JSON declarations are outside this mapping.

## Text and binary data

ClickHouse `String` can contain arbitrary bytes. Choose the field type before deriving the row codec.

* `String` uses strict UTF-8. Invalid input raises `CodecError` with the column name.
* `Bytes` preserves the payload of `String` or `FixedString`. Use `Bytes(array)` to write and `toArray` to read a copy.
* To replace malformed sequences with U+FFFD, put `given ValueCodec[String] = ValueCodec.replacingUtf8`
  in scope where the model derives its codec. Replacement loses information.

## Numeric and timestamp precision

Integer widths must match. For example, use `UInt64` for `count()`. For a different result width use an
explicit SQL conversion. A tuple represents one Tuple column. For multiple columns use a case class.
`SimpleAggregateFunction(sum, UInt64)` reads as the underlying `UInt64`.

The default `Instant` codec rejects precision loss. To truncate on write, define
`given ValueCodec[Instant] = ValueCodec.truncateInstant(3)` before deriving the writer for `DateTime64(3)`.
Use precision zero for `DateTime`. This choice applies to every `Instant` field derived in that scope.

## Unsigned numbers

**Print `UInt64` with `decimalString`.** It stores the bits of a Long. Ordinary `toString` and string
interpolation can show a negative number above `Long.MaxValue`. Use `toBigInt` for arithmetic and
comparisons, or `toLongExact` for a checked conversion.

```scala
val largest = UInt64.from((BigInt(1) << 64) - 1)
val printed = largest.map(_.decimalString)
```

`printed` is `Right("18446744073709551615")`.

## Custom types

Map an existing scalar codec in both directions. Define the parameter separately if you also bind it in SQL.

```scala
final case class Path(value: String)

object Path:
  given ValueCodec[Path] = summon[ValueCodec[String]].imap(Path.apply)(_.value)
  given Parameter[Path]  = summon[Parameter[String]].contramap(_.value)
```

For whole rows, `RowDecoder.map` transforms a decoded result and `RowEncoder.contramap` adapts a write
model. `Table.column` requires a directly derived encoder.
