# SQL and parameters

[← back to the README](../README.md) · [all guides](README.md)

Given a client and an `analytics.page_views` table, build a predicate from a case class field.

```scala
import clickhouse4s.*
import clickhouse4s.sql.*
import clickhouse4s.codec.{RowCodec, UInt64}

final case class View(pagePath: String, visitor: UInt64, referrer: Option[String]) derives RowCodec

val views = Table[View]("analytics", "page_views").withNaming(FieldNaming.snakeCase)
val path  = views.column(_.pagePath)
val ref   = views.column(_.referrer)
val where = Sql.and(path.equalTo("/docs"), ref.isNull)

val count = sql"SELECT count() FROM $views WHERE $where"
```

Run `client.query[UInt64](count).one`. The column selector translates `pagePath` to `page_path`.
A missing case class field or `path.equalTo(42)` fails to compile. Use `isNull` or `isNotNull` for
optional columns. Other predicates include `notEqualTo`, `<`, `<=`, `>`, `>=`, `between` and `in`.

```scala
val pages = Sql.or(path.in(Seq("/", "/docs")), path.between("/guide", "/help"))
```

## What interpolation does

| Interpolated argument | Interpretation |
| --- | --- |
| A value with a `Parameter[A]` | A typed value bound separately from the statement |
| `Table`, `Column`, `Identifier`, `QualifiedName` | One or more identifier components |
| `Sql` | A fragment with its own bindings |

Use `Identifier.of(name)` for one component and `QualifiedName.of(database, table)` for two.
A single `"db.table"` is one name. Build a list of fragments with `Sql.join(parts, sql", ")`
or combine predicates with `Sql.and(first, rest*)`. An empty join produces `Sql.empty`.

## Parameter types

String, Boolean, signed integers through Long, unsigned integers through UInt256, Float, Double and UUID
have built-in bindings. `BigInt` binds as `Int256`. IPv4 and IPv6 use `Inet4Address` and `Inet6Address`. `Option[A]` binds a nullable scalar. `Seq`, `List`, `Set` and `Vector` bind arrays, including
`Vector[Option[String]]`. `Map[K, V]` binds a ClickHouse Map.
A Scala tuple binds one positional Tuple. `Bytes` binds arbitrary binary data as a String with
hexadecimal escapes, up to 256 KiB per value. Nullable arrays are unsupported. Give `None` and empty vectors an explicit element type.

| Scala | Default ClickHouse parameter | Override |
| --- | --- | --- |
| `java.time.Duration` | `Time64(9)` | `Parameter.duration(p)`, enable `enable_time_time64_type` on the server |
| `Json` | `JSON` | JSON text |
| `LocalDate` | `Date32` | Years 1900 through 2299 |
| `Instant` | `DateTime64(9, 'UTC')` | `Parameter.instant(p)` |
| `BigDecimal` | `Decimal(38,12)` | `Parameter.decimal(precision, scale)` |

```scala
import clickhouse4s.codec.Parameter

val price = Sql.parameter(BigDecimal("12.50"))(using Parameter.decimal(18, 2))
val items = sql"SELECT name FROM products WHERE price >= $price"
```

Conversions that would lose precision fail. For a domain type, adapt the underlying parameter with
`contramap` or define `Parameter.custom[A](dataType)(render)` with a validated `DataType`. See [Custom types](codecs.md#custom-types).

## Guardrails

Write one statement without a trailing semicolon. Leave interpolations outside quotes and comments.
The guard rejects manual parameter braces and map literals such as `{'a': 1}`. Use `map('a', 1)`.
`USE` and `SET` are rejected to protect pooled sessions. Use [`withTotals`](queries.md#totals) for `WITH TOTALS`. A statement can have at most 1,024 bindings.
Each rendered parameter, including escapes and collection delimiters, is limited to 1,048,576 UTF-16
code units. Both transports reject a larger value with `IllegalArgumentException` before dispatch.

`Sql.unsafeRaw` bypasses placeholder validation for the entire composed statement. The session command check still applies. Keep user input out of raw
fragments, including sort directions. Choose between fixed fragments such as `sql"ASC"` and `sql"DESC"`.
