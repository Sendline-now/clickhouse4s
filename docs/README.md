# clickhouse4s guides

[← back to the README](../README.md)

Start with [Getting started](getting-started.md). The other guides can be read in any order.

## Start here

| Guide | Read it when you want to |
| --- | --- |
| [Getting started](getting-started.md) | install the library, walk through the quick start and choose modules |
| [Coming from JDBC and Doobie](coming-from-jdbc.md) | move a service query by query, with both libraries running |
| [Connecting](connecting.md) | configure Native TCP, TLS, credentials, health checks and timeouts |
| [HTTP adapters](http.md) | choose Apache, http4s or sttp and manage borrowed clients |

## Reading and writing

| Guide | Read it when you want to |
| --- | --- |
| [SQL and parameters](sql.md) | bind values, select typed columns and combine predicates |
| [Queries](queries.md) | choose a result size, stream rows and set query options |
| [Inserts](inserts.md) | write batches, prepare a writer and reconcile a failed insert |

## Models and testing

| Guide | Read it when you want to |
| --- | --- |
| [Row codecs](codecs.md) | map ClickHouse types, derive codecs and rename fields |
| [Testing](testing.md) | exercise failures locally and run against real servers |

## Runtime and errors

| Guide | Read it when you want to |
| --- | --- |
| [Runtimes](runtimes.md) | run the same query on cats-effect, ZIO, Kyo, rapid and ox |
| [Observation](observing.md) | record durations, row counts and outcomes |
| [Errors](errors.md) | interpret failures and decide what is safe to log |

## Other documents

* [CHANGELOG.md](../CHANGELOG.md) lists the changes per release.
* [COMPATIBILITY.md](../COMPATIBILITY.md) lists the tested versions and current limitations.
* [DESIGN.md](../DESIGN.md) explains the API and the protocol decisions.
* [BENCHMARKS.md](../BENCHMARKS.md) compares clickhouse4s with the Java client, JDBC and crobox, and shows how to run the benchmarks.
* [ROADMAP.md](../ROADMAP.md) lists outstanding work and workarounds.
* [CONTRIBUTING.md](../CONTRIBUTING.md) maps changes to modules and tests.
* [Examples](../examples/src/main/scala/clickhouse4s/examples) include the quick start and a daily report.
