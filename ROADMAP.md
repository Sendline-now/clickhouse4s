# Roadmap

[← back to the README](README.md) · [all guides](docs/README.md)

What is not in `clickhouse4s` yet, and what to do today.

| Area | Work left | What to do today |
| --- | --- | --- |
| Extra results | Expose totals and extremes alongside the main rows | Request a separate aggregate query |
| Multiple hosts | Endpoint selection, health and failure handling | Configure one endpoint per client. Reconcile writes before any failover |
| Types | `AggregateFunction`, `Variant`, `Dynamic`, `BFloat16`, geo and interval types | Convert the column in the query, for example with `finalizeAggregation` or `toString` |
| Measurements | Long-running streams under connection churn, and a comparison with the Java client | Run the [benchmarks](BENCHMARKS.md) on your workload |

If you need one of these, open an issue describing what you are building. Real usage is what schedules an item.
