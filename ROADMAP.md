# Roadmap

[← back to the README](README.md) · [all guides](docs/README.md)

What is not in `clickhouse4s` yet, and what to do today.

| Area | Work left | What to do today |
| --- | --- | --- |
| Extra results | HTTP totals and extremes | Use Native `withTotals` or a separate aggregate query |
| Multiple hosts | Weighting and retrying a failed operation on another node | `Backend.cluster` checks nodes and skips the ones that are down |
| Types | Further `AggregateFunction` layouts, `Variant`, `Dynamic`, `BFloat16`, geo and interval types | Convert the column in the query, for example with `finalizeAggregation` or `toString` |
| Measurements | Long-running streams under connection churn, and a comparison with the Java client | Run the [benchmarks](BENCHMARKS.md) on your workload |

If you need one of these, open an issue describing what you are building. Real usage is what schedules an item.
