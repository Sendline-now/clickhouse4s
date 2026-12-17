# Benchmarks

[← back to the README](README.md) · [all guides](docs/README.md)

[BlockBenchmark](benchmarks/src/main/scala/clickhouse4s/benchmarks/BlockBenchmark.scala) measures
decoding in memory. Each invocation reads 16,384 rows with a `UInt64` ID and a String path.
Setup encodes the same rows in each format and checks that their decoded checksums agree.

| Method | Work inside the measurement |
| --- | --- |
| `nativeDecode` | Read a Native block, bind the decoder and visit each row |
| `rowBinaryDecode` | Read the names and types, bind the decoder and consume each RowBinary row |

Both methods derive the same Scala model and sum IDs and path lengths. Network calls, TLS,
server execution and batch encoding are outside the measurement.

## Reproducing the run

Use JDK 25 on an idle machine. List the benchmarks first, then run with allocation profiling.

```sh
sbt "benchmarks/compile; benchmarks/Jmh/run -l"
sbt "benchmarks/compile; benchmarks/Jmh/run -f 3 -wi 5 -i 5 -prof gc .*BlockBenchmark.*"
```

`@OperationsPerInvocation(16384)` normalizes results per row. Read throughput as rows per second
and `gc.alloc.rate.norm` as bytes per row. Record the revision, JDK, CPU, heap settings, forks,
warmup and measurement durations with any results.

## Compare clients

[ClientBenchmark](benchmarks/src/main/scala/clickhouse4s/benchmarks/ClientBenchmark.scala) compares
Native TCP, Apache HTTP and the official Java client v2 over HTTP. Use a disposable server on
127.0.0.1 with ports 9000 and 8123, an empty default password and no TLS. Each invocation reads
16,384 Int64 values from `numbers` and returns their sum. Setup validates the checksum on each
path before measurement. Clients are reused, compression is off and the query uses one server thread.
Override the ports with `-p nativePort=9000 -p httpPort=8123`. Native includes its default pool probe. Measurements include runtime and transport overhead.

```sh
sbt "benchmarks/compile; benchmarks/Jmh/run -t 1 -f 3 -wi 5 -i 5 -prof gc .*ClientBenchmark.*"
```

Report queries per second and bytes per query. There are no comparative results yet.

## Results

The following measurements used the 0.1.0 decoder and `ByteArrayInputStream`. The current benchmark
uses an unsynchronized array source. Rerun both implementations with the same source before comparing.

17 December 2026. Windows, Core i7-13700KF, OpenJDK 25.0.1,
default heap, one worker, two forks, three one-second warmups and five one-second measurements per fork.

```sh
sbt "benchmarks/clean; benchmarks/compile; benchmarks/Jmh/run -f 2 -wi 3 -w 1s -i 5 -r 1s -prof gc .*BlockBenchmark.*"
```

| Decoder | Throughput, million rows/s | Allocated bytes/row |
| --- | ---: | ---: |
| Native block | 4.27 ± 1.14 | 171.77 |
| RowBinary | 3.42 ± 1.02 | 135.96 |

The preceding run decoded every UTF-8 string through a character buffer. It allocated 315.81 and
279.99 bytes per row respectively. Decoding directly to a String and checking a possible replacement
character separately saved about 144 bytes per row on this workload. The paths in the fixture are
ASCII. Throughput varied substantially between iterations, so these runs do not establish a speed ranking.

This measures decoding in memory only.
