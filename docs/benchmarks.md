# Benchmarks

Throughput, allocation and batch-size measurements for typical queries, with the command that reproduces them.

These are single-machine, single-thread figures. They show relative cost between query shapes and the effect of batch size. They are not a promise about any other hardware.

## Setup

| | |
|---|---|
| JVM | 21.0.13.1, G1 collector, 2 GB heap (`-Xms2g -Xmx2g`) |
| Machine | 20 cores, Windows 11 |
| Threads | One. Events are generated and pushed on the same thread that runs the query. |
| Events | Readings of `(ts LONG, sensor STRING, celsius DOUBLE)`. Event time advances 1 tick (1 ms) per event. |
| Runs | One warm-up run (up to 5 s), then 3 timed runs of 30 s. Tables show the median run. |
| Consumer | A trivial callback that counts result rows. |

**MB/s counts event data only**: the fixed-width fields plus the UTF-8 bytes of the text field, about 28 to 30 bytes per event. It does not include per-row overhead inside the engine, so it is `events/s` times a constant and tracks events/s. Wider events would raise MB/s and lower events/s.

## Results

| Query | Events/s | MB/s | Allocated per event | GCs in 30 s | Share of time in GC | Live heap after GC |
|---|---:|---:|---:|---:|---:|---:|
| Filter and project, rows written directly | 6.61M | 191 | 0.2 B | 0 | 0.0% | 8.2 MB |
| Filter and project, one record object per event | 5.11M | 148 | 40 B | 4 | 0.0% | 8.5 MB |
| Count per `TUMBLE(1s)`, no key | 6.30M | 176 | 81 B | 11 | 0.0% | 8.6 MB |
| `TUMBLE(1s)`, 10 keys | 5.08M | 142 | 91 B | 10 | 0.0% | 8.7 MB |
| `TUMBLE(1s)`, 1,000 keys | 3.92M | 117 | 337 B | 30 | 0.1% | 9.3 MB |
| `TUMBLE(1s)`, 100,000 keys | 3.70M | 118 | 337 B | 29 | 0.1% | 9.3 MB |
| `HOP(10s, 1s)`, 1,000 keys | 1.85M | 55 | 641 B | 27 | 0.1% | 11.5 MB |
| `SESSION(100ms)`, 1,000 keys | 2.52M | 75 | 341 B | 20 | 0.1% | 9.1 MB |
| `TUMBLE(1s)`, 1,000 keys, 50 ms disorder (slack 50) | 3.44M | 103 | 337 B | 27 | 0.1% | 9.3 MB |
| Join `WITHIN 5ms`, 1,000 keys | 4.30M | 111 | 136 B | 13 | 0.1% | 8.9 MB |

The queries:

```sql
-- filter and project
SELECT sensor, celsius * 9 / 5 + 32 AS f FROM readings WHERE celsius > 30
-- tumbling window (keys vary by case)
SELECT sensor, COUNT(*), AVG(celsius), MAX(celsius) FROM readings GROUP BY sensor, TUMBLE(1s)
```

The hop and session cases use the same select list with `HOP(10s, 1s)` and `SESSION(100ms)`.

Run-to-run spread in events/s was 0.2% to 6.4%.

### Reading the results

- **Filtering is cheap.** With rows written directly, the filter allocates almost nothing and never triggers a collection. Feeding record objects costs about 40 bytes per event and 23% of the speed, mostly the feed rather than the engine.
- **Aggregation costs more as keys grow, then levels off.** Going from 10 to 1,000 keys cuts throughput by about 23%. Going from 1,000 to 100,000 cuts it by a further 6%.
- **Hop windows cost in proportion to overlap.** Each event lands in 10 windows, and throughput is about half that of a tumbling window.
- **Aggregates allocate hundreds of bytes per event**, which fits the note in the [guide](guide.md) that group keys are held as boxed lists. Garbage collection stays under 0.2% of wall time, so the cost shows up as allocation and cache pressure rather than as pauses. This is the largest known cost and the first candidate for optimisation.
- **Live heap was 8 to 12 MB in every case.** This is a weak measure of state size. Windows close every second, so little state accumulates, and the figure comes from the heap pools after collections, sampled every 200 ms. Measuring memory for long windows or many open sessions needs a separate case.

## Batch size

The same filter and 1,000-key tumbling queries, swept across batch sizes (`IngestSettings.withBatchSize`). Sweep runs last 8 s each, 3 runs, median shown.

| Batch size | Filter, events/s | Tumble, 1,000 keys, events/s | Tumble live heap |
|---:|---:|---:|---:|
| 16 | 6.16M | 3.99M | 8.7 MB |
| **64** | **6.97M** | **4.41M** | 8.7 MB |
| 256 | 6.51M | 4.19M | |
| 1,024 (default) | 5.94M | 3.96M | 9.3 MB |
| 4,096 | 5.69M | 3.79M | |
| 16,384 | 5.69M | 3.71M | 14.4 MB |
| 65,536 | 5.02M | 3.43M | 14.3 MB |

- The fastest size was 64 rows. That is 17% faster than the default for the filter and 11% for the aggregate.
- Throughput falls steadily above 256 rows. At 65,536 rows it is 28% (filter) and 22% (aggregate) below the best.
- Very small batches (16) lose 10% to 12% against the best size, probably to per-batch overhead.
- Large batches also hold more live heap.
- A likely cause is that small batches stay in CPU cache. This was not tested directly, and the best size may differ on other processors.
- Smaller batches should also emit results sooner. Latency was not measured.

The default batch size is 1,024. These results suggest a value in the 64 to 256 range would be faster on this machine. The default has not been changed pending checks on other hardware.

## Checkpoint pause

How long `Engine.checkpoint` takes, and how large the result is, with state held for different numbers of keys. The engine is fed until every key has an open window, session or stored row, then checkpointed 15 times after 5 warm-ups. Checkpointing does not change the state, so every repeat does the same work.

The checkpoint is built in memory while the engine is locked, then written. These runs send the output nowhere, so the time shown is the time the engine is paused. Writing the bytes to a disk or a network happens after the engine is running again and is not included.

| Case | Checkpoint size | Pause, median | Pause, slowest | Restore | Bytes per key |
|---|---:|---:|---:|---:|---:|
| `TUMBLE(1h)`, 1,000 keys | 0.1 MB | 0.8 ms | 0.9 ms | 1.2 ms | 90 |
| `TUMBLE(1h)`, 100,000 keys | 9.2 MB | 39 ms | 60 ms | 50 ms | 92 |
| `SESSION(1h)`, 1,000 keys | 0.1 MB | 0.5 ms | 0.7 ms | 0.8 ms | 89 |
| `SESSION(1h)`, 100,000 keys | 9.1 MB | 53 ms | 62 ms | 46 ms | 91 |
| `TUMBLE(1h)`, 1,000 keys, 5 s slack (about 5,000 rows waiting) | 0.3 MB | 4.2 ms | 6.3 ms | 2.6 ms | 310 |
| Join `WITHIN 60s`, 1,000 keys (about 120,000 rows remembered) | 4.8 MB | 21 ms | 26 ms | 44 ms | |
| Join `WITHIN 60s`, 100,000 keys (about 120,000 rows remembered) | 5.0 MB | 26 ms | 32 ms | 48 ms | |

- **The pause grows with the amount of state, not with throughput.** About 90 bytes and 0.4 to 0.5 microseconds of pause per open group. 100,000 open groups pause the engine for roughly 40 to 50 ms, and 1,000 groups for about 1 ms.
- **Rows cost more than groups.** A join's pause follows the number of rows it remembers, not the number of keys: both join cases hold the same rows and pause for a similar time. About 40 bytes per row here.
- **Restore takes about as long as the pause.** It reads and rebuilds the same state.
- **Not measured:** the effect on events that arrive while a checkpoint is being taken (they wait for it), writing to a real file or network, and larger state. At the observed rate, 10 million open groups would pause for several seconds and need about 1 GB of memory for the checkpoint, since it is built in memory first.

## Not measured

- Multiple threads or multiple concurrent queries.
- Latency (time from event to result).
- Wider events, or events with many nullable columns.
- Joins with many matches per key, or long-lived windows and sessions holding large state.
- Other JVMs, collectors or operating systems.

## Reproducing

The harness lives in `src/benchmark/` and is not part of the published library or the normal build.

```
./gradlew benchmark                 # everything: takes roughly 25 minutes
./gradlew benchmark -Pbench=tumble  # only cases whose name contains "tumble"
./gradlew benchmark -Pseconds=5 -Pruns=2   # quicker, noisier
./gradlew benchmark -Psweep=false   # skip the batch-size sweep
./gradlew benchmarkCheckpoint       # checkpoint pause and size, a few minutes
```

Close other heavy programs first, and compare runs only on the same machine.
