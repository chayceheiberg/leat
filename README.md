<p align="center">
  <img src="assets/logo.svg" alt="Leat logo" width="128" height="128">
</p>

<h1 align="center">Leat</h1>

<p align="center">
  <b>SQL over streams of timestamped events. One jar, no dependencies, no server.</b>
</p>

<p align="center">
  <a href="https://github.com/chayceheiberg/leat/actions/workflows/ci.yml"><img src="https://github.com/chayceheiberg/leat/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://raw.githubusercontent.com/chayceheiberg/leat/badges/coverage.svg" alt="Line coverage">
  <img src="https://img.shields.io/badge/Java-21%2B-blue" alt="Java 21+">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-green" alt="Apache 2.0"></a>
</p>

Leat runs SQL queries over events as they arrive: sensor readings, trades, clicks, log lines.
Events are described with a record, queries are plain SQL such as "average temperature per sensor
every 10 seconds", and each result is handed to a callback once it is final. It runs inside the
application that produces the events, so there is nothing to deploy.

## Why Leat

- **Plain SQL with time built in.** Tumbling, hopping and session windows, and joins of two streams
  that match events within a time bound, are part of the language.
- **Correct when events arrive late or out of order.** Queries use the time each event carries.
  Results are emitted once they are final, and the same events give the same answers whether they
  arrive live or are replayed from a file.
- **Fast.** On one thread, the benchmark machine filtered 6.6 million events per second and
  computed per-key tumbling-window aggregates at 3.9 million per second with 1,000 keys. Events
  move through the engine in batches of typed column arrays, not as one object each.
  See [benchmarks](docs/benchmarks.md).
- **Restarts without losing state.** Open windows, sessions and join state can be saved and
  restored, so a restarted program carries on with the results it would have given had it never
  stopped.
- **Small and checked.** One jar with no dependencies, Java 21. The examples in the docs run as
  tests, and the build fails if coverage falls below a floor.

## A first query

This is a complete program. It reads temperature readings and prints the average and peak per
sensor in every 10-second window.

```java
import dev.leat.query.Engine;
import dev.leat.query.StreamDef;
import dev.leat.query.TickUnit;

public class FirstQuery {

    // 1. Describe the events with a record. Its fields become the columns.
    record Reading(long ts, String sensor, double celsius) {}

    public static void main(String[] args) {
        try (Engine engine = new Engine()) {
            // 2. Register a stream and say which field is the event time.
            engine.register(StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS)
                    .withDefaultTimeColumn("ts"));

            // 3. Ask a question in SQL and say what to do with each answer.
            engine.query("""
                    SELECT sensor, AVG(celsius) AS average, MAX(celsius) AS peak, window_start
                    FROM readings
                    GROUP BY sensor, TUMBLE(10s)
                    """)
                    .onRow(row -> System.out.printf("%-8s window starting at %5d ms: average %.1f, peak %.1f%n",
                            row.getString("sensor"), row.getLong("window_start"),
                            row.getDouble("average"), row.getDouble("peak")));

            // 4. Send events in.
            var readings = engine.writer("readings", Reading.class);
            readings.append(new Reading(1_000, "kitchen", 21.0));
            readings.append(new Reading(4_000, "kitchen", 23.0));
            readings.append(new Reading(6_000, "garage", 12.5));
            readings.append(new Reading(12_000, "kitchen", 22.0));
        } // 5. Closing the engine ends the stream, so the windows still open are emitted.
    }
}
```

It prints:

```
kitchen  window starting at     0 ms: average 22.0, peak 23.0
garage   window starting at     0 ms: average 12.5, peak 12.5
kitchen  window starting at 10000 ms: average 22.0, peak 22.0
```

The first three readings fall in the window from 0 to 10 seconds, and the reading at 12 seconds
starts the next one. Leat prints a window only once it knows nothing earlier can still arrive. In a
live feed that happens as time moves on. Here the events are sent in one go, so everything is
printed when the engine closes.

## Results as records, or as rows

A result can be read straight into a record. Its components are matched to the result columns by
name (`windowStart` matches `window_start`), so the compiler checks every use.

```java
record Summary(String sensor, double average, double peak, long windowStart) {}

engine.query("""
        SELECT sensor, AVG(celsius) AS average, MAX(celsius) AS peak, window_start
        FROM readings
        GROUP BY sensor, TUMBLE(10s)
        """)
        .onRow(Summary.class, s -> System.out.println(s.sensor() + " peaked at " + s.peak()));
```

A record that does not fit the columns is an error as soon as it is registered, listing every
difference, instead of a wrong value later. The row API from the first program is still there,
for reading columns directly with no allocation per result, for hearing watermarks, or for queries
whose columns are not known in advance.

## What can be asked?

Queries are a small dialect of SQL. These are the shapes that can be built, all checked against the
`readings` stream above (plus a `maintenance` stream for the join):

| I want to... | Query |
|---|---|
| Filter and compute | `SELECT sensor, celsius * 9 / 5 + 32 AS fahrenheit FROM readings WHERE celsius > 30` |
| Summarize every minute | `SELECT sensor, COUNT(*) AS n, AVG(celsius) AS average FROM readings GROUP BY sensor, TUMBLE(1m)` |
| Keep only some groups | `SELECT sensor, MAX(celsius) AS peak FROM readings GROUP BY sensor, TUMBLE(1m) HAVING MAX(celsius) > 30` |
| Choose between values | `SELECT sensor, CASE WHEN celsius > 30 THEN 'hot' ELSE 'ok' END AS state FROM readings` |
| Use overlapping windows | `SELECT sensor, MAX(celsius) AS peak, window_start FROM readings GROUP BY sensor, HOP(1m, 10s)` |
| Group bursts of activity | `SELECT sensor, COUNT(*) AS n, window_start, window_end FROM readings GROUP BY sensor, SESSION(30s)` |
| Match two streams in time | `SELECT r.sensor, r.celsius, m.note FROM readings AS r JOIN maintenance AS m ON r.sensor = m.sensor WITHIN 5m` |

- `TUMBLE(size)` cuts time into back-to-back windows. `HOP(size, slide)` makes windows that overlap.
  `SESSION(gap)` ends a window after a quiet gap.
- Aggregates are `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`.
- Durations are written `500ms`, `10s`, `5m`, `2h` or `1d`.
- `WITHIN 5m` matches rows whose event times are at most five minutes apart.

The full language, with every rule and error code, is in [docs/language.md](docs/language.md).
Mistakes are reported with a code, a line and a column:

```
E103 at line 1, column 39: GROUP BY needs a window (TUMBLE, HOP or SESSION); an aggregate over an unbounded stream is not allowed
```

## Checkpoints: save and restore state

A checkpoint saves everything the queries are holding: windows still open, sessions in progress,
rows a join remembers, and events waiting to be put in order. After a restart, set up the same
streams and queries, restore, and continue.

```java
// Whenever convenient: save the state of every query.
try (OutputStream out = Files.newOutputStream(file)) {
    engine.checkpoint(out);
}

// After a restart: register the same streams and queries, then restore before sending any events.
try (InputStream in = Files.newInputStream(file)) {
    restarted.restore(in);
}
```

The program keeps its own position in the source (an offset, say) next to the checkpoint and
resumes from there. Results then match a run that was never interrupted. The [guide](docs/guide.md)
covers what must match and what is guaranteed, and the [benchmarks](docs/benchmarks.md) show how
long a checkpoint pauses the engine.

## How it behaves

- **Event time.** Queries use the timestamp each event carries, not the wall clock, so the same
  events give the same answers now or replayed from last year's file.
- **Answers appear when they are final.** A window is emitted once, when a *watermark* says no
  earlier event can still arrive. Events may arrive out of order within a configurable `slack`; later
  ones are *late* and are dropped, raise an error, or go to a side output.
- **Nulls work as in SQL.** Declare a column nullable (`Double` rather than `double`) and use
  `IS NULL` and `COALESCE`.
- **Records inside records.** A field that is itself a record becomes columns named after the path,
  such as `venue.name`, and queries use the same path: `WHERE venue.country = 'US'`.
- **Built for volume.** Events travel in batches of typed arrays, one per column, not one object each.

[docs/guide.md](docs/guide.md) explains each of these, with code.

## Getting started

Leat needs **JDK 21 or newer** and has no dependencies of its own. It is on Maven Central.

Gradle:

```kotlin
dependencies {
    implementation("io.github.chayceheiberg:leat:0.2.0")
}
```

Maven:

```xml
<dependency>
    <groupId>io.github.chayceheiberg</groupId>
    <artifactId>leat</artifactId>
    <version>0.2.0</version>
</dependency>
```

Then copy the program above into a project and run it.

To build the latest code from source instead:

```
git clone https://github.com/chayceheiberg/leat.git
cd leat
./gradlew jar        # on Windows: gradlew.bat jar
```

The jar is written to `build/libs/`.

## Learn more

- **[User guide](docs/guide.md)**: streams, results, pushing events, joins, late data, checkpoints,
  errors, which classes are the supported API, and current limits.
- **[Query language](docs/language.md)**: every clause, type and error code.
- **[Benchmarks](docs/benchmarks.md)**: throughput and memory for typical queries, and how to rerun them.
- **[QuickstartTest](src/test/java/dev/leat/QuickstartTest.java)**: the examples in these pages,
  run as tests so they cannot drift out of date.
- **[Design notes](docs/checkpointing.md)**: how checkpoints work, and how
  [nested records](docs/nested-records.md) become columns. Each larger feature starts as a short design
  document that is reviewed before the code.
- **[Contributing](CONTRIBUTING.md)**: building, tests, and the one rule about Trill.

Not supported yet: outer joins, joins of more than two streams, subqueries, `ORDER BY`,
`DISTINCT`, and aggregates without a window.

## Help wanted

Contributions are welcome, from a bug report to a new operator. Some places to start:

- **More of SQL.** `DISTINCT`, `IN`, `LIKE`, `CAST`, `ORDER BY`, outer joins. The
  [language reference](docs/language.md) says what each rule is today.
- **Benchmarks on other hardware.** The batch-size results suggest a smaller default than 1,024,
  but only one machine has been measured. Numbers from others would settle it.
- **Typed results for nested records.** `onRow(Summary.class, ...)` already builds records from flat
  results. Rebuilding a record inside a record from `venue.name`-style columns is not done yet.
- **Tests that try to break it.** Queries over odd data, late events, and checkpoints taken at
  awkward moments. The existing tests are the best guide to the style.

Open an issue to talk an idea over first, or just send a pull request. [CONTRIBUTING.md](CONTRIBUTING.md)
has the build steps.

## About

A *leat* is a channel that carries water to where it does work, as to a mill wheel. Leat does the
same for streams of events. It is an original implementation of ideas from the
[Trill paper](https://www.vldb.org/pvldb/vol8/p401-chandramouli.pdf), with no Trill code, and is
not affiliated with Microsoft or the Trill authors.

Licensed under the Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
