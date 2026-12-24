<p align="center">
  <img src="assets/logo.svg" alt="Leat logo" width="128" height="128">
</p>

<h1 align="center">Leat</h1>

<p align="center">
  <b>Ask questions of events as they happen, in SQL, inside your Java program.</b>
</p>

<p align="center">
  <a href="https://github.com/chayceheiberg/leat/actions/workflows/ci.yml"><img src="https://github.com/chayceheiberg/leat/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/Java-21%2B-blue" alt="Java 21+">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-green" alt="Apache 2.0"></a>
</p>

Leat is a library for working with streams of timestamped events: sensor readings, trades, clicks,
log lines. You describe your events with a Java record, write a SQL query such as "average
temperature per sensor every 10 seconds", and Leat calls you back with each answer as it becomes
final. There is no server to run and no framework to adopt. It is a single jar with no
dependencies.

> **Status:** early development. Everything described here works and is tested, but the API may
> still change and Leat is not published to Maven Central yet. See [Getting started](#getting-started)
> for how to use it today.

## A first query

This is a complete program. It reads temperature readings and prints the average and peak per
sensor in every 10-second window.

```java
import dev.leat.query.Engine;
import dev.leat.query.StreamDef;
import dev.leat.query.TickUnit;

public class FirstQuery {

    // 1. Describe your events with a record. Its fields become the columns.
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

## What can I ask?

Queries are a small dialect of SQL. These are the shapes you can build, all checked against the
`readings` stream above (plus a `maintenance` stream for the join):

| I want to... | Query |
|---|---|
| Filter and compute | `SELECT sensor, celsius * 9 / 5 + 32 AS fahrenheit FROM readings WHERE celsius > 30` |
| Summarize every minute | `SELECT sensor, COUNT(*) AS n, AVG(celsius) AS average FROM readings GROUP BY sensor, TUMBLE(1m)` |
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

## Ideas worth knowing

You do not need these to start, but they explain why Leat behaves the way it does.

- **It runs on event time.** Every event carries its own timestamp, and queries use that, not the
  wall clock. Run the same events through twice, now or from last year's file, and you get the same
  answers.
- **Answers appear when they are final.** A window is emitted once, when Leat knows no earlier event
  can still arrive. That knowledge is a *watermark*. Leat makes watermarks for you, and you can add
  your own if your source knows better.
- **Out-of-order events are fine, within a limit.** Set a `slack`, the number of ticks an event may
  arrive behind the newest one, and Leat puts events back in order. An event later than that is
  *late*. You choose whether it is dropped, raises an error, or goes to a side output you can
  read.
- **Missing values are allowed where you say so.** Declare a column nullable (a `Double` instead of
  a `double` in your record) and a row can leave it empty. Queries treat a null as SQL does:
  unknown, tested with `IS NULL` and filled with `COALESCE`.
- **It is built for volume.** Behind the row API, events travel in batches of typed arrays, one
  array per column, rather than as one object each. A slow live feed can leave a half-full batch
  waiting, so call `engine.maxDelay(Duration.ofMillis(50))` to have it sent after a short wait.

## Getting started

You need **JDK 21 or newer**.

Leat is not on Maven Central yet, so for now build the jar yourself:

```
git clone https://github.com/chayceheiberg/leat.git
cd leat
./gradlew jar        # on Windows: gradlew.bat jar
```

The jar is `build/libs/leat-0.1.0-SNAPSHOT.jar`. It has no dependencies, so adding it to your
classpath is all you need. In a Gradle project, for example:

```kotlin
dependencies {
    implementation(files("libs/leat-0.1.0-SNAPSHOT.jar"))
}
```

Then copy the program above into your project and run it.

## Learn more

- **[User guide](docs/guide.md)**: describing streams, reading results, pushing events, joins, late
  data, errors, and what the limits are today.
- **[Query language](docs/language.md)**: every clause, type and error code, plus the design
  questions still open.
- **[QuickstartTest](src/test/java/dev/leat/QuickstartTest.java)**: the examples in these pages,
  run as tests so they cannot drift out of date.

## What it does not do yet

- Outer joins, joins of more than two streams, and subqueries.
- `HAVING`, `ORDER BY`, `DISTINCT` and `CASE`.
- Running totals without a window. Aggregates need `TUMBLE`, `HOP` or `SESSION`.
- A stable API. Expect changes until the first release.

## Which parts are the API

Most programs use `Engine`, `StreamDef`, `Row` and `Schema`, with `IngestSettings` and `LatePolicy`
for late data. Those are the supported API. Raw batches (`Batch`, `Receiver`, `Engine.push`) are
public for advanced use but may change before 1.0. Everything under `dev.leat.internal` is not
exported from the Java module and is not part of the API. Code on the classpath can still reach it,
so do not rely on it.

## Contributing and building

```
./gradlew build      # compiles with all warnings as errors, then runs the tests
```

Issues and pull requests are welcome. Changes should come with tests.

Maintainers: see [docs/releasing.md](docs/releasing.md) for how releases to Maven Central work.

Leat is an original implementation. It builds on the concepts in the
[Trill paper](https://www.vldb.org/pvldb/vol8/p401-chandramouli.pdf) (temporal events, columnar
batches, watermarks) but contains no Trill code and is not affiliated with Microsoft or the Trill
authors. Please do not copy code from Trill into contributions.

## About the name

A *leat* is a channel that carries water to where it does work, as to a mill wheel. Leat does the
same for streams of events.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
