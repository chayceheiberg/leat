<p align="center">
  <img src="assets/logo.svg" alt="Leat logo" width="128" height="128">
</p>

# Leat

A temporal, columnar stream processing library for Java, based on the design of
the [Trill paper](https://www.vldb.org/pvldb/vol8/p401-chandramouli.pdf).

> **Status:** early development. The batch model and the where, select, union and ingest operators exist; windows, aggregates, joins and the SQL front end are still to come.

A *leat* is a channel that carries water to where it does work. Leat does the
same for streams of events.

## Goals (milestone 1)

- Temporal event model: sync time, other time (validity interval), watermarks
- Columnar batches with bitvector filtering and pooled reuse
- Operators: `where`, `select`, windowing, snapshot `aggregate`, temporal `join`, `union`
- A fluent, typed API
- Identical results for live feeds and replayed history

## Query language

Queries will be written as SQL over streams. The draft language specification is in
[docs/language.md](docs/language.md). It is not implemented yet.

## Build

Requires JDK 21. The Gradle wrapper downloads Gradle itself.

```
./gradlew build      # macOS / Linux
gradlew.bat build    # Windows
```

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
