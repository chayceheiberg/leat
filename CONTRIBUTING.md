# Contributing

Issues and pull requests are welcome. Changes should come with tests.

## Building

You need JDK 21 or newer.

```
./gradlew build      # on Windows: gradlew.bat build
```

This compiles with all warnings as errors, builds the Javadoc, runs the tests, and checks test
coverage against a floor (see `jacocoTestCoverageVerification` in `build.gradle.kts`). The HTML
report is in `build/reports/jacoco/test/html/index.html`. If your change lifts coverage well above
the floor, raise the floor in the same pull request.

## Tests

- Behaviour of queries is tested end to end, with expected results worked out by hand from a small
  dataset. See `SimpleSelectTest` for the style.
- The examples in the README and the guide are run by `QuickstartTest`. Change them together.

## One rule about Trill

Leat is original code built from the public concepts in the
[Trill paper](https://www.vldb.org/pvldb/vol8/p401-chandramouli.pdf): temporal events, columnar
batches and watermarks. Do not copy code from Trill into contributions, and do not paste it into
issues or pull requests.

## Releasing

Maintainers: see [docs/releasing.md](docs/releasing.md).
