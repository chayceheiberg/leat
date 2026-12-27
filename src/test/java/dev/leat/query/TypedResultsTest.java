/*
 * Copyright 2026 The Leat Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.leat.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.LatePolicy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Reading result rows, and late rows, as records. */
class TypedResultsTest {

    record Reading(long ts, String sensor, double celsius) {}

    record Maybe(long ts, String sensor, Double celsius, Integer site, Boolean ok, Instant seen) {}

    record Note(long ts, String sensor, String note) {}

    private static StreamDef readings() {
        return StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
    }

    private static StreamDef maybes() {
        return StreamDef.of("maybes", Maybe.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
    }

    private static final String SUMMARY = "SELECT sensor, COUNT(*) AS n, AVG(celsius) AS average, "
            + "MAX(celsius) AS peak, window_start, window_end FROM readings GROUP BY sensor, TUMBLE(10s)";

    record Summary(String sensor, long n, double average, double peak, long windowStart, long windowEnd) {}

    /** A query with a plain handler, so a refused typed handler leaves it able to run and close. */
    private static CompiledQuery query(Engine engine, String sql) {
        return engine.query(sql).onRow(r -> { });
    }

    private static QueryException rejected(Engine engine, String sql, Class<? extends Record> type) {
        CompiledQuery q = query(engine, sql);
        return assertThrows(QueryException.class, () -> q.onRow(type, r -> { }));
    }

    @Test
    void resultRowsBecomeRecordsThatOutliveTheCallback() {
        List<Summary> kept = new ArrayList<>();
        try (Engine engine = new Engine().register(readings())) {
            engine.query(SUMMARY).onRow(Summary.class, kept::add);
            var w = engine.writer("readings", Reading.class);
            w.append(new Reading(1_000, "kitchen", 21.0));
            w.append(new Reading(4_000, "kitchen", 23.0));
            w.append(new Reading(6_000, "garage", 12.5));
            w.append(new Reading(12_000, "kitchen", 22.0));
        }
        assertEquals(List.of(
                new Summary("kitchen", 2, 22.0, 23.0, 0, 10_000),
                new Summary("garage", 1, 12.5, 12.5, 0, 10_000),
                new Summary("kitchen", 1, 22.0, 22.0, 10_000, 20_000)), kept);
    }

    /** The same components in another order, and a column called as the component is written. */
    record Reordered(long windowEnd, double peak, String sensor, double average, long n, long windowStart) {}

    @Test
    void theOrderOfComponentsIsFreeAndAnExactNameBeatsTheSnakeCaseOne() {
        List<Reordered> kept = new ArrayList<>();
        try (Engine engine = new Engine().register(readings())) {
            engine.query(SUMMARY).onRow(Reordered.class, kept::add);
            engine.writer("readings", Reading.class).append(new Reading(1_000, "kitchen", 21.0));
        }
        assertEquals(List.of(new Reordered(10_000, 21.0, "kitchen", 21.0, 1, 0)), kept);

        record Camel(String sensor, long windowStart) {}
        List<Camel> camel = new ArrayList<>();
        try (Engine engine = new Engine().register(readings())) {
            engine.query("SELECT sensor, window_start AS windowStart FROM readings GROUP BY sensor, TUMBLE(10s)")
                    .onRow(Camel.class, camel::add);
            engine.writer("readings", Reading.class).append(new Reading(11_000, "a", 1.0));
        }
        assertEquals(List.of(new Camel("a", 10_000)), camel);
    }

    @Test
    void queriesWithoutAWindowWork() {
        record Hot(String sensor, double fahrenheit) {}
        List<Hot> kept = new ArrayList<>();
        try (Engine engine = new Engine().register(readings())) {
            engine.query("SELECT sensor, celsius * 9 / 5 + 32 AS fahrenheit FROM readings WHERE celsius > 30")
                    .onRow(Hot.class, kept::add);
            var w = engine.writer("readings", Reading.class);
            w.append(new Reading(1, "a", 10.0));
            w.append(new Reading(2, "b", 40.0));
        }
        assertEquals(List.of(new Hot("b", 104.0)), kept);
    }

    record Wide(long ts, String sensor, Double celsius, Integer site, Boolean ok, Instant seen) {}

    @Test
    void columnsThatCanBeNullNeedBoxedComponentsAndGiveNull() {
        List<Wide> kept = new ArrayList<>();
        Instant when = Instant.parse("2026-01-01T00:00:00Z");
        try (Engine engine = new Engine().register(maybes())) {
            engine.query("SELECT ts, sensor, celsius, site, ok, seen FROM maybes").onRow(Wide.class, kept::add);
            var w = engine.writer("maybes", Maybe.class);
            w.append(new Maybe(1, "a", 1.5, 3, true, when));
            w.append(new Maybe(2, null, null, null, null, null));
        }
        assertEquals(List.of(new Wide(1, "a", 1.5, 3, true, when), new Wide(2, null, null, null, null, null)), kept);
    }

    @Test
    void aBoxedComponentTakesAColumnThatCannotBeNullAndAnObjectGoesToASuperclass() {
        record Loose(Long ts, Object seen, CharSequence sensor) {}
        List<Loose> kept = new ArrayList<>();
        Instant when = Instant.parse("2026-01-01T00:00:00Z");
        try (Engine engine = new Engine().register(maybes())) {
            engine.query("SELECT ts, seen, sensor FROM maybes").onRow(Loose.class, kept::add);
            engine.writer("maybes", Maybe.class).append(new Maybe(5, "x", null, null, null, when));
        }
        assertEquals(List.of(new Loose(5L, when, "x")), kept);
    }

    @Test
    void aPrimitiveForAColumnThatCanBeNullIsRefusedAtRegistration() {
        record Strict(long ts, double celsius) {}
        try (Engine engine = new Engine().register(maybes())) {
            QueryException e = rejected(engine, "SELECT ts, celsius FROM maybes", Strict.class);
            assertEquals("E120", e.code());
            assertTrue(e.getMessage().contains("component 'celsius' is double")
                    && e.getMessage().contains("can be null; declare it as Double"), e.getMessage());
        }
    }

    @Test
    void everyDifferenceIsListedAndNothingRunsBeforeThat() {
        record Wrong(String sensor, int n, double missing, long average) {}
        try (Engine engine = new Engine().register(readings())) {
            QueryException e = rejected(engine, SUMMARY, Wrong.class);
            assertEquals("E120", e.code());
            String m = e.getMessage();
            assertTrue(m.contains("component 'n' is int but is matched to the LONG column 'n'"), m);
            assertTrue(m.contains("component 'missing' has no column"), m);
            assertTrue(m.contains("component 'average' is long but is matched to the DOUBLE column 'average'"), m);
            assertTrue(m.contains("column 'peak' has no component"), m);
            assertTrue(m.contains("column 'window_start' has no component"), m);
            assertTrue(m.contains("column 'window_end' has no component"), m);
            assertTrue(m.contains("Wrong"), m);
        }
    }

    record Mixed(long ts, int n, double d, boolean flag, Long big) {}

    @Test
    void everyPrimitiveAndANullableLongAreRead() {
        List<Mixed> kept = new ArrayList<>();
        try (Engine engine = new Engine()
                .register(StreamDef.of("mixed", Mixed.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))) {
            engine.query("SELECT ts, n, d, flag, big FROM mixed").onRow(Mixed.class, kept::add);
            var w = engine.writer("mixed", Mixed.class);
            w.append(new Mixed(1, 7, 2.5, true, 9_000_000_000L));
            w.append(new Mixed(2, -1, -0.5, false, null));
        }
        assertEquals(List.of(new Mixed(1, 7, 2.5, true, 9_000_000_000L), new Mixed(2, -1, -0.5, false, null)), kept);
    }

    @Test
    void anExactColumnNameWinsOverTheSnakeCaseOneEvenWhenBothExist() {
        record Both(long windowStart, long window_start) {}
        List<Both> kept = new ArrayList<>();
        try (Engine engine = new Engine().register(readings())) {
            engine.query("SELECT window_end AS windowStart, window_start FROM readings GROUP BY TUMBLE(10s)")
                    .onRow(Both.class, kept::add);
            engine.writer("readings", Reading.class).append(new Reading(1_000, "a", 1.0));
        }
        assertEquals(List.of(new Both(10_000, 0)), kept);
    }

    @Test
    void aTypeThatIsNotTheColumnsIsRefusedEvenIfItCouldHoldTheValue() {
        record IntAsLong(long n) {}
        record LongAsInt(int n) {}
        record LongAsBoxedInt(Integer n) {}
        record DoubleAsText(String n) {}
        record BooleanAsText(String flag) {}
        record BooleanAsNumber(int flag) {}
        record DoubleAsInt(int d) {}
        try (Engine engine = new Engine()
                .register(StreamDef.of("mixed", Mixed.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))) {
            assertTrue(rejected(engine, "SELECT n FROM mixed", IntAsLong.class).getMessage()
                    .contains("matched to the INT column 'n'"));
            assertTrue(rejected(engine, "SELECT ts AS n FROM mixed", LongAsInt.class).getMessage()
                    .contains("matched to the LONG column 'n'"));
            assertTrue(rejected(engine, "SELECT ts AS n FROM mixed", LongAsBoxedInt.class).getMessage()
                    .contains("matched to the LONG column 'n'"));
            assertTrue(rejected(engine, "SELECT d AS n FROM mixed", DoubleAsText.class).getMessage()
                    .contains("matched to the DOUBLE column 'n'"));
            assertTrue(rejected(engine, "SELECT flag FROM mixed", BooleanAsText.class).getMessage()
                    .contains("matched to the BOOLEAN column 'flag'"));
            assertTrue(rejected(engine, "SELECT flag FROM mixed", BooleanAsNumber.class).getMessage()
                    .contains("matched to the BOOLEAN column 'flag'"));
            assertTrue(rejected(engine, "SELECT d FROM mixed", DoubleAsInt.class).getMessage()
                    .contains("matched to the DOUBLE column 'd'"));
        }
    }

    @Test
    void textAndNumbersAreNotInterchangeable() {
        record Swapped(long sensor) {}
        record Boxed(Long sensor) {}
        try (Engine engine = new Engine().register(readings())) {
            for (Class<? extends Record> type : List.of(Swapped.class, Boxed.class)) {
                QueryException e = rejected(engine, "SELECT sensor FROM readings", type);
                assertTrue(e.getMessage().contains("matched to the String column 'sensor'"), e.getMessage());
            }
            QueryException primitive = rejected(engine, "SELECT sensor FROM readings", Swapped.class);
            assertTrue(primitive.getMessage().contains("component 'sensor' is long"), primitive.getMessage());
        }
    }

    @Test
    void twoComponentsCannotShareAColumn() {
        record Twice(long windowStart, long window_start) {}
        try (Engine engine = new Engine().register(readings())) {
            QueryException e = rejected(engine, "SELECT window_start FROM readings GROUP BY TUMBLE(10s)", Twice.class);
            assertTrue(e.getMessage().contains("which another component uses"), e.getMessage());
        }
    }

    @Test
    void aNestedRecordComponentIsRefusedForNow() {
        record Inner(long n) {}
        record Outer(Inner n) {}
        try (Engine engine = new Engine().register(readings())) {
            QueryException e = rejected(engine, "SELECT COUNT(*) AS n FROM readings GROUP BY TUMBLE(1s)", Outer.class);
            assertTrue(e.getMessage().contains("component 'n' is a record"), e.getMessage());
        }
    }

    @Test
    void aRecordWithNoComponentsMatchesNothing() {
        record Empty() {}
        try (Engine engine = new Engine().register(readings())) {
            QueryException e = rejected(engine, "SELECT sensor FROM readings", Empty.class);
            assertTrue(e.getMessage().contains("column 'sensor' has no component"), e.getMessage());
        }
    }

    @Test
    void aNullTypeOrHandlerIsRefused() {
        try (Engine engine = new Engine().register(readings())) {
            CompiledQuery q = query(engine, "SELECT sensor FROM readings");
            assertThrows(NullPointerException.class, () -> q.onRow((Class<Note>) null, r -> { }));
            record Name(String sensor) {}
            assertThrows(NullPointerException.class, () -> q.onRow(Name.class, null));
        }
    }

    @Test
    void anExceptionFromTheRecordIsNotHidden() {
        record Positive(long ts) {
            Positive {
                if (ts <= 0) {
                    throw new IllegalArgumentException("ts must be positive");
                }
            }
        }
        try (Engine engine = new Engine().register(readings())) {
            engine.query("SELECT ts FROM readings").onRow(Positive.class, r -> { });
            var w = engine.writer("readings", Reading.class);
            w.append(new Reading(0, "a", 1.0));
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, engine::close);
            assertEquals("ts must be positive", e.getMessage());
        }
    }

    @Test
    void theRawRowsAreStillThereBesideTheTypedOnes() {
        List<String> raw = new ArrayList<>();
        List<Summary> typed = new ArrayList<>();
        try (Engine engine = new Engine().register(readings())) {
            engine.query(SUMMARY).onRow(row -> raw.add(row.getString("sensor") + row.getLong("n")));
            engine.query(SUMMARY).onRow(Summary.class, typed::add);
            engine.writer("readings", Reading.class).append(new Reading(1_000, "kitchen", 21.0));
        }
        assertEquals(List.of("kitchen1"), raw);
        assertEquals(1, typed.size());
    }

    @Test
    void snakeCase() {
        assertEquals("window_start", RecordMapper.snakeCase("windowStart"));
        assertEquals("n", RecordMapper.snakeCase("n"));
        assertEquals("a_b_c", RecordMapper.snakeCase("aBC"));
        assertEquals("name", RecordMapper.snakeCase("Name"));
    }

    // ---- late rows

    private static StreamDef sideOutput() {
        return StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withLatePolicy(LatePolicy.SIDE_OUTPUT));
    }

    @Test
    void lateRowsCanBeRecordsOfTheStreamsRecordType() {
        List<Reading> late = new ArrayList<>();
        try (Engine engine = new Engine().register(sideOutput())) {
            CompiledQuery q = engine.query("SELECT COUNT(*) AS n FROM readings GROUP BY TUMBLE(10s)");
            q.onRow(row -> { });
            q.onLateRow(Reading.class, late::add);
            var w = engine.writer("readings", Reading.class);
            w.append(new Reading(100_000, "a", 1.0));
            w.append(new Reading(5, "b", 2.0));
        }
        assertEquals(List.of(new Reading(5, "b", 2.0)), late);
    }

    @Test
    void lateRowsOfAJoinAreChosenByAlias() {
        List<Note> late = new ArrayList<>();
        try (Engine engine = new Engine().register(sideOutput())
                .register(StreamDef.of("notes", Note.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                        .withIngest(IngestSettings.defaults().withLatePolicy(LatePolicy.SIDE_OUTPUT)))) {
            CompiledQuery q = engine.query("SELECT r.sensor, n.note FROM readings AS r JOIN notes AS n "
                    + "ON r.sensor = n.sensor WITHIN 5ms");
            q.onRow(row -> { });
            q.onLateRow("n", Note.class, late::add);
            q.onLateRow("r", row -> { });
            var notes = engine.writer("notes", Note.class);
            notes.append(new Note(100_000, "a", "late one follows"));
            notes.append(new Note(5, "a", "too late"));
        }
        assertEquals(List.of(new Note(5, "a", "too late")), late);
    }

    @Test
    void lateRecordsMustFitTheStreamsColumns() {
        record Partial(long ts) {}
        try (Engine engine = new Engine().register(sideOutput())) {
            CompiledQuery q = query(engine, "SELECT COUNT(*) AS n FROM readings GROUP BY TUMBLE(10s)");
            QueryException e = assertThrows(QueryException.class, () -> q.onLateRow(Partial.class, r -> { }));
            assertEquals("E120", e.code());
            assertTrue(e.getMessage().contains("column 'sensor' has no component"), e.getMessage());
            assertTrue(e.getMessage().contains("stream's columns"), e.getMessage());
        }
    }

    @Test
    void aMismatchedResultRecordSaysItIsAboutTheResultColumns() {
        try (Engine engine = new Engine().register(readings())) {
            CompiledQuery q = query(engine, "SELECT sensor FROM readings");
            QueryException e = assertThrows(QueryException.class, () -> q.onRow(Wide.class, r -> { }));
            assertTrue(e.getMessage().contains("result columns"), e.getMessage());
        }
    }
}
