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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.Batch;
import dev.leat.batch.BatchPool;
import dev.leat.batch.Schema;
import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.LateEventException;
import dev.leat.ingest.LatePolicy;
import dev.leat.ingest.RecordWriter;
import dev.leat.ingest.RowWriter;
import dev.leat.time.EventKind;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A query that fails is stopped, and costs the other queries nothing. */
class QueryFailureTest {

    record Event(long ts, String key, int d) {}

    private static final String GOOD = "SELECT ts FROM s";
    private static final String BAD = "SELECT ts, 10 / d AS q FROM s";
    private static final String COUNT = "SELECT COUNT(*) AS n FROM s GROUP BY TUMBLE(10s)";

    private static Engine engine(LatePolicy policy) {
        return new Engine().register(StreamDef.of("s", Event.class, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withLatePolicy(policy)));
    }

    private static Engine engine() {
        return engine(LatePolicy.DROP);
    }

    private static List<Long> collect(CompiledQuery query, String column) {
        List<Long> out = new ArrayList<>();
        query.onRow(row -> out.add(row.getLong(column)));
        return out;
    }

    /** Sends three rows with times {@code from}, {@code from + 1}, {@code from + 2} and these divisors. */
    private static void send(RecordWriter<Event> writer, long from, int... divisors) {
        for (int i = 0; i < divisors.length; i++) {
            writer.append(new Event(from + i, "a", divisors[i]));
        }
        writer.watermark(from + divisors.length);
    }

    /** The names of failed queries noted on {@code error}. */
    private static List<String> notes(Throwable error) {
        return Arrays.stream(error.getSuppressed()).map(Throwable::getMessage)
                .filter(m -> m != null && m.startsWith("this stopped the query: "))
                .map(m -> m.substring("this stopped the query: ".length())).toList();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void theOtherQueriesGetEveryRowWhereverTheFailingOneWasAdded(int position) {
        Engine engine = engine();
        List<List<Long>> good = new ArrayList<>();
        CompiledQuery bad = null;
        List<Long> badRows = null;
        for (int i = 0; i < 3; i++) {
            if (i == position) {
                bad = engine.query(BAD);
                badRows = collect(bad, "ts");
            } else {
                good.add(collect(engine.query(GOOD), "ts"));
            }
        }
        RecordWriter<Event> w = engine.writer("s", Event.class);
        send(w, 0, 1, 1, 1);
        assertTrue(bad.failure().isEmpty());
        QueryRuntimeException e = assertThrows(QueryRuntimeException.class, () -> send(w, 10, 1, 0, 1));
        send(w, 20, 1, 1, 1);
        engine.close();
        for (List<Long> rows : good) {
            assertEquals(List.of(0L, 1L, 2L, 10L, 11L, 12L, 20L, 21L, 22L), rows);
        }
        // The failed query stopped: it does not carry on with rows missing.
        assertEquals(List.of(0L, 1L, 2L), badRows);
        assertSame(e, bad.failure().orElseThrow());
        assertEquals(List.of(BAD), notes(e));
    }

    @Test
    void whenSeveralQueriesFailTheFirstExceptionCarriesTheOthers() {
        Engine engine = engine();
        CompiledQuery divides = engine.query(BAD);
        collect(divides, "ts");
        CompiledQuery throwing = engine.query(GOOD);
        IllegalArgumentException mine = new IllegalArgumentException("my handler");
        throwing.onRow(row -> {
            throw mine;
        });
        List<Long> good = collect(engine.query(GOOD), "ts");
        RecordWriter<Event> w = engine.writer("s", Event.class);
        QueryRuntimeException e = assertThrows(QueryRuntimeException.class, () -> send(w, 0, 0));
        assertTrue(Arrays.asList(e.getSuppressed()).contains(mine));
        assertSame(mine, throwing.failure().orElseThrow());
        assertEquals(List.of(GOOD), notes(mine));
        assertEquals(List.of(0L), good);
        engine.close();
    }

    @Test
    void oneExceptionObjectThrownByTwoHandlersIsStillReported() {
        Engine engine = engine();
        IllegalStateException shared = new IllegalStateException("shared");
        for (int i = 0; i < 2; i++) {
            engine.query(GOOD).onRow(row -> {
                throw shared;
            });
        }
        RecordWriter<Event> w = engine.writer("s", Event.class);
        assertSame(shared, assertThrows(IllegalStateException.class, () -> send(w, 0, 1)));
        assertEquals(2, notes(shared).size());
        engine.close();
    }

    @Test
    void anErrorThrownByAHandlerIsIsolatedToo() {
        Engine engine = engine();
        engine.query(GOOD).onRow(row -> {
            throw new AssertionError("handler");
        });
        List<Long> good = collect(engine.query(GOOD), "ts");
        RecordWriter<Event> w = engine.writer("s", Event.class);
        assertEquals("handler", assertThrows(AssertionError.class, () -> send(w, 0, 1)).getMessage());
        assertEquals(List.of(0L), good);
        engine.close();
    }

    @Test
    void aFailedQueryDoesNotEmitItsOpenWindows() {
        Engine engine = engine();
        CompiledQuery bad = engine.query("SELECT SUM(10 / d) AS n FROM s GROUP BY TUMBLE(10s)");
        List<Long> badRows = collect(bad, "n");
        List<Long> good = collect(engine.query(COUNT), "n");
        RecordWriter<Event> w = engine.writer("s", Event.class);
        send(w, 0, 1, 1);
        assertThrows(QueryRuntimeException.class, () -> send(w, 10, 0));
        engine.stop(bad); // already stopped: does nothing
        engine.close();
        assertEquals(List.of(), badRows);
        assertEquals(List.of(3L), good);
    }

    @Test
    void aStreamJoinedWithItselfIsStoppedOnBothSides() {
        Engine engine = engine();
        CompiledQuery join = engine.query("SELECT a.ts AS t FROM s AS a JOIN s AS b ON a.key = b.key WITHIN 1ms");
        join.onRow(row -> {
            throw new IllegalStateException("handler");
        });
        List<Long> good = collect(engine.query(GOOD), "ts");
        RecordWriter<Event> w = engine.writer("s", Event.class);
        assertThrows(IllegalStateException.class, () -> send(w, 0, 1, 1));
        assertDoesNotThrow(() -> send(w, 10, 1));
        assertDoesNotThrow(engine::close);
        assertEquals(List.of(0L, 1L, 10L), good);
    }

    @Test
    void aLateRowUnderTheFailPolicyStopsOnlyTheQueriesItIsLateFor() {
        Engine engine = new Engine().register(StreamDef.of("s", Event.class, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withLatePolicy(LatePolicy.FAIL)));
        CompiledQuery byTs = engine.query(GOOD);
        collect(byTs, "ts");
        List<Long> byD = collect(engine.query("SELECT ts FROM s USE TIMESTAMP d"), "ts");
        RowWriter w = engine.rows("s");
        w.setLong("ts", 10).setInt("d", 1).append();
        w.setLong("ts", 5).setInt("d", 2).append();
        LateEventException e = assertThrows(LateEventException.class, engine::close);
        assertSame(e, byTs.failure().orElseThrow());
        assertEquals(List.of(10L, 5L), byD);
    }

    @Test
    void aHandlerMayStopAnotherQueryWhileABatchIsDelivered() {
        Schema schema = Schema.of(Event.class);
        BatchPool pool = new BatchPool(schema, 4, 2);
        Engine engine = engine();
        CompiledQuery first = engine.query(GOOD);
        CompiledQuery last = engine.query(GOOD);
        List<Long> lastRows = collect(last, "ts");
        first.onRow(row -> engine.stop(last));
        for (int i = 0; i < 3; i++) {
            Batch batch = pool.acquire();
            int r = batch.add(EventKind.INTERVAL, 0, 0);
            batch.longColumn(0).values()[r] = i;
            batch.objectColumn(1).values()[r] = "a";
            engine.push("s", batch);
        }
        engine.close();
        // The rows at 0 reach the queries with the batch of 1, during which the first stops the last.
        assertEquals(List.of(0L), lastRows);
        assertEquals(1, pool.allocated()); // the batch the last query did not take was released
    }

    @Test
    void closingEndsEveryQueryAndTheTimerEvenIfOneFails() throws InterruptedException {
        long before = flushThreads();
        Engine engine = engine().maxDelay(Duration.ofSeconds(5));
        CompiledQuery bad = engine.query(COUNT);
        bad.onRow(row -> {
            throw new IllegalStateException("handler");
        });
        List<Long> good = collect(engine.query(COUNT), "n");
        engine.writer("s", Event.class).append(new Event(1, "a", 1));
        IllegalStateException e = assertThrows(IllegalStateException.class, engine::close);
        assertEquals("handler", e.getMessage());
        assertSame(e, bad.failure().orElseThrow());
        assertEquals(List.of(1L), good);
        assertDoesNotThrow(engine::close);
        for (int i = 0; i < 300 && flushThreads() > before; i++) {
            Thread.sleep(10);
        }
        assertEquals(before, flushThreads());
    }

    private static long flushThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().equals("leat-engine-flush")).count();
    }

    @Test
    void aFailureWhileStoppingIsRecorded() {
        Engine engine = engine();
        CompiledQuery bad = engine.query(COUNT);
        bad.onRow(row -> {
            throw new IllegalStateException("handler");
        });
        send(engine.writer("s", Event.class), 0, 1);
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> engine.stop(bad));
        assertSame(e, bad.failure().orElseThrow());
        assertDoesNotThrow(engine::close);
    }

    @Test
    void aFailureInTheBackgroundDoesNotCostTheNextBatch() throws InterruptedException {
        Engine engine = engine().maxDelay(Duration.ofMillis(5));
        CompiledQuery bad = engine.query(BAD);
        collect(bad, "ts");
        List<Long> good = new java.util.concurrent.CopyOnWriteArrayList<>();
        engine.query(GOOD).onRow(row -> good.add(row.getLong("ts")));
        RecordWriter<Event> w = engine.writer("s", Event.class);
        w.append(new Event(0, "a", 0));
        w.append(new Event(1, "a", 1)); // the timer sends both, and the row at 0 fails
        for (int i = 0; i < 300 && bad.failure().isEmpty(); i++) {
            Thread.sleep(10);
        }
        assertFalse(bad.failure().isEmpty());
        // The timer records the failure after the query is stopped, so it may surface one push later.
        IllegalStateException e = null;
        long ts = 2;
        while (e == null && ts < 300) {
            long now = ts++;
            try {
                send(w, now, 1);
            } catch (IllegalStateException failure) {
                e = failure;
            }
            Thread.sleep(1);
        }
        assertSame(bad.failure().orElseThrow(), e.getCause());
        engine.close();
        assertEquals(java.util.stream.LongStream.range(0, ts).boxed().toList(), good);
    }

    @Test
    void aCheckpointLeavesOutAFailedQuery() throws IOException {
        Engine engine = engine();
        collect(engine.query(BAD), "ts");
        collect(engine.query(COUNT), "n");
        RecordWriter<Event> w = engine.writer("s", Event.class);
        assertThrows(QueryRuntimeException.class, () -> send(w, 0, 0, 1));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        engine.checkpoint(bytes);

        Engine restarted = engine();
        List<Long> counts = collect(restarted.query(COUNT), "n");
        restarted.restore(new ByteArrayInputStream(bytes.toByteArray()));
        restarted.close();
        assertEquals(List.of(2L), counts);
    }
}
