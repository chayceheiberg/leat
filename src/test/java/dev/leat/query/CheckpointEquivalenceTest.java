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

import dev.leat.ingest.LatePolicy;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * The main check of checkpointing: run a stream, checkpoint partway, throw the engine away, restore
 * into a new one, push the rest, and require the results to be exactly those of a run that was never
 * interrupted. The split points are chosen at random, and include the very start and end.
 */
class CheckpointEquivalenceTest {

    record Reading(long ts, String sensor, Double v, String label) {}

    private static final CheckpointHarness<Reading> H = new CheckpointHarness<>(Reading.class);

    private static StreamDef stream(long slack, LatePolicy policy, int batchSize) {
        return H.stream(slack, policy, batchSize);
    }

    private static void check(String name, StreamDef def, List<String> sqls, List<Object> events, long seed,
            int randomSplits) throws IOException {
        H.check(name, def, sqls, events, seed, randomSplits);
    }

    private static void check(String name, StreamDef def, StreamDef restoredDef, List<String> sqls,
            List<Object> events, long seed, int randomSplits) throws IOException {
        H.check(name, def, restoredDef, sqls, events, seed, randomSplits);
    }

    private static CheckpointHarness.Output uninterrupted(StreamDef def, List<String> sqls, List<Object> events) {
        return H.uninterrupted(def, sqls, events);
    }

    private static CheckpointHarness.Output interrupted(StreamDef def, StreamDef restoredDef, List<String> sqls,
            List<Object> events, int... splits) throws IOException {
        return H.interrupted(def, restoredDef, sqls, events, splits);
    }

    private static CheckpointHarness.Mark mark(long time) {
        return new CheckpointHarness.Mark(time);
    }

    /** Rows with times that mostly rise, jittered by up to {@code jitter}, with some nulls and ties. */
    private static List<Object> events(long seed, int count, int jitter) {
        Random random = new Random(seed);
        List<Object> events = new ArrayList<>();
        long base = 0;
        String[] sensors = {"a", "b", "c", null};
        for (int i = 0; i < count; i++) {
            base += random.nextInt(3);
            long ts = Math.max(0, base - (jitter == 0 ? 0 : random.nextInt(jitter + 1)));
            Double v = random.nextInt(5) == 0 ? null : (double) random.nextInt(100);
            events.add(new Reading(ts, sensors[random.nextInt(sensors.length)], v, "L" + random.nextInt(20)));
        }
        return events;
    }

    private static final String AGGREGATES = "SELECT sensor, COUNT(*) AS n, SUM(v) AS s, AVG(v) AS a, MIN(v) AS lo, "
            + "MAX(v) AS hi FROM r GROUP BY sensor, TUMBLE(50ms)";

    @Test
    void aTumblingAggregateWithKeysAndEveryAggregateKind() throws IOException {
        check("tumble", stream(0, LatePolicy.DROP, 1024), List.of(AGGREGATES), events(1, 600, 0), 11, 20);
    }

    @Test
    void textMinAndMaxAndCountOfANullableColumn() throws IOException {
        check("text", stream(0, LatePolicy.DROP, 1024),
                List.of("SELECT sensor, MIN(label) AS lo, MAX(label) AS hi, COUNT(v) AS c FROM r GROUP BY sensor, TUMBLE(50ms)"),
                events(2, 600, 0), 12, 20);
    }

    @Test
    void anAggregateWithoutKeys() throws IOException {
        check("no keys", stream(0, LatePolicy.DROP, 1024),
                List.of("SELECT COUNT(*) AS n, SUM(v) AS s FROM r GROUP BY TUMBLE(25ms)"), events(3, 600, 0), 13, 20);
    }

    @Test
    void aHoppingAggregate() throws IOException {
        check("hop", stream(0, LatePolicy.DROP, 1024),
                List.of("SELECT sensor, COUNT(*) AS n, SUM(v) AS s FROM r GROUP BY sensor, HOP(60ms, 20ms)"),
                events(4, 600, 0), 14, 20);
    }

    @Test
    void aSessionAggregate() throws IOException {
        check("session", stream(0, LatePolicy.DROP, 1024),
                List.of("SELECT sensor, COUNT(*) AS n, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi FROM r GROUP BY sensor, SESSION(3ms)"),
                events(14, 600, 0), 24, 25);
    }

    @Test
    void sessionsWithDisorderLateRowsAndSeveralQueries() throws IOException {
        check("session slack", stream(15, LatePolicy.SIDE_OUTPUT, 1024),
                List.of("SELECT sensor, COUNT(*) AS n, MAX(label) AS m FROM r GROUP BY sensor, SESSION(4ms)",
                        "SELECT COUNT(*) AS n FROM r GROUP BY SESSION(2ms)", AGGREGATES,
                        "SELECT sensor, SUM(CASE WHEN v > 50 THEN 1 ELSE 0 END) AS high FROM r "
                                + "GROUP BY sensor, SESSION(4ms) HAVING COUNT(*) > 1"),
                events(15, 600, 25), 25, 25);
    }

    @Test
    void aQueryThatOnlyFiltersAndSelects() throws IOException {
        check("filter", stream(0, LatePolicy.DROP, 1024), List.of("SELECT ts, sensor, v * 2 AS d FROM r WHERE v > 20"),
                events(5, 600, 0), 15, 20);
    }

    @Test
    void rowsHeldBackForReorderingAreCarriedAcrossTheCheckpoint() throws IOException {
        StreamDef def = stream(30, LatePolicy.DROP, 1024);
        check("slack", def,
                List.of(AGGREGATES, "SELECT ts, sensor, v FROM r WHERE v > 50"), events(6, 600, 30), 16, 25);
    }

    @Test
    void rowsBehindTheWatermarkAreDroppedTheSameWayAfterARestore() throws IOException {
        // The jitter is larger than the slack, so some rows are late.
        check("late drop", stream(10, LatePolicy.DROP, 1024), List.of(AGGREGATES), events(7, 600, 40), 17, 25);
    }

    @Test
    void lateRowsSentToASideOutputAreTheSameAfterARestore() throws IOException {
        check("late side output", stream(10, LatePolicy.SIDE_OUTPUT, 1024), List.of(AGGREGATES), events(8, 600, 40),
                18, 25);
    }

    @Test
    void severalQueriesOverOneStream() throws IOException {
        check("several", stream(15, LatePolicy.DROP, 1024),
                List.of(AGGREGATES, "SELECT COUNT(*) AS n FROM r GROUP BY TUMBLE(25ms)",
                        "SELECT sensor, COUNT(*) AS n FROM r GROUP BY sensor, HOP(60ms, 20ms)",
                        "SELECT ts, label FROM r WHERE sensor = 'a'"),
                events(9, 600, 15), 19, 25);
    }

    @Test
    void producerWatermarksAreCarriedAcrossTheCheckpoint() throws IOException {
        List<Object> events = new ArrayList<>(events(10, 300, 0));
        // A watermark ahead of the data every so often, so the rows just after it are late by the
        // producer's word, and a restored engine must know that as well.
        for (int i = 295; i > 0; i -= 25) {
            long t = ((Reading) events.get(Math.min(events.size() - 1, i + 15))).ts();
            events.add(i, mark(t));
        }
        CheckpointHarness.Output expected = uninterrupted(stream(0, LatePolicy.SIDE_OUTPUT, 1024), List.of(AGGREGATES), events);
        assertEquals(false, expected.late().get(0).isEmpty(), "the scenario must have late rows");
        check("watermarks", stream(0, LatePolicy.SIDE_OUTPUT, 1024), List.of(AGGREGATES), events, 20, 25);
    }

    @Test
    void theRestoredEngineMayUseADifferentBatchSize() throws IOException {
        check("batch size", stream(20, LatePolicy.DROP, 1024), stream(20, LatePolicy.DROP, 7),
                List.of(AGGREGATES), events(11, 600, 20), 21, 15);
    }

    @Test
    void aSmallBatchSizeMeansRowsAreAlreadyInTheEngineWhenItIsCheckpointed() throws IOException {
        check("small batches", stream(20, LatePolicy.DROP, 3), List.of(AGGREGATES), events(12, 600, 20), 22, 15);
    }

    @Test
    void manyRowsWithTheSameTimeKeepTheirOrder() throws IOException {
        List<Object> events = new ArrayList<>();
        Random random = new Random(5);
        for (int i = 0; i < 400; i++) {
            events.add(new Reading(i / 40, "k" + random.nextInt(3), (double) i, "row" + i));
        }
        check("ties", stream(5, LatePolicy.DROP, 1024),
                List.of("SELECT ts, label FROM r WHERE v > -1", "SELECT sensor, MIN(label) AS m FROM r GROUP BY sensor, TUMBLE(3ms)"),
                events, 23, 25);
    }

    @Test
    void aCheckpointWithNothingInItRestoresToAnEmptyEngine() throws IOException {
        List<Object> events = events(13, 100, 0);
        CheckpointHarness.Output expected = uninterrupted(stream(0, LatePolicy.DROP, 1024), List.of(AGGREGATES), events);
        CheckpointHarness.Output actual = interrupted(stream(0, LatePolicy.DROP, 1024), stream(0, LatePolicy.DROP, 1024),
                List.of(AGGREGATES), events, 0, 0, 0);
        assertEquals(expected.results(), actual.results());
    }
}
