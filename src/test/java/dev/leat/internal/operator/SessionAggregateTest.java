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
package dev.leat.internal.operator;

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.ingest.Ingest;
import dev.leat.ingest.IngestSettings;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionAggregateTest {

    private static final Schema SCHEMA = Schema.builder().addInt("key").build();
    private static final long END = Validity.FOREVER;

    /** Output rows as "key|n|start|end" and "W t" for watermarks. */
    private static final class Recorder implements Receiver {
        final List<String> rows = new ArrayList<>();

        @Override
        public void onBatch(Batch b) {
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) == EventKind.WATERMARK) {
                    rows.add("W" + b.syncTimes()[r]);
                    continue;
                }
                int cols = b.schema().size();
                rows.add(b.intColumn(0).values()[r] + "|" + b.longColumn(1).values()[r] + "|"
                        + b.longColumn(2).values()[r] + "|" + b.longColumn(3).values()[r]);
                assertEquals(b.syncTimes()[r], b.longColumn(cols - 2).values()[r]);
                assertEquals(b.otherTimes()[r], b.longColumn(cols - 1).values()[r]);
            }
            b.release();
        }
    }

    private static Batch events(int key, long... times) {
        Batch b = Batch.create(SCHEMA, times.length + 4);
        for (long t : times) {
            int row = b.add(EventKind.INTERVAL, t, t + 1);
            b.intColumn(0).values()[row] = key;
        }
        return b;
    }

    private static Batch watermark(long t) {
        Batch b = Batch.create(SCHEMA, 4);
        b.add(EventKind.WATERMARK, t, 0);
        return b;
    }

    private static SessionAggregate sessions(long gap, Recorder out) {
        SessionAggregate agg = SessionAggregate.from(SCHEMA).gap(gap).groupBy("key").count("n").build();
        agg.connect(out);
        return agg;
    }

    @Test
    void specExample() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(1, 1, 3, 4, 20, 22));
        agg.onBatch(watermark(40));
        assertEquals(List.of("1|3|1|9", "1|2|20|27", "W40"), out.rows);
    }

    @Test
    void aSessionIsNotEmittedUntilTheWatermarkReachesItsEnd() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(1, 1, 3, 4));
        agg.onBatch(watermark(8));
        // Another event at 8 could still extend the session, so nothing is out. The earliest a
        // session not yet emitted can start is 1.
        assertEquals(List.of("W1"), out.rows);
        agg.onBatch(watermark(9));
        assertEquals(List.of("W1", "1|3|1|9", "W9"), out.rows);
    }

    @Test
    void anEventAtExactlyTheGapStartsANewSession() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(1, 1, 5, 10));
        agg.onBatch(watermark(END));
        // 1 and 5 are 4 apart and share a session [1, 10). 10 is exactly 5 after 5, so it starts one.
        assertEquals(List.of("1|2|1|10", "1|1|10|15", "W" + END), out.rows);
    }

    @Test
    void keysHaveIndependentSessions() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(1, 1));
        agg.onBatch(events(2, 3));
        agg.onBatch(events(1, 4));
        agg.onBatch(watermark(END));
        assertEquals(List.of("1|2|1|9", "2|1|3|8", "W" + END), out.rows);
    }

    @Test
    void aFinishedSessionWaitsBehindAnEarlierSessionThatIsStillOpen() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(1, 1, 5, 9, 13)); // key 1 keeps going: session [1, 18)
        agg.onBatch(events(2, 3, 4)); // key 2 session [3, 9) is complete once the watermark reaches 9
        agg.onBatch(watermark(10));
        // Key 2's session would be out of order ahead of key 1's, which starts earlier.
        assertEquals(List.of("W1"), out.rows);
        agg.onBatch(watermark(18));
        assertEquals(List.of("W1", "1|4|1|18", "2|2|3|9", "W18"), out.rows);
    }

    @Test
    void aSessionClosedByItsKeysNextEventStillWaitsForTheWatermark() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(1, 1, 20));
        agg.onBatch(watermark(3));
        assertEquals(List.of("W1"), out.rows);
        agg.onBatch(watermark(6));
        // [1, 6) is complete. The open session starts at 20, and nothing unemitted starts earlier.
        assertEquals(List.of("W1", "1|1|1|6", "W6"), out.rows);
    }

    @Test
    void theFinalWatermarkFlushesOpenSessionsInStartOrder() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(2, 7));
        agg.onBatch(events(1, 8));
        agg.onBatch(events(3, 9));
        agg.onBatch(watermark(END));
        assertEquals(List.of("2|1|7|12", "1|1|8|13", "3|1|9|14", "W" + END), out.rows);
    }

    @Test
    void negativeTimes() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        agg.onBatch(events(1, -10, -7, 0));
        agg.onBatch(watermark(END));
        assertEquals(List.of("1|2|-10|-2", "1|1|0|5", "W" + END), out.rows);
    }

    @Test
    void noGroupingKeysMakesOneStreamOfSessions() {
        List<String> rows = new ArrayList<>();
        SessionAggregate agg = SessionAggregate.from(SCHEMA).gap(5).count("n").sum("total", "key").build();
        agg.connect(b -> {
            for (int r = 0; r < b.count(); r++) {
                rows.add(b.kind(r) == EventKind.WATERMARK ? "W" + b.syncTimes()[r]
                        : b.longColumn(0).values()[r] + "|" + b.longColumn(1).values()[r] + "|"
                                + b.syncTimes()[r] + "|" + b.otherTimes()[r]);
            }
            b.release();
        });
        agg.onBatch(events(7, 1));
        agg.onBatch(events(8, 3));
        agg.onBatch(watermark(END));
        // Both events are within the gap of each other, so one session holds both: count 2, sum 15.
        assertEquals(List.of("2|15|1|8", "W" + END), rows);
    }

    @Test
    void rejectsBadInput() {
        SessionAggregate agg = sessions(5, new Recorder());
        agg.onBatch(events(1, 10));
        assertThrows(IllegalStateException.class, () -> agg.onBatch(events(1, 9)), "earlier than its key's last");
        agg.onBatch(watermark(20));
        assertThrows(IllegalStateException.class, () -> agg.onBatch(events(1, 19)), "behind the watermark");
        Batch start = Batch.create(SCHEMA, 2);
        start.add(EventKind.START, 30, Validity.FOREVER);
        assertThrows(IllegalArgumentException.class, () -> agg.onBatch(start));
    }

    @Test
    void rejectsBadSettings() {
        assertThrows(IllegalArgumentException.class, () -> SessionAggregate.from(SCHEMA).gap(0));
        assertThrows(IllegalStateException.class, () -> SessionAggregate.from(SCHEMA).count("n").build());
    }

    @Test
    void filteredRowsAreSkipped() {
        Recorder out = new Recorder();
        SessionAggregate agg = sessions(5, out);
        Batch b = events(1, 1, 3);
        b.filtered().set(1);
        agg.onBatch(b);
        agg.onBatch(watermark(END));
        assertEquals(List.of("1|1|1|6", "W" + END), out.rows);
    }

    @Test
    void worksBehindIngestAndAgreesWithABruteForceSessionization() {
        Schema schema = Schema.builder().addLong("ts").addInt("key").build();
        for (long seed = 0; seed < 50; seed++) {
            Random rnd = new Random(seed);
            long gap = 1 + rnd.nextInt(8);
            int slack = rnd.nextInt(6);
            SessionAggregate agg = SessionAggregate.from(schema).gap(gap).groupBy("key").count("n").build();
            List<String> rows = new ArrayList<>();
            agg.connect(batch -> {
                for (int r = 0; r < batch.count(); r++) {
                    if (batch.kind(r) == EventKind.WATERMARK) {
                        rows.add("W" + batch.syncTimes()[r]);
                    } else {
                        rows.add(batch.intColumn(0).values()[r] + "|" + batch.longColumn(1).values()[r] + "|"
                                + batch.longColumn(2).values()[r] + "|" + batch.longColumn(3).values()[r]);
                    }
                }
                batch.release();
            });
            Ingest ingest = new Ingest(schema, "ts", IngestSettings.defaults().withSlack(slack).withBatchSize(7));
            ingest.connect(agg);

            // Bursts of events with random pauses, so sessions open and close at different times.
            List<long[]> events = new ArrayList<>();
            long time = 0;
            for (int i = 0; i < 200; i++) {
                time += rnd.nextInt(2 * (int) gap + 1);
                events.add(new long[] {time, rnd.nextInt(3), time + rnd.nextInt(slack + 1)});
            }
            events.sort((x, y) -> Long.compare(x[2], y[2]));
            int i = 0;
            while (i < events.size()) {
                int take = Math.min(1 + rnd.nextInt(9), events.size() - i);
                Batch raw = Batch.create(schema, take);
                for (int k = 0; k < take; k++) {
                    long[] e = events.get(i + k);
                    int row = raw.add(EventKind.INTERVAL, 0, 0);
                    raw.longColumn(0).values()[row] = e[0];
                    raw.intColumn(1).values()[row] = (int) e[1];
                }
                ingest.onBatch(raw);
                i += take;
            }
            ingest.close();
            assertEquals(0, ingest.lateCount(), "seed " + seed);

            // Brute force: per key, sort the times and cut a new session where the gap is reached.
            Map<Long, List<Long>> byKey = new HashMap<>();
            for (long[] e : events) {
                byKey.computeIfAbsent(e[1], k -> new ArrayList<>()).add(e[0]);
            }
            List<String> expected = new ArrayList<>();
            for (Map.Entry<Long, List<Long>> entry : byKey.entrySet()) {
                List<Long> times = entry.getValue();
                times.sort(null);
                long start = times.get(0);
                long last = start;
                long n = 1;
                for (int k = 1; k < times.size(); k++) {
                    long t = times.get(k);
                    if (t < last + gap) {
                        last = t;
                        n++;
                    } else {
                        expected.add(entry.getKey() + "|" + n + "|" + start + "|" + (last + gap));
                        start = t;
                        last = t;
                        n = 1;
                    }
                }
                expected.add(entry.getKey() + "|" + n + "|" + start + "|" + (last + gap));
            }

            List<String> actual = new ArrayList<>();
            long watermark = Long.MIN_VALUE;
            long lastStart = Long.MIN_VALUE;
            for (String r : rows) {
                if (r.startsWith("W")) {
                    long w = Long.parseLong(r.substring(1));
                    assertTrue(w > watermark, "seed " + seed + " watermark did not advance");
                    watermark = w;
                    continue;
                }
                long start = Long.parseLong(r.split("\\|")[2]);
                assertTrue(start >= lastStart, "seed " + seed + " out of order");
                assertTrue(start >= watermark, "seed " + seed + " row behind our own watermark");
                lastStart = start;
                actual.add(r);
            }
            expected.sort(null);
            actual.sort(null);
            assertEquals(expected, actual, "seed " + seed);
            assertEquals("W" + END, rows.get(rows.size() - 1));
        }
    }
}
