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
package dev.leat.ingest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.Batch;
import dev.leat.batch.BatchPool;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class IngestTest {

    private static final Schema SCHEMA = Schema.builder().addLong("ts").addInt("tag").build();
    private static final long END = Validity.FOREVER;

    /** Records rows as "t:tag" for events and "W t" for watermarks, then releases each batch. */
    private static final class Recorder implements Receiver {
        final List<String> rows = new ArrayList<>();
        final List<Integer> batchSizes = new ArrayList<>();

        @Override
        public void onBatch(Batch batch) {
            batchSizes.add(batch.count());
            for (int r = 0; r < batch.count(); r++) {
                long t = batch.syncTimes()[r];
                if (batch.kind(r) == EventKind.WATERMARK) {
                    rows.add("W" + t);
                } else {
                    assertEquals(EventKind.INTERVAL, batch.kind(r));
                    assertEquals(t + 1, batch.otherTimes()[r]);
                    assertEquals(t, batch.longColumn(0).values()[r]);
                    rows.add(t + ":" + batch.intColumn(1).values()[r]);
                }
            }
            batch.release();
        }
    }

    /** Raw rows: each time gets tag = its position in the argument list. */
    private static Batch raw(long... times) {
        Batch b = Batch.create(SCHEMA, Math.max(times.length, 1));
        for (int i = 0; i < times.length; i++) {
            int row = b.add(EventKind.INTERVAL, 0, 0);
            b.longColumn(0).values()[row] = times[i];
            b.intColumn(1).values()[row] = i;
        }
        return b;
    }

    private static Ingest ingest(IngestSettings settings, Recorder out) {
        Ingest in = new Ingest(SCHEMA, "ts", settings);
        in.connect(out);
        return in;
    }

    @Test
    void inOrderInputIsReleasedBehindTheWatermark() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults(), out);
        in.onBatch(raw(1, 2, 3));
        // Slack 0: watermark is 3, so 1 and 2 are out, 3 waits in case more rows arrive at 3.
        assertEquals(List.of("1:0", "2:1", "W3"), out.rows);
        in.close();
        assertEquals(List.of("1:0", "2:1", "W3", "3:2", "W" + END), out.rows);
    }

    @Test
    void rowsAreReorderedWithinTheSlack() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(3), out);
        in.onBatch(raw(5, 3, 4, 2));
        // Highest seen is 5, so the watermark is 2. Nothing is below 2 yet.
        assertEquals(List.of("W2"), out.rows);
        in.onBatch(raw(10));
        assertEquals(List.of("W2", "2:3", "3:1", "4:2", "5:0", "W7"), out.rows);
    }

    @Test
    void equalTimesKeepArrivalOrder() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(5), out);
        in.onBatch(raw(7, 7, 7, 6, 7));
        in.close();
        assertEquals(List.of("6:3", "7:0", "7:1", "7:2", "7:4", "W" + END), out.rows.subList(1, out.rows.size()));
    }

    @Test
    void lateRowsAreDroppedAndCounted() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults(), out);
        in.onBatch(raw(5));
        in.onBatch(raw(4, 5));
        assertEquals(1, in.lateCount());
        in.close();
        // The row at exactly the watermark (5) is not late.
        assertEquals(List.of("W5", "5:0", "5:1", "W" + END), out.rows);
    }

    @Test
    void lateRowInsideTheSameBatchIsDetected() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(2), out);
        in.onBatch(raw(10, 7, 8));
        assertEquals(1, in.lateCount());
        in.close();
        assertEquals(List.of("W8", "8:2", "10:0", "W" + END), out.rows);
    }

    @Test
    void failPolicyThrowsOnLateRows() {
        Ingest in = ingest(IngestSettings.defaults().withLatePolicy(LatePolicy.FAIL), new Recorder());
        in.onBatch(raw(5));
        LateEventException e = assertThrows(LateEventException.class, () -> in.onBatch(raw(4)));
        assertTrue(e.getMessage().contains("4") && e.getMessage().contains("5"));
        assertEquals(0, in.lateCount());
    }

    @Test
    void watermarkOnlyMovesForward() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(2), out);
        in.onBatch(raw(10));
        in.onBatch(raw(9));
        in.onBatch(raw(10));
        long last = Long.MIN_VALUE;
        for (String r : out.rows) {
            if (r.startsWith("W")) {
                long w = Long.parseLong(r.substring(1));
                assertTrue(w > last);
                last = w;
            }
        }
        assertEquals(List.of("W8"), out.rows.stream().filter(r -> r.startsWith("W")).toList());
    }

    @Test
    void closeSendsEverythingAndAFinalWatermark() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(100), out);
        in.onBatch(raw(30, 10, 20));
        assertEquals(List.of("W-70"), out.rows);
        in.close();
        assertEquals(List.of("W-70", "10:1", "20:2", "30:0", "W" + END), out.rows);
        in.close();
        assertEquals(5, out.rows.size());
    }

    @Test
    void closeWithNoInputStillSendsTheFinalWatermark() {
        Recorder out = new Recorder();
        ingest(IngestSettings.defaults(), out).close();
        assertEquals(List.of("W" + END), out.rows);
    }

    @Test
    void inputAfterCloseIsRejected() {
        Ingest in = ingest(IngestSettings.defaults(), new Recorder());
        in.close();
        assertThrows(IllegalStateException.class, () -> in.onBatch(raw(1)));
    }

    @Test
    void intTimeColumnIsSupported() {
        Schema schema = Schema.builder().addInt("ts").build();
        List<String> rows = new ArrayList<>();
        Receiver out = batch -> {
            for (int r = 0; r < batch.count(); r++) {
                rows.add(batch.kind(r) == EventKind.WATERMARK ? "W" + batch.syncTimes()[r] : "" + batch.syncTimes()[r]);
            }
            batch.release();
        };
        Ingest in = new Ingest(schema, "ts", IngestSettings.defaults());
        in.connect(out);
        Batch b = Batch.create(schema, 4);
        for (int t : new int[] {1, 2}) {
            b.intColumn(0).values()[b.add(EventKind.INTERVAL, 0, 0)] = t;
        }
        in.onBatch(b);
        assertEquals(List.of("1", "W2"), rows);
    }

    @Test
    void rejectsBadTimeColumns() {
        Schema schema = Schema.builder().addLong("ts").addDouble("d").build();
        assertThrows(SchemaException.class, () -> new Ingest(schema, "missing", IngestSettings.defaults()));
        assertThrows(SchemaException.class, () -> new Ingest(schema, "d", IngestSettings.defaults()));
        assertThrows(IllegalArgumentException.class, () -> new Ingest(null, "ts", IngestSettings.defaults()));
    }

    @Test
    void rejectsWatermarkRowsAndHugeTimes() {
        Ingest in = ingest(IngestSettings.defaults(), new Recorder());
        Batch wm = Batch.create(SCHEMA, 2);
        wm.add(EventKind.WATERMARK, 5, 0);
        assertThrows(IllegalArgumentException.class, () -> in.onBatch(wm));
        assertThrows(IllegalArgumentException.class, () -> in.onBatch(raw(Long.MAX_VALUE)));
        Schema other = Schema.builder().addLong("ts").build();
        assertThrows(SchemaException.class, () -> in.onBatch(Batch.create(other, 2)));
    }

    @Test
    void filteredInputRowsAreSkipped() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults(), out);
        Batch b = raw(1, 2, 3);
        b.filtered().set(1);
        in.onBatch(b);
        in.close();
        assertEquals(List.of("1:0", "W3", "3:2", "W" + END), out.rows);
    }

    @Test
    void inputBatchesAreReleasedToTheirPool() {
        BatchPool pool = new BatchPool(SCHEMA, 4, 4);
        Ingest in = ingest(IngestSettings.defaults(), new Recorder());
        Batch b = pool.acquire();
        int row = b.add(EventKind.INTERVAL, 0, 0);
        b.longColumn(0).values()[row] = 1;
        in.onBatch(b);
        assertEquals(1, pool.idle());
    }

    @Test
    void outputIsSplitIntoBatchesOfTheConfiguredSize() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withBatchSize(3), out);
        in.onBatch(raw(1, 2, 3, 4, 5, 6, 7, 8));
        in.close();
        assertTrue(out.batchSizes.stream().allMatch(n -> n <= 3), out.batchSizes.toString());
        assertEquals(8 + 2, out.rows.size()); // 8 events, watermarks 8 and FOREVER
    }

    @Test
    void reorderBufferGrowsBeyondTheBatchSize() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(1000).withBatchSize(2), out);
        for (int i = 0; i < 50; i++) {
            in.onBatch(raw(100 - i));
        }
        in.close();
        List<String> events = out.rows.stream().filter(r -> !r.startsWith("W")).toList();
        assertEquals(50, events.size());
        for (int i = 0; i < 50; i++) {
            assertEquals((51 + i) + ":0", events.get(i));
        }
    }

    @Test
    void closeFromAnotherThreadWhileInputIsFlowingKeepsOutputWellFormed() throws Exception {
        for (int round = 0; round < 50; round++) {
            Recorder out = new Recorder();
            Ingest in = ingest(IngestSettings.defaults().withSlack(4).withBatchSize(8), out);
            java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.atomic.AtomicReference<Throwable> failure =
                    new java.util.concurrent.atomic.AtomicReference<>();
            Thread producer = new Thread(() -> {
                started.countDown();
                try {
                    for (long t = 0; t < 5000; t += 3) {
                        in.onBatch(raw(t + 2, t, t + 1));
                    }
                } catch (IllegalStateException closed) {
                    // The closer got in first: the stage rejects input after close.
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            producer.start();
            started.await();
            in.close();
            producer.join();
            assertEquals(null, failure.get(), "round " + round);

            long lastEvent = Long.MIN_VALUE;
            int finals = 0;
            for (String r : out.rows) {
                assertEquals(0, finals, "nothing may follow the final watermark");
                if (r.equals("W" + END)) {
                    finals++;
                } else if (!r.startsWith("W")) {
                    long t = Long.parseLong(r.substring(0, r.indexOf(':')));
                    assertTrue(t >= lastEvent, "round " + round + " out of order");
                    lastEvent = t;
                }
            }
            assertEquals(1, finals);
        }
    }

    @Test
    void randomDisorderComesOutSortedWithValidWatermarks() {
        for (long seed = 0; seed < 100; seed++) {
            Random rnd = new Random(seed);
            int slack = 1 + rnd.nextInt(8);
            int n = 200;
            // Event i is nominally at time i, delivered up to `slack` positions late or early.
            List<long[]> events = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                events.add(new long[] {i, i + rnd.nextInt(slack + 1)});
            }
            events.sort((a, b) -> Long.compare(a[1], b[1]));
            Recorder out = new Recorder();
            Ingest in = ingest(IngestSettings.defaults().withSlack(slack).withBatchSize(1 + rnd.nextInt(16)), out);
            int i = 0;
            while (i < n) {
                int take = Math.min(1 + rnd.nextInt(10), n - i);
                long[] times = new long[take];
                for (int k = 0; k < take; k++) {
                    times[k] = events.get(i + k)[0];
                }
                in.onBatch(raw(times));
                i += take;
            }
            in.close();

            long lastEvent = Long.MIN_VALUE;
            long watermark = Long.MIN_VALUE;
            int seen = 0;
            for (String r : out.rows) {
                if (r.startsWith("W")) {
                    long w = Long.parseLong(r.substring(1));
                    assertTrue(w >= watermark, "seed " + seed);
                    watermark = w;
                } else {
                    long t = Long.parseLong(r.substring(0, r.indexOf(':')));
                    assertTrue(t >= lastEvent, "seed " + seed + " out of order");
                    assertTrue(t >= watermark, "seed " + seed + " event behind watermark");
                    lastEvent = t;
                    seen++;
                }
            }
            assertEquals(n, seen + in.lateCount(), "seed " + seed);
            assertEquals(0, in.lateCount(), "disorder is within slack, nothing is late; seed " + seed);
        }
    }
}
