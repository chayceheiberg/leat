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
    void rejectsHugeTimesAndWrongSchemas() {
        Ingest in = ingest(IngestSettings.defaults(), new Recorder());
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

    // ---- source watermarks ----

    /** Raw input made of times, where a negative value -t stands for a source watermark at t. */
    private static Batch rawWm(long... items) {
        Batch b = Batch.create(SCHEMA, Math.max(items.length, 1));
        for (int i = 0; i < items.length; i++) {
            if (items[i] < 0) {
                b.add(EventKind.WATERMARK, -items[i], 0);
            } else {
                int row = b.add(EventKind.INTERVAL, 0, 0);
                b.longColumn(0).values()[row] = items[i];
                b.intColumn(1).values()[row] = i;
            }
        }
        return b;
    }

    @Test
    void sourceWatermarkReleasesBufferedRows() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(100), out);
        in.onBatch(raw(30, 10, 20));
        assertEquals(List.of("W-70"), out.rows);
        in.onBatch(rawWm(-25));
        assertEquals(List.of("W-70", "10:1", "20:2", "W25"), out.rows);
    }

    @Test
    void sourceWatermarkMakesLaterRowsLateAcrossAndWithinBatches() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(100), out);
        // 5 is before the watermark in the batch: accepted. 8 is after it: late.
        in.onBatch(rawWm(5, -10, 8, 12));
        assertEquals(1, in.lateCount());
        in.onBatch(raw(9));
        assertEquals(2, in.lateCount());
        in.close();
        assertEquals(List.of("5:0", "W10", "12:3", "W" + END), out.rows);
    }

    @Test
    void sourceWatermarkBehindTheEffectiveOneChangesNothing() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults(), out);
        in.onBatch(raw(10));
        in.onBatch(rawWm(-3));
        assertEquals(List.of("W10"), out.rows);
        assertEquals(0, in.lateCount());
    }

    @Test
    void dataWatermarkStillAdvancesPastTheSourceWatermark() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(2), out);
        in.onBatch(rawWm(-10));
        in.onBatch(raw(20));
        assertEquals(List.of("W10", "W18"), out.rows);
    }

    @Test
    void foreverSourceWatermarkEndsTheStream() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withSlack(100), out);
        in.onBatch(raw(30, 10));
        Batch b = rawWm(20, -END, 40);
        in.onBatch(b);
        assertEquals(1, in.lateCount()); // 40 is after the end
        assertEquals(List.of("W-70", "10:1", "20:0", "30:0", "W" + END), out.rows.subList(0, 5));
        assertThrows(IllegalStateException.class, () -> in.onBatch(raw(1)));
        int size = out.rows.size();
        in.close();
        assertEquals(size, out.rows.size());
        assertThrows(IllegalStateException.class, () -> in.onBatch(raw(1)));
    }

    @Test
    void sourceWatermarkOnItsOwnWorksWithoutAnyRows() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults(), out);
        in.onBatch(rawWm(-7));
        assertEquals(List.of("W7"), out.rows);
    }

    @Test
    void filteredSourceWatermarkIsIgnored() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults(), out);
        Batch b = rawWm(-7);
        b.filtered().set(0);
        in.onBatch(b);
        assertEquals(List.of(), out.rows);
    }

    // ---- side output ----

    /** Collects side-output rows as "t:tag", checking the shape of each. */
    private static final class Late implements Receiver {
        final List<String> rows = new ArrayList<>();
        final List<Integer> batchSizes = new ArrayList<>();

        @Override
        public void onBatch(Batch batch) {
            batchSizes.add(batch.count());
            for (int r = 0; r < batch.count(); r++) {
                long t = batch.syncTimes()[r];
                assertEquals(EventKind.INTERVAL, batch.kind(r));
                assertEquals(t + 1, batch.otherTimes()[r]);
                assertEquals(t, batch.longColumn(0).values()[r]);
                rows.add(t + ":" + batch.intColumn(1).values()[r]);
            }
            batch.release();
        }
    }

    private static IngestSettings sideOutput() {
        return IngestSettings.defaults().withLatePolicy(LatePolicy.SIDE_OUTPUT);
    }

    @Test
    void sideOutputRequiresAReceiver() {
        Ingest in = ingest(sideOutput(), new Recorder());
        assertThrows(IllegalStateException.class, () -> in.onBatch(raw(1)));
        assertThrows(IllegalArgumentException.class, () -> in.lateOutput(null));
    }

    @Test
    void lateRowsGoToTheSideOutputInArrivalOrder() {
        Recorder out = new Recorder();
        Late late = new Late();
        Ingest in = ingest(sideOutput().withSlack(2), out);
        in.lateOutput(late);
        in.onBatch(raw(10, 3, 9, 7, 8, 1, 3));
        // Watermark 8: rows 3, 7, 1, 3 are late; 9 and 8 are not.
        assertEquals(List.of("3:1", "7:3", "1:5", "3:6"), late.rows);
        assertEquals(1, late.batchSizes.size());
        in.onBatch(raw(2, 11));
        assertEquals(List.of("3:1", "7:3", "1:5", "3:6", "2:0"), late.rows);
        assertEquals(5, in.lateCount());
        in.close();
        assertEquals(List.of("W8", "8:4", "W9", "9:2", "10:0", "11:1", "W" + END), out.rows);
    }

    @Test
    void sideOutputBatchesAreSplitAtBatchSize() {
        Late late = new Late();
        Ingest in = ingest(sideOutput().withBatchSize(2), new Recorder()).lateOutput(late);
        in.onBatch(raw(10, 1, 2, 3, 4, 5));
        assertEquals(List.of("1:1", "2:2", "3:3", "4:4", "5:5"), late.rows);
        assertEquals(List.of(2, 2, 1), late.batchSizes);
    }

    @Test
    void nothingIsSentToTheSideOutputWhenNothingIsLate() {
        Late late = new Late();
        Ingest in = ingest(sideOutput(), new Recorder()).lateOutput(late);
        in.onBatch(raw(1, 2, 3));
        in.close();
        assertTrue(late.batchSizes.isEmpty());
    }

    @Test
    void lateRowsWithObjectPayloadKeepIt() {
        Schema schema = Schema.builder().addLong("ts").addObject("s", String.class).build();
        List<Object> got = new ArrayList<>();
        Ingest in = new Ingest(schema, "ts", sideOutput());
        in.connect(b -> b.release());
        in.lateOutput(b -> {
            got.add(b.objectColumn(1).values()[0]);
            b.release();
        });
        RowWriter w = in.rows();
        w.setLong(0, 5).setObject(1, "keep").append();
        w.setLong(0, 2).setObject(1, "me").append();
        w.flush();
        assertEquals(List.of("me"), got);
    }

    // ---- combination ----

    @Test
    void sourceWatermarkLateRowsGoToTheSideOutput() {
        Recorder out = new Recorder();
        Late late = new Late();
        Ingest in = ingest(sideOutput().withSlack(100), out).lateOutput(late);
        in.onBatch(rawWm(4, -10, 6, 12));
        assertEquals(List.of("6:2"), late.rows);
        in.onBatch(rawWm(-END, 50));
        assertEquals(List.of("6:2", "50:1"), late.rows);
        assertEquals(List.of("4:0", "W10", "12:3", "W" + END), out.rows);
        assertEquals(2, in.lateCount());
    }

    @Test
    void failPolicyAppliesToSourceWatermarks() {
        Ingest in = ingest(IngestSettings.defaults().withLatePolicy(LatePolicy.FAIL), new Recorder());
        assertThrows(LateEventException.class, () -> in.onBatch(rawWm(-10, 3)));
    }

    // ---- row writer ----

    @Test
    void rowWriterSendsOnFlushAndWhenFull() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withBatchSize(2), out);
        RowWriter w = in.rows();
        w.setLong("ts", 1).setInt("tag", 10).append();
        assertEquals(List.of(), out.rows); // buffered
        w.setLong(0, 2).setInt(1, 20).append(); // full: sent
        assertEquals(List.of("1:10", "W2"), out.rows);
        w.setLong(0, 3).setInt(1, 30).append();
        w.flush();
        assertEquals(List.of("1:10", "W2", "2:20", "W3"), out.rows);
        w.flush(); // nothing pending
        in.close();
        assertEquals(List.of("1:10", "W2", "2:20", "W3", "3:30", "W" + END), out.rows);
    }

    @Test
    void rowWriterDefaultsAndAllTypes() {
        Schema schema = Schema.builder().addLong("ts").addDouble("d").addBoolean("b").addObject("o", String.class).build();
        List<String> got = new ArrayList<>();
        Ingest in = new Ingest(schema, "ts", IngestSettings.defaults());
        in.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) != EventKind.WATERMARK) {
                    got.add(batch.doubleColumn(1).values()[r] + "/" + batch.booleanColumn(2).values()[r] + "/"
                            + batch.objectColumn(3).values()[r]);
                }
            }
            batch.release();
        });
        RowWriter w = in.rows();
        w.setLong(0, 1).setDouble("d", 1.5).setBoolean("b", true).setObject("o", "x").append();
        w.setLong(0, 2).append();
        w.flush();
        in.close();
        assertEquals(List.of("1.5/true/x", "0.0/false/null"), got);
    }

    @Test
    void rowWriterUnsetColumnsStartFromDefaultsEvenInReusedBatches() {
        Schema schema = Schema.builder().addLong("ts").addDouble("d").addBoolean("b").addObject("o", String.class).build();
        List<String> got = new ArrayList<>();
        Ingest in = new Ingest(schema, "ts", IngestSettings.defaults().withBatchSize(2));
        in.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) != EventKind.WATERMARK) {
                    got.add(batch.syncTimes()[r] + ":" + batch.doubleColumn(1).values()[r] + "/"
                            + batch.booleanColumn(2).values()[r] + "/" + batch.objectColumn(3).values()[r]);
                }
            }
            batch.release();
        });
        RowWriter w = in.rows();
        // The first two rows fill a batch, which is sent and recycled; the next two reuse it.
        w.setLong(0, 1).setDouble(1, 1.5).setBoolean(2, true).setObject(3, "x").append();
        w.setLong(0, 2).setDouble(1, 2.5).setBoolean(2, true).setObject(3, "y").append();
        w.setLong(0, 3).append();
        w.setLong(0, 4).setDouble(1, 9.5).append();
        w.setLong(0, 5).append();
        w.flush();
        in.close();
        assertEquals(List.of("1:1.5/true/x", "2:2.5/true/y", "3:0.0/false/null", "4:9.5/false/null",
                "5:0.0/false/null"), got);
    }

    @Test
    void closeSendsWhatRowWritersStillHold() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults(), out);
        RowWriter w = in.rows();
        w.setLong(0, 1).setInt(1, 10).append();
        w.setLong(0, 2).setInt(1, 20).append();
        assertEquals(List.of(), out.rows);
        in.close();
        assertEquals(List.of("1:10", "W2", "2:20", "W" + END), out.rows);
    }

    @Test
    void aWatermarkSendsTheRowsBeforeItAtOnce() {
        Recorder out = new Recorder();
        RowWriter w = ingest(IngestSettings.defaults(), out).rows();
        w.setLong(0, 1).setInt(1, 10).append();
        w.watermark(5);
        assertEquals(List.of("1:10", "W5"), out.rows);
    }

    @Test
    void ageBasedFlushSkipsAHalfBuiltRowAndSendsOnceTheRowIsDone() {
        Schema schema = Schema.builder().addLong("ts").addInt("tag").build();
        List<String> sent = new ArrayList<>();
        List<RowWriter.Control> control = new ArrayList<>();
        RowWriter w = new RowWriter(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                sent.add(batch.longColumn(0).values()[r] + ":" + batch.intColumn(1).values()[r]);
            }
            batch.release();
        }, schema, 8, control::add);
        w.setLong(0, 1).setInt(1, 10).append();
        w.setLong(0, 2); // half built
        control.get(0).flushIfOlderThan(0);
        assertEquals(List.of(), sent);
        w.setInt(1, 20).append();
        control.get(0).flushIfOlderThan(Long.MAX_VALUE); // not old enough
        assertEquals(List.of(), sent);
        control.get(0).flushIfOlderThan(0);
        assertEquals(List.of("1:10", "2:20"), sent);
        control.get(0).flushIfOlderThan(0); // nothing left; does nothing
        assertEquals(2, sent.size());
    }

    @Test
    void rowWriterChecksTypes() {
        RowWriter w = ingest(IngestSettings.defaults(), new Recorder()).rows();
        assertThrows(SchemaException.class, () -> w.setInt("ts", 1));
        assertThrows(SchemaException.class, () -> w.setLong("tag", 1));
        assertThrows(SchemaException.class, () -> w.setDouble(0, 1));
        assertThrows(SchemaException.class, () -> w.setObject(0, "x"));
        assertThrows(SchemaException.class, () -> w.setLong(5, 1));
        assertThrows(SchemaException.class, () -> w.setLong("nope", 1));
        Schema schema = Schema.builder().addLong("ts").addObject("o", String.class).build();
        RowWriter w2 = new Ingest(schema, "ts", IngestSettings.defaults()).rows();
        assertThrows(SchemaException.class, () -> w2.setObject("o", 42));
    }

    @Test
    void rowWriterSourceWatermarksAndLateRowsWork() {
        Recorder out = new Recorder();
        Late late = new Late();
        Ingest in = ingest(sideOutput().withSlack(100), out).lateOutput(late);
        RowWriter w = in.rows();
        w.setLong(0, 5).setInt(1, 1).append();
        w.watermark(10);
        w.setLong(0, 7).setInt(1, 2).append();
        w.setLong(0, 11).setInt(1, 3).append();
        w.flush();
        assertEquals(List.of("5:1", "W10"), out.rows);
        assertEquals(List.of("7:2"), late.rows);
        w.watermark(END);
        w.flush();
        assertEquals(List.of("5:1", "W10", "11:3", "W" + END), out.rows);
    }

    @Test
    void rowWriterBatchesAreReusedAfterTheIngestReleasesThem() {
        Recorder out = new Recorder();
        Ingest in = ingest(IngestSettings.defaults().withBatchSize(4), out);
        RowWriter w = in.rows();
        for (int i = 0; i < 100; i++) {
            w.setLong(0, i).setInt(1, i).append();
        }
        w.flush();
        in.close();
        assertEquals(100, out.rows.stream().filter(r -> !r.startsWith("W")).count());
        assertEquals("99:99", out.rows.get(out.rows.size() - 2));
    }

    @Test
    void randomizedCombinedRunConservesRows() {
        for (long seed = 0; seed < 100; seed++) {
            Random rnd = new Random(seed);
            Recorder out = new Recorder();
            Late late = new Late();
            Ingest in = ingest(sideOutput().withSlack(rnd.nextInt(5)).withBatchSize(1 + rnd.nextInt(6)), out)
                    .lateOutput(late);
            RowWriter w = in.rows();
            int sent = 0;
            long clock = 0;
            for (int i = 0; i < 300; i++) {
                clock += rnd.nextInt(3);
                if (rnd.nextInt(10) == 0) {
                    w.watermark(clock - rnd.nextInt(6));
                } else {
                    w.setLong(0, Math.max(0, clock - rnd.nextInt(8))).setInt(1, i).append();
                    sent++;
                }
                if (rnd.nextInt(7) == 0) {
                    w.flush();
                }
            }
            w.flush();
            in.close();
            long lastEvent = Long.MIN_VALUE;
            long wm = Long.MIN_VALUE;
            int events = 0;
            for (String r : out.rows) {
                if (r.startsWith("W")) {
                    long v = Long.parseLong(r.substring(1));
                    assertTrue(v > wm, "seed " + seed);
                    wm = v;
                } else {
                    long t = Long.parseLong(r.substring(0, r.indexOf(':')));
                    assertTrue(t >= lastEvent && t >= wm, "seed " + seed);
                    lastEvent = t;
                    events++;
                }
            }
            assertEquals(sent, events + late.rows.size(), "seed " + seed);
            assertEquals(late.rows.size(), in.lateCount(), "seed " + seed);
        }
    }
}
