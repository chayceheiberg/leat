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
import dev.leat.batch.SchemaException;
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

class TumblingAggregateTest {

    private static final Schema TRADES =
            Schema.builder().addObject("symbol", String.class).addInt("qty").addDouble("price").build();
    private static final long END = Validity.FOREVER;

    /** Output rows as text: "symbol|n|total|ws-we" for events, "W t" for watermarks. */
    private static final class Recorder implements Receiver {
        final List<String> rows = new ArrayList<>();
        final List<Integer> batchSizes = new ArrayList<>();

        @Override
        public void onBatch(Batch b) {
            batchSizes.add(b.count());
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) == EventKind.WATERMARK) {
                    rows.add("W" + b.syncTimes()[r]);
                    continue;
                }
                assertEquals(EventKind.INTERVAL, b.kind(r));
                StringBuilder sb = new StringBuilder();
                for (int c = 0; c < b.schema().size(); c++) {
                    if (c > 0) {
                        sb.append('|');
                    }
                    sb.append(switch (b.schema().type(c)) {
                        case LONG -> b.longColumn(c).values()[r];
                        case INT -> b.intColumn(c).values()[r];
                        case DOUBLE -> b.doubleColumn(c).values()[r];
                        case BOOLEAN -> b.booleanColumn(c).values()[r];
                        case OBJECT -> b.objectColumn(c).values()[r];
                    });
                }
                // The validity interval must agree with the window columns.
                assertEquals(b.syncTimes()[r], b.longColumn(b.schema().size() - 2).values()[r]);
                assertEquals(b.otherTimes()[r], b.longColumn(b.schema().size() - 1).values()[r]);
                rows.add(sb.toString());
            }
            b.release();
        }
    }

    private static Batch trades(Object... timeSymbolQtyPrice) {
        int n = timeSymbolQtyPrice.length / 4;
        Batch b = Batch.create(TRADES, Math.max(n + 4, 8));
        for (int i = 0; i < n; i++) {
            long t = ((Number) timeSymbolQtyPrice[4 * i]).longValue();
            int row = b.add(EventKind.INTERVAL, t, t + 1);
            b.objectColumn(0).values()[row] = timeSymbolQtyPrice[4 * i + 1];
            b.intColumn(1).values()[row] = (Integer) timeSymbolQtyPrice[4 * i + 2];
            b.doubleColumn(2).values()[row] = ((Number) timeSymbolQtyPrice[4 * i + 3]).doubleValue();
        }
        return b;
    }

    private static Batch watermark(long t) {
        Batch b = Batch.create(TRADES, 8);
        b.add(EventKind.WATERMARK, t, 0);
        return b;
    }

    private static TumblingAggregate countAndSum(Recorder out) {
        TumblingAggregate agg =
                TumblingAggregate.from(TRADES).size(10).groupBy("symbol").count("n").sum("total", "qty").build();
        agg.connect(out);
        return agg;
    }

    @Test
    void specExampleEmitsEachWindowOnceWhenTheWatermarkPassesItsEnd() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(trades(1, "A", 5, 1.0, 3, "A", 7, 1.0, 4, "B", 2, 1.0, 11, "A", 1, 1.0));
        assertEquals(List.of(), out.rows, "no watermark yet, so nothing is complete");
        agg.onBatch(watermark(20));
        assertEquals(List.of("A|2|12|0|10", "B|1|2|0|10", "A|1|1|10|20", "W20"), out.rows);
    }

    @Test
    void aWindowIsNotEmittedUntilTheWatermarkReachesItsEnd() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(trades(1, "A", 1, 1.0));
        agg.onBatch(watermark(9));
        assertEquals(List.of("W0"), out.rows);
        agg.onBatch(watermark(10));
        assertEquals(List.of("W0", "A|1|1|0|10", "W10"), out.rows);
    }

    @Test
    void outputWatermarkIsTheWatermarkRoundedDownToAWindowBoundary() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(watermark(15));
        agg.onBatch(watermark(17));
        agg.onBatch(watermark(30));
        assertEquals(List.of("W10", "W30"), out.rows);
    }

    @Test
    void anEventAtTheWatermarkStillJoinsItsWindow() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(watermark(10));
        agg.onBatch(trades(10, "A", 4, 1.0));
        agg.onBatch(watermark(20));
        assertEquals(List.of("W10", "A|1|4|10|20", "W20"), out.rows);
    }

    @Test
    void windowsWithNoEventsAreNeverEmitted() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(trades(1, "A", 1, 1.0, 45, "A", 1, 1.0));
        agg.onBatch(watermark(100));
        assertEquals(List.of("A|1|1|0|10", "A|1|1|40|50", "W100"), out.rows);
    }

    @Test
    void windowsComeOutInStartOrderEvenIfTheyOpenedOutOfOrder() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(trades(25, "A", 1, 1.0, 5, "A", 1, 1.0, 15, "A", 1, 1.0));
        agg.onBatch(watermark(30));
        assertEquals(List.of("A|1|1|0|10", "A|1|1|10|20", "A|1|1|20|30", "W30"), out.rows);
    }

    @Test
    void minAndMaxKeepTheColumnTypeAndSumOfDoublesIsADouble() {
        Recorder out = new Recorder();
        TumblingAggregate agg = TumblingAggregate.from(TRADES).size(10)
                .min("lo", "qty").max("hi", "qty").min("cheap", "price").sum("value", "price").build();
        agg.connect(out);
        assertEquals(dev.leat.batch.ColumnType.INT, agg.outputSchema().type(0));
        assertEquals(dev.leat.batch.ColumnType.DOUBLE, agg.outputSchema().type(2));
        assertEquals(dev.leat.batch.ColumnType.DOUBLE, agg.outputSchema().type(3));
        agg.onBatch(trades(1, "A", 5, 2.5, 2, "A", -3, 1.5, 3, "A", 9, 4.0));
        agg.onBatch(watermark(10));
        assertEquals(List.of("-3|9|1.5|8.0|0|10", "W10"), out.rows);
    }

    @Test
    void noGroupingKeysGivesOneRowPerWindow() {
        Recorder out = new Recorder();
        TumblingAggregate agg = TumblingAggregate.from(TRADES).size(10).count("n").build();
        agg.connect(out);
        agg.onBatch(trades(1, "A", 1, 1.0, 2, "B", 1, 1.0, 3, "C", 1, 1.0));
        agg.onBatch(watermark(10));
        assertEquals(List.of("3|0|10", "W10"), out.rows);
    }

    @Test
    void groupingByAnIntColumnWorks() {
        Recorder out = new Recorder();
        TumblingAggregate agg = TumblingAggregate.from(TRADES).size(10).groupBy("qty").count("n").build();
        agg.connect(out);
        agg.onBatch(trades(1, "A", 7, 1.0, 2, "B", 7, 1.0, 3, "C", 8, 1.0));
        agg.onBatch(watermark(10));
        assertEquals(List.of("7|2|0|10", "8|1|0|10", "W10"), out.rows);
    }

    @Test
    void negativeTimesFallInWindowsBelowZero() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(trades(-1, "A", 1, 1.0, -10, "A", 1, 1.0, -11, "A", 1, 1.0));
        agg.onBatch(watermark(0));
        assertEquals(List.of("A|1|1|-20|-10", "A|2|2|-10|0", "W0"), out.rows);
    }

    @Test
    void theFinalWatermarkFlushesPartialWindows() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        agg.onBatch(trades(1, "A", 1, 1.0));
        agg.onBatch(watermark(END));
        assertEquals(List.of("A|1|1|0|10", "W" + END), out.rows);
    }

    @Test
    void filteredRowsAreSkipped() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        Batch b = trades(1, "A", 1, 1.0, 2, "A", 1, 1.0);
        b.filtered().set(0);
        agg.onBatch(b);
        agg.onBatch(watermark(10));
        assertEquals(List.of("A|1|1|0|10", "W10"), out.rows);
    }

    @Test
    void eventsBeforeAWatermarkInTheSameBatchAreCountedAndLaterOnesAreRejected() {
        Recorder out = new Recorder();
        TumblingAggregate agg = countAndSum(out);
        Batch b = trades(1, "A", 1, 1.0);
        b.add(EventKind.WATERMARK, 10, 0);
        agg.onBatch(b);
        assertEquals(List.of("A|1|1|0|10", "W10"), out.rows);
        assertThrows(IllegalStateException.class, () -> agg.onBatch(trades(9, "A", 1, 1.0)));
    }

    @Test
    void onlyIntervalRowsAreAccepted() {
        TumblingAggregate agg = countAndSum(new Recorder());
        Batch b = Batch.create(TRADES, 4);
        b.add(EventKind.START, 1, Validity.FOREVER);
        assertThrows(IllegalArgumentException.class, () -> agg.onBatch(b));
    }

    @Test
    void outputIsSplitIntoBatchesOfTheConfiguredSize() {
        Recorder out = new Recorder();
        TumblingAggregate agg = TumblingAggregate.from(TRADES).size(10).groupBy("qty").count("n").batchSize(2).build();
        agg.connect(out);
        agg.onBatch(trades(1, "A", 1, 1.0, 2, "A", 2, 1.0, 3, "A", 3, 1.0, 4, "A", 4, 1.0, 5, "A", 5, 1.0));
        agg.onBatch(watermark(10));
        assertEquals(6, out.rows.size());
        assertTrue(out.batchSizes.stream().allMatch(n -> n <= 2), out.batchSizes.toString());
    }

    @Test
    void inputBatchesAreReleased() {
        dev.leat.batch.BatchPool pool = new dev.leat.batch.BatchPool(TRADES, 8, 4);
        TumblingAggregate agg = countAndSum(new Recorder());
        Batch b = pool.acquire();
        b.add(EventKind.WATERMARK, 5, 0);
        agg.onBatch(b);
        assertEquals(1, pool.idle());
    }

    @Test
    void builderRejectsBadSettings() {
        assertThrows(IllegalArgumentException.class, () -> TumblingAggregate.from(TRADES).size(0));
        assertThrows(IllegalArgumentException.class, () -> TumblingAggregate.from(null));
        assertThrows(IllegalStateException.class, () -> TumblingAggregate.from(TRADES).count("n").build());
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(TRADES).groupBy("nope"));
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(TRADES).sum("s", "symbol"));
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(TRADES).sum("s", "nope"));
        assertThrows(IllegalArgumentException.class,
                () -> TumblingAggregate.from(TRADES).size(5).groupBy("qty").count("qty").build());
    }

    @Test
    void worksBehindIngestAndAgreesWithADirectCount() {
        Schema schema = Schema.builder().addLong("ts").addInt("key").build();
        for (long seed = 0; seed < 50; seed++) {
            Random rnd = new Random(seed);
            long size = 1 + rnd.nextInt(20);
            int slack = rnd.nextInt(6);
            TumblingAggregate agg = TumblingAggregate.from(schema).size(size).groupBy("key").count("n").build();
            Recorder out = new Recorder();
            agg.connect(out);
            Ingest ingest = new Ingest(schema, "ts", IngestSettings.defaults().withSlack(slack).withBatchSize(7));
            ingest.connect(agg);

            // Each event has a nominal time and arrives up to `slack` ticks late, so none is late.
            List<long[]> events = new ArrayList<>();
            Map<String, Long> expected = new HashMap<>();
            for (int i = 0; i < 300; i++) {
                long t = i / 2;
                long key = rnd.nextInt(4);
                events.add(new long[] {t, key, t + rnd.nextInt(slack + 1)});
                expected.merge(key + "|" + Math.floorDiv(t, size) * size, 1L, Long::sum);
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

            Map<String, Long> actual = new HashMap<>();
            long lastStart = Long.MIN_VALUE;
            for (String r : out.rows) {
                if (r.startsWith("W")) {
                    continue;
                }
                String[] f = r.split("\\|");
                long start = Long.parseLong(f[2]);
                assertEquals(size, Long.parseLong(f[3]) - start, "seed " + seed);
                assertTrue(start >= lastStart, "seed " + seed + " windows out of order");
                lastStart = start;
                assertEquals(null, actual.put(f[0] + "|" + start, Long.parseLong(f[1])), "one row per group; seed " + seed);
            }
            assertEquals(expected, actual, "seed " + seed);
            assertEquals("W" + END, out.rows.get(out.rows.size() - 1));
        }
    }
}
