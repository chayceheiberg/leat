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

class HoppingAggregateTest {

    private static final Schema SCHEMA = Schema.builder().addInt("key").build();
    private static final long END = Validity.FOREVER;

    /** Output rows as "n|ws|we" (or "key|n|ws|we" when keyed) and "W t" for watermarks. */
    private static final class Recorder implements Receiver {
        final List<String> rows = new ArrayList<>();

        @Override
        public void onBatch(Batch b) {
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) == EventKind.WATERMARK) {
                    rows.add("W" + b.syncTimes()[r]);
                    continue;
                }
                StringBuilder sb = new StringBuilder();
                for (int c = 0; c < b.schema().size(); c++) {
                    if (c > 0) {
                        sb.append('|');
                    }
                    sb.append(switch (b.schema().type(c)) {
                        case LONG -> b.longColumn(c).values()[r];
                        case INT -> b.intColumn(c).values()[r];
                        default -> throw new IllegalStateException();
                    });
                }
                int cols = b.schema().size();
                assertEquals(b.syncTimes()[r], b.longColumn(cols - 2).values()[r]);
                assertEquals(b.otherTimes()[r], b.longColumn(cols - 1).values()[r]);
                rows.add(sb.toString());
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

    private static HoppingAggregate counting(long size, long slide, Recorder out) {
        HoppingAggregate agg = HoppingAggregate.from(SCHEMA).size(size).slide(slide).count("n").build();
        agg.connect(out);
        return agg;
    }

    @Test
    void specExample() {
        Recorder out = new Recorder();
        HoppingAggregate agg = counting(10, 5, out);
        agg.onBatch(events(0, 6, 8, 12));
        agg.onBatch(watermark(30));
        // [0,10) holds 6 and 8; [5,15) holds 6, 8, 12; [10,20) holds 12; [-5,5) is empty.
        assertEquals(List.of("2|0|10", "3|5|15", "1|10|20", "W25"), out.rows);
    }

    @Test
    void windowsAreEmittedOneByOneAsTheWatermarkPassesTheirEnds() {
        Recorder out = new Recorder();
        HoppingAggregate agg = counting(10, 5, out);
        agg.onBatch(events(0, 6, 8, 12));
        agg.onBatch(watermark(10));
        // Only [0,10) is complete. Windows not yet emitted start after 0, so the earliest is 5.
        assertEquals(List.of("2|0|10", "W5"), out.rows);
        out.rows.clear();
        agg.onBatch(watermark(14));
        assertEquals(List.of(), out.rows, "[5,15) is not complete and the promise is unchanged");
        agg.onBatch(watermark(15));
        assertEquals(List.of("3|5|15", "W10"), out.rows);
    }

    @Test
    void anEventExactlyOnAWindowStartIsNotInTheWindowThatEndsThere() {
        Recorder out = new Recorder();
        HoppingAggregate agg = counting(10, 5, out);
        agg.onBatch(events(0, 10));
        agg.onBatch(watermark(END));
        assertEquals(List.of("1|5|15", "1|10|20", "W" + END), out.rows);
    }

    @Test
    void sizeThatIsNotAMultipleOfTheSlide() {
        Recorder out = new Recorder();
        HoppingAggregate agg = counting(10, 4, out);
        agg.onBatch(events(0, 9));
        agg.onBatch(watermark(END));
        // Starts at multiples of 4 that are at most 9 and after -1: 0, 4, 8.
        assertEquals(List.of("1|0|10", "1|4|14", "1|8|18", "W" + END), out.rows);
    }

    @Test
    void negativeTimes() {
        Recorder out = new Recorder();
        HoppingAggregate agg = counting(10, 5, out);
        agg.onBatch(events(0, -1));
        agg.onBatch(watermark(END));
        assertEquals(List.of("1|-10|0", "1|-5|5", "W" + END), out.rows);
    }

    @Test
    void outputWatermarkIsTheEarliestStartAWindowNotYetEmittedCouldHave() {
        Recorder out = new Recorder();
        HoppingAggregate agg = counting(10, 5, out);
        agg.onBatch(watermark(17));
        // Unemitted windows end after 17, so they start after 7. The earliest multiple of 5 is 10.
        assertEquals(List.of("W10"), out.rows);
    }

    @Test
    void slideEqualToSizeBehavesLikeTumbling() {
        Random rnd = new Random(7);
        Recorder hop = new Recorder();
        Recorder tumble = new Recorder();
        HoppingAggregate h = counting(10, 10, hop);
        TumblingAggregate t = TumblingAggregate.from(SCHEMA).size(10).count("n").build();
        t.connect(tumble);
        long time = 0;
        for (int i = 0; i < 100; i++) {
            time += rnd.nextInt(4);
            h.onBatch(events(0, time));
            t.onBatch(events(0, time));
            if (i % 7 == 0) {
                h.onBatch(watermark(time));
                t.onBatch(watermark(time));
            }
        }
        h.onBatch(watermark(END));
        t.onBatch(watermark(END));
        assertEquals(tumble.rows, hop.rows);
    }

    @Test
    void groupsAreKeptPerWindow() {
        Recorder out = new Recorder();
        HoppingAggregate agg = HoppingAggregate.from(SCHEMA).size(10).slide(5).groupBy("key").count("n").build();
        agg.connect(out);
        agg.onBatch(events(1, 6));
        agg.onBatch(events(2, 7, 8));
        agg.onBatch(watermark(END));
        assertEquals(List.of("1|1|0|10", "2|2|0|10", "1|1|5|15", "2|2|5|15", "W" + END), out.rows);
    }

    @Test
    void rejectsBadSettings() {
        assertThrows(IllegalArgumentException.class, () -> HoppingAggregate.from(SCHEMA).size(0));
        assertThrows(IllegalArgumentException.class, () -> HoppingAggregate.from(SCHEMA).slide(-1));
        assertThrows(IllegalArgumentException.class,
                () -> HoppingAggregate.from(SCHEMA).size(5).slide(6).count("n").build());
        assertThrows(IllegalStateException.class, () -> HoppingAggregate.from(SCHEMA).size(5).count("n").build());
        assertThrows(IllegalStateException.class, () -> HoppingAggregate.from(SCHEMA).slide(5).count("n").build());
    }

    @Test
    void lateEventsAreRejected() {
        HoppingAggregate agg = counting(10, 5, new Recorder());
        agg.onBatch(watermark(20));
        assertThrows(IllegalStateException.class, () -> agg.onBatch(events(0, 19)));
    }

    @Test
    void worksBehindIngestAndAgreesWithABruteForceCount() {
        Schema schema = Schema.builder().addLong("ts").addInt("key").build();
        for (long seed = 0; seed < 50; seed++) {
            Random rnd = new Random(seed);
            long size = 1 + rnd.nextInt(20);
            long slide = 1 + rnd.nextInt((int) size);
            int slack = rnd.nextInt(6);
            HoppingAggregate agg =
                    HoppingAggregate.from(schema).size(size).slide(slide).groupBy("key").count("n").build();
            Recorder out = new Recorder();
            agg.connect(out);
            Ingest ingest = new Ingest(schema, "ts", IngestSettings.defaults().withSlack(slack).withBatchSize(7));
            ingest.connect(agg);

            List<long[]> events = new ArrayList<>();
            Map<String, Long> expected = new HashMap<>();
            for (int i = 0; i < 200; i++) {
                long t = i / 2;
                long key = rnd.nextInt(3);
                events.add(new long[] {t, key, t + rnd.nextInt(slack + 1)});
                for (long s = Math.floorDiv(t - size, slide) * slide - slide; s <= t; s += slide) {
                    if (s <= t && t < s + size) {
                        expected.merge(key + "|" + s, 1L, Long::sum);
                    }
                }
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
            long watermark = Long.MIN_VALUE;
            long lastStart = Long.MIN_VALUE;
            for (String r : out.rows) {
                if (r.startsWith("W")) {
                    watermark = Long.parseLong(r.substring(1));
                    continue;
                }
                String[] f = r.split("\\|");
                long start = Long.parseLong(f[2]);
                assertEquals(size, Long.parseLong(f[3]) - start, "seed " + seed);
                assertTrue(start >= lastStart, "seed " + seed + " out of order");
                assertTrue(start >= watermark, "seed " + seed + " row behind our own watermark");
                lastStart = start;
                assertEquals(null, actual.put(f[0] + "|" + start, Long.parseLong(f[1])), "seed " + seed);
            }
            assertEquals(expected, actual, "seed " + seed);
        }
    }
}
