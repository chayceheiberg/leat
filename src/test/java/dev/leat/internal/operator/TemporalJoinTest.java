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
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TemporalJoinTest {

    private static final long END = Validity.FOREVER;
    private static final Schema L = Schema.builder().addInt("k").addInt("lv").build();
    private static final Schema R = Schema.builder().addInt("k").addInt("rv").build();

    /** One output row: time, left tag, right tag. */
    private record Out(long time, int lv, int rv) {}

    /** Records output rows and watermarks, and checks order and watermark promises as they arrive. */
    private static final class Recorder implements Receiver {
        final List<Out> rows = new ArrayList<>();
        final List<Long> watermarks = new ArrayList<>();
        long lastTime = Long.MIN_VALUE;
        long lastWatermark = Long.MIN_VALUE;

        @Override
        public void onBatch(Batch batch) {
            for (int r = 0; r < batch.count(); r++) {
                if (!batch.isLive(r)) {
                    continue;
                }
                long t = batch.syncTimes()[r];
                if (batch.kind(r) == EventKind.WATERMARK) {
                    assertTrue(t > lastWatermark, "watermarks must advance");
                    lastWatermark = t;
                    watermarks.add(t);
                    continue;
                }
                assertEquals(EventKind.INTERVAL, batch.kind(r));
                assertEquals(t + 1, batch.otherTimes()[r]);
                assertTrue(t >= lastTime, "output out of order: " + t + " after " + lastTime);
                assertTrue(t >= lastWatermark, "row at " + t + " is behind watermark " + lastWatermark);
                lastTime = t;
                rows.add(new Out(t, batch.intColumn(1).values()[r], batch.intColumn(3).values()[r]));
            }
            batch.release();
        }
    }

    private static TemporalJoin join(long within) {
        return TemporalJoin.builder(L, R)
                .on("k", "k")
                .within(within)
                .leftPrefix("l_")
                .rightPrefix("r_")
                .build();
    }

    private static Recorder wire(TemporalJoin join) {
        Recorder out = new Recorder();
        join.connect(out);
        return out;
    }

    /** Rows are {time, key, tag}. */
    private static Batch rows(Schema schema, long[]... rows) {
        Batch b = Batch.create(schema, Math.max(8, rows.length));
        for (long[] row : rows) {
            int i = b.add(EventKind.INTERVAL, row[0], row[0] + 1);
            b.intColumn(0).values()[i] = (int) row[1];
            b.intColumn(1).values()[i] = (int) row[2];
        }
        return b;
    }

    private static long[] row(long time, int key, int tag) {
        return new long[] {time, key, tag};
    }

    private static Batch watermark(Schema schema, long time) {
        Batch b = Batch.create(schema, 8);
        b.add(EventKind.WATERMARK, time, 0);
        return b;
    }

    private static void finish(TemporalJoin join) {
        join.left().onBatch(watermark(L, END));
        join.right().onBatch(watermark(R, END));
    }

    @Test
    void specExample() {
        Schema trades = Schema.builder().addObject("symbol", String.class).addDouble("price")
                .addInt("qty").build();
        Schema quotes = Schema.builder().addObject("symbol", String.class).addDouble("bid").build();
        TemporalJoin join = TemporalJoin.builder(trades, quotes)
                .on("symbol", "symbol").within(2).leftPrefix("t_").rightPrefix("q_").build();
        List<String> seen = new ArrayList<>();
        join.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) != EventKind.WATERMARK) {
                    seen.add(batch.syncTimes()[r] + " " + batch.objectColumn(0).values()[r] + " "
                            + batch.doubleColumn(1).values()[r] + " " + batch.doubleColumn(4).values()[r]);
                }
            }
            batch.release();
        });
        assertEquals("t_symbol,t_price,t_qty,q_symbol,q_bid", String.join(",", names(join.schema())));

        Batch t = Batch.create(trades, 4);
        int i = t.add(EventKind.INTERVAL, 10, 11);
        t.objectColumn(0).values()[i] = "A";
        t.doubleColumn(1).values()[i] = 5.0;
        t.intColumn(2).values()[i] = 100;
        Batch q = Batch.create(quotes, 4);
        i = q.add(EventKind.INTERVAL, 9, 10);
        q.objectColumn(0).values()[i] = "A";
        q.doubleColumn(1).values()[i] = 4.9;
        i = q.add(EventKind.INTERVAL, 13, 14);
        q.objectColumn(0).values()[i] = "A";
        q.doubleColumn(1).values()[i] = 5.1;
        join.left().onBatch(t);
        join.right().onBatch(q);
        join.left().onBatch(watermark(trades, END));
        join.right().onBatch(watermark(quotes, END));

        assertEquals(List.of("10 A 5.0 4.9"), seen);
    }

    private static List<String> names(Schema s) {
        List<String> n = new ArrayList<>();
        for (int i = 0; i < s.size(); i++) {
            n.add(s.name(i));
        }
        return n;
    }

    @Test
    void boundaryIsInclusive() {
        TemporalJoin join = join(2);
        Recorder out = wire(join);
        join.left().onBatch(rows(L, row(10, 1, 100)));
        join.right().onBatch(rows(R, row(7, 1, 1), row(8, 1, 2), row(12, 1, 3), row(13, 1, 4)));
        finish(join);
        assertEquals(List.of(new Out(10, 100, 2), new Out(12, 100, 3)), out.rows);
    }

    @Test
    void outputTimeIsTheLaterOfTheTwo() {
        TemporalJoin join = join(5);
        Recorder out = wire(join);
        join.left().onBatch(rows(L, row(10, 1, 100)));
        join.right().onBatch(rows(R, row(6, 1, 1), row(10, 1, 2), row(14, 1, 3)));
        finish(join);
        assertEquals(List.of(new Out(10, 100, 1), new Out(10, 100, 2), new Out(14, 100, 3)), out.rows);
    }

    @Test
    void oneToManyAndManyToMany() {
        TemporalJoin join = join(3);
        Recorder out = wire(join);
        join.left().onBatch(rows(L, row(1, 7, 10), row(2, 7, 11)));
        join.right().onBatch(rows(R, row(2, 7, 20), row(3, 7, 21), row(9, 7, 22)));
        finish(join);
        assertEquals(
                List.of(new Out(2, 10, 20), new Out(2, 11, 20), new Out(3, 10, 21), new Out(3, 11, 21)),
                out.rows);
    }

    @Test
    void equalTimesLeftBeforeRightWhicheverArrivedFirst() {
        for (boolean leftFirst : new boolean[] {true, false}) {
            TemporalJoin join = join(1);
            Recorder out = wire(join);
            Batch l = rows(L, row(5, 1, 100));
            Batch r = rows(R, row(5, 1, 200));
            if (leftFirst) {
                join.left().onBatch(l);
                join.right().onBatch(r);
            } else {
                join.right().onBatch(r);
                join.left().onBatch(l);
            }
            finish(join);
            assertEquals(List.of(new Out(5, 100, 200)), out.rows, "leftFirst=" + leftFirst);
        }
    }

    @Test
    void multiColumnKeys() {
        Schema ls = Schema.builder().addInt("a").addLong("b").addInt("lv").build();
        Schema rs = Schema.builder().addInt("a").addLong("b").addInt("rv").build();
        TemporalJoin join = TemporalJoin.builder(ls, rs)
                .on("a", "a").on("b", "b").within(5).leftPrefix("l_").rightPrefix("r_").build();
        List<String> seen = new ArrayList<>();
        join.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) != EventKind.WATERMARK) {
                    seen.add(batch.intColumn(2).values()[r] + "-" + batch.intColumn(5).values()[r]);
                }
            }
            batch.release();
        });
        Batch l = Batch.create(ls, 8);
        Batch r = Batch.create(rs, 8);
        int[][] lrows = {{1, 1, 10}, {1, 2, 11}};
        int[][] rrows = {{1, 1, 20}, {1, 2, 21}, {2, 1, 22}};
        long t = 0;
        for (int[] x : lrows) {
            int i = l.add(EventKind.INTERVAL, t++, t);
            l.intColumn(0).values()[i] = x[0];
            l.longColumn(1).values()[i] = x[1];
            l.intColumn(2).values()[i] = x[2];
        }
        for (int[] x : rrows) {
            int i = r.add(EventKind.INTERVAL, t++, t);
            r.intColumn(0).values()[i] = x[0];
            r.longColumn(1).values()[i] = x[1];
            r.intColumn(2).values()[i] = x[2];
        }
        join.left().onBatch(l);
        join.right().onBatch(r);
        join.left().onBatch(watermark(ls, END));
        join.right().onBatch(watermark(rs, END));
        assertEquals(List.of("10-20", "11-21"), seen);
    }

    @Test
    void noMatchForDifferentKeysOrFarApartTimes() {
        TemporalJoin join = join(2);
        Recorder out = wire(join);
        join.left().onBatch(rows(L, row(1, 1, 10), row(50, 2, 11)));
        join.right().onBatch(rows(R, row(2, 2, 20), row(20, 1, 21)));
        finish(join);
        assertTrue(out.rows.isEmpty());
    }

    @Test
    void holdsOutputUntilTheOtherSideHasCaughtUp() {
        TemporalJoin join = join(2);
        Recorder out = wire(join);
        join.left().onBatch(rows(L, row(5, 1, 100)));
        assertTrue(out.rows.isEmpty());
        join.right().onBatch(rows(R, row(6, 1, 200)));
        // The left row is released (6 >= 5) and remembered; the right row waits for the left frontier.
        assertTrue(out.rows.isEmpty());
        join.left().onBatch(watermark(L, 7));
        assertEquals(List.of(new Out(6, 100, 200)), out.rows);
        assertEquals(6L, out.lastWatermark);
    }

    @Test
    void stateIsEvictedAsWatermarksAdvance() {
        TemporalJoin join = join(3);
        Recorder out = wire(join);
        int maxState = 0;
        for (int t = 0; t < 2000; t++) {
            join.left().onBatch(rows(L, row(t, t % 2, t)));
            join.right().onBatch(rows(R, row(t, t % 2, t)));
            join.left().onBatch(watermark(L, t + 1));
            join.right().onBatch(watermark(R, t + 1));
            maxState = Math.max(maxState, join.stateSize());
        }
        // Rows within 3 ticks of the frontier on each side, plus slack for the boundary.
        assertTrue(maxState <= 12, "state grew to " + maxState);
        assertTrue(maxState > 0);
        assertTrue(out.rows.size() > 2000);
        // Far-ahead watermarks on both sides empty the state.
        join.left().onBatch(watermark(L, 10_000));
        join.right().onBatch(watermark(R, 10_000));
        assertEquals(0, join.stateSize());
    }

    @Test
    void stateIsKeptUntilItCanNoLongerMatch() {
        TemporalJoin join = join(3);
        wire(join);
        join.left().onBatch(rows(L, row(10, 1, 1)));
        join.right().onBatch(watermark(R, 12));
        assertEquals(1, join.stateSize());
        join.right().onBatch(watermark(R, 13)); // 10 + 3 = 13 can still match a right row at 13
        assertEquals(1, join.stateSize());
        join.right().onBatch(watermark(R, 14));
        assertEquals(0, join.stateSize());
    }

    @Test
    void endOfStreamFlushesAndFinishes() {
        TemporalJoin join = join(2);
        Recorder out = wire(join);
        join.left().onBatch(rows(L, row(1, 1, 10)));
        join.right().onBatch(rows(R, row(2, 1, 20)));
        join.left().onBatch(watermark(L, END));
        join.right().onBatch(watermark(R, END));
        assertEquals(List.of(new Out(2, 10, 20)), out.rows);
        assertEquals(END, out.lastWatermark);
        assertEquals(0, join.stateSize());
    }

    @Test
    void oneSideFinishingFirst() {
        TemporalJoin join = join(2);
        Recorder out = wire(join);
        join.left().onBatch(rows(L, row(1, 1, 10), row(5, 1, 11)));
        join.left().onBatch(watermark(L, END));
        // Right rows are released at once; left rows wait only while they could still match.
        join.right().onBatch(rows(R, row(2, 1, 20)));
        assertEquals(List.of(new Out(2, 10, 20)), out.rows);
        join.right().onBatch(rows(R, row(6, 1, 21)));
        join.right().onBatch(watermark(R, 7));
        assertEquals(List.of(new Out(2, 10, 20), new Out(6, 11, 21)), out.rows);
        join.right().onBatch(watermark(R, END));
        assertEquals(0, join.stateSize());
        assertThrows(IllegalStateException.class, () -> join.left().onBatch(rows(L, row(9, 1, 1))));
    }

    @Test
    void buildAndInputErrors() {
        Schema badKey = Schema.builder().addLong("k").addInt("rv").build();
        assertThrows(SchemaException.class, () -> TemporalJoin.builder(L, badKey).on("k", "k"));
        assertThrows(SchemaException.class, () -> TemporalJoin.builder(L, R).on("nope", "k"));
        assertThrows(SchemaException.class, () -> TemporalJoin.builder(L, R).on("k", "k").within(1).build());
        assertThrows(IllegalArgumentException.class, () -> TemporalJoin.builder(L, R).within(0));
        assertThrows(IllegalStateException.class, () -> TemporalJoin.builder(L, R).within(1).build());
        assertThrows(IllegalStateException.class, () -> TemporalJoin.builder(L, R).on("k", "k").build());

        TemporalJoin join = join(2);
        wire(join);
        assertThrows(SchemaException.class, () -> join.left().onBatch(rows(R, row(1, 1, 1))));
        assertThrows(SchemaException.class, () -> join.right().onBatch(rows(L, row(1, 1, 1))));
        join.left().onBatch(rows(L, row(5, 1, 1)));
        assertThrows(IllegalStateException.class, () -> join.left().onBatch(rows(L, row(4, 1, 1))));
        join.right().onBatch(watermark(R, 9));
        assertThrows(IllegalStateException.class, () -> join.right().onBatch(rows(R, row(8, 1, 1))));
        Batch start = Batch.create(R, 2);
        start.add(EventKind.START, 20, END);
        assertThrows(IllegalStateException.class, () -> join.right().onBatch(start));
    }

    @Test
    void skipsFilteredRows() {
        TemporalJoin join = join(2);
        Recorder out = wire(join);
        Batch l = rows(L, row(1, 1, 10), row(2, 1, 11));
        l.filtered().set(0);
        join.left().onBatch(l);
        join.right().onBatch(rows(R, row(2, 1, 20)));
        finish(join);
        assertEquals(List.of(new Out(2, 11, 20)), out.rows);
    }

    @Test
    void matchesBruteForceForRandomInputsAndInterleavings() {
        for (long seed = 0; seed < 100; seed++) {
            Random random = new Random(seed);
            long within = 1 + random.nextInt(4);
            int keys = 1 + random.nextInt(3);
            long[][] lrows = randomRows(random, 1 + random.nextInt(15), keys);
            long[][] rrows = randomRows(random, 1 + random.nextInt(15), keys);

            List<Out> expected = new ArrayList<>();
            for (int i = 0; i < lrows.length; i++) {
                for (int j = 0; j < rrows.length; j++) {
                    if (lrows[i][1] == rrows[j][1] && Math.abs(lrows[i][0] - rrows[j][0]) <= within) {
                        expected.add(new Out(Math.max(lrows[i][0], rrows[j][0]), 1000 + i, 2000 + j));
                    }
                }
            }
            Comparator<Out> cmp = Comparator.comparingLong(Out::time)
                    .thenComparingInt(Out::lv).thenComparingInt(Out::rv);
            expected.sort(cmp);

            List<Batch> lb = slice(L, lrows, 1000, random);
            List<Batch> rb = slice(R, rrows, 2000, random);
            TemporalJoin join = join(within);
            Recorder out = wire(join);
            int li = 0;
            int ri = 0;
            int maxState = 0;
            while (li < lb.size() || ri < rb.size()) {
                boolean takeLeft = ri >= rb.size() || (li < lb.size() && random.nextBoolean());
                if (takeLeft) {
                    join.left().onBatch(lb.get(li++));
                } else {
                    join.right().onBatch(rb.get(ri++));
                }
                maxState = Math.max(maxState, join.stateSize());
            }
            finish(join);

            List<Out> actual = new ArrayList<>(out.rows);
            actual.sort(cmp);
            assertEquals(expected, actual, "seed " + seed);
            assertEquals(expected.size(), out.rows.size(), "seed " + seed);
            assertEquals(0, join.stateSize(), "seed " + seed);
            assertTrue(maxState <= lrows.length + rrows.length);
        }
    }

    /** Sorted rows {time, key, 0}; the tag is assigned when slicing. */
    private static long[][] randomRows(Random random, int n, int keys) {
        long[] times = new long[n];
        for (int i = 0; i < n; i++) {
            times[i] = random.nextInt(20);
        }
        Arrays.sort(times);
        long[][] rows = new long[n][];
        for (int i = 0; i < n; i++) {
            rows[i] = new long[] {times[i], random.nextInt(keys), 0};
        }
        return rows;
    }

    /** Cuts rows into batches of 1 to 3, tagging row i as tagBase + i, sometimes followed by a watermark. */
    private static List<Batch> slice(Schema schema, long[][] rows, int tagBase, Random random) {
        List<Batch> batches = new ArrayList<>();
        int i = 0;
        while (i < rows.length) {
            int n = Math.min(rows.length - i, 1 + random.nextInt(3));
            long[][] part = new long[n][];
            for (int j = 0; j < n; j++) {
                part[j] = row(rows[i + j][0], (int) rows[i + j][1], tagBase + i + j);
            }
            batches.add(rows(schema, part));
            i += n;
            if (i < rows.length && random.nextInt(3) == 0) {
                batches.add(watermark(schema, rows[i][0]));
            }
        }
        return batches;
    }

    @Test
    void outputIsOrderedWhateverTheInterleaving() {
        // Same inputs in two different arrival orders give the same output, in the same order.
        long[][] lrows = {row(1, 1, 1), row(3, 1, 2), row(3, 1, 3), row(8, 1, 4)};
        long[][] rrows = {row(2, 1, 5), row(3, 1, 6), row(4, 1, 7), row(9, 1, 8)};
        List<List<Out>> results = new ArrayList<>();
        for (boolean leftFirst : new boolean[] {true, false}) {
            TemporalJoin join = join(2);
            Recorder out = wire(join);
            if (leftFirst) {
                join.left().onBatch(rows(L, lrows));
                join.right().onBatch(rows(R, rrows));
            } else {
                join.right().onBatch(rows(R, rrows));
                join.left().onBatch(rows(L, lrows));
            }
            finish(join);
            results.add(out.rows);
        }
        assertEquals(results.get(0), results.get(1));
        assertTrue(!results.get(0).isEmpty());
    }
}
