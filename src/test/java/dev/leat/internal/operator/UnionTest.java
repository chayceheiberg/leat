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
import dev.leat.batch.BatchPool;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UnionTest {

    private static final Schema SCHEMA = Schema.builder().addInt("v").build();
    private static final long END = Validity.FOREVER;

    /** Records every row it receives as text, then releases the batch. */
    private static final class Recorder implements Receiver {
        final List<String> rows = new ArrayList<>();
        final List<Integer> batchSizes = new ArrayList<>();
        final Set<Batch> distinctBatches = Collections.newSetFromMap(new IdentityHashMap<>());

        @Override
        public void onBatch(Batch batch) {
            distinctBatches.add(batch);
            batchSizes.add(batch.count());
            for (int r = 0; r < batch.count(); r++) {
                if (!batch.isLive(r)) {
                    continue;
                }
                long t = batch.syncTimes()[r];
                rows.add(batch.kind(r) == EventKind.WATERMARK ? "W" + t : t + ":" + batch.intColumn(0).values()[r]);
            }
            batch.release();
        }

        /** Returns the data rows only, without watermarks. */
        List<String> data() {
            return rows.stream().filter(s -> !s.startsWith("W")).toList();
        }
    }

    private static Batch events(int capacity, int tagBase, long... times) {
        Batch b = Batch.create(SCHEMA, capacity);
        for (int i = 0; i < times.length; i++) {
            int row = b.add(EventKind.INTERVAL, times[i], times[i] + 1);
            b.intColumn(0).values()[row] = tagBase + i;
        }
        return b;
    }

    private static Batch watermark(long time) {
        Batch b = Batch.create(SCHEMA, 8);
        b.add(EventKind.WATERMARK, time, 0);
        return b;
    }

    private static Recorder wire(Union union) {
        Recorder out = new Recorder();
        union.connect(out);
        return out;
    }

    @Test
    void mergesTwoOrderedStreamsByTime() {
        Union union = Union.of(SCHEMA);
        Recorder out = wire(union);

        union.left().onBatch(events(8, 100, 1, 3, 5));
        union.right().onBatch(events(8, 200, 2, 4, 6));
        union.left().onBatch(watermark(END));
        union.right().onBatch(watermark(END));

        assertEquals(List.of("1:100", "2:200", "3:101", "4:201", "5:102", "6:202"), out.data());
        assertEquals("W" + END, out.rows.get(out.rows.size() - 1));
    }

    @Test
    void holdsRowsBackUntilTheOtherSideHasCaughtUp() {
        Union union = Union.of(SCHEMA);
        Recorder out = wire(union);

        union.left().onBatch(events(8, 100, 1, 2));
        assertTrue(out.rows.isEmpty());

        union.right().onBatch(watermark(3));
        assertEquals(List.of("1:100", "2:101", "W2"), out.rows);
    }

    @Test
    void tiesGoToTheLeftInputWhicheverArrivedFirst() {
        for (boolean leftFirst : new boolean[] {true, false}) {
            Union union = Union.of(SCHEMA);
            Recorder out = wire(union);
            Batch l = events(8, 100, 5);
            Batch r = events(8, 200, 5);
            if (leftFirst) {
                union.left().onBatch(l);
                union.right().onBatch(r);
            } else {
                union.right().onBatch(r);
                union.left().onBatch(l);
            }
            union.left().onBatch(watermark(6));
            union.right().onBatch(watermark(6));

            assertEquals(List.of("5:100", "5:200"), out.data(), "leftFirst=" + leftFirst);
        }
    }

    @Test
    void outputOrderDoesNotDependOnHowBatchesInterleave() {
        for (long seed = 0; seed < 100; seed++) {
            Random random = new Random(seed);
            long[] leftTimes = sortedTimes(random, 1 + random.nextInt(12));
            long[] rightTimes = sortedTimes(random, 1 + random.nextInt(12));

            // Reference order: by time, left before right on ties, original order within a side.
            record Row(long time, int side, int seq) {}
            List<Row> expected = new ArrayList<>();
            for (int i = 0; i < leftTimes.length; i++) {
                expected.add(new Row(leftTimes[i], 0, i));
            }
            for (int i = 0; i < rightTimes.length; i++) {
                expected.add(new Row(rightTimes[i], 1, i));
            }
            expected.sort(Comparator.comparingLong(Row::time).thenComparingInt(Row::side).thenComparingInt(Row::seq));
            // Tags are tagBase + index within the side, so rebuild the expected text from them.
            List<String> reference = new ArrayList<>();
            for (Row r : expected) {
                reference.add(r.time() + ":" + ((r.side() == 0 ? 1000 : 2000) + r.seq()));
            }

            // Cut each side into small batches, then feed them in a random interleaving.
            List<Batch> leftBatches = slice(leftTimes, 1000, random);
            List<Batch> rightBatches = slice(rightTimes, 2000, random);
            Union union = Union.of(SCHEMA);
            Recorder out = wire(union);
            int li = 0;
            int ri = 0;
            while (li < leftBatches.size() || ri < rightBatches.size()) {
                boolean takeLeft = ri >= rightBatches.size() || (li < leftBatches.size() && random.nextBoolean());
                if (takeLeft) {
                    union.left().onBatch(leftBatches.get(li++));
                } else {
                    union.right().onBatch(rightBatches.get(ri++));
                }
            }
            union.left().onBatch(watermark(END));
            union.right().onBatch(watermark(END));

            assertEquals(reference, out.data(), "seed " + seed);
        }
    }

    private static long[] sortedTimes(Random random, int n) {
        long[] times = new long[n];
        for (int i = 0; i < n; i++) {
            times[i] = random.nextInt(15);
        }
        Arrays.sort(times);
        return times;
    }

    /** Cuts times into batches of 1 to 3 rows, tagging each row as tagBase plus its index in the side. */
    private static List<Batch> slice(long[] times, int tagBase, Random random) {
        List<Batch> batches = new ArrayList<>();
        int i = 0;
        while (i < times.length) {
            int n = Math.min(times.length - i, 1 + random.nextInt(3));
            batches.add(events(8, tagBase + i, Arrays.copyOfRange(times, i, i + n)));
            i += n;
        }
        return batches;
    }

    @Test
    void outputWatermarkIsTheMinimumOfTheInputs() {
        Union union = Union.of(SCHEMA);
        Recorder out = wire(union);

        union.left().onBatch(watermark(10));
        assertTrue(out.rows.isEmpty());
        union.right().onBatch(watermark(4));
        union.right().onBatch(watermark(8));
        union.left().onBatch(watermark(20));
        union.right().onBatch(watermark(30));

        assertEquals(List.of("W4", "W8", "W20"), out.rows.stream().filter(s -> s.startsWith("W")).toList());
    }

    @Test
    void dropsFilteredRowsButTheyStillAdvanceTheFrontier() {
        Union union = Union.of(SCHEMA);
        Recorder out = wire(union);
        Batch allFiltered = events(8, 100, 1, 5);
        allFiltered.filtered().set(0);
        allFiltered.filtered().set(1);

        union.left().onBatch(allFiltered);
        union.right().onBatch(events(8, 200, 3));

        assertEquals(List.of("3:200"), out.data());
    }

    @Test
    void skipsIndividuallyFilteredRows() {
        Union union = Union.of(SCHEMA);
        Recorder out = wire(union);
        Batch left = events(8, 100, 1, 2, 3);
        left.filtered().set(1);

        union.left().onBatch(left);
        union.right().onBatch(watermark(10));

        assertEquals(List.of("1:100", "3:102"), out.data());
    }

    @Test
    void preservesEventKindsAndTimes() {
        Union union = Union.of(SCHEMA);
        List<String> seen = new ArrayList<>();
        union.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) != EventKind.WATERMARK) {
                    seen.add(batch.kind(r) + " " + batch.syncTimes()[r] + " " + batch.otherTimes()[r]);
                }
            }
            batch.release();
        });
        Batch left = Batch.create(SCHEMA, 8);
        left.add(EventKind.START, 1, END);
        left.add(EventKind.END, 9, 1);

        union.left().onBatch(left);
        union.right().onBatch(watermark(END));

        assertEquals(List.of("START 1 " + END, "END 9 1"), seen);
    }

    @Test
    void rejectsEventsOutOfOrder() {
        Union union = Union.of(SCHEMA);
        wire(union);

        assertThrows(IllegalStateException.class, () -> union.left().onBatch(events(8, 100, 5, 3)));
    }

    @Test
    void rejectsEventsOutOfOrderAcrossBatches() {
        Union union = Union.of(SCHEMA);
        wire(union);
        union.left().onBatch(events(8, 100, 5));

        assertThrows(IllegalStateException.class, () -> union.left().onBatch(events(8, 100, 4)));
    }

    @Test
    void acceptsEqualTimesAndAnEventAtAWatermarksTime() {
        Union union = Union.of(SCHEMA);
        wire(union);
        union.left().onBatch(events(8, 100, 5, 5));
        union.left().onBatch(watermark(5));
        union.left().onBatch(events(8, 100, 5)); // allowed: the watermark promises nothing before 5
    }

    @Test
    void rejectsABatchWithADifferentSchema() {
        Union union = Union.of(SCHEMA);
        wire(union);
        Batch other = Batch.create(Schema.builder().addLong("x").build(), 4);

        assertThrows(SchemaException.class, () -> union.left().onBatch(other));
    }

    @Test
    void rejectsANullSchema() {
        assertThrows(IllegalArgumentException.class, () -> Union.of(null));
    }

    @Test
    void releasesInputBatchesOnceTheirRowsAreSent() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 4);
        Union union = Union.of(SCHEMA);
        wire(union);
        Batch left = pool.acquire();
        left.add(EventKind.INTERVAL, 1, 2);
        left.add(EventKind.INTERVAL, 2, 3);
        Batch right = pool.acquire();
        right.add(EventKind.WATERMARK, 3, 0);

        union.left().onBatch(left);
        assertEquals(0, pool.idle());
        union.right().onBatch(right);

        assertEquals(2, pool.idle());
    }

    @Test
    void reusesOutputBatchesWhenTheReceiverReleasesThem() {
        Union union = Union.of(SCHEMA);
        Recorder out = wire(union);

        for (int i = 0; i < 200; i++) {
            union.left().onBatch(events(8, 0, 2L * i));
            union.right().onBatch(events(8, 0, 2L * i + 1));
        }

        assertTrue(out.distinctBatches.size() <= 2, "distinct output batches: " + out.distinctBatches.size());
    }

    @Test
    void spreadsALargeBacklogOverSeveralOutputBatches() {
        Union union = Union.of(SCHEMA);
        Recorder out = wire(union);
        for (int i = 0; i < 4; i++) {
            union.left().onBatch(events(2, 100 + 2 * i, 2L * i + 1, 2L * i + 2));
        }

        union.right().onBatch(watermark(100));

        assertEquals(8, out.data().size());
        assertTrue(out.batchSizes.size() >= 4);
        assertTrue(out.batchSizes.stream().allMatch(n -> n <= 2));
    }

    @Test
    void nullsKeepTheirRowsWhenInputsAreMerged() {
        Schema nullable = Schema.builder().addInt("v", true).addObject("s", String.class, true).build();
        Union union = Union.of(nullable);
        List<String> rows = new ArrayList<>();
        union.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) == EventKind.WATERMARK) {
                    continue;
                }
                rows.add(batch.syncTimes()[r] + ":" + (batch.column(0).isNull(r) ? "NULL" : batch.intColumn(0).values()[r])
                        + ":" + (batch.column(1).isNull(r) ? "NULL" : batch.objectColumn(1).values()[r]));
            }
            batch.release();
        });
        Batch left = Batch.create(nullable, 4);
        int a = left.add(EventKind.INTERVAL, 1, 2);
        left.intColumn(0).values()[a] = 7;
        left.objectColumn(1).values()[a] = "l1";
        int b = left.add(EventKind.INTERVAL, 3, 4);
        left.column(0).nulls().set(b);
        left.objectColumn(1).values()[b] = "l3";
        left.add(EventKind.WATERMARK, 10, 0);
        Batch right = Batch.create(nullable, 4);
        int c = right.add(EventKind.INTERVAL, 2, 3);
        right.intColumn(0).values()[c] = 8;
        right.column(1).nulls().set(c);
        int d = right.add(EventKind.INTERVAL, 4, 5);
        right.column(0).nulls().set(d);
        right.column(1).nulls().set(d);
        right.add(EventKind.WATERMARK, 10, 0);
        union.left().onBatch(left);
        union.right().onBatch(right);
        assertEquals(List.of("1:7:l1", "2:8:NULL", "3:NULL:l3", "4:NULL:NULL"), rows);
    }
}
