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
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SelectTest {

    private static final Schema TRADES = Schema.builder()
            .addObject("symbol", String.class)
            .addDouble("price")
            .addInt("qty")
            .build();

    private static final class Collector implements Receiver {
        final List<Batch> batches = new ArrayList<>();

        @Override
        public void onBatch(Batch batch) {
            batches.add(batch);
        }
    }

    private static Batch trades() {
        Batch b = Batch.create(TRADES, 8);
        add(b, 1, "A", 2.0, 50);
        add(b, 2, "B", 3.0, 100);
        add(b, 3, "A", 2.5, 200);
        return b;
    }

    private static void add(Batch b, long time, String symbol, double price, int qty) {
        int row = b.add(EventKind.INTERVAL, time, time + 1);
        b.objectColumn(0).values()[row] = symbol;
        b.doubleColumn(1).values()[row] = price;
        b.intColumn(2).values()[row] = qty;
    }

    private static Batch run(Select select, Batch in) {
        Collector out = new Collector();
        select.connect(out);
        select.onBatch(in);
        return out.batches.get(0);
    }

    @Test
    void outputSchemaFollowsTheOrderColumnsWereAdded() {
        Select select = Select.from(TRADES)
                .column("qty", "quantity")
                .column("symbol")
                .doubleExpr("value", (in, row) -> 0)
                .build();

        Schema out = select.outputSchema();
        assertEquals(3, out.size());
        assertEquals("quantity", out.name(0));
        assertEquals(ColumnType.INT, out.type(0));
        assertEquals("symbol", out.name(1));
        assertEquals(String.class, out.javaType(1));
        assertEquals("value", out.name(2));
        assertEquals(ColumnType.DOUBLE, out.type(2));
    }

    @Test
    void copiesPassThroughColumns() {
        Select select = Select.from(TRADES).column("symbol").column("qty").build();

        Batch out = run(select, trades());

        assertEquals("B", out.objectColumn(0).values()[1]);
        assertEquals(200, out.intColumn(1).values()[2]);
        assertEquals(3, out.count());
    }

    @Test
    void computesExpressionColumns() {
        Select select = Select.from(TRADES)
                .doubleExpr("value", (in, row) -> in.doubleColumn(1).values()[row] * in.intColumn(2).values()[row])
                .booleanExpr("big", (in, row) -> in.intColumn(2).values()[row] >= 100)
                .longExpr("id", (in, row) -> 1000L + row)
                .intExpr("neg", (in, row) -> -in.intColumn(2).values()[row])
                .objectExpr("tag", String.class, (in, row) -> "t" + row)
                .build();

        Batch out = run(select, trades());

        assertEquals(100.0, out.doubleColumn(0).values()[0]);
        assertEquals(300.0, out.doubleColumn(0).values()[1]);
        assertFalse(out.booleanColumn(1).values()[0]);
        assertTrue(out.booleanColumn(1).values()[2]);
        assertEquals(1002L, out.longColumn(2).values()[2]);
        assertEquals(-100, out.intColumn(3).values()[1]);
        assertEquals("t1", out.objectColumn(4).values()[1]);
    }

    @Test
    void keepsTimesKindsAndFilteredBitsUnchanged() {
        Select select = Select.from(TRADES).column("qty").build();
        Batch in = trades();
        in.filtered().set(1);

        Batch out = run(select, in);

        assertNotSame(in, out);
        assertEquals(1, out.syncTimes()[0]);
        assertEquals(3, out.syncTimes()[2]);
        assertEquals(4, out.otherTimes()[2]);
        assertEquals(EventKind.INTERVAL, out.kind(0));
        assertTrue(out.isLive(0));
        assertFalse(out.isLive(1));
        assertTrue(out.isLive(2));
    }

    @Test
    void doesNotComputeFilteredOrWatermarkRows() {
        AtomicInteger calls = new AtomicInteger();
        Select select = Select.from(TRADES)
                .intExpr("x", (in, row) -> {
                    calls.incrementAndGet();
                    return row;
                })
                .build();
        Batch in = trades();
        in.filtered().set(0);
        in.add(EventKind.WATERMARK, 10, 0);

        Batch out = run(select, in);

        assertEquals(2, calls.get()); // rows 1 and 2 only
        assertEquals(EventKind.WATERMARK, out.kind(3));
        assertTrue(out.isLive(3));
    }

    @Test
    void dropsBatchWhenEveryRowIsFilteredOut() {
        Select select = Select.from(TRADES).column("qty").build();
        Collector out = new Collector();
        select.connect(out);
        Batch in = trades();
        for (int i = 0; i < in.count(); i++) {
            in.filtered().set(i);
        }

        select.onBatch(in);

        assertTrue(out.batches.isEmpty());
    }

    @Test
    void rejectsUnknownColumnsAndDuplicateOutputNames() {
        assertThrows(SchemaException.class, () -> Select.from(TRADES).column("nope"));
        assertThrows(IllegalArgumentException.class, () -> Select.from(TRADES).column("qty").column("price", "qty"));
    }

    @Test
    void releasesItsInputBatch() {
        BatchPool pool = new BatchPool(TRADES, 8, 4);
        Batch in = pool.acquire();
        add(in, 1, "A", 2.0, 50);
        Select select = Select.from(TRADES).column("qty").build();
        select.connect(new Collector());

        select.onBatch(in);

        assertEquals(1, pool.idle());
    }

    @Test
    void reusesOutputBatchesWhenTheReceiverReleasesThem() {
        Select select = Select.from(TRADES).column("qty").build();
        Set<Batch> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        select.connect(batch -> {
            seen.add(batch);
            batch.release();
        });

        for (int i = 0; i < 100; i++) {
            select.onBatch(trades());
        }

        assertEquals(1, seen.size());
    }

    @Test
    void reusedOutputBatchesDoNotLeakEarlierRows() {
        Select select = Select.from(TRADES).column("symbol").build();
        List<Integer> counts = new ArrayList<>();
        select.connect(batch -> {
            counts.add(batch.count());
            batch.release();
        });
        select.onBatch(trades()); // three rows
        Batch one = Batch.create(TRADES, 8);
        add(one, 9, "Z", 1.0, 1);

        select.onBatch(one); // one row, into a recycled batch

        assertEquals(List.of(3, 1), counts);
    }

    @Test
    void worksAfterWhereInAPipeline() {
        Select select = Select.from(TRADES)
                .column("symbol")
                .doubleExpr("value", (in, row) -> in.doubleColumn(1).values()[row] * in.intColumn(2).values()[row])
                .build();
        Where where = new Where((in, row) -> in.intColumn(2).values()[row] >= 100);
        Collector out = new Collector();
        where.connect(select).connect(out);

        where.onBatch(trades());

        Batch result = out.batches.get(0);
        assertFalse(result.isLive(0));
        assertEquals(300.0, result.doubleColumn(1).values()[1]);
        assertEquals(500.0, result.doubleColumn(1).values()[2]);
    }
}
