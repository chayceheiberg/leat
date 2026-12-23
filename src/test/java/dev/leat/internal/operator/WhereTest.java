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
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WhereTest {

    private static final Schema SCHEMA = Schema.builder().addInt("qty").build();

    /** Collects every batch it receives. */
    private static final class Collector implements Receiver {
        final List<Batch> batches = new ArrayList<>();

        @Override
        public void onBatch(Batch batch) {
            batches.add(batch);
        }
    }

    private static Batch batchOf(int... quantities) {
        Batch b = Batch.create(SCHEMA, 16);
        for (int i = 0; i < quantities.length; i++) {
            int row = b.add(EventKind.INTERVAL, i, i + 1);
            b.intColumn(0).values()[row] = quantities[i];
        }
        return b;
    }

    private static RowPredicate qtyAtLeast(int min) {
        return (batch, row) -> batch.intColumn(0).values()[row] >= min;
    }

    @Test
    void marksFailingRowsAsFiltered() {
        Collector out = new Collector();
        Where where = new Where(qtyAtLeast(100));
        where.connect(out);

        where.onBatch(batchOf(50, 100, 200, 99));

        Batch result = out.batches.get(0);
        assertFalse(result.isLive(0));
        assertTrue(result.isLive(1));
        assertTrue(result.isLive(2));
        assertFalse(result.isLive(3));
    }

    @Test
    void forwardsTheSameBatchInstance() {
        Collector out = new Collector();
        Where where = new Where(qtyAtLeast(0));
        where.connect(out);
        Batch in = batchOf(1, 2);

        where.onBatch(in);

        assertSame(in, out.batches.get(0));
    }

    @Test
    void neverFiltersWatermarkRows() {
        Collector out = new Collector();
        Where where = new Where((batch, row) -> false);
        where.connect(out);
        Batch in = batchOf(1);
        in.add(EventKind.WATERMARK, 50, 0);

        where.onBatch(in);

        Batch result = out.batches.get(0);
        assertFalse(result.isLive(0));
        assertTrue(result.isLive(1));
    }

    @Test
    void doesNotTestRowsAlreadyFilteredUpstream() {
        AtomicInteger calls = new AtomicInteger();
        Where where = new Where((batch, row) -> {
            calls.incrementAndGet();
            return true;
        });
        where.connect(new Collector());
        Batch in = batchOf(1, 2, 3);
        in.filtered().set(1);

        where.onBatch(in);

        assertEquals(2, calls.get());
    }

    @Test
    void dropsBatchWhenEveryRowIsFilteredOut() {
        Collector out = new Collector();
        Where where = new Where(qtyAtLeast(1000));
        where.connect(out);

        where.onBatch(batchOf(1, 2, 3));

        assertTrue(out.batches.isEmpty());
    }

    @Test
    void ignoresRowsBeyondCount() {
        AtomicInteger calls = new AtomicInteger();
        Where where = new Where((batch, row) -> {
            calls.incrementAndGet();
            return true;
        });
        where.connect(new Collector());

        where.onBatch(batchOf(1, 2)); // capacity 16, only two rows used

        assertEquals(2, calls.get());
    }

    @Test
    void connectReturnsTheReceiverSoCallsCanBeChained() {
        Where first = new Where(qtyAtLeast(0));
        Where second = new Where(qtyAtLeast(0));
        Collector out = new Collector();

        first.connect(second).connect(out);
        first.onBatch(batchOf(5));

        assertEquals(1, out.batches.size());
    }

    @Test
    void releasesABatchItDrops() {
        BatchPool pool = new BatchPool(SCHEMA, 16, 4);
        Batch in = pool.acquire();
        in.add(EventKind.INTERVAL, 1, 2);
        in.intColumn(0).values()[0] = 1;
        Where where = new Where(qtyAtLeast(1000));
        where.connect(new Collector());

        where.onBatch(in);

        assertEquals(1, pool.idle());
    }

    @Test
    void doesNotReleaseABatchItForwards() {
        BatchPool pool = new BatchPool(SCHEMA, 16, 4);
        Batch in = pool.acquire();
        in.add(EventKind.INTERVAL, 1, 2);
        in.intColumn(0).values()[0] = 5000;
        Where where = new Where(qtyAtLeast(1000));
        where.connect(new Collector());

        where.onBatch(in);

        assertEquals(0, pool.idle());
    }

    @Test
    void emittingWithoutADownstreamFails() {
        Where where = new Where(qtyAtLeast(0));
        assertThrows(IllegalStateException.class, () -> where.onBatch(batchOf(5)));
    }
}
