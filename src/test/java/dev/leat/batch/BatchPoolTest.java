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
package dev.leat.batch;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class BatchPoolTest {

    private static final Schema SCHEMA = Schema.builder().addInt("n").addObject("s", String.class).build();

    @Test
    void handsOutBatchesWithThePoolsSchemaAndCapacity() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 4);
        Batch b = pool.acquire();
        assertSame(SCHEMA, b.schema());
        assertEquals(8, b.capacity());
        assertEquals(0, b.count());
    }

    @Test
    void reusesAReleasedBatch() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 4);
        Batch first = pool.acquire();
        first.release();
        assertEquals(1, pool.idle());

        Batch second = pool.acquire();

        assertSame(first, second);
        assertEquals(1, pool.allocated());
        assertEquals(0, pool.idle());
    }

    @Test
    void releasedBatchComesBackEmpty() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 4);
        Batch b = pool.acquire();
        int row = b.add(EventKind.INTERVAL, 1, 2);
        b.objectColumn(1).values()[row] = "kept alive?";
        b.filtered().set(row);
        b.release();

        Batch again = pool.acquire();

        assertEquals(0, again.count());
        assertEquals(0, again.filtered().cardinality());
        assertNull(again.objectColumn(1).values()[0]);
    }

    @Test
    void releasingTwiceFailsButReleaseAfterReacquireIsFine() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 4);
        Batch b = pool.acquire();
        b.release();
        assertThrows(IllegalStateException.class, b::release);

        Batch again = pool.acquire();
        assertDoesNotThrow(again::release);
    }

    @Test
    void releasingAnUnpooledBatchDoesNothing() {
        Batch b = Batch.create(SCHEMA, 4);
        assertDoesNotThrow(b::release);
        assertDoesNotThrow(b::release);
    }

    @Test
    void keepsAtMostMaxIdleBatches() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 2);
        List<Batch> batches = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            batches.add(pool.acquire());
        }
        batches.forEach(Batch::release);

        assertEquals(2, pool.idle());
        assertEquals(4, pool.allocated());
    }

    @Test
    void rejectsBadArguments() {
        assertThrows(IllegalArgumentException.class, () -> new BatchPool(SCHEMA, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new BatchPool(SCHEMA, 8, -1));
    }

    @Test
    void survivesConcurrentAcquireAndRelease() throws Exception {
        BatchPool pool = new BatchPool(SCHEMA, 8, 4);
        List<Thread> threads = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            Thread thread = new Thread(() -> {
                try {
                    for (int i = 0; i < 5000; i++) {
                        Batch b = pool.acquire();
                        assertEquals(0, b.count());
                        b.add(EventKind.INTERVAL, i, i + 1);
                        b.release();
                    }
                } catch (Throwable e) {
                    synchronized (failures) {
                        failures.add(e);
                    }
                }
            });
            threads.add(thread);
            thread.start();
        }
        for (Thread thread : threads) {
            thread.join();
        }
        assertTrue(failures.isEmpty(), () -> "failures: " + failures);
        assertTrue(pool.idle() <= 4);
    }
}
