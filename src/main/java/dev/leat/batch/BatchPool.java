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

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hands out reusable batches of one schema and one capacity.
 *
 * <p>Allocating a batch means allocating one array per column, which is expensive to repeat for
 * every batch of a stream. A pool keeps released batches and reuses them. A released batch is
 * emptied first: no rows, no filtered bits, no object references, so nothing is kept alive by
 * accident. Primitive column values are <em>not</em> cleared. A reused batch holds stale values in
 * its columns until rows are written, and nothing reads a row that has not been written.
 *
 * <p>The pool keeps at most {@code maxIdle} released batches. Extra ones are left to the garbage
 * collector, so a burst does not pin its peak memory forever.
 *
 * <p>The pool is safe to use from several threads, because a batch can be acquired by one operator
 * and released by another.
 */
public final class BatchPool {

    private final Schema schema;
    private final int capacity;
    private final int maxIdle;
    private final ConcurrentLinkedQueue<Batch> idle = new ConcurrentLinkedQueue<>();
    private final AtomicInteger idleCount = new AtomicInteger();
    private final AtomicLong allocated = new AtomicLong();

    /**
     * Creates a pool.
     *
     * @param schema the schema of every batch handed out
     * @param capacity the row capacity of every batch handed out
     * @param maxIdle the most released batches to keep for reuse
     */
    public BatchPool(Schema schema, int capacity, int maxIdle) {
        if (schema == null) {
            throw new IllegalArgumentException("schema is required");
        }
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        if (maxIdle < 0) {
            throw new IllegalArgumentException("maxIdle must not be negative: " + maxIdle);
        }
        this.schema = schema;
        this.capacity = capacity;
        this.maxIdle = maxIdle;
    }

    /** Returns the row capacity of the batches this pool hands out. */
    public int capacity() {
        return capacity;
    }

    /** Returns an empty batch: a recycled one if available, otherwise a new one. */
    public Batch acquire() {
        Batch batch = idle.poll();
        if (batch != null) {
            idleCount.decrementAndGet();
            batch.markAcquired();
            return batch;
        }
        allocated.incrementAndGet();
        return Batch.createPooled(schema, capacity, this);
    }

    /** Returns how many released batches are waiting for reuse. */
    public int idle() {
        return idleCount.get();
    }

    /** Returns how many batches this pool has created in total, as opposed to reused. */
    public long allocated() {
        return allocated.get();
    }

    /** Empties a released batch and keeps it for reuse. Called by {@link Batch#release()}. */
    void recycle(Batch batch) {
        batch.clear();
        if (idleCount.get() < maxIdle) {
            idleCount.incrementAndGet();
            idle.add(batch);
        }
    }
}
