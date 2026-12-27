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

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.internal.checkpoint.Rows;
import dev.leat.time.EventKind;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

/**
 * Holds rows until they can be released in time order.
 *
 * <p>Payloads live in a slot store, one batch whose rows are used as slots, so rows are copied once
 * on the way in and once on the way out. A binary min-heap of slot numbers, ordered by event time
 * and then arrival order, says which row comes next. Equal times therefore keep their arrival order.
 * The store doubles when it fills. A slot's object references are dropped when its row leaves.
 */
final class ReorderBuffer {

    private final Schema schema;
    private Batch store;
    private long[] time;
    private long[] seq;
    private int[] heap;
    private int[] free;
    private int freeCount;
    private int size;
    private long nextSeq;

    ReorderBuffer(Schema schema, int initialCapacity) {
        this.schema = schema;
        allocate(initialCapacity);
        for (int i = 0; i < initialCapacity; i++) {
            free[freeCount++] = initialCapacity - 1 - i;
        }
    }

    private void allocate(int capacity) {
        store = Batch.create(schema, capacity);
        time = new long[capacity];
        seq = new long[capacity];
        heap = new int[capacity];
        free = new int[capacity];
        freeCount = 0;
    }

    /** Returns the slot store, for tests. */
    Batch store() {
        return store;
    }

    boolean isEmpty() {
        return size == 0;
    }

    /** Returns the event time of the next row to release. The buffer must not be empty. */
    long peekTime() {
        return time[heap[0]];
    }

    /** Buffers row {@code row} of {@code source}, which has event time {@code eventTime}. */
    void add(long eventTime, Batch source, int row) {
        if (freeCount == 0) {
            grow();
        }
        int slot = free[--freeCount];
        source.copyPayloadRow(row, store, slot);
        time[slot] = eventTime;
        seq[slot] = nextSeq++;
        heap[size] = slot;
        siftUp(size++);
    }

    /** Removes the next row, copying its payload into row {@code outRow} of {@code out}. */
    void popInto(Batch out, int outRow) {
        int slot = heap[0];
        store.copyPayloadRow(slot, out, outRow);
        store.clearObjectsInRow(slot);
        free[freeCount++] = slot;
        heap[0] = heap[--size];
        if (size > 0) {
            siftDown(0);
        }
    }

    /** Writes the buffered rows in the order they would be released. */
    void saveRows(DataOutput out) throws IOException {
        Integer[] order = new Integer[size];
        for (int i = 0; i < size; i++) {
            order[i] = heap[i];
        }
        Arrays.sort(order, (a, b) -> before(a, b) ? -1 : before(b, a) ? 1 : 0);
        out.writeInt(size);
        for (int slot : order) {
            out.writeLong(time[slot]);
            Rows.write(out, store, slot);
        }
    }

    /**
     * Fills an empty buffer with rows written by {@link #saveRows}. Rows are added in release order,
     * so rows with the same time keep their order.
     */
    void restoreRows(DataInput in) throws IOException {
        if (size != 0) {
            throw new IllegalStateException("the reorder buffer is not empty");
        }
        int count = in.readInt();
        if (count < 0) {
            throw new IOException("negative row count " + count);
        }
        Batch scratch = Batch.create(schema, 1);
        for (int i = 0; i < count; i++) {
            long t = in.readLong();
            int row = scratch.add(EventKind.INTERVAL, t, t + 1);
            Rows.read(in, scratch, row);
            add(t, scratch, row);
            scratch.clear();
        }
    }

    private void grow() {
        Batch oldStore = store;
        long[] oldTime = time;
        long[] oldSeq = seq;
        int[] oldHeap = heap;
        int oldCapacity = oldTime.length;
        int newCapacity = oldCapacity * 2;
        allocate(newCapacity);
        // Slots keep their numbers, so the heap array carries over unchanged.
        for (int i = 0; i < oldCapacity; i++) {
            oldStore.copyPayloadRow(i, store, i);
        }
        System.arraycopy(oldTime, 0, time, 0, oldCapacity);
        System.arraycopy(oldSeq, 0, seq, 0, oldCapacity);
        System.arraycopy(oldHeap, 0, heap, 0, size);
        for (int i = 0; i < oldCapacity; i++) {
            free[freeCount++] = newCapacity - 1 - i;
        }
        Arrays.fill(heap, size, heap.length, 0);
    }

    private boolean before(int slotA, int slotB) {
        return time[slotA] != time[slotB] ? time[slotA] < time[slotB] : seq[slotA] < seq[slotB];
    }

    private void siftUp(int i) {
        int slot = heap[i];
        while (i > 0) {
            int parent = (i - 1) >>> 1;
            if (!before(slot, heap[parent])) {
                break;
            }
            heap[i] = heap[parent];
            i = parent;
        }
        heap[i] = slot;
    }

    private void siftDown(int i) {
        int slot = heap[i];
        // Nodes from firstLeaf on have no children, so only the nodes before it need sifting.
        int firstLeaf = size >>> 1;
        while (i < firstLeaf) {
            int child = 2 * i + 1;
            if (child + 1 < size && before(heap[child + 1], heap[child])) {
                child++;
            }
            if (!before(heap[child], slot)) {
                break;
            }
            heap[i] = heap[child];
            i = child;
        }
        heap[i] = slot;
    }
}
