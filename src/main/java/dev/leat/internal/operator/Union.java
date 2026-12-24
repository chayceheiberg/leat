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
import dev.leat.batch.BitVector;
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.operator.Emitter;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import java.util.ArrayDeque;

/**
 * Merges two streams of the same schema into one stream ordered by sync time.
 *
 * <p>Each input must already be ordered by sync time. A row cannot be sent on until the other input
 * has shown it will not produce anything earlier, so each input has a <b>frontier</b>: the highest
 * sync time it has delivered, counting events, filtered-out rows, and watermarks. Rows wait in
 * their input's buffer until the other frontier lets them out:
 *
 * <ul>
 *   <li>a left row at time {@code t} goes out once {@code t <= rightFrontier};
 *   <li>a right row at time {@code t} goes out once {@code t < leftFrontier}.
 * </ul>
 *
 * <p>The asymmetry settles ties. When both inputs have a row at the same time, the left one comes
 * first, whichever arrived first. A right row must wait until the left frontier has moved
 * <em>past</em> its time, because the left input may still deliver another row at that exact time.
 * Because of this, the order of rows in the output depends only on the contents of the two inputs,
 * never on how their batches were interleaved in time. This is what makes live and replayed input
 * give the same results.
 *
 * <p>The output carries a watermark at the minimum of the two frontiers whenever that minimum
 * advances. Filtered-out rows are dropped. Watermark rows from the inputs are consumed, not
 * forwarded. An input that never delivers events or watermarks holds the output back, so a quiet
 * input should be given watermarks.
 *
 * <p>An event earlier than its input's frontier breaks the ordering rule and fails with
 * {@link IllegalStateException}.
 *
 * <p>Connect the two inputs with {@link #left()} and {@link #right()}. Calls from the two inputs
 * are serialized by a lock, so they may come from different threads.
 */
public final class Union extends Emitter {

    private static final int MAX_IDLE_BATCHES = 16;
    private static final byte WATERMARK = (byte) EventKind.WATERMARK.ordinal();

    private final Schema schema;
    private final ColumnType[] types;
    private final Side left = new Side("left");
    private final Side right = new Side("right");
    private final Receiver leftReceiver = batch -> accept(left, batch);
    private final Receiver rightReceiver = batch -> accept(right, batch);
    private final Object lock = new Object();
    private BatchPool pool;
    private long lastWatermark = Long.MIN_VALUE;

    private Union(Schema schema) {
        if (schema == null) {
            throw new IllegalArgumentException("schema is required");
        }
        this.schema = schema;
        this.types = new ColumnType[schema.size()];
        for (int i = 0; i < types.length; i++) {
            types[i] = schema.type(i);
        }
    }

    /** Creates a union of two streams that both have {@code schema}. */
    public static Union of(Schema schema) {
        return new Union(schema);
    }

    /** Returns the schema of both inputs and of the output. */
    public Schema schema() {
        return schema;
    }

    /** Returns the receiver for the left input. */
    public Receiver left() {
        return leftReceiver;
    }

    /** Returns the receiver for the right input. */
    public Receiver right() {
        return rightReceiver;
    }

    private void accept(Side side, Batch batch) {
        synchronized (lock) {
            if (!batch.schema().equals(schema)) {
                throw new SchemaException(
                        "batch schema " + batch.schema() + " differs from the union's " + schema);
            }
            if (pool == null) {
                pool = new BatchPool(schema, batch.capacity(), MAX_IDLE_BATCHES);
            }
            side.enqueue(batch);
            drain();
        }
    }

    /** Sends every row that is now safe to send, then a watermark if the minimum frontier advanced. */
    private void drain() {
        Batch out = null;
        while (true) {
            boolean hasLeft = left.advance();
            boolean hasRight = right.advance();
            boolean takeLeft = hasLeft
                    && left.headTime() <= right.frontier
                    && (!hasRight || left.headTime() <= right.headTime());
            boolean takeRight = !takeLeft
                    && hasRight
                    && right.headTime() < left.frontier
                    && (!hasLeft || right.headTime() < left.headTime());
            if (!takeLeft && !takeRight) {
                break;
            }
            Side side = takeLeft ? left : right;
            out = writable(out);
            copyRow(side.current, side.cursor, out);
            side.cursor++;
        }
        long watermark = Math.min(left.frontier, right.frontier);
        if (watermark != Long.MIN_VALUE && watermark > lastWatermark) {
            out = writable(out);
            out.add(EventKind.WATERMARK, watermark, 0);
            lastWatermark = watermark;
        }
        if (out != null) {
            if (out.count() > 0) {
                emit(out);
            } else {
                out.release();
            }
        }
    }

    /** Returns an output batch with room for one more row, sending a full one on first. */
    private Batch writable(Batch out) {
        if (out == null) {
            return pool.acquire();
        }
        if (out.isFull()) {
            emit(out);
            return pool.acquire();
        }
        return out;
    }

    /** Appends row {@code row} of {@code in}, with its payload, to {@code out}. */
    private void copyRow(Batch in, int row, Batch out) {
        int dst = out.add(in.kind(row), in.syncTimes()[row], in.otherTimes()[row]);
        for (int c = 0; c < types.length; c++) {
            switch (types[c]) {
                case LONG -> out.longColumn(c).values()[dst] = in.longColumn(c).values()[row];
                case INT -> out.intColumn(c).values()[dst] = in.intColumn(c).values()[row];
                case DOUBLE -> out.doubleColumn(c).values()[dst] = in.doubleColumn(c).values()[row];
                case BOOLEAN -> out.booleanColumn(c).values()[dst] = in.booleanColumn(c).values()[row];
                case OBJECT -> out.objectColumn(c).values()[dst] = in.objectColumn(c).values()[row];
            }
            if (schema.isNullable(c)) {
                out.column(c).nulls().set(dst, in.column(c).isNull(row));
            }
        }
    }

    /** One input: its waiting batches, a read position, and its frontier. */
    private static final class Side {
        private final String name;
        private final ArrayDeque<Batch> queue = new ArrayDeque<>();
        private Batch current;
        private int cursor;
        private long frontier = Long.MIN_VALUE;

        Side(String name) {
            this.name = name;
        }

        /** Checks the batch is in order, advances the frontier over all its rows, and queues it. */
        void enqueue(Batch batch) {
            long[] times = batch.syncTimes();
            byte[] kinds = batch.kinds();
            for (int i = 0; i < batch.count(); i++) {
                long t = times[i];
                if (kinds[i] != WATERMARK && t < frontier) {
                    throw new IllegalStateException(
                            name + " input is out of order: event at " + t + " after time " + frontier);
                }
                if (t > frontier) {
                    frontier = t;
                }
            }
            queue.add(batch);
        }

        /**
         * Moves to the next row that is in use, not filtered out, and not a watermark, releasing
         * batches that are used up. Returns false if there is none yet.
         */
        boolean advance() {
            while (true) {
                if (current == null) {
                    current = queue.poll();
                    cursor = 0;
                    if (current == null) {
                        return false;
                    }
                }
                BitVector filtered = current.filtered();
                byte[] kinds = current.kinds();
                int count = current.count();
                while (cursor < count) {
                    int row = filtered.nextClear(cursor);
                    if (row < 0 || row >= count) {
                        cursor = count;
                        break;
                    }
                    if (kinds[row] == WATERMARK) {
                        cursor = row + 1;
                        continue;
                    }
                    cursor = row;
                    return true;
                }
                current.release();
                current = null;
            }
        }

        long headTime() {
            return current.syncTimes()[cursor];
        }
    }
}
