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
import dev.leat.internal.checkpoint.Rows;
import dev.leat.internal.checkpoint.Stateful;
import dev.leat.operator.Emitter;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Temporal inner join: {@code left JOIN right ON keys WITHIN d}.
 *
 * <p>A left row and a right row match when all their key columns are equal and the absolute
 * difference of their sync times is at most {@code d} (inclusive). Each match produces one output
 * row at time {@code m = max(tl, tr)}, an {@code INTERVAL} of one tick, {@code [m, m + 1)}. The
 * output columns are all the left payload columns followed by all the right payload columns, each
 * name optionally prefixed (see {@link Builder#leftPrefix} and {@link Builder#rightPrefix}); the
 * resulting names must be unique.
 *
 * <p><b>Inputs.</b> Like {@link Union}, each input must be ordered by sync time and carry
 * {@code INTERVAL} rows (only the sync time is used) and watermarks. Each input has a
 * <b>frontier</b>, the highest sync time it has delivered counting events, filtered rows and
 * watermarks; no later row of that input is earlier than it. An event behind its input's frontier,
 * or a row that is not {@code INTERVAL} or a watermark, fails with {@link IllegalStateException};
 * a batch of the wrong schema fails with {@link SchemaException}. Filtered rows are skipped but
 * still advance the frontier. Input watermarks are consumed. A lock serializes the two inputs, so
 * they may be driven from different threads. An input that is silent holds the output back, so a
 * quiet input should be given watermarks.
 *
 * <p><b>Design: join in merged order.</b> Rows are first released from the two inputs in one merged
 * sync-time order, using exactly {@link Union}'s rule (a left row at {@code t} is released once
 * {@code t <= rightFrontier}; a right row once {@code t < leftFrontier}; the head of the lower time
 * first; on equal times left before right). When a row is released it is joined against the
 * already-released rows of the other side that have the same key, and is then remembered itself.
 * Every pair is therefore produced exactly once: when the later of its two members, in merged
 * order, is released.
 *
 * <p>Correctness of the output order follows: the released row is the later member, so its time is
 * {@code max(tl, tr)}, which is the pair's output time, and merged order is non-decreasing in
 * time. Output is thus in non-decreasing event time with no sorting or buffering of results. All
 * matches of one released row are emitted together, in the order their other members were
 * released (oldest first). Ties are deterministic: equal times release left before right, and the
 * order depends only on the contents of the inputs, never on how batches interleaved.
 *
 * <p>The earlier member of a pair is stored when released, so the later one finds it, and the
 * later one is also stored (it may be the earlier member of another pair). A pair whose members
 * are at the same time is found when the right row is released, since the left is released first.
 *
 * <p><b>Output watermark.</b> Whenever {@code min(leftFrontier, rightFrontier)} advances, a
 * watermark at that time is sent after the rows. This is Union's argument: every unreleased row,
 * pending or future, is at or after that minimum, and every output row has the time of a row at
 * release, so no later output row is earlier. Rows at exactly the watermark time may still follow
 * (a watermark means "nothing earlier").
 *
 * <p><b>State eviction.</b> Stored rows are kept per side, per key. Let {@code LB(side)} be the
 * lower bound on the time of any row of that side not yet released: the head of its pending queue
 * if it has one, otherwise its frontier (rows there are queued in time order, and future rows are
 * at or after the frontier). A stored left row at {@code tl} can only match unreleased right rows
 * {@code tr} with {@code tr - tl <= d}; since {@code tr >= LB(right)}, if
 * {@code tl + d < LB(right)} then no unreleased right row can match it, and every released right
 * row that could has already been joined with it when one of the two was released. The row is
 * evicted. Symmetrically a right row is evicted when {@code tr + d < LB(left)}. Boundary matches
 * ({@code tr - tl == d}) are not evicted. A side whose frontier is {@link Validity#FOREVER} and has
 * nothing pending has {@code LB = FOREVER}, so the other side's state empties at once. Rows are
 * evicted oldest first, which is also each key's oldest, in amortized constant time, and run before
 * every release, so stored rows are always within {@code d} of the row being released. Because
 * {@code LB} advances with watermarks, state holds only rows within {@code d} of the slower
 * input's progress (plus rows queued waiting for the other side); it does not grow without bound
 * as long as both inputs advance.
 *
 * <p><b>End of stream.</b> A {@link Validity#FOREVER} watermark on an input marks it finished. The
 * other input's rows are then released immediately (the finished side can never hold them back),
 * and when both are finished everything is flushed and a final {@code FOREVER} watermark is sent.
 *
 * <p><b>Keys.</b> Key columns are compared pairwise by type and Java type, which must be equal
 * ({@link SchemaException} at build time otherwise). Values are compared with {@code equals},
 * so {@code NaN} equals {@code NaN} and {@code -0.0} equals {@code 0.0}. A null key never matches,
 * not even another null: a row with a null in any key column is dropped from the join, as in SQL.
 *
 * <pre>{@code
 * TemporalJoin join = TemporalJoin.builder(trades, quotes)
 *         .on("symbol", "symbol")
 *         .within(2)
 *         .leftPrefix("t_")
 *         .rightPrefix("q_")
 *         .build();
 * source1.connect(join.left());
 * source2.connect(join.right());
 * }</pre>
 */
public final class TemporalJoin extends Emitter implements Stateful {

    private static final int MAX_IDLE_BATCHES = 16;
    private static final int CHUNK_BITS = 8;
    private static final int CHUNK_SIZE = 1 << CHUNK_BITS;
    private static final byte WATERMARK = (byte) EventKind.WATERMARK.ordinal();
    private static final byte INTERVAL = (byte) EventKind.INTERVAL.ordinal();

    private final Schema outSchema;
    private final long within;
    private final int leftWidth;
    private final Input left;
    private final Input right;
    private final Receiver leftReceiver;
    private final Receiver rightReceiver;
    private final Object lock = new Object();
    private BatchPool pool;
    private Batch out;
    private long lastWatermark = Long.MIN_VALUE;

    private TemporalJoin(Builder b) {
        this.outSchema = b.outSchema;
        this.within = b.within;
        this.leftWidth = b.leftSchema.size();
        this.left = new Input("left", b.leftSchema, b.leftKeys);
        this.right = new Input("right", b.rightSchema, b.rightKeys);
        this.leftReceiver = batch -> accept(left, batch);
        this.rightReceiver = batch -> accept(right, batch);
    }

    /** Starts a join of a left stream with schema {@code left} and a right stream with {@code right}. */
    public static Builder builder(Schema left, Schema right) {
        return new Builder(left, right);
    }

    /** Returns the schema of the output. */
    public Schema schema() {
        return outSchema;
    }

    /** Returns the receiver for the left input. */
    public Receiver left() {
        return leftReceiver;
    }

    /** Returns the receiver for the right input. */
    public Receiver right() {
        return rightReceiver;
    }

    /** Returns the number of rows currently remembered on both sides, for tests. */
    int stateSize() {
        synchronized (lock) {
            return left.store.size + right.store.size;
        }
    }

    @Override
    public String kind() {
        return "temporal-join";
    }

    /**
     * Saves the last watermark sent and, for each input, its frontier, the rows remembered from it
     * (oldest first) and the rows still waiting to be released. Rows already filtered out, and
     * watermark rows, are not saved: a watermark only moved the frontier, which is saved itself.
     */
    @Override
    public void saveState(DataOutput out) throws IOException {
        synchronized (lock) {
            out.writeLong(lastWatermark);
            left.save(out);
            right.save(out);
        }
    }

    @Override
    public void restoreState(DataInput in) throws IOException {
        synchronized (lock) {
            if (!left.isFresh() || !right.isFresh()) {
                throw new IllegalStateException("the join already holds rows");
            }
            lastWatermark = in.readLong();
            left.restore(in);
            right.restore(in);
        }
    }

    /** Returns the number of rows waiting to be released on both sides, for tests. */
    int waitingSize() {
        synchronized (lock) {
            return left.waiting() + right.waiting();
        }
    }

    private void accept(Input side, Batch batch) {
        synchronized (lock) {
            if (!batch.schema().equals(side.schema)) {
                throw new SchemaException("batch schema " + batch.schema() + " differs from the "
                        + side.name + " input's " + side.schema);
            }
            if (pool == null) {
                pool = new BatchPool(outSchema, batch.capacity(), MAX_IDLE_BATCHES);
            }
            side.enqueue(batch);
            drain();
        }
    }

    /** Releases every row that is now safe to release, then sends a watermark if it advanced. */
    private void drain() {
        while (true) {
            boolean hasLeft = left.advance();
            boolean hasRight = right.advance();
            // The lowest time an unreleased row of each side can have.
            evict(left.store, hasRight ? right.headTime() : right.frontier);
            evict(right.store, hasLeft ? left.headTime() : left.frontier);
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
            release(takeLeft ? left : right, takeLeft ? right : left);
        }
        long watermark = Math.min(left.frontier, right.frontier);
        if (watermark != Long.MIN_VALUE && watermark > lastWatermark) {
            out = writable();
            out.add(EventKind.WATERMARK, watermark, 0);
            lastWatermark = watermark;
        }
        if (out != null) {
            Batch ready = out;
            out = null;
            if (ready.count() > 0) {
                emit(ready);
            } else {
                ready.release();
            }
        }
    }

    /** Evicts rows from {@code store} that cannot match any unreleased row at or after {@code bound}. */
    private void evict(Store store, long bound) {
        while (store.size > 0) {
            int slot = store.order.peek();
            long t = store.times[slot];
            boolean dead = bound == Validity.FOREVER || saturatedAdd(t, within) < bound;
            if (!dead) {
                return;
            }
            store.remove(slot);
        }
    }

    private static long saturatedAdd(long a, long b) {
        long sum = a + b;
        return sum < a ? Long.MAX_VALUE : sum;
    }

    /** Joins the head row of {@code side} with the stored rows of {@code other}, then stores it. */
    private void release(Input side, Input other) {
        Batch in = side.current;
        int row = side.cursor++;
        long t = in.syncTimes()[row];
        Object key = side.keyOf(in, row);
        if (key == null) {
            return; // a null key matches nothing, so the row is neither joined nor remembered
        }
        IntQueue matches = other.store.byKey.get(key);
        if (matches != null) {
            for (int i = 0; i < matches.size(); i++) {
                int slot = matches.get(i);
                long ot = other.store.times[slot];
                if ((ot > t ? ot - t : t - ot) > within) {
                    continue;
                }
                writePair(side == left, in, row, other.store, slot, t);
            }
        }
        side.store.add(key, in, row, t);
    }

    private void writePair(boolean releasedIsLeft, Batch in, int row, Store stored, int slot, long m) {
        out = writable();
        int dst = out.add(EventKind.INTERVAL, m, m == Validity.FOREVER ? m : m + 1);
        Batch sb = stored.chunks.get(slot >>> CHUNK_BITS);
        int sr = slot & (CHUNK_SIZE - 1);
        Batch lb = releasedIsLeft ? in : sb;
        int lr = releasedIsLeft ? row : sr;
        Batch rb = releasedIsLeft ? sb : in;
        int rr = releasedIsLeft ? sr : row;
        for (int c = 0; c < lb.schema().size(); c++) {
            copyValue(lb, lr, c, dst, c);
        }
        for (int c = 0; c < rb.schema().size(); c++) {
            copyValue(rb, rr, c, dst, leftWidth + c);
        }
    }

    private void copyValue(Batch src, int srcRow, int srcCol, int dstRow, int dstCol) {
        switch (src.schema().type(srcCol)) {
            case LONG -> out.longColumn(dstCol).values()[dstRow] = src.longColumn(srcCol).values()[srcRow];
            case INT -> out.intColumn(dstCol).values()[dstRow] = src.intColumn(srcCol).values()[srcRow];
            case DOUBLE -> out.doubleColumn(dstCol).values()[dstRow] = src.doubleColumn(srcCol).values()[srcRow];
            case BOOLEAN -> out.booleanColumn(dstCol).values()[dstRow] = src.booleanColumn(srcCol).values()[srcRow];
            case OBJECT -> out.objectColumn(dstCol).values()[dstRow] = src.objectColumn(srcCol).values()[srcRow];
        }
        if (src.schema().isNullable(srcCol)) {
            out.column(dstCol).nulls().set(dstRow, src.column(srcCol).isNull(srcRow));
        }
    }

    /** Returns the current output batch with room for one more row, sending a full one on first. */
    private Batch writable() {
        if (out == null) {
            return pool.acquire();
        }
        if (out.isFull()) {
            emit(out);
            return pool.acquire();
        }
        return out;
    }

    /** Collects the join's settings and builds a {@link TemporalJoin}. */
    public static final class Builder {
        private final Schema leftSchema;
        private final Schema rightSchema;
        private final List<Integer> leftKeys = new ArrayList<>();
        private final List<Integer> rightKeys = new ArrayList<>();
        private long within;
        private String leftPrefix = "";
        private String rightPrefix = "";
        private Schema outSchema;

        private Builder(Schema left, Schema right) {
            if (left == null || right == null) {
                throw new IllegalArgumentException("both schemas are required");
            }
            this.leftSchema = left;
            this.rightSchema = right;
        }

        /**
         * Adds a key pair: rows match only if {@code leftColumn} of the left row equals
         * {@code rightColumn} of the right row. Call it once per key column; all pairs must hold.
         *
         * @throws SchemaException if a column does not exist or the two columns' types differ
         */
        public Builder on(String leftColumn, String rightColumn) {
            int l = leftSchema.indexOf(leftColumn);
            int r = rightSchema.indexOf(rightColumn);
            if (leftSchema.type(l) != rightSchema.type(r)
                    || !leftSchema.javaType(l).equals(rightSchema.javaType(r))) {
                throw new SchemaException("key column '" + leftColumn + "' ("
                        + leftSchema.javaType(l).getSimpleName() + ") and '" + rightColumn + "' ("
                        + rightSchema.javaType(r).getSimpleName() + ") have different types");
            }
            leftKeys.add(l);
            rightKeys.add(r);
            return this;
        }

        /** Sets the {@code WITHIN} bound in ticks: the largest allowed time difference, inclusive. */
        public Builder within(long ticks) {
            if (ticks <= 0) {
                throw new IllegalArgumentException("within must be positive: " + ticks);
            }
            this.within = ticks;
            return this;
        }

        /** Prepends {@code prefix} to every left column name in the output. Default: none. */
        public Builder leftPrefix(String prefix) {
            this.leftPrefix = prefix == null ? "" : prefix;
            return this;
        }

        /** Prepends {@code prefix} to every right column name in the output. Default: none. */
        public Builder rightPrefix(String prefix) {
            this.rightPrefix = prefix == null ? "" : prefix;
            return this;
        }

        /**
         * Builds the join.
         *
         * @throws IllegalStateException if no key or no {@code within} bound was set
         * @throws SchemaException if the output column names are not unique
         */
        public TemporalJoin build() {
            if (leftKeys.isEmpty()) {
                throw new IllegalStateException("at least one key column pair is required");
            }
            if (within <= 0) {
                throw new IllegalStateException("within is required");
            }
            Schema.Builder sb = Schema.builder();
            Set<String> seen = new HashSet<>();
            addAll(sb, seen, leftSchema, leftPrefix);
            addAll(sb, seen, rightSchema, rightPrefix);
            this.outSchema = sb.build();
            return new TemporalJoin(this);
        }

        private static void addAll(Schema.Builder sb, Set<String> seen, Schema schema, String prefix) {
            for (int i = 0; i < schema.size(); i++) {
                String name = prefix + schema.name(i);
                if (!seen.add(name)) {
                    throw new SchemaException("duplicate output column '" + name
                            + "'; use leftPrefix/rightPrefix to rename");
                }
                boolean nullable = schema.isNullable(i);
                switch (schema.type(i)) {
                    case LONG -> sb.addLong(name, nullable);
                    case INT -> sb.addInt(name, nullable);
                    case DOUBLE -> sb.addDouble(name, nullable);
                    case BOOLEAN -> sb.addBoolean(name, nullable);
                    case OBJECT -> sb.addObject(name, schema.javaType(i), nullable);
                }
            }
        }
    }

    /** One input: its waiting batches, read position, frontier and the rows remembered from it. */
    private static final class Input {
        final String name;
        final Schema schema;
        final int[] keyCols;
        final ColumnType[] keyTypes;
        final Store store;
        final ArrayDeque<Batch> queue = new ArrayDeque<>();
        Batch current;
        int cursor;
        long frontier = Long.MIN_VALUE;

        Input(String name, Schema schema, List<Integer> keys) {
            this.name = name;
            this.schema = schema;
            this.keyCols = keys.stream().mapToInt(Integer::intValue).toArray();
            this.keyTypes = new ColumnType[keyCols.length];
            for (int i = 0; i < keyCols.length; i++) {
                keyTypes[i] = schema.type(keyCols[i]);
            }
            this.store = new Store(schema);
        }

        /** Returns the key of {@code row}, or null if any key column is null, which matches nothing. */
        Object keyOf(Batch b, int row) {
            Object[] values = new Object[keyCols.length];
            for (int i = 0; i < values.length; i++) {
                int c = keyCols[i];
                if (schema.isNullable(c) && b.column(c).isNull(row)) {
                    return null;
                }
                values[i] = switch (keyTypes[i]) {
                    case LONG -> b.longColumn(c).values()[row];
                    case INT -> b.intColumn(c).values()[row];
                    case DOUBLE -> b.doubleColumn(c).values()[row] + 0.0; // -0.0 becomes 0.0
                    case BOOLEAN -> b.booleanColumn(c).values()[row];
                    case OBJECT -> b.objectColumn(c).values()[row];
                };
            }
            return Arrays.asList(values);
        }

        /** True if nothing has arrived: a row or a watermark moves the frontier, and rows are kept only after that. */
        boolean isFresh() {
            return frontier == Long.MIN_VALUE;
        }

        void save(DataOutput out) throws IOException {
            out.writeLong(frontier);
            out.writeInt(store.size);
            for (int i = 0; i < store.size; i++) {
                int slot = store.order.get(i);
                out.writeLong(store.times[slot]);
                Rows.write(out, store.chunks.get(slot >>> CHUNK_BITS), slot & (CHUNK_SIZE - 1));
            }
            out.writeInt(waiting());
            if (current != null) {
                writeWaiting(out, current, cursor);
            }
            for (Batch batch : queue) {
                writeWaiting(out, batch, 0);
            }
        }

        /** Returns the number of rows not yet released: live, not watermarks, from the read position on. */
        int waiting() {
            int count = current == null ? 0 : countWaiting(current, cursor);
            for (Batch batch : queue) {
                count += countWaiting(batch, 0);
            }
            return count;
        }

        private static int countWaiting(Batch batch, int from) {
            int count = 0;
            for (int row = from; row < batch.count(); row++) {
                if (isWaiting(batch, row)) {
                    count++;
                }
            }
            return count;
        }

        private static void writeWaiting(DataOutput out, Batch batch, int from) throws IOException {
            for (int row = from; row < batch.count(); row++) {
                if (isWaiting(batch, row)) {
                    out.writeLong(batch.syncTimes()[row]);
                    Rows.write(out, batch, row);
                }
            }
        }

        private static boolean isWaiting(Batch batch, int row) {
            return batch.kinds()[row] != WATERMARK && !batch.filtered().get(row);
        }

        void restore(DataInput in) throws IOException {
            frontier = in.readLong();
            int stored = in.readInt();
            if (stored < 0) {
                throw new IOException("negative row count " + stored);
            }
            Batch row = Batch.create(schema, 1);
            for (int i = 0; i < stored; i++) {
                long time = in.readLong();
                Rows.read(in, row, 0);
                Object key = keyOf(row, 0);
                if (key == null) {
                    throw new IOException("a remembered row has a null key");
                }
                store.add(key, row, 0, time);
            }
            int pending = in.readInt();
            if (pending < 0) {
                throw new IOException("negative row count " + pending);
            }
            Batch chunk = null;
            for (int i = 0; i < pending; i++) {
                if (chunk == null || chunk.isFull()) {
                    chunk = Batch.create(schema, Math.min(CHUNK_SIZE, pending - i));
                    queue.add(chunk);
                }
                long time = in.readLong();
                int at = chunk.add(EventKind.INTERVAL, time, time == Validity.FOREVER ? time : time + 1);
                Rows.read(in, chunk, at);
            }
        }

        void enqueue(Batch batch) {
            long[] times = batch.syncTimes();
            byte[] kinds = batch.kinds();
            for (int i = 0; i < batch.count(); i++) {
                long t = times[i];
                if (kinds[i] != WATERMARK) {
                    if (kinds[i] != INTERVAL) {
                        throw new IllegalStateException(
                                name + " input has a " + batch.kind(i) + " row; only INTERVAL rows are accepted");
                    }
                    if (t < frontier) {
                        throw new IllegalStateException(
                                name + " input is out of order: event at " + t + " after time " + frontier);
                    }
                }
                if (t > frontier) {
                    frontier = t;
                }
            }
            queue.add(batch);
        }

        /** Moves to the next live, non-watermark row, releasing used-up batches. False if none yet. */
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

    /**
     * The rows remembered from one input. Payloads live in fixed chunks addressed by slot number;
     * {@code order} lists live slots in release order (oldest first), and each key has its own
     * queue of slots, also oldest first. Both orders are time order, so the oldest row overall is
     * the oldest row of its key.
     */
    private static final class Store {
        final Schema schema;
        final List<Batch> chunks = new ArrayList<>();
        final Map<Object, IntQueue> byKey = new HashMap<>();
        final IntQueue order = new IntQueue();
        final IntQueue free = new IntQueue();
        long[] times = new long[CHUNK_SIZE];
        Object[] keys = new Object[CHUNK_SIZE];
        int nextSlot;
        int size;

        Store(Schema schema) {
            this.schema = schema;
        }

        void add(Object key, Batch src, int row, long time) {
            int slot;
            if (free.size() > 0) {
                slot = free.poll();
            } else {
                slot = nextSlot++;
                if ((slot >>> CHUNK_BITS) == chunks.size()) {
                    chunks.add(Batch.create(schema, CHUNK_SIZE));
                    times = Arrays.copyOf(times, chunks.size() * CHUNK_SIZE);
                    keys = Arrays.copyOf(keys, chunks.size() * CHUNK_SIZE);
                }
            }
            src.copyPayloadRow(row, chunks.get(slot >>> CHUNK_BITS), slot & (CHUNK_SIZE - 1));
            times[slot] = time;
            keys[slot] = key;
            order.add(slot);
            byKey.computeIfAbsent(key, k -> new IntQueue()).add(slot);
            size++;
        }

        /** Removes the oldest row, which must be {@code slot}. */
        void remove(int slot) {
            order.poll();
            Object key = keys[slot];
            IntQueue q = byKey.get(key);
            q.poll();
            if (q.size() == 0) {
                byKey.remove(key);
            }
            keys[slot] = null;
            chunks.get(slot >>> CHUNK_BITS).clearObjectsInRow(slot & (CHUNK_SIZE - 1));
            free.add(slot);
            size--;
        }
    }

    /** A growable FIFO of ints. */
    private static final class IntQueue {
        private int[] data = new int[4];
        private int head;
        private int size;

        int size() {
            return size;
        }

        int get(int i) {
            return data[(head + i) & (data.length - 1)];
        }

        int peek() {
            return data[head];
        }

        void add(int v) {
            if (size == data.length) {
                int[] bigger = new int[data.length * 2];
                for (int i = 0; i < size; i++) {
                    bigger[i] = get(i);
                }
                data = bigger;
                head = 0;
            }
            data[(head + size) & (data.length - 1)] = v;
            size++;
        }

        int poll() {
            int v = data[head];
            head = (head + 1) & (data.length - 1);
            size--;
            return v;
        }
    }
}
