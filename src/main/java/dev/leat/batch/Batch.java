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

import dev.leat.time.EventKind;
import dev.leat.time.Validity;

/**
 * A fixed-capacity group of events stored column by column.
 *
 * <p>Every batch has three time columns ({@code syncTime}, {@code otherTime}, {@code kind}), a
 * {@link BitVector} saying which rows are filtered out, and one payload column per schema field.
 * Rows {@code [0, count)} are in use. Operators filter by setting bits, never by moving data.
 *
 * <p>The arrays are exposed directly so operator loops can run over them without indirection.
 * A batch is mutable and is owned by one operator at a time.
 *
 * <p>How the two time columns are read depends on the row's kind:
 * <ul>
 *   <li>{@code INTERVAL}: sync time is the start, other time is the end.
 *   <li>{@code START}: sync time is the start; other time is {@link Validity#FOREVER}.
 *   <li>{@code END}: sync time is the end; other time is the original start.
 *   <li>{@code WATERMARK}: sync time is the promised time; other time is unused.
 * </ul>
 */
public final class Batch {

    private static final EventKind[] KINDS = EventKind.values();

    private final Schema schema;
    private final int capacity;
    private final long[] syncTime;
    private final long[] otherTime;
    private final byte[] kind;
    private final BitVector filtered;
    private final Column[] columns;
    private final BatchPool pool;
    private boolean released;
    private int count;

    private Batch(Schema schema, int capacity, BatchPool pool) {
        if (schema == null) {
            throw new IllegalArgumentException("schema is required");
        }
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        this.schema = schema;
        this.pool = pool;
        this.capacity = capacity;
        this.syncTime = new long[capacity];
        this.otherTime = new long[capacity];
        this.kind = new byte[capacity];
        this.filtered = new BitVector(capacity);
        this.columns = new Column[schema.size()];
        for (int i = 0; i < columns.length; i++) {
            columns[i] = newColumn(schema.type(i), capacity, schema.isNullable(i));
        }
    }

    /** Creates an empty batch for {@code schema} that can hold {@code capacity} rows. */
    public static Batch create(Schema schema, int capacity) {
        return new Batch(schema, capacity, null);
    }

    /** Creates an empty batch that returns to {@code pool} when released. Used by {@link BatchPool}. */
    static Batch createPooled(Schema schema, int capacity, BatchPool pool) {
        return new Batch(schema, capacity, pool);
    }

    /** Marks a recycled batch as in use again. Used by {@link BatchPool}. */
    void markAcquired() {
        released = false;
    }

    /**
     * Gives the batch back to the pool it came from, emptied and ready for reuse. The caller must not
     * use the batch afterwards. A batch made with {@link #create} has no pool, and releasing it does
     * nothing, so it is simply left to the garbage collector.
     *
     * <p>Whoever ends a batch's life calls this: an operator that drops it or replaces it with a new
     * batch, or the final receiver once it has read the results.
     *
     * @throws IllegalStateException if the batch was already released
     */
    public void release() {
        if (pool == null) {
            return;
        }
        if (released) {
            throw new IllegalStateException("batch released twice");
        }
        released = true;
        pool.recycle(this);
    }

    private static Column newColumn(ColumnType type, int capacity, boolean nullable) {
        return switch (type) {
            case LONG -> new LongColumn(capacity, nullable);
            case INT -> new IntColumn(capacity, nullable);
            case DOUBLE -> new DoubleColumn(capacity, nullable);
            case BOOLEAN -> new BooleanColumn(capacity, nullable);
            case OBJECT -> new ObjectColumn(capacity, nullable);
        };
    }

    /** Returns the schema shared by every batch of this stream. */
    public Schema schema() {
        return schema;
    }

    /** Returns the maximum number of rows. */
    public int capacity() {
        return capacity;
    }

    /** Returns the number of rows in use. */
    public int count() {
        return count;
    }

    /** Returns whether no more rows can be added. */
    public boolean isFull() {
        return count == capacity;
    }

    /** Returns the sync-time column. */
    public long[] syncTimes() {
        return syncTime;
    }

    /** Returns the other-time column. */
    public long[] otherTimes() {
        return otherTime;
    }

    /** Returns the raw kind column: each byte is an {@link EventKind} ordinal. */
    public byte[] kinds() {
        return kind;
    }

    /** Returns the row bit vector. A set bit means the row is filtered out. */
    public BitVector filtered() {
        return filtered;
    }

    /** Returns payload column {@code i}. */
    public Column column(int i) {
        return columns[i];
    }

    /** Returns payload column {@code i} as a long column. */
    public LongColumn longColumn(int i) {
        return (LongColumn) columns[i];
    }

    /** Returns payload column {@code i} as an int column. */
    public IntColumn intColumn(int i) {
        return (IntColumn) columns[i];
    }

    /** Returns payload column {@code i} as a double column. */
    public DoubleColumn doubleColumn(int i) {
        return (DoubleColumn) columns[i];
    }

    /** Returns payload column {@code i} as a boolean column. */
    public BooleanColumn booleanColumn(int i) {
        return (BooleanColumn) columns[i];
    }

    /** Returns payload column {@code i} as an object column. */
    public ObjectColumn objectColumn(int i) {
        return (ObjectColumn) columns[i];
    }

    /**
     * Appends a row's time fields and returns its index. The caller then fills the payload columns
     * at that index.
     *
     * @throws IllegalStateException if the batch is full
     */
    public int add(EventKind eventKind, long sync, long other) {
        if (count == capacity) {
            throw new IllegalStateException("batch is full (" + capacity + " rows)");
        }
        int row = count++;
        syncTime[row] = sync;
        otherTime[row] = other;
        kind[row] = (byte) eventKind.ordinal();
        return row;
    }

    /** Returns the kind of {@code row}. */
    public EventKind kind(int row) {
        return KINDS[kind[row]];
    }

    /** Returns whether {@code row} is in use and has not been filtered out. */
    public boolean isLive(int row) {
        return row >= 0 && row < count && !filtered.get(row);
    }

    /**
     * Returns the validity interval of {@code row}, for tests and debugging.
     *
     * @throws IllegalStateException if the row is a watermark, which has no validity
     */
    public Validity validity(int row) {
        return switch (kind(row)) {
            case INTERVAL -> new Validity(syncTime[row], otherTime[row]);
            case START -> Validity.openEnded(syncTime[row]);
            case END -> new Validity(otherTime[row], syncTime[row]);
            case WATERMARK -> throw new IllegalStateException("row " + row + " is a watermark");
        };
    }

    /**
     * Makes this batch's rows match {@code source}'s: the same count, time columns, kinds, and
     * filtered bits. Payload columns are not touched. Used by operators that build an output batch
     * with a different schema but the same rows.
     *
     * @throws IllegalArgumentException if the capacities differ
     */
    public void copyTimesAndFilterFrom(Batch source) {
        if (source.capacity != capacity) {
            throw new IllegalArgumentException("capacity " + source.capacity + " differs from " + capacity);
        }
        System.arraycopy(source.syncTime, 0, syncTime, 0, source.count);
        System.arraycopy(source.otherTime, 0, otherTime, 0, source.count);
        System.arraycopy(source.kind, 0, kind, 0, source.count);
        filtered.copyFrom(source.filtered);
        count = source.count;
    }

    /**
     * Copies the payload values of row {@code srcRow} of this batch into row {@code dstRow} of
     * {@code dst}, including which of them are null. Time columns, kinds and filtered bits are not touched, and {@code dst}'s row
     * count does not change, so this also serves to move rows in and out of a slot store.
     *
     * @throws SchemaException if the schemas differ
     */
    public void copyPayloadRow(int srcRow, Batch dst, int dstRow) {
        if (!schema.equals(dst.schema)) {
            throw new SchemaException("schema " + dst.schema + " differs from " + schema);
        }
        for (int c = 0; c < columns.length; c++) {
            switch (columns[c].type()) {
                case LONG -> dst.longColumn(c).values()[dstRow] = longColumn(c).values()[srcRow];
                case INT -> dst.intColumn(c).values()[dstRow] = intColumn(c).values()[srcRow];
                case DOUBLE -> dst.doubleColumn(c).values()[dstRow] = doubleColumn(c).values()[srcRow];
                case BOOLEAN -> dst.booleanColumn(c).values()[dstRow] = booleanColumn(c).values()[srcRow];
                case OBJECT -> dst.objectColumn(c).values()[dstRow] = objectColumn(c).values()[srcRow];
            }
            if (columns[c].isNullable()) {
                dst.columns[c].nulls().set(dstRow, columns[c].nulls().get(srcRow));
            }
        }
    }

    /**
     * Drops the object references held in row {@code row}, so a row that is no longer needed does
     * not keep its payload alive. Primitive values are left as they are.
     */
    public void clearObjectsInRow(int row) {
        for (Column c : columns) {
            if (c instanceof ObjectColumn objects) {
                objects.values()[row] = null;
            }
        }
    }

    /**
     * Returns an independent copy of this batch: the same rows, times, kinds, filtered bits and
     * payload. The copy has no pool, so releasing it does nothing. Object values are shared, not
     * cloned.
     */
    public Batch copy() {
        Batch c = create(schema, capacity);
        c.copyTimesAndFilterFrom(this);
        for (int row = 0; row < count; row++) {
            copyPayloadRow(row, c, row);
        }
        return c;
    }

    /** Empties the batch for reuse: no rows, no filtered bits, no retained object references. */
    public void clear() {
        count = 0;
        filtered.clearAll();
        for (Column c : columns) {
            c.reset();
        }
    }
}
