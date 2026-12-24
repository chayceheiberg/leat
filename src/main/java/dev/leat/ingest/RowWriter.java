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
import dev.leat.batch.BatchPool;
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import java.util.Objects;

/**
 * Pushes single rows into a {@link Receiver}, usually an {@link Ingest}, without building a
 * {@link Batch} by hand. Get one from {@link Ingest#rows()}, or make one for any receiver with
 * {@link #RowWriter(Receiver, Schema, int)}.
 *
 * <p>Fill the row with the typed setters, by column index or by name, then call {@link #append()}:
 * <pre>{@code
 * RowWriter rows = ingest.rows();
 * rows.setLong("ts", 1000).setInt("tag", 7).append();
 * }</pre>
 * Every row starts from the defaults, whatever earlier rows held: a nullable column starts as
 * null, and any other column as zero, {@code false}, or the empty string. Only columns you set take
 * other values. A setter on a nullable column makes it non-null; {@link #setNull(int)} makes it
 * null again, and fails on a column that is not nullable. The setters
 * check the column's type and throw {@link SchemaException} on a mismatch. The writer collects rows
 * in an internal batch and sends it on when it is full, which is the ingest's batch size, and when
 * a {@linkplain #watermark(long) watermark} is written. Callers do not flush: whoever owns the writer
 * sends what is left when the stream ends, and an {@code Engine} can also send partial batches that
 * have waited too long.
 *
 * <p>A row becomes part of the stream only when {@link #append()} is called. Values set for a row
 * that is never appended are discarded.
 *
 * <p>{@link #watermark(long)} adds a source watermark row, in order with the events.
 *
 * <p><b>Threads.</b> The methods are synchronized so the owner can send partial batches from
 * another thread, but build rows from one thread at a time: two threads setting values would mix
 * their rows.
 */
public final class RowWriter {

    private final Receiver target;
    private final Schema schema;
    private final BatchPool pool;
    private Batch pending;
    private boolean rowInProgress;
    private long oldestNanos;

    /**
     * What the owner of a writer uses to send its partial batches. Callers of the writer never see
     * this; whoever creates the writer passes in a registrar to receive it.
     */
    public interface Control {

        /** Sends the rows collected so far. Values of a half-built row are discarded. */
        void flush();

        /**
         * Sends the rows collected so far if the oldest has waited at least {@code nanos}. Does
         * nothing while a row is half built.
         */
        void flushIfOlderThan(long nanos);
    }

    /**
     * Creates a writer that sends batches of up to {@code capacity} rows to {@code target}, when a
     * batch fills and when a watermark is written. The target takes each batch and must release it
     * when done, as every receiver does; the writer then reuses it.
     *
     * @throws IllegalArgumentException if {@code capacity} is not positive
     */
    public RowWriter(Receiver target, Schema schema, int capacity) {
        this(target, schema, capacity, control -> {});
    }

    /**
     * Like {@link #RowWriter(Receiver, Schema, int)}, and also hands {@code owner} a {@link Control}
     * so it can send partial batches, for example when the stream ends or has waited too long.
     */
    public RowWriter(Receiver target, Schema schema, int capacity, java.util.function.Consumer<Control> owner) {
        this.target = Objects.requireNonNull(target, "target");
        this.schema = schema;
        this.pool = new BatchPool(schema, capacity, 2);
        owner.accept(new Control() {
            @Override
            public void flush() {
                RowWriter.this.flush();
            }

            @Override
            public void flushIfOlderThan(long nanos) {
                RowWriter.this.flushIfOlderThan(nanos);
            }
        });
    }

    /** Returns the schema of the rows this writer takes. */
    Schema schema() {
        return schema;
    }

    /** Sets a {@code LONG} column of the row being built. */
    public synchronized RowWriter setLong(int column, long value) {
        check(column, ColumnType.LONG);
        Batch b = rowBatch();
        b.longColumn(column).values()[pending.count()] = value;
        setPresent(b, column);
        return this;
    }

    /** Sets a {@code LONG} column by name. */
    public RowWriter setLong(String column, long value) {
        return setLong(schema.indexOf(column), value);
    }

    /** Sets an {@code INT} column of the row being built. */
    public synchronized RowWriter setInt(int column, int value) {
        check(column, ColumnType.INT);
        Batch b = rowBatch();
        b.intColumn(column).values()[pending.count()] = value;
        setPresent(b, column);
        return this;
    }

    /** Sets an {@code INT} column by name. */
    public RowWriter setInt(String column, int value) {
        return setInt(schema.indexOf(column), value);
    }

    /** Sets a {@code DOUBLE} column of the row being built. */
    public synchronized RowWriter setDouble(int column, double value) {
        check(column, ColumnType.DOUBLE);
        Batch b = rowBatch();
        b.doubleColumn(column).values()[pending.count()] = value;
        setPresent(b, column);
        return this;
    }

    /** Sets a {@code DOUBLE} column by name. */
    public RowWriter setDouble(String column, double value) {
        return setDouble(schema.indexOf(column), value);
    }

    /** Sets a {@code BOOLEAN} column of the row being built. */
    public synchronized RowWriter setBoolean(int column, boolean value) {
        check(column, ColumnType.BOOLEAN);
        Batch b = rowBatch();
        b.booleanColumn(column).values()[pending.count()] = value;
        setPresent(b, column);
        return this;
    }

    /** Sets a {@code BOOLEAN} column by name. */
    public RowWriter setBoolean(String column, boolean value) {
        return setBoolean(schema.indexOf(column), value);
    }

    /**
     * Sets an {@code OBJECT} column of the row being built.
     *
     * @param value the value, or null for a nullable column; otherwise it must be an instance of the
     *     column's declared class
     * @throws SchemaException if the column is not an object column, the value has the wrong class,
     *     or the value is null and the column is not nullable
     */
    public synchronized RowWriter setObject(int column, Object value) {
        check(column, ColumnType.OBJECT);
        if (value == null) {
            return setNull(column);
        }
        if (!schema.javaType(column).isInstance(value)) {
            throw new SchemaException("column '" + schema.name(column) + "' holds " + schema.javaType(column).getName()
                    + ", not " + value.getClass().getName());
        }
        Batch b = rowBatch();
        b.objectColumn(column).values()[pending.count()] = value;
        setPresent(b, column);
        return this;
    }

    /** Sets an {@code OBJECT} column by name. */
    public RowWriter setObject(String column, Object value) {
        return setObject(schema.indexOf(column), value);
    }

    /**
     * Sets a column of the row being built to null.
     *
     * @throws SchemaException if the column is not nullable
     */
    public synchronized RowWriter setNull(int column) {
        if (column < 0 || column >= schema.size()) {
            throw new SchemaException("no column " + column + " in " + schema);
        }
        if (!schema.isNullable(column)) {
            throw new SchemaException("column '" + schema.name(column) + "' is not nullable, so it cannot be null");
        }
        Batch b = rowBatch();
        b.column(column).nulls().set(pending.count());
        return this;
    }

    /** Sets a column to null by name. */
    public RowWriter setNull(String column) {
        return setNull(schema.indexOf(column));
    }

    /**
     * Finishes the row being built and starts a new one. Sends the batch to the ingest if it is now
     * full.
     */
    public synchronized void append() {
        batch().add(EventKind.INTERVAL, 0, 0);
        rowFinished();
        startNextRow();
    }

    /**
     * Adds a source watermark: a promise that no later row has an event time below {@code time}. See
     * {@link Ingest}. Any values set for the current row are discarded.
     */
    public synchronized void watermark(long time) {
        batch().add(EventKind.WATERMARK, time, 0);
        rowFinished();
        startNextRow();
        flush();
    }

    /**
     * Sends the rows collected so far, if any. Values set for a row that was not appended are
     * discarded. Not public: the owner of the writer decides when partial batches go out.
     */
    synchronized void flush() {
        if (pending != null && pending.count() > 0) {
            Batch b = pending;
            pending = null;
            rowInProgress = false;
            target.onBatch(b);
        }
    }

    /**
     * Sends the rows collected so far if the oldest has waited at least {@code nanos}, unless a row
     * is half built, which would lose its values; that case waits for the next call.
     */
    private synchronized void flushIfOlderThan(long nanos) {
        if (rowInProgress || pending == null || pending.count() == 0) {
            return;
        }
        if (System.nanoTime() - oldestNanos >= nanos) {
            flush();
        }
    }

    /** Records that a row was added to the batch, for the age of the oldest unsent row. */
    private void rowFinished() {
        rowInProgress = false;
        if (pending.count() == 1) {
            oldestNanos = System.nanoTime();
        }
    }

    /** Returns the batch for setting a value, and notes that a row is being built. */
    private Batch rowBatch() {
        rowInProgress = true;
        return batch();
    }

    /** Sends the batch if it is full, otherwise resets the slot of the next row to the defaults. */
    private void startNextRow() {
        if (pending.isFull()) {
            flush();
        } else {
            resetRow(pending, pending.count());
        }
    }

    private Batch batch() {
        if (pending == null) {
            pending = pool.acquire();
            resetRow(pending, 0);
        }
        return pending;
    }

    /**
     * Sets every payload value of {@code row} to its default. A recycled batch still holds the values
     * of the rows it carried before, because pooled batches do not clear primitive columns.
     */
    private void resetRow(Batch b, int row) {
        for (int c = 0; c < schema.size(); c++) {
            switch (schema.type(c)) {
                case LONG -> b.longColumn(c).values()[row] = 0;
                case INT -> b.intColumn(c).values()[row] = 0;
                case DOUBLE -> b.doubleColumn(c).values()[row] = 0;
                case BOOLEAN -> b.booleanColumn(c).values()[row] = false;
                case OBJECT -> b.objectColumn(c).values()[row] = schema.isNullable(c) ? null : "";
            }
            if (schema.isNullable(c)) {
                b.column(c).nulls().set(row);
            }
        }
    }

    /** Marks {@code column} of the row being built as not null, if it can be. */
    private void setPresent(Batch b, int column) {
        if (schema.isNullable(column)) {
            b.column(column).nulls().clear(pending.count());
        }
    }

    private void check(int column, ColumnType expected) {
        if (column < 0 || column >= schema.size()) {
            throw new SchemaException("no column " + column + " in " + schema);
        }
        if (schema.type(column) != expected) {
            throw new SchemaException(
                    "column '" + schema.name(column) + "' is " + schema.type(column) + ", not " + expected);
        }
    }
}
