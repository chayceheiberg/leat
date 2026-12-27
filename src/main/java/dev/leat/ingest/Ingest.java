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
import dev.leat.operator.Operator;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * The first operator of a pipeline. It turns raw rows into what every other operator expects:
 * point events in sync-time order, followed by watermarks that say how far time has progressed.
 *
 * <p>Input batches carry the stream's payload. {@code Ingest} ignores their time columns and
 * kinds, and reads the event time from one payload column, which must be {@code LONG} or
 * {@code INT}. Each row becomes an {@code INTERVAL} event of one tick, {@code [t, t + 1)}.
 *
 * <p><b>Ordering.</b> Rows may arrive up to {@code slack} ticks out of order. They wait in a
 * buffer and are released in time order, and rows with equal times keep their arrival order.
 *
 * <p><b>Watermarks.</b> The watermark is the larger of two values: the highest event time seen minus
 * the slack, and the highest watermark the source has promised (see below). It only moves forward,
 * and it is sent in order with the events, as a {@code WATERMARK} row, whenever it advances during a
 * call to {@link #onBatch}. A row is released once the watermark has passed it. The watermark
 * depends only on the data, never on the clock, so replaying the same input gives the same output.
 *
 * <p><b>Source watermarks.</b> An input row of kind {@code WATERMARK} at time {@code T} is a promise
 * from the source that no later row has an event time below {@code T}. Its time is read from the
 * row's sync time, not from the payload. It raises the effective watermark to at least {@code T}
 * (a smaller one changes nothing), so buffered rows below {@code T} are released and later rows
 * below {@code T} are late. The promise takes effect immediately, so rows after it in the same batch
 * already see it, while rows before it in the batch were judged against the older watermark. A source
 * watermark at {@link Validity#FOREVER} means the source has ended: when the batch has been read,
 * everything buffered is released and the final watermark is sent, exactly as {@link #close()}
 * would. Calling {@code close()} afterwards does nothing, but further input is rejected.
 *
 * <p><b>Late rows.</b> A row whose time is behind the current watermark can no longer be placed in
 * order. It is dropped and counted, it fails the stream, or it is sent to a side output, depending
 * on {@link LatePolicy}. A row exactly at the watermark is not late. With
 * {@link LatePolicy#SIDE_OUTPUT} the caller must first give a receiver with
 * {@link #lateOutput(Receiver)}; late rows then go to it as batches with the same schema, as
 * {@code INTERVAL} rows {@code [t, t + 1)} with their original payload, in arrival order. They are
 * sent at the end of each call to {@link #onBatch} and at close, and they are counted in
 * {@link #lateCount()} too. The receiver owns and releases those batches, as for any receiver.
 *
 * <p><b>End of stream.</b> {@link #close()} releases every buffered row and sends a final watermark
 * at {@link Validity#FOREVER}. The input batch is released as soon as its rows are read.
 *
 * <p><b>Threads.</b> Feed an {@code Ingest} from one thread at a time, in the order you want the rows
 * handled: several producers pushing into one stage would interleave arbitrarily and eat into the
 * slack, so merge them into one thread or queue first. {@link #onBatch} and {@link #close()} are
 * synchronized, so closing from another thread, for example at shutdown, is safe. Downstream
 * operators run on the calling thread while the lock is held. {@link #lateCount()} may be read from
 * any thread.
 *
 * <p><b>Single rows.</b> To push events one at a time without building a {@link Batch}, use
 * {@link #rows()}.
 *
 * <p>Input rows that are filtered out are skipped. An event time of {@link Long#MAX_VALUE} is
 * rejected, since the one-tick interval would overflow.
 */
public final class Ingest extends Operator implements AutoCloseable {

    private final Schema schema;
    private final int timeColumn;
    private final boolean timeIsInt;
    private final long slack;
    private final LatePolicy latePolicy;
    private final BatchPool pool;
    private final ReorderBuffer buffer;

    private Receiver lateOutput;
    private BatchPool latePool;
    private Batch lateBatch;
    private boolean seen;
    private long maxSeen;
    private long sourceWatermark = Long.MIN_VALUE;
    private long lastWatermark = Long.MIN_VALUE;
    private volatile long lateCount;
    private final List<RowWriter.Control> writers = new CopyOnWriteArrayList<>();
    private boolean closed;

    /**
     * Creates an ingest stage.
     *
     * @param schema the payload schema of the input, and of the output
     * @param timeColumnName the name of the column holding event time, a {@code LONG} or {@code INT}
     * @param settings slack, late policy and batch size
     * @throws IllegalArgumentException if the schema is null
     * @throws SchemaException if the column is missing, not a long or int, or nullable
     */
    public Ingest(Schema schema, String timeColumnName, IngestSettings settings) {
        if (schema == null) {
            throw new IllegalArgumentException("schema is required");
        }
        int index = schema.indexOf(timeColumnName);
        ColumnType type = schema.type(index);
        if (type != ColumnType.LONG && type != ColumnType.INT) {
            throw new SchemaException("time column '" + timeColumnName + "' must be LONG or INT, not " + type);
        }
        if (schema.isNullable(index)) {
            throw new SchemaException("time column '" + timeColumnName + "' must not be nullable: every row needs a time");
        }
        this.schema = schema;
        this.timeColumn = index;
        this.timeIsInt = type == ColumnType.INT;
        this.slack = settings.slack();
        this.latePolicy = settings.latePolicy();
        this.pool = new BatchPool(schema, settings.batchSize(), 4);
        this.buffer = new ReorderBuffer(schema, settings.batchSize());
    }

    /**
     * Sets where late rows go when the policy is {@link LatePolicy#SIDE_OUTPUT}. With any other
     * policy the receiver is never used.
     *
     * @return this stage, so calls can be chained
     * @throws IllegalArgumentException if {@code receiver} is null
     */
    public synchronized Ingest lateOutput(Receiver receiver) {
        if (receiver == null) {
            throw new IllegalArgumentException("late output receiver is required");
        }
        this.lateOutput = receiver;
        return this;
    }

    /**
     * Returns a new writer for pushing single rows into this stage. See {@link RowWriter}. Each call
     * returns an independent writer with its own pending batch. The writer sends a batch when it
     * fills and when it writes a watermark, and {@link #close()} sends what it still holds.
     */
    public RowWriter rows() {
        return new RowWriter(this, schema, pool.capacity(), writers::add);
    }

    /**
     * Writes this stage's state: how far time has advanced and the rows held back for reordering.
     * Used by {@code Engine.checkpoint}; not for general use.
     */
    public synchronized void saveState(java.io.DataOutput out) throws java.io.IOException {
        out.writeBoolean(seen);
        out.writeLong(maxSeen);
        out.writeLong(sourceWatermark);
        out.writeLong(lastWatermark);
        out.writeLong(lateCount);
        out.writeBoolean(closed);
        buffer.saveRows(out);
    }

    /**
     * Replaces the state of this stage, which must not have received data, with what
     * {@link #saveState} wrote. Used by {@code Engine.restore}; not for general use.
     */
    public synchronized void restoreState(java.io.DataInput in) throws java.io.IOException {
        seen = in.readBoolean();
        maxSeen = in.readLong();
        sourceWatermark = in.readLong();
        lastWatermark = in.readLong();
        lateCount = in.readLong();
        closed = in.readBoolean();
        buffer.restoreRows(in);
    }

    /** Returns the schema of the rows this input takes, which is also the schema of its late rows. */
    public Schema schema() {
        return schema;
    }

    /** Returns how many rows arrived late: dropped, or sent to the side output. */
    public long lateCount() {
        return lateCount;
    }

    @Override
    public synchronized void onBatch(Batch raw) {
        try {
            if (closed) {
                throw new IllegalStateException("ingest is closed");
            }
            if (!schema.equals(raw.schema())) {
                throw new SchemaException("batch schema " + raw.schema() + " differs from the ingest schema " + schema);
            }
            if (latePolicy == LatePolicy.SIDE_OUTPUT && lateOutput == null) {
                throw new IllegalStateException("late policy is SIDE_OUTPUT but no late output is set; call lateOutput()");
            }
            for (int row = 0; row < raw.count(); row++) {
                if (raw.filtered().get(row)) {
                    continue;
                }
                if (raw.kind(row) == EventKind.WATERMARK) {
                    sourceWatermark = Math.max(sourceWatermark, raw.syncTimes()[row]);
                    continue;
                }
                long t = timeOf(raw, row);
                if (t == Long.MAX_VALUE) {
                    throw new IllegalArgumentException("event time " + t + " is too large");
                }
                if (t < watermark()) {
                    if (latePolicy == LatePolicy.FAIL) {
                        throw new LateEventException(t, watermark());
                    }
                    lateCount++;
                    if (latePolicy == LatePolicy.SIDE_OUTPUT) {
                        sendLate(t, raw, row);
                    }
                    continue;
                }
                buffer.add(t, raw, row);
                if (!seen || t > maxSeen) {
                    maxSeen = t;
                    seen = true;
                }
            }
            if (sourceWatermark == Validity.FOREVER) {
                closed = true;
            }
            release(watermark());
        } finally {
            try {
                flushLate();
            } finally {
                raw.release();
            }
        }
    }

    /**
     * Ends the stream: sends every buffered row in order, then a watermark at
     * {@link Validity#FOREVER}. Closing twice does nothing.
     */
    @Override
    public void close() {
        // Send what the row writers still hold first, without holding this lock: a writer takes its
        // own lock and then ours, so taking ours first could deadlock.
        for (RowWriter.Control writer : writers) {
            writer.flush();
        }
        closeNow();
    }

    private synchronized void closeNow() {
        if (closed) {
            return;
        }
        closed = true;
        release(Validity.FOREVER);
        flushLate();
    }

    private void sendLate(long t, Batch raw, int row) {
        if (lateBatch == null) {
            if (latePool == null) {
                latePool = new BatchPool(schema, pool.capacity(), 2);
            }
            lateBatch = latePool.acquire();
        }
        int out = lateBatch.add(EventKind.INTERVAL, t, t + 1);
        raw.copyPayloadRow(row, lateBatch, out);
        if (lateBatch.isFull()) {
            flushLate();
        }
    }

    private void flushLate() {
        Batch batch = lateBatch;
        if (batch == null || batch.count() == 0) {
            return;
        }
        lateBatch = null;
        lateOutput.onBatch(batch);
    }

    /**
     * Returns the current watermark: the larger of the highest time seen minus the slack and the
     * highest source watermark, or the minimum if neither exists.
     */
    private long watermark() {
        long fromData = !seen || maxSeen < Long.MIN_VALUE + slack ? Long.MIN_VALUE : maxSeen - slack;
        return Math.max(fromData, sourceWatermark);
    }

    private long timeOf(Batch raw, int row) {
        return timeIsInt ? raw.intColumn(timeColumn).values()[row] : raw.longColumn(timeColumn).values()[row];
    }

    /**
     * Sends every buffered row with time below {@code watermark}, in order, then the watermark
     * itself if it advances. At {@link Validity#FOREVER} every row goes.
     */
    private void release(long watermark) {
        if (watermark <= lastWatermark) {
            return;
        }
        Batch out = null;
        while (!buffer.isEmpty() && buffer.peekTime() < watermark) {
            out = writable(out);
            long t = buffer.peekTime();
            int row = out.add(EventKind.INTERVAL, t, t + 1);
            buffer.popInto(out, row);
        }
        out = writable(out);
        out.add(EventKind.WATERMARK, watermark, 0);
        lastWatermark = watermark;
        emit(out);
    }

    /** Returns a batch with room for one more row, sending a full one on first. */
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
}
