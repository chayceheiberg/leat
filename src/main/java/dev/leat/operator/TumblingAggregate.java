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
package dev.leat.operator;

import dev.leat.batch.Batch;
import dev.leat.batch.BatchPool;
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Groups events by key and by fixed, non-overlapping time window, and emits one aggregate row per
 * group when its window is complete.
 *
 * <p>Windows are {@code [k * size, (k + 1) * size)}, aligned to time zero. An event belongs to the
 * window that contains its sync time. Each window is tracked per key, and a window with no events
 * never produces a row.
 *
 * <p><b>When rows come out.</b> A window is emitted when a watermark reaches its end: the stream
 * has then promised that no more events before that time will arrive. Nothing is emitted earlier,
 * and a window that never gets such a watermark is never emitted. The end of the stream, a
 * watermark at {@link Validity#FOREVER}, emits every window that is still open, including partial
 * ones. Rows of earlier windows come before rows of later windows; within one window they are in
 * the order their keys first appeared.
 *
 * <p><b>Output.</b> Each row is an {@code INTERVAL} event whose validity is the window, so its sync
 * time is {@code window_start}. The payload columns are the grouping keys, then the aggregates in
 * the order they were added, then {@code window_start} and {@code window_end} as {@code LONG}
 * columns. The operator also sends its own watermarks, the latest start a future window could
 * have, so the output stays in sync-time order for the next operator. Input watermarks are
 * consumed.
 *
 * <p><b>Input.</b> Only {@code INTERVAL} rows are accepted, and only their sync time is used.
 * Filtered rows are skipped. An event behind the latest input watermark breaks the stream's
 * promise and fails with {@link IllegalStateException}.
 *
 * <p>Build one with {@link #from(Schema)}:
 *
 * <pre>{@code
 * TumblingAggregate agg = TumblingAggregate.from(trades)
 *     .size(10)
 *     .groupBy("symbol")
 *     .count("n")
 *     .sum("total", "qty")
 *     .build();
 * }</pre>
 *
 * <p>Aggregates: {@code count} gives a {@code LONG}; {@code sum} gives a {@code LONG} for {@code INT}
 * and {@code LONG} columns and a {@code DOUBLE} for {@code DOUBLE}; {@code min} and {@code max} keep
 * the column's type. Aggregated columns must be numeric. An operator instance is used by one thread
 * at a time.
 */
public final class TumblingAggregate extends Operator {

    private enum Kind { COUNT, SUM, MIN, MAX }

    /** One aggregate: what to compute, and over which input column. */
    private static final class Agg {
        final Kind kind;
        final int column;
        final ColumnType source;
        final ColumnType output;
        /** True when the running value is kept in the double slot, false for the long slot. */
        final boolean useDouble;

        Agg(Kind kind, int column, ColumnType source) {
            this.kind = kind;
            this.column = column;
            this.source = source;
            this.output = switch (kind) {
                case COUNT -> ColumnType.LONG;
                case SUM -> source == ColumnType.DOUBLE ? ColumnType.DOUBLE : ColumnType.LONG;
                case MIN, MAX -> source;
            };
            this.useDouble = kind != Kind.COUNT && source == ColumnType.DOUBLE;
        }

        long longOf(Batch in, int row) {
            return source == ColumnType.INT ? in.intColumn(column).values()[row] : in.longColumn(column).values()[row];
        }

        double doubleOf(Batch in, int row) {
            return in.doubleColumn(column).values()[row];
        }
    }

    /** The running state of one group: an event count and one value slot per aggregate. */
    private static final class State {
        long count;
        final long[] longs;
        final double[] doubles;

        State(int aggregates) {
            longs = new long[aggregates];
            doubles = new double[aggregates];
        }
    }

    private final long size;
    private final int[] keyColumns;
    private final ColumnType[] keyTypes;
    private final Agg[] aggs;
    private final Schema outputSchema;
    private final BatchPool pool;
    private final TreeMap<Long, Map<List<Object>, State>> open = new TreeMap<>();
    private long inputWatermark = Long.MIN_VALUE;
    private long outputWatermark = Long.MIN_VALUE;
    private Batch current;

    private TumblingAggregate(
            long size, int[] keyColumns, ColumnType[] keyTypes, Agg[] aggs, Schema outputSchema, int batchSize) {
        this.size = size;
        this.keyColumns = keyColumns;
        this.keyTypes = keyTypes;
        this.aggs = aggs;
        this.outputSchema = outputSchema;
        this.pool = new BatchPool(outputSchema, batchSize, 4);
    }

    /** Starts building a tumbling aggregate over batches with the given input schema. */
    public static Builder from(Schema inputSchema) {
        if (inputSchema == null) {
            throw new IllegalArgumentException("schema is required");
        }
        return new Builder(inputSchema);
    }

    /** Returns the schema of the batches this operator produces. */
    public Schema outputSchema() {
        return outputSchema;
    }

    @Override
    public void onBatch(Batch in) {
        try {
            for (int row = 0; row < in.count(); row++) {
                EventKind kind = in.kind(row);
                if (kind == EventKind.WATERMARK) {
                    advance(in.syncTimes()[row]);
                } else if (!in.filtered().get(row)) {
                    if (kind != EventKind.INTERVAL) {
                        throw new IllegalArgumentException("only INTERVAL rows can be windowed, not " + kind);
                    }
                    add(in, row);
                }
            }
            if (current != null) {
                Batch out = current;
                current = null;
                if (out.count() > 0) {
                    emit(out);
                } else {
                    out.release();
                }
            }
        } finally {
            in.release();
        }
    }

    /** Adds one event to its window and group. */
    private void add(Batch in, int row) {
        long t = in.syncTimes()[row];
        if (t < inputWatermark) {
            throw new IllegalStateException("event at " + t + " is behind watermark " + inputWatermark);
        }
        long start = Math.floorDiv(t, size) * size;
        if (start > Long.MAX_VALUE - size) {
            throw new IllegalArgumentException("event time " + t + " is too large for a window of " + size);
        }
        Object[] key = new Object[keyColumns.length];
        for (int k = 0; k < key.length; k++) {
            key[k] = switch (keyTypes[k]) {
                case LONG -> in.longColumn(keyColumns[k]).values()[row];
                case INT -> in.intColumn(keyColumns[k]).values()[row];
                case DOUBLE -> in.doubleColumn(keyColumns[k]).values()[row];
                case BOOLEAN -> in.booleanColumn(keyColumns[k]).values()[row];
                case OBJECT -> in.objectColumn(keyColumns[k]).values()[row];
            };
        }
        State state = open.computeIfAbsent(start, s -> new LinkedHashMap<>())
                .computeIfAbsent(Arrays.asList(key), k -> new State(aggs.length));
        boolean first = state.count == 0;
        for (int i = 0; i < aggs.length; i++) {
            Agg a = aggs[i];
            switch (a.kind) {
                case COUNT -> state.longs[i]++;
                case SUM -> {
                    if (a.useDouble) {
                        state.doubles[i] += a.doubleOf(in, row);
                    } else {
                        state.longs[i] += a.longOf(in, row);
                    }
                }
                case MIN -> {
                    if (a.useDouble) {
                        double v = a.doubleOf(in, row);
                        state.doubles[i] = first ? v : Math.min(state.doubles[i], v);
                    } else {
                        long v = a.longOf(in, row);
                        state.longs[i] = first ? v : Math.min(state.longs[i], v);
                    }
                }
                case MAX -> {
                    if (a.useDouble) {
                        double v = a.doubleOf(in, row);
                        state.doubles[i] = first ? v : Math.max(state.doubles[i], v);
                    } else {
                        long v = a.longOf(in, row);
                        state.longs[i] = first ? v : Math.max(state.longs[i], v);
                    }
                }
            }
        }
        state.count++;
    }

    /** Handles an input watermark: emits every window it completes, then our own watermark. */
    private void advance(long watermark) {
        if (watermark <= inputWatermark) {
            return;
        }
        inputWatermark = watermark;
        boolean end = watermark == Validity.FOREVER;
        while (!open.isEmpty() && (end || open.firstKey() + size <= watermark)) {
            Map.Entry<Long, Map<List<Object>, State>> window = open.pollFirstEntry();
            emitWindow(window.getKey(), window.getValue());
        }
        // Windows not yet emitted end after the watermark, so none starts before the watermark
        // rounded down to a window boundary. That is the promise we pass on.
        long promise;
        if (end) {
            promise = Validity.FOREVER;
        } else if (watermark < Long.MIN_VALUE + size) {
            return;
        } else {
            promise = Math.floorDiv(watermark, size) * size;
        }
        if (promise > outputWatermark) {
            writable().add(EventKind.WATERMARK, promise, 0);
            outputWatermark = promise;
        }
    }

    private void emitWindow(long start, Map<List<Object>, State> groups) {
        for (Map.Entry<List<Object>, State> group : groups.entrySet()) {
            Batch out = writable();
            int row = out.add(EventKind.INTERVAL, start, start + size);
            List<Object> key = group.getKey();
            State state = group.getValue();
            int col = 0;
            for (int k = 0; k < keyTypes.length; k++) {
                Object v = key.get(k);
                switch (keyTypes[k]) {
                    case LONG -> out.longColumn(col).values()[row] = (Long) v;
                    case INT -> out.intColumn(col).values()[row] = (Integer) v;
                    case DOUBLE -> out.doubleColumn(col).values()[row] = (Double) v;
                    case BOOLEAN -> out.booleanColumn(col).values()[row] = (Boolean) v;
                    case OBJECT -> out.objectColumn(col).values()[row] = v;
                }
                col++;
            }
            for (int i = 0; i < aggs.length; i++) {
                Agg a = aggs[i];
                switch (a.output) {
                    case LONG -> out.longColumn(col).values()[row] = state.longs[i];
                    case INT -> out.intColumn(col).values()[row] = (int) state.longs[i];
                    case DOUBLE -> out.doubleColumn(col).values()[row] = state.doubles[i];
                    default -> throw new IllegalStateException("unexpected aggregate type " + a.output);
                }
                col++;
            }
            out.longColumn(col).values()[row] = start;
            out.longColumn(col + 1).values()[row] = start + size;
        }
    }

    /** Returns the output batch being filled, with room for one more row, sending a full one first. */
    private Batch writable() {
        if (current != null && current.isFull()) {
            Batch full = current;
            current = null;
            emit(full);
        }
        if (current == null) {
            current = pool.acquire();
        }
        return current;
    }

    /** Collects the settings of a {@link TumblingAggregate}. */
    public static final class Builder {

        private final Schema input;
        private long size;
        private int batchSize = 1024;
        private final List<String> keys = new ArrayList<>();
        private final List<String> aggNames = new ArrayList<>();
        private final List<Agg> aggList = new ArrayList<>();

        private Builder(Schema input) {
            this.input = input;
        }

        /**
         * Sets the window size in ticks.
         *
         * @throws IllegalArgumentException if {@code ticks} is not positive
         */
        public Builder size(long ticks) {
            if (ticks <= 0) {
                throw new IllegalArgumentException("window size must be positive: " + ticks);
            }
            this.size = ticks;
            return this;
        }

        /** Sets the row capacity of the output batches. The default is 1024. */
        public Builder batchSize(int rows) {
            if (rows <= 0) {
                throw new IllegalArgumentException("batchSize must be positive: " + rows);
            }
            this.batchSize = rows;
            return this;
        }

        /**
         * Groups by the named input columns, in addition to the window. They are copied to the output.
         *
         * @throws SchemaException if a column does not exist
         */
        public Builder groupBy(String... columns) {
            for (String c : columns) {
                input.indexOf(c);
                keys.add(c);
            }
            return this;
        }

        /** Adds a count of the events in each group, named {@code as}. */
        public Builder count(String as) {
            return add(Kind.COUNT, as, null);
        }

        /**
         * Adds the sum of a numeric column.
         *
         * @throws SchemaException if the column does not exist or is not numeric
         */
        public Builder sum(String as, String column) {
            return add(Kind.SUM, as, column);
        }

        /**
         * Adds the minimum of a numeric column.
         *
         * @throws SchemaException if the column does not exist or is not numeric
         */
        public Builder min(String as, String column) {
            return add(Kind.MIN, as, column);
        }

        /**
         * Adds the maximum of a numeric column.
         *
         * @throws SchemaException if the column does not exist or is not numeric
         */
        public Builder max(String as, String column) {
            return add(Kind.MAX, as, column);
        }

        private Builder add(Kind kind, String as, String column) {
            int index = -1;
            ColumnType type = ColumnType.LONG;
            if (column != null) {
                index = input.indexOf(column);
                type = input.type(index);
                if (type != ColumnType.LONG && type != ColumnType.INT && type != ColumnType.DOUBLE) {
                    throw new SchemaException("column '" + column + "' must be numeric, not " + type);
                }
            }
            aggNames.add(as);
            aggList.add(new Agg(kind, index, type));
            return this;
        }

        /**
         * Builds the operator.
         *
         * @throws IllegalStateException if the window size was not set
         * @throws IllegalArgumentException if two output columns share a name
         */
        public TumblingAggregate build() {
            if (size == 0) {
                throw new IllegalStateException("window size is not set");
            }
            Schema.Builder out = Schema.builder();
            int[] keyColumns = new int[keys.size()];
            ColumnType[] keyTypes = new ColumnType[keys.size()];
            for (int k = 0; k < keyColumns.length; k++) {
                int src = input.indexOf(keys.get(k));
                keyColumns[k] = src;
                keyTypes[k] = input.type(src);
                String name = keys.get(k);
                switch (keyTypes[k]) {
                    case LONG -> out.addLong(name);
                    case INT -> out.addInt(name);
                    case DOUBLE -> out.addDouble(name);
                    case BOOLEAN -> out.addBoolean(name);
                    case OBJECT -> out.addObject(name, input.javaType(src));
                }
            }
            for (int i = 0; i < aggList.size(); i++) {
                String name = aggNames.get(i);
                switch (aggList.get(i).output) {
                    case LONG -> out.addLong(name);
                    case INT -> out.addInt(name);
                    case DOUBLE -> out.addDouble(name);
                    default -> throw new IllegalStateException("unexpected aggregate type");
                }
            }
            out.addLong("window_start");
            out.addLong("window_end");
            return new TumblingAggregate(
                    size, keyColumns, keyTypes, aggList.toArray(new Agg[0]), out.build(), batchSize);
        }
    }
}
