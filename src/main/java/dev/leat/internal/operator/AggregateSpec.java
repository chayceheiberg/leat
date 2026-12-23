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
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import java.util.Arrays;
import java.util.List;

/**
 * What a windowed aggregate computes, independent of how windows are laid out: the grouping keys,
 * the aggregates, and the output schema. It holds no per-stream state, so one spec can serve any
 * number of windows.
 */
final class AggregateSpec {

    enum Kind { COUNT, SUM, AVG, MIN, MAX }

    /** One aggregate: what to compute, and over which input column. */
    static final class Agg {
        final Kind kind;
        final int column;
        final ColumnType source;
        final ColumnType output;
        /**
         * True when the running value is kept in the double slot, false for the long slot. Not
         * meaningful for string minimums and maximums, which use the object slot.
         */
        final boolean useDouble;

        Agg(Kind kind, int column, ColumnType source) {
            this.kind = kind;
            this.column = column;
            this.source = source;
            this.output = switch (kind) {
                case COUNT -> ColumnType.LONG;
                case SUM -> source == ColumnType.DOUBLE ? ColumnType.DOUBLE : ColumnType.LONG;
                case AVG -> ColumnType.DOUBLE;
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

        String stringOf(Batch in, int row) {
            return (String) in.objectColumn(column).values()[row];
        }

        /** Returns the value of this aggregate in {@code state}, as a double. Valid for AVG and double SUM. */
        double doubleResult(State state, int slot) {
            if (kind == Kind.AVG) {
                double sum = useDouble ? state.doubles[slot] : (double) state.longs[slot];
                return sum / state.count;
            }
            return state.doubles[slot];
        }
    }

    /** The running state of one group: an event count and one value slot per aggregate. */
    static final class State {
        long count;
        final long[] longs;
        final double[] doubles;
        final Object[] objects;

        State(int aggregates) {
            longs = new long[aggregates];
            doubles = new double[aggregates];
            objects = new Object[aggregates];
        }
    }

    final int[] keyColumns;
    final ColumnType[] keyTypes;
    final Agg[] aggs;
    final Schema outputSchema;
    final int batchSize;

    AggregateSpec(int[] keyColumns, ColumnType[] keyTypes, Agg[] aggs, Schema outputSchema, int batchSize) {
        this.keyColumns = keyColumns;
        this.keyTypes = keyTypes;
        this.aggs = aggs;
        this.outputSchema = outputSchema;
        this.batchSize = batchSize;
    }

    /** Returns the grouping key of {@code row}: its key column values, boxed so they can be hashed. */
    List<Object> keyOf(Batch in, int row) {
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
        return Arrays.asList(key);
    }

    State newState() {
        return new State(aggs.length);
    }

    /** Folds row {@code row} of {@code in} into {@code state}. */
    void update(State state, Batch in, int row) {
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
                case AVG -> {
                    if (a.useDouble) {
                        state.doubles[i] += a.doubleOf(in, row);
                    } else {
                        state.longs[i] += a.longOf(in, row);
                    }
                }
                case MIN -> {
                    if (a.source == ColumnType.OBJECT) {
                        String v = a.stringOf(in, row);
                        if (first || v.compareTo((String) state.objects[i]) < 0) {
                            state.objects[i] = v;
                        }
                    } else if (a.useDouble) {
                        double v = a.doubleOf(in, row);
                        state.doubles[i] = first ? v : Math.min(state.doubles[i], v);
                    } else {
                        long v = a.longOf(in, row);
                        state.longs[i] = first ? v : Math.min(state.longs[i], v);
                    }
                }
                case MAX -> {
                    if (a.source == ColumnType.OBJECT) {
                        String v = a.stringOf(in, row);
                        if (first || v.compareTo((String) state.objects[i]) > 0) {
                            state.objects[i] = v;
                        }
                    } else if (a.useDouble) {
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
}
