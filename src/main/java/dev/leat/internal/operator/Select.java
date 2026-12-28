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
import dev.leat.operator.Operator;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntConsumer;

/**
 * Produces a new stream whose columns are copied from, or computed from, the input's columns.
 *
 * <p>Each input batch becomes a new output batch with the output schema. The rows are the same:
 * time columns, kinds, and filtered bits are copied unchanged, so a row filtered out upstream stays
 * filtered out. Payload values are computed only for live data rows. A filtered row's output values
 * are not written, so a reused batch may hold stale values there, and watermark rows have no payload.
 *
 * <p>Output batches come from a pool, and the input batch is released once its rows have been
 * copied, so a steady stream reuses a few batches instead of allocating one per input batch.
 *
 * <p>A row for which an expression throws ends the query, unless {@link Builder#onError} says to
 * skip it. A skipped row is filtered out, and the expressions after the one that threw are not
 * computed for it, so it is reported once.
 *
 * <p>Build one with {@link #from(Schema)}:
 *
 * <pre>{@code
 * Select select = Select.from(trades)
 *     .column("symbol")
 *     .doubleExpr("value", (in, row) -> price[row] * qty[row])
 *     .build();
 * }</pre>
 *
 * <p>Output columns appear in the order they are added.
 */
public final class Select extends Operator {

    /** Computes a {@code long} value for one row. */
    @FunctionalInterface
    public interface LongFn {
        /** Returns the value for {@code row} of {@code in}. */
        long apply(Batch in, int row);
    }

    /** Computes an {@code int} value for one row. */
    @FunctionalInterface
    public interface IntFn {
        /** Returns the value for {@code row} of {@code in}. */
        int apply(Batch in, int row);
    }

    /** Computes a {@code double} value for one row. */
    @FunctionalInterface
    public interface DoubleFn {
        /** Returns the value for {@code row} of {@code in}. */
        double apply(Batch in, int row);
    }

    /** Computes a {@code boolean} value for one row. */
    @FunctionalInterface
    public interface BooleanFn {
        /** Returns the value for {@code row} of {@code in}. */
        boolean apply(Batch in, int row);
    }

    /** Computes an object value for one row. */
    @FunctionalInterface
    public interface ObjectFn {
        /** Returns the value for {@code row} of {@code in}. */
        Object apply(Batch in, int row);
    }

    /** Fills one output column of {@code out} from {@code in}. */
    @FunctionalInterface
    private interface Projection {
        void project(Batch in, Batch out, RowErrors errors);
    }

    private static final int MAX_IDLE_BATCHES = 16;

    private final Schema outputSchema;
    private final List<Projection> projections;
    private final RowErrors errors;
    private BatchPool pool;

    private Select(Schema outputSchema, List<Projection> projections, RowErrors errors) {
        this.outputSchema = outputSchema;
        this.projections = List.copyOf(projections);
        this.errors = errors;
    }

    /** Starts building a select over batches with the given input schema. */
    public static Builder from(Schema inputSchema) {
        return new Builder(inputSchema);
    }

    /** Returns the schema of the batches this operator produces. */
    public Schema outputSchema() {
        return outputSchema;
    }

    @Override
    public void onBatch(Batch in) {
        if (pool == null || pool.capacity() != in.capacity()) {
            pool = new BatchPool(outputSchema, in.capacity(), MAX_IDLE_BATCHES);
        }
        Batch out = pool.acquire();
        out.copyTimesAndFilterFrom(in);
        for (Projection p : projections) {
            p.project(in, out, errors);
        }
        in.release(); // this operator owns the input and is done with it
        if (out.filtered().cardinality() < out.count()) {
            emit(out);
        } else {
            out.release();
        }
    }

    /**
     * Calls {@code action} for every row that is in use, not filtered out, and not a watermark. A row
     * it throws for, if {@code errors} says to skip it, is filtered out of both batches: of
     * {@code in}, which this operator owns, so that the columns after this one pass over it.
     */
    private static void forEachLiveDataRow(Batch in, Batch out, RowErrors errors, IntConsumer action) {
        BitVector filtered = in.filtered();
        byte[] kinds = in.kinds();
        byte watermark = (byte) EventKind.WATERMARK.ordinal();
        int count = in.count();
        for (int row = filtered.nextClear(0); row >= 0 && row < count; row = filtered.nextClear(row + 1)) {
            if (kinds[row] != watermark) {
                try {
                    action.accept(row);
                } catch (RuntimeException e) {
                    if (!errors.skip(in, row, e)) {
                        throw e;
                    }
                    filtered.set(row);
                    out.filtered().set(row);
                }
            }
        }
    }

    /** Collects the output columns and builds a {@link Select}. */
    public static final class Builder {
        private final Schema input;
        private final Schema.Builder output = Schema.builder();
        private final List<Projection> projections = new ArrayList<>();
        private RowErrors onError = RowErrors.FAIL;

        private Builder(Schema input) {
            this.input = input;
        }

        /** Copies input column {@code name} to the output under the same name. */
        public Builder column(String name) {
            return column(name, name);
        }

        /**
         * Copies input column {@code name} to the output under the name {@code as}.
         *
         * @throws dev.leat.batch.SchemaException if the input has no such column
         */
        public Builder column(String name, String as) {
            int src = input.indexOf(name);
            int dst = projections.size();
            ColumnType type = input.type(src);
            boolean nullable = input.isNullable(src);
            switch (type) {
                case LONG -> output.addLong(as, nullable);
                case INT -> output.addInt(as, nullable);
                case DOUBLE -> output.addDouble(as, nullable);
                case BOOLEAN -> output.addBoolean(as, nullable);
                case OBJECT -> output.addObject(as, input.javaType(src), nullable);
            }
            projections.add((in, out, errors) -> {
                int n = in.count();
                if (nullable) {
                    out.column(dst).nulls().copyFrom(in.column(src).nulls());
                }
                switch (type) {
                    case LONG -> System.arraycopy(in.longColumn(src).values(), 0, out.longColumn(dst).values(), 0, n);
                    case INT -> System.arraycopy(in.intColumn(src).values(), 0, out.intColumn(dst).values(), 0, n);
                    case DOUBLE -> System.arraycopy(in.doubleColumn(src).values(), 0, out.doubleColumn(dst).values(), 0, n);
                    case BOOLEAN -> System.arraycopy(in.booleanColumn(src).values(), 0, out.booleanColumn(dst).values(), 0, n);
                    case OBJECT -> System.arraycopy(in.objectColumn(src).values(), 0, out.objectColumn(dst).values(), 0, n);
                }
            });
            return this;
        }

        /** Adds a {@code long} column computed from each row. */
        public Builder longExpr(String name, LongFn fn) {
            int dst = projections.size();
            output.addLong(name);
            projections.add((in, out, errors) -> {
                long[] values = out.longColumn(dst).values();
                forEachLiveDataRow(in, out, errors, row -> values[row] = fn.apply(in, row));
            });
            return this;
        }

        /** Adds an {@code int} column computed from each row. */
        public Builder intExpr(String name, IntFn fn) {
            int dst = projections.size();
            output.addInt(name);
            projections.add((in, out, errors) -> {
                int[] values = out.intColumn(dst).values();
                forEachLiveDataRow(in, out, errors, row -> values[row] = fn.apply(in, row));
            });
            return this;
        }

        /** Adds a {@code double} column computed from each row. */
        public Builder doubleExpr(String name, DoubleFn fn) {
            int dst = projections.size();
            output.addDouble(name);
            projections.add((in, out, errors) -> {
                double[] values = out.doubleColumn(dst).values();
                forEachLiveDataRow(in, out, errors, row -> values[row] = fn.apply(in, row));
            });
            return this;
        }

        /** Adds a {@code boolean} column computed from each row. */
        public Builder booleanExpr(String name, BooleanFn fn) {
            int dst = projections.size();
            output.addBoolean(name);
            projections.add((in, out, errors) -> {
                boolean[] values = out.booleanColumn(dst).values();
                forEachLiveDataRow(in, out, errors, row -> values[row] = fn.apply(in, row));
            });
            return this;
        }

        /** Adds an object column of type {@code type}, computed from each row. */
        public Builder objectExpr(String name, Class<?> type, ObjectFn fn) {
            int dst = projections.size();
            output.addObject(name, type, false);
            projections.add((in, out, errors) -> {
                Object[] values = out.objectColumn(dst).values();
                forEachLiveDataRow(in, out, errors, row -> values[row] = fn.apply(in, row));
            });
            return this;
        }

        /**
         * Adds a nullable {@code long} column: where {@code isNull} is true for a row the value is
         * null and {@code fn} is not called for it.
         */
        public Builder longExpr(String name, LongFn fn, RowPredicate isNull) {
            int dst = projections.size();
            output.addLong(name, true);
            projections.add((in, out, errors) -> {
                long[] values = out.longColumn(dst).values();
                BitVector nulls = out.column(dst).nulls();
                forEachLiveDataRow(in, out, errors, row -> {
                    if (isNull.test(in, row)) {
                        nulls.set(row);
                    } else {
                        values[row] = fn.apply(in, row);
                    }
                });
            });
            return this;
        }

        /** Adds a nullable {@code int} column; see {@link #longExpr(String, LongFn, RowPredicate)}. */
        public Builder intExpr(String name, IntFn fn, RowPredicate isNull) {
            int dst = projections.size();
            output.addInt(name, true);
            projections.add((in, out, errors) -> {
                int[] values = out.intColumn(dst).values();
                BitVector nulls = out.column(dst).nulls();
                forEachLiveDataRow(in, out, errors, row -> {
                    if (isNull.test(in, row)) {
                        nulls.set(row);
                    } else {
                        values[row] = fn.apply(in, row);
                    }
                });
            });
            return this;
        }

        /** Adds a nullable {@code double} column; see {@link #longExpr(String, LongFn, RowPredicate)}. */
        public Builder doubleExpr(String name, DoubleFn fn, RowPredicate isNull) {
            int dst = projections.size();
            output.addDouble(name, true);
            projections.add((in, out, errors) -> {
                double[] values = out.doubleColumn(dst).values();
                BitVector nulls = out.column(dst).nulls();
                forEachLiveDataRow(in, out, errors, row -> {
                    if (isNull.test(in, row)) {
                        nulls.set(row);
                    } else {
                        values[row] = fn.apply(in, row);
                    }
                });
            });
            return this;
        }

        /** Adds a nullable {@code boolean} column; see {@link #longExpr(String, LongFn, RowPredicate)}. */
        public Builder booleanExpr(String name, BooleanFn fn, RowPredicate isNull) {
            int dst = projections.size();
            output.addBoolean(name, true);
            projections.add((in, out, errors) -> {
                boolean[] values = out.booleanColumn(dst).values();
                BitVector nulls = out.column(dst).nulls();
                forEachLiveDataRow(in, out, errors, row -> {
                    if (isNull.test(in, row)) {
                        nulls.set(row);
                    } else {
                        values[row] = fn.apply(in, row);
                    }
                });
            });
            return this;
        }

        /** Adds a nullable object column; see {@link #longExpr(String, LongFn, RowPredicate)}. */
        public Builder objectExpr(String name, Class<?> type, ObjectFn fn, RowPredicate isNull) {
            int dst = projections.size();
            output.addObject(name, type, true);
            projections.add((in, out, errors) -> {
                Object[] values = out.objectColumn(dst).values();
                BitVector nulls = out.column(dst).nulls();
                forEachLiveDataRow(in, out, errors, row -> {
                    if (isNull.test(in, row)) {
                        nulls.set(row);
                    } else {
                        values[row] = fn.apply(in, row);
                    }
                });
            });
            return this;
        }

        /** Sets what happens to a row for which an expression throws. By default the error is thrown. */
        public Builder onError(RowErrors errors) {
            this.onError = errors;
            return this;
        }

        /** Builds the operator. */
        public Select build() {
            return new Select(output.build(), projections, onError);
        }
    }
}
