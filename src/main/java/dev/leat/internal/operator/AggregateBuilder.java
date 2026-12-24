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

import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import java.util.ArrayList;
import java.util.List;

/**
 * The settings every windowed aggregate shares: grouping keys, aggregates, and output batch size.
 * Each window type extends this with its own window settings.
 *
 * @param <B> the concrete builder, so calls chain without losing the type
 */
public abstract class AggregateBuilder<B extends AggregateBuilder<B>> {

    private final Schema input;
    private int batchSize = 1024;
    private final List<String> keys = new ArrayList<>();
    private final List<String> aggNames = new ArrayList<>();
    private final List<AggregateSpec.Agg> aggList = new ArrayList<>();

    AggregateBuilder(Schema input) {
        if (input == null) {
            throw new IllegalArgumentException("schema is required");
        }
        this.input = input;
    }

    /** Returns this builder, typed as the concrete builder. */
    abstract B self();

    /** Sets the row capacity of the output batches. The default is 1024. */
    public final B batchSize(int rows) {
        if (rows <= 0) {
            throw new IllegalArgumentException("batchSize must be positive: " + rows);
        }
        this.batchSize = rows;
        return self();
    }

    /**
     * Groups by the named input columns, in addition to the window. They are copied to the output.
     *
     * @throws SchemaException if a column does not exist
     */
    public final B groupBy(String... columns) {
        for (String c : columns) {
            input.indexOf(c);
            keys.add(c);
        }
        return self();
    }

    /** Adds a count of the events in each group, named {@code as}. */
    public final B count(String as) {
        return add(AggregateSpec.Kind.COUNT, as, null);
    }

    /**
     * Adds a count of the events in each group whose {@code column} is not null, named {@code as}.
     * The column can have any type.
     *
     * @throws SchemaException if the column does not exist
     */
    public final B countNonNull(String as, String column) {
        return add(AggregateSpec.Kind.COUNT, as, column);
    }

    /**
     * Adds the sum of a numeric column. A string column is rejected.
     *
     * @throws SchemaException if the column does not exist or is not numeric
     */
    public final B sum(String as, String column) {
        return add(AggregateSpec.Kind.SUM, as, column);
    }

    /**
     * Adds the mean of a numeric column ({@code LONG}, {@code INT} or {@code DOUBLE}), named
     * {@code as}. The result is always a {@code DOUBLE}: the sum divided by the number of events.
     *
     * @throws SchemaException if the column does not exist or is not numeric
     */
    public final B avg(String as, String column) {
        return add(AggregateSpec.Kind.AVG, as, column);
    }

    /**
     * Adds the minimum of a numeric or string column. A numeric column keeps its type; a string
     * column gives an object column of {@code String}, compared with {@link String#compareTo}.
     *
     * @throws SchemaException if the column does not exist, or is neither numeric nor a string
     */
    public final B min(String as, String column) {
        return add(AggregateSpec.Kind.MIN, as, column);
    }

    /**
     * Adds the maximum of a numeric or string column. A numeric column keeps its type; a string
     * column gives an object column of {@code String}, compared with {@link String#compareTo}.
     *
     * @throws SchemaException if the column does not exist, or is neither numeric nor a string
     */
    public final B max(String as, String column) {
        return add(AggregateSpec.Kind.MAX, as, column);
    }

    private B add(AggregateSpec.Kind kind, String as, String column) {
        int index = -1;
        ColumnType type = ColumnType.LONG;
        boolean nullable = false;
        if (column != null) {
            index = input.indexOf(column);
            type = input.type(index);
            nullable = input.isNullable(index);
        }
        if (column != null && kind != AggregateSpec.Kind.COUNT) {
            boolean numeric = type == ColumnType.LONG || type == ColumnType.INT || type == ColumnType.DOUBLE;
            boolean string = type == ColumnType.OBJECT && input.javaType(index) == String.class;
            boolean orderable = kind == AggregateSpec.Kind.MIN || kind == AggregateSpec.Kind.MAX;
            if (!numeric && !(string && orderable)) {
                throw new SchemaException("column '" + column + "' must be "
                        + (orderable ? "numeric or a String column" : "numeric") + ", not " + type
                        + (type == ColumnType.OBJECT ? " of " + input.javaType(index).getName() : ""));
            }
        }
        aggNames.add(as);
        aggList.add(new AggregateSpec.Agg(kind, index, type, nullable));
        return self();
    }

    /**
     * Builds the spec from the settings so far.
     *
     * @throws IllegalArgumentException if two output columns share a name
     */
    final AggregateSpec spec() {
        Schema.Builder out = Schema.builder();
        int[] keyColumns = new int[keys.size()];
        ColumnType[] keyTypes = new ColumnType[keys.size()];
        boolean[] keyNullable = new boolean[keys.size()];
        for (int k = 0; k < keyColumns.length; k++) {
            int src = input.indexOf(keys.get(k));
            keyColumns[k] = src;
            keyTypes[k] = input.type(src);
            keyNullable[k] = input.isNullable(src);
            String name = keys.get(k);
            switch (keyTypes[k]) {
                case LONG -> out.addLong(name, keyNullable[k]);
                case INT -> out.addInt(name, keyNullable[k]);
                case DOUBLE -> out.addDouble(name, keyNullable[k]);
                case BOOLEAN -> out.addBoolean(name, keyNullable[k]);
                case OBJECT -> out.addObject(name, input.javaType(src), keyNullable[k]);
            }
        }
        for (int i = 0; i < aggList.size(); i++) {
            String name = aggNames.get(i);
            boolean nullable = aggList.get(i).nullableOutput();
            switch (aggList.get(i).output) {
                case LONG -> out.addLong(name, nullable);
                case INT -> out.addInt(name, nullable);
                case DOUBLE -> out.addDouble(name, nullable);
                case OBJECT -> out.addObject(name, String.class, nullable);
                default -> throw new IllegalStateException("unexpected aggregate type");
            }
        }
        out.addLong("window_start");
        out.addLong("window_end");
        return new AggregateSpec(
                keyColumns, keyTypes, keyNullable, aggList.toArray(new AggregateSpec.Agg[0]), out.build(),
                batchSize);
    }
}
