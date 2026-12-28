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
package dev.leat.query;

import dev.leat.batch.Batch;
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import java.util.ArrayList;
import java.util.List;

/**
 * One result row, read through typed getters by column name or position. You never see batches or
 * column arrays.
 *
 * <pre>{@code
 * query.onRow(row -> {
 *     String symbol = row.getString("symbol");
 *     long n = row.getLong("n");
 * });
 * }</pre>
 *
 * <p><b>A row is only valid inside the callback it was passed to.</b> To avoid allocating a
 * row per result, the same object is reused for every row of a batch and then taken away, so using
 * it afterwards throws {@link IllegalStateException}. Call {@link #copy()} to keep one.
 *
 * <p>Getters are strict about types: {@code getLong} works on a {@code LONG} column only, not on an
 * {@code INT}, and a mismatch throws {@link SchemaException}.
 *
 * <p>A column that can be null is tested with {@link #isNull(String)}. The getters for numbers and
 * booleans throw {@link NullPointerException} on a null, so a missing value is never read as zero;
 * {@link #getObject(String)} and {@link #getString(String)} return {@code null}.
 */
public final class Row {

    private final Schema schema;
    private Batch batch;
    private int index;

    Row(Schema schema) {
        this.schema = schema;
    }

    /** Points this view at row {@code index} of {@code batch}. */
    void at(Batch batch, int index) {
        this.batch = batch;
        this.index = index;
    }

    /** Takes the view away from the batch, which is about to be released. */
    void detach() {
        this.batch = null;
    }

    /** Returns the number of columns. */
    public int columnCount() {
        return schema.size();
    }

    /** Returns the name of column {@code column}. */
    public String columnName(int column) {
        return schema.name(column);
    }

    /** Returns the position of the column called {@code name}. */
    public int columnIndex(String name) {
        return schema.indexOf(name);
    }

    /** Returns the row's event time in ticks. */
    public long eventTime() {
        return live().syncTimes()[index];
    }

    /** Returns whether column {@code column} is null in this row. Always false for a column that is not nullable. */
    public boolean isNull(int column) {
        if (column < 0 || column >= schema.size()) {
            throw new SchemaException("no column " + column + " in " + schema);
        }
        return live().column(column).isNull(index);
    }

    /** Returns whether the column called {@code column} is null in this row. */
    public boolean isNull(String column) {
        return isNull(schema.indexOf(column));
    }

    /** Returns a {@code LONG} column. */
    public long getLong(int column) {
        check(column, ColumnType.LONG);
        return live().longColumn(column).values()[notNull(column)];
    }

    /** Returns a {@code LONG} column by name. */
    public long getLong(String column) {
        return getLong(schema.indexOf(column));
    }

    /** Returns an {@code INT} column. */
    public int getInt(int column) {
        check(column, ColumnType.INT);
        return live().intColumn(column).values()[notNull(column)];
    }

    /** Returns an {@code INT} column by name. */
    public int getInt(String column) {
        return getInt(schema.indexOf(column));
    }

    /** Returns a {@code DOUBLE} column. */
    public double getDouble(int column) {
        check(column, ColumnType.DOUBLE);
        return live().doubleColumn(column).values()[notNull(column)];
    }

    /** Returns a {@code DOUBLE} column by name. */
    public double getDouble(String column) {
        return getDouble(schema.indexOf(column));
    }

    /** Returns a {@code BOOLEAN} column. */
    public boolean getBoolean(int column) {
        check(column, ColumnType.BOOLEAN);
        return live().booleanColumn(column).values()[notNull(column)];
    }

    /** Returns a {@code BOOLEAN} column by name. */
    public boolean getBoolean(String column) {
        return getBoolean(schema.indexOf(column));
    }

    /** Returns an {@code OBJECT} column. */
    public Object getObject(int column) {
        check(column, ColumnType.OBJECT);
        return live().objectColumn(column).values()[index];
    }

    /** Returns an {@code OBJECT} column by name. */
    public Object getObject(String column) {
        return getObject(schema.indexOf(column));
    }

    /**
     * Returns an {@code OBJECT} column as {@code type}.
     *
     * @throws SchemaException if the column's declared class is not {@code type} or a subclass
     */
    public <T> T getObject(String column, Class<T> type) {
        int c = schema.indexOf(column);
        check(c, ColumnType.OBJECT);
        if (!type.isAssignableFrom(schema.javaType(c))) {
            throw new SchemaException("column '" + column + "' holds " + schema.javaType(c).getName()
                    + ", not " + type.getName());
        }
        return type.cast(live().objectColumn(c).values()[index]);
    }

    /** Returns a {@code String} column by name. */
    public String getString(String column) {
        return getObject(column, String.class);
    }

    /**
     * Returns a copy that stays valid after the callback returns. Object values are shared, not
     * cloned.
     */
    public Row copy() {
        Batch source = live();
        Batch one = Batch.create(schema, 1);
        one.add(source.kind(index), source.syncTimes()[index], source.otherTimes()[index]);
        source.copyPayloadRow(index, one, 0);
        Row copy = new Row(schema);
        copy.at(one, 0);
        return copy;
    }

    /** Returns the row as {@code name=value} pairs, for logging. */
    @Override
    public String toString() {
        if (batch == null) {
            return "Row(detached)";
        }
        List<String> parts = new ArrayList<>();
        for (int c = 0; c < schema.size(); c++) {
            parts.add(schema.name(c) + "=" + value(batch, c, index));
        }
        return "Row(" + String.join(", ", parts) + ")";
    }

    /** Returns the value of any column of {@code batch} at {@code row}, boxed, or null. */
    static Object value(Batch batch, int column, int row) {
        if (batch.column(column).isNull(row)) {
            return null;
        }
        return switch (batch.schema().type(column)) {
            case LONG -> batch.longColumn(column).values()[row];
            case INT -> batch.intColumn(column).values()[row];
            case DOUBLE -> batch.doubleColumn(column).values()[row];
            case BOOLEAN -> batch.booleanColumn(column).values()[row];
            case OBJECT -> batch.objectColumn(column).values()[row];
        };
    }

    /** Returns this row's index, after checking that {@code column} is not null in it. */
    private int notNull(int column) {
        if (live().column(column).isNull(index)) {
            throw new NullPointerException("column '" + schema.name(column) + "' is null in this row; check isNull first");
        }
        return index;
    }

    private Batch live() {
        if (batch == null) {
            throw new IllegalStateException(
                    "this row is only valid inside the callback it was passed to; use copy() to keep it");
        }
        return batch;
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
