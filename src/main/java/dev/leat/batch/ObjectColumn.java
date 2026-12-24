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

import java.util.Arrays;

/** A column of object references. */
public final class ObjectColumn implements Column {

    private final Object[] values;
    private final BitVector nulls;

    /** Creates a column that cannot hold nulls, with room for {@code capacity} rows. */
    public ObjectColumn(int capacity) {
        this(capacity, false);
    }

    /**
     * Creates a column with room for {@code capacity} rows. A nullable column keeps one bit per row
     * saying whether the row is null; the value in a null row is meaningless.
     */
    public ObjectColumn(int capacity, boolean nullable) {
        this.values = new Object[capacity];
        this.nulls = nullable ? new BitVector(capacity) : null;
    }

    /** Returns the backing array. Operators read and write it directly for speed. */
    public Object[] values() {
        return values;
    }

    @Override
    public ColumnType type() {
        return ColumnType.OBJECT;
    }

    @Override
    public int capacity() {
        return values.length;
    }

    @Override
    public boolean isNullable() {
        return nulls != null;
    }

    @Override
    public BitVector nulls() {
        if (nulls == null) {
            throw new IllegalStateException("this column is not nullable");
        }
        return nulls;
    }

    @Override
    public boolean isNull(int row) {
        return nulls != null && nulls.get(row);
    }

    @Override
    public void reset() {
        Arrays.fill(values, null);
        if (nulls != null) {
            nulls.clearAll();
        }
    }
}
