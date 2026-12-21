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

/** A column of {@code boolean} values. */
public final class BooleanColumn implements Column {

    private final boolean[] values;

    /** Creates a column with room for {@code capacity} rows. */
    public BooleanColumn(int capacity) {
        this.values = new boolean[capacity];
    }

    /** Returns the backing array. Operators read and write it directly for speed. */
    public boolean[] values() {
        return values;
    }

    @Override
    public ColumnType type() {
        return ColumnType.BOOLEAN;
    }

    @Override
    public int capacity() {
        return values.length;
    }

    @Override
    public void reset() {
        // Primitive values are overwritten as rows are added; nothing to release.
    }
}
