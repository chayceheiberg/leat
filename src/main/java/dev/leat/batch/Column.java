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

/** One payload field for every row of a batch, stored as a single array. */
public sealed interface Column permits LongColumn, IntColumn, DoubleColumn, BooleanColumn, ObjectColumn {

    /** Returns the storage type. */
    ColumnType type();

    /** Returns the number of rows the column can hold. */
    int capacity();

    /** Returns whether the column can hold nulls. Only a nullable column has a validity bit per row. */
    boolean isNullable();

    /**
     * Returns the null bits: bit {@code i} is set when row {@code i} is null. The value stored for a
     * null row is meaningless and must not be read.
     *
     * @throws IllegalStateException if the column is not nullable
     */
    BitVector nulls();

    /** Returns whether row {@code row} is null. Always false for a column that is not nullable. */
    boolean isNull(int row);

    /** Prepares the column for reuse. Releases any object references so they can be collected, and clears the null bits. */
    void reset();
}
