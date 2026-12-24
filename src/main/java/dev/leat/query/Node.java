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

/**
 * A bound, typed expression that can be evaluated for one row of a batch. Which {@code eval} method
 * applies depends on the type:
 * <ul>
 *   <li>{@code evalLong}: {@code INT}, {@code LONG}, {@code TIMESTAMP}, {@code INTERVAL}
 *   <li>{@code evalDouble}: {@code DOUBLE}, and any integral type, widened
 *   <li>{@code evalBool}: {@code BOOLEAN}
 *   <li>{@code evalObj}: {@code STRING} and {@code OBJECT}
 * </ul>
 * Evaluating reads the batch's columns directly, so no values are boxed.
 *
 * <p><b>Nulls.</b> A node that {@link #nullable() can be null} is asked {@link #isNull} first, and
 * its {@code eval} methods are called only for a row where that is false: the value of a null row
 * is meaningless, and computing with it could fail, for example by dividing by a stale zero.
 * A node that cannot be null never has its {@code isNull} called in a hot loop.
 */
abstract class Node {

    /** Three-valued logic: the answers of {@link #tri}. */
    static final int FALSE = 0;
    static final int TRUE = 1;
    static final int UNKNOWN = 2;

    abstract SqlType type();

    /** Returns whether this node can be null for some row. A node that cannot be null skips every null check. */
    boolean nullable() {
        return false;
    }

    /** Returns whether this node is null for {@code row}. Only asked of a node that is {@link #nullable()}. */
    boolean isNull(Batch b, int row) {
        return false;
    }

    /**
     * Returns the value of a {@code BOOLEAN} node as {@link #TRUE}, {@link #FALSE} or {@link #UNKNOWN}
     * for a null.
     */
    int tri(Batch b, int row) {
        if (nullable() && isNull(b, row)) {
            return UNKNOWN;
        }
        return evalBool(b, row) ? TRUE : FALSE;
    }

    /** Returns whether a {@code BOOLEAN} node is true for {@code row}; false and null both give false. */
    boolean isTrue(Batch b, int row) {
        return tri(b, row) == TRUE;
    }

    long evalLong(Batch b, int row) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " is not integral");
    }

    double evalDouble(Batch b, int row) {
        return (double) evalLong(b, row);
    }

    boolean evalBool(Batch b, int row) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " is not boolean");
    }

    Object evalObj(Batch b, int row) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " is not an object");
    }
}
