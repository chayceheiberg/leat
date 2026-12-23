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

package dev.leat.internal.sql;

import java.util.Objects;

/**
 * The {@code JOIN ... ON ... WITHIN ...} part of a query.
 *
 * @param right the right stream
 * @param on the join condition
 * @param within the time bound
 */
public record Join(TableRef right, Expr on, DurationLiteral within) {

    /** Checks the parts are present. */
    public Join {
        Objects.requireNonNull(right, "right");
        Objects.requireNonNull(on, "on");
        Objects.requireNonNull(within, "within");
    }
}
