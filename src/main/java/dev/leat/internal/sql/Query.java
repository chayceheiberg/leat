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

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * A parsed query. The tree is immutable, and its {@link #toString()} is source text that parses
 * back to an equal tree.
 *
 * @param projection the select list
 * @param from the first (or only) stream
 * @param join the join with a second stream, if any
 * @param where the filter, if any
 * @param groupKeys the grouping keys, in source order, without the window
 * @param window the window, if any
 * @param having the filter on finished groups, if any
 */
public record Query(
        Projection projection,
        TableRef from,
        Optional<Join> join,
        Optional<Expr> where,
        List<Expr> groupKeys,
        Optional<Window> window,
        Optional<Expr> having) {

    /** Checks the parts are present and copies the key list. */
    public Query {
        Objects.requireNonNull(projection, "projection");
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(join, "join");
        Objects.requireNonNull(where, "where");
        groupKeys = List.copyOf(groupKeys);
        Objects.requireNonNull(window, "window");
        Objects.requireNonNull(having, "having");
    }

    @Override
    public String toString() {
        return SqlFormatter.format(this);
    }
}
