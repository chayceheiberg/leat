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

import java.util.List;

/**
 * A query that has been checked against the catalog: every name is resolved, every expression is
 * typed and compiled to a {@link Node}, and durations are in ticks. The planner turns it into
 * operators.
 *
 * <p>A query reads one stream, or two joined by a temporal join. Nodes in {@code where},
 * {@code keys}, aggregate arguments and (for an unwindowed query) {@code outputs} read the columns
 * of the stream, or of the join's output: the left stream's columns, then the right's. For a windowed query, {@code outputs} read the
 * aggregate's output columns: the keys, then the aggregates, then {@code window_start} and
 * {@code window_end}. {@code having} reads the same columns, and is null if there is none.
 */
record BoundQuery(
        List<Source> sources,
        JoinInfo join,
        Node where,
        WindowKind windowKind,
        long size,
        long slide,
        List<Node> keys,
        List<AggCall> aggregates,
        Node having,
        boolean star,
        List<Output> outputs) {

    /** One stream the query reads: which stream, under which alias, and its event-time column. */
    record Source(StreamDef stream, String alias, String timeColumn) {}

    /** A temporal join: equality keys as column names (left and right), the bound in ticks, and name prefixes. */
    record JoinInfo(List<String> leftKeys, List<String> rightKeys, long within, String leftPrefix, String rightPrefix) {}

    /** Which window the query groups by, if any. */
    enum WindowKind { NONE, TUMBLE, HOP, SESSION }

    /** The aggregate functions. */
    enum AggKind { COUNT, SUM, AVG, MIN, MAX }

    /** One aggregate call: what it computes, over which expression, and the type of its result. */
    record AggCall(AggKind kind, Node argument, SqlType resultType) {
        /** Returns whether the result can be null: every aggregate but COUNT is null over only null inputs. */
        boolean nullable() {
            return kind != AggKind.COUNT && argument != null && argument.nullable();
        }
    }

    /** One column of the result. */
    record Output(String name, Node node, SqlType type) {}

    boolean windowed() {
        return windowKind != WindowKind.NONE;
    }
}
