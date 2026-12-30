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
import java.util.Optional;

/**
 * An expression in a select list, with its alias.
 *
 * @param expr the expression
 * @param alias the name given with {@code AS} (or without it), if any
 */
public record SelectItem(Expr expr, Optional<String> alias) implements Projection.Item {

    /** Checks the parts are present. */
    public SelectItem {
        Objects.requireNonNull(expr, "expr");
        Objects.requireNonNull(alias, "alias");
    }

    /**
     * Returns the output column name by the rules of section 7 of the language document: the
     * alias if there is one, else the column's own name for a bare column reference, else the
     * generated name {@code col<N>}. A reference to a nested column must have been resolved by the
     * binder first, because the text alone does not say whether {@code a.b} starts with an alias.
     *
     * @param position the 1-based position of this column in the output
     */
    public String outputName(int position) {
        if (alias.isPresent()) {
            return alias.get();
        }
        if (expr instanceof Expr.ColumnRef ref) {
            return ref.name();
        }
        return "col" + position;
    }
}
