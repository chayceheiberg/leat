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

import dev.leat.query.SqlSyntaxException;
import java.util.Objects;

/** Entry points of the SQL front end. */
public final class Sql {

    private Sql() {}

    /**
     * Parses one query.
     *
     * @param source the query text, optionally ending with {@code ;}
     * @return the syntax tree
     * @throws SqlSyntaxException if the text is not a valid query; this is the only exception the
     *     parser throws for any input
     */
    public static Query parse(String source) {
        Objects.requireNonNull(source, "source");
        return Parser.parse(source);
    }

    /** Returns source text for {@code query} that parses back to an equal tree. */
    public static String format(Query query) {
        return SqlFormatter.format(query);
    }

    /** Returns source text for {@code expr} that parses back to an equal expression. */
    public static String format(Expr expr) {
        return SqlFormatter.format(expr);
    }
}
