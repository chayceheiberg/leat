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

import dev.leat.internal.sql.Sql;
import dev.leat.query.SqlSyntaxException;

/**
 * Compiles SQL text into a running pipeline: parse, bind against a catalog, plan.
 *
 * <pre>{@code
 * Catalog catalog = new Catalog().register(
 *         StreamDef.of("trades", schema, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
 * CompiledQuery query = QueryCompiler.compile(
 *         "SELECT symbol, COUNT(*) AS n FROM trades GROUP BY symbol, TUMBLE(10s)", catalog);
 * query.output(receiver);
 * query.input().onBatch(rawBatch);
 * query.close();
 * }</pre>
 */
public final class QueryCompiler {

    private QueryCompiler() {}

    /**
     * Compiles {@code sql}.
     *
     * @throws SqlSyntaxException if the text is not valid SQL for the language
     * @throws QueryException if the query does not fit the catalog or breaks a static rule
     */
    public static CompiledQuery compile(String sql, Catalog catalog) {
        return Planner.plan(Binder.bind(Sql.parse(sql), catalog), sql);
    }
}
