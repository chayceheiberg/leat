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

import dev.leat.ingest.RecordWriter;
import java.util.ArrayList;
import java.util.List;

/** Runs a query over a few records and returns the result rows as text, for tests of expressions and rules. */
final class QueryTestSupport {

    private QueryTestSupport() {}

    /** The stream name used by {@link #run} and {@link #errorCode}. */
    static final String STREAM = "t";

    /** Formats a result row as its cells joined by {@code /}, with {@code NULL} for a null. */
    static String text(Row row, List<SqlType> types) {
        StringBuilder sb = new StringBuilder();
        for (int c = 0; c < types.size(); c++) {
            sb.append(c > 0 ? "/" : "").append(cell(row, c, types.get(c)));
        }
        return sb.toString();
    }

    private static String cell(Row r, int c, SqlType type) {
        if (r.isNull(c)) {
            return "NULL";
        }
        return switch (type.storage()) {
            case LONG -> String.valueOf(r.getLong(c));
            case INT -> String.valueOf(r.getInt(c));
            case DOUBLE -> String.valueOf(r.getDouble(c));
            case BOOLEAN -> String.valueOf(r.getBoolean(c));
            case OBJECT -> String.valueOf(r.getObject(c));
        };
    }

    /**
     * Writes {@code data} to a millisecond stream named {@code t} (event time in {@code ts}), runs
     * {@code sql} over it, closes the engine, and returns each result row as its cells joined by
     * {@code /}, with {@code NULL} for a null. Errors from the query or from running it propagate.
     */
    static <R extends Record> List<String> run(Class<R> type, List<R> data, String sql) {
        return run(STREAM, type, data, sql);
    }

    /** Like {@link #run(Class, List, String)}, with the stream registered under {@code stream}. */
    static <R extends Record> List<String> run(String stream, Class<R> type, List<R> data, String sql) {
        return run(StreamDef.of(stream, type, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"), type, data, sql);
    }

    /** Like {@link #run(Class, List, String)}, with the stream exactly as {@code def} registers it. */
    static <R extends Record> List<String> run(StreamDef def, Class<R> type, List<R> data, String sql) {
        String stream = def.name();
        List<String> rows = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(def);
            CompiledQuery q = engine.query(sql);
            List<SqlType> types = q.outputTypes();
            q.onRow(row -> {
                StringBuilder sb = new StringBuilder();
                for (int c = 0; c < types.size(); c++) {
                    sb.append(c > 0 ? "/" : "").append(cell(row, c, types.get(c)));
                }
                rows.add(sb.toString());
            });
            RecordWriter<R> w = engine.writer(stream, type);
            data.forEach(w::append);
        }
        return rows;
    }

    /** Returns the error code of the {@link SqlSyntaxException} or {@link QueryException} that {@code sql} raises, or "none" if it compiles. */
    static <R extends Record> String errorCode(Class<R> type, String sql) {
        return errorCode(type, null, sql);
    }

    /** Like {@link #errorCode(Class, String)}, with a second stream named {@code u}. */
    static <R extends Record> String errorCode(Class<R> type, Class<? extends Record> other, String sql) {
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of(STREAM, type, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            if (other != null) {
                engine.register(StreamDef.of("u", other, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            }
            engine.query(sql).onRow(r -> { });
            return "none";
        } catch (SqlSyntaxException e) {
            return e.code();
        } catch (QueryException e) {
            return e.getMessage().substring(0, 4);
        } catch (RuntimeException e) {
            return e.getClass().getSimpleName();
        }
    }
}
