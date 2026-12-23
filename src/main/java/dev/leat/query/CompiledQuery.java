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

import dev.leat.batch.Schema;
import dev.leat.ingest.Ingest;
import dev.leat.operator.Emitter;
import dev.leat.operator.Receiver;
import java.util.List;

/**
 * A query turned into a running pipeline of operators.
 *
 * <p>Connect where results go with {@link #output(Receiver)}, push raw batches of the query's stream
 * into {@link #input()}, and call {@link #close()} when the stream ends. Results arrive in batches
 * with {@link #outputSchema()}, in event-time order, with watermark rows mixed in; whoever receives a
 * batch releases it.
 *
 * <p>Like the operators it is made of, a compiled query is fed by one thread at a time, apart from
 * {@link #close()}, which may be called from another thread.
 */
public final class CompiledQuery {

    private final Ingest ingest;
    private final Emitter last;
    private final Schema outputSchema;
    private final List<String> outputNames;
    private final List<SqlType> outputTypes;

    CompiledQuery(Ingest ingest, Emitter last, Schema outputSchema, List<String> names, List<SqlType> types) {
        this.ingest = ingest;
        this.last = last;
        this.outputSchema = outputSchema;
        this.outputNames = List.copyOf(names);
        this.outputTypes = List.copyOf(types);
    }

    /** Returns where raw batches of the query's stream go. They have the stream's schema. */
    public Ingest input() {
        return ingest;
    }

    /** Sets where results are sent, and returns {@code receiver}. Call this before pushing data. */
    public <R extends Receiver> R output(R receiver) {
        return last.connect(receiver);
    }

    /** Returns the schema of the result batches. */
    public Schema outputSchema() {
        return outputSchema;
    }

    /** Returns the names of the result columns, in order. */
    public List<String> outputNames() {
        return outputNames;
    }

    /** Returns the query types of the result columns, in order. */
    public List<SqlType> outputTypes() {
        return outputTypes;
    }

    /** Ends the stream: every window that is still open is emitted, then a final watermark. */
    public void close() {
        ingest.close();
    }
}
