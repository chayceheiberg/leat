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

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.LatePolicy;
import dev.leat.ingest.RecordWriter;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

/**
 * Runs a stream through queries with and without checkpoints, so tests can require the same results.
 * The stream is called {@code r} and its event time is the column {@code ts}.
 *
 * @param <R> the record type of the stream
 */
final class CheckpointHarness<R extends Record> {

    /** A watermark written by the producer, in the middle of the events. */
    record Mark(long time) {}

    /** What one run produced: the results and the late rows of each query. */
    record Output(List<List<String>> results, List<List<String>> late) {}

    static final String STREAM = "r";

    private final Class<R> type;

    CheckpointHarness(Class<R> type) {
        this.type = type;
    }

    StreamDef stream(long slack, LatePolicy policy, int batchSize) {
        return StreamDef.of(STREAM, type, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withSlack(slack).withLatePolicy(policy).withBatchSize(batchSize));
    }

    /** An engine set up for a scenario, with its results collected into shared lists. */
    final class Rig {
        final Engine engine = new Engine();
        final RecordWriter<R> writer;
        final List<CompiledQuery> queries = new ArrayList<>();
        boolean collecting = true;

        Rig(StreamDef def, List<String> sqls, Output out) {
            engine.register(def);
            for (int i = 0; i < sqls.size(); i++) {
                CompiledQuery q = engine.query(sqls.get(i));
                List<SqlType> types = q.outputTypes();
                List<String> results = out.results().get(i);
                List<String> late = out.late().get(i);
                q.onRow(row -> {
                    if (collecting) {
                        results.add(QueryTestSupport.text(row, types));
                    }
                });
                if (def.ingest().latePolicy() == LatePolicy.SIDE_OUTPUT) {
                    q.onLateRow(row -> {
                        if (collecting) {
                            late.add(String.valueOf(row.getLong("ts")));
                        }
                    });
                }
                queries.add(q);
            }
            writer = engine.writer(STREAM, type);
        }

        void push(List<Object> events) {
            for (Object event : events) {
                if (event instanceof Mark m) {
                    writer.watermark(m.time());
                } else {
                    writer.append(type.cast(event));
                }
            }
        }
    }

    static Output newOutput(int queries) {
        List<List<String>> results = new ArrayList<>();
        List<List<String>> late = new ArrayList<>();
        for (int i = 0; i < queries; i++) {
            results.add(new ArrayList<>());
            late.add(new ArrayList<>());
        }
        return new Output(results, late);
    }

    Output uninterrupted(StreamDef def, List<String> sqls, List<Object> events) {
        Output out = newOutput(sqls.size());
        Rig rig = new Rig(def, sqls, out);
        rig.push(events);
        rig.engine.close();
        return out;
    }

    /**
     * Runs the events, checkpointing and restoring into a fresh engine at each split point. The
     * restored engine uses {@code restoredDef}, which may differ from {@code def} in batch size.
     */
    Output interrupted(StreamDef def, StreamDef restoredDef, List<String> sqls, List<Object> events, int... splits)
            throws IOException {
        Output out = newOutput(sqls.size());
        Rig rig = new Rig(def, sqls, out);
        int position = 0;
        for (int split : splits) {
            rig.push(events.subList(position, split));
            position = split;
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            rig.engine.checkpoint(bytes);
            // The old engine is lost, as in a crash: nothing it emits from here on is kept.
            rig.collecting = false;
            rig.engine.close();
            rig = new Rig(restoredDef, sqls, out);
            rig.engine.restore(new ByteArrayInputStream(bytes.toByteArray()));
        }
        rig.push(events.subList(position, events.size()));
        rig.engine.close();
        return out;
    }

    void check(String name, StreamDef def, List<String> sqls, List<Object> events, long seed, int randomSplits)
            throws IOException {
        check(name, def, def, sqls, events, seed, randomSplits);
    }

    /**
     * Requires that, for the start, the end and {@code randomSplits} random points, a checkpoint and
     * restore there gives the results of an uninterrupted run, and so does a chain of all of them.
     */
    void check(String name, StreamDef def, StreamDef restoredDef, List<String> sqls, List<Object> events, long seed,
            int randomSplits) throws IOException {
        Output expected = uninterrupted(def, sqls, events);
        for (int q = 0; q < sqls.size(); q++) {
            assertEquals(false, expected.results().get(q).isEmpty(), name + ": query " + q + " produced nothing");
        }
        Random random = new Random(seed);
        TreeSet<Integer> points = new TreeSet<>(List.of(0, 1, events.size() - 1, events.size()));
        while (points.size() < 4 + randomSplits) {
            points.add(random.nextInt(events.size() + 1));
        }
        for (int split : points) {
            Output actual = interrupted(def, restoredDef, sqls, events, split);
            assertEquals(expected.results(), actual.results(), name + ": split at " + split);
            assertEquals(expected.late(), actual.late(), name + ": late rows, split at " + split);
        }
        // Several checkpoints in a row, each restored into the next engine.
        int[] chain = points.stream().mapToInt(Integer::intValue).toArray();
        Output actual = interrupted(def, restoredDef, sqls, events, chain);
        assertEquals(expected.results(), actual.results(), name + ": chain " + points);
        assertEquals(expected.late(), actual.late(), name + ": late rows, chain " + points);
    }
}
