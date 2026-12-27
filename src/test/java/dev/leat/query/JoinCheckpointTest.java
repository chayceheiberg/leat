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
import static org.junit.jupiter.api.Assertions.assertFalse;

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
import org.junit.jupiter.api.Test;

/**
 * A join over two streams, checkpointed and restored at many points, must give the results of a run
 * that was never interrupted. The inputs are lopsided on purpose, so that at most points one side
 * has rows waiting for the other and both sides remember rows.
 */
class JoinCheckpointTest {

    record Trade(long ts, String sym, Double px) {}

    record Quote(long ts, String sym, double bid) {}

    /** A watermark on one of the two streams. */
    record Mark(boolean trades, long time) {}

    private static final String JOIN = "SELECT t.ts AS tt, t.sym AS s, t.px AS px, q.bid AS bid, q.ts AS qt "
            + "FROM trades AS t JOIN quotes AS q ON t.sym = q.sym WITHIN 4ms";

    private static StreamDef trades(int batchSize, long slack) {
        return StreamDef.of("trades", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withBatchSize(batchSize).withSlack(slack)
                        .withLatePolicy(LatePolicy.DROP));
    }

    private static StreamDef quotes(int batchSize, long slack) {
        return StreamDef.of("quotes", Quote.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withBatchSize(batchSize).withSlack(slack)
                        .withLatePolicy(LatePolicy.DROP));
    }

    /**
     * Events in time order. Every 40 steps one side goes quiet for 15, so the other side's rows pile
     * up waiting for it. Some symbols and prices are null, and a few producer watermarks are mixed in.
     */
    private static List<Object> events(long seed, int steps) {
        Random random = new Random(seed);
        String[] symbols = {"a", "b", "c"};
        List<Object> events = new ArrayList<>();
        long time = 0;
        for (int i = 0; i < steps; i++) {
            time += random.nextInt(3);
            boolean silentTrades = i % 80 >= 40 && i % 80 < 55;
            boolean silentQuotes = i % 80 >= 65;
            boolean trade = silentQuotes || (!silentTrades && random.nextBoolean());
            if (random.nextInt(25) == 0) {
                events.add(new Mark(trade, time));
            } else if (trade) {
                events.add(new Trade(time, symbols[random.nextInt(3)],
                        random.nextInt(6) == 0 ? null : (double) random.nextInt(100)));
            } else {
                events.add(new Quote(time, symbols[random.nextInt(3)], random.nextInt(100) / 7.0));
            }
        }
        return events;
    }

    private static final class Rig {
        final Engine engine = new Engine();
        final RecordWriter<Trade> tradeWriter;
        final RecordWriter<Quote> quoteWriter;
        boolean collecting = true;

        Rig(StreamDef trades, StreamDef quotes, List<String> sqls, List<List<String>> results) {
            engine.register(trades).register(quotes);
            for (int i = 0; i < sqls.size(); i++) {
                CompiledQuery q = engine.query(sqls.get(i));
                List<SqlType> types = q.outputTypes();
                List<String> into = results.get(i);
                q.onRow(row -> {
                    if (collecting) {
                        into.add(QueryTestSupport.text(row, types));
                    }
                });
            }
            tradeWriter = engine.writer("trades", Trade.class);
            quoteWriter = engine.writer("quotes", Quote.class);
        }

        void push(List<Object> events) {
            for (Object event : events) {
                switch (event) {
                    case Trade t -> tradeWriter.append(t);
                    case Quote q -> quoteWriter.append(q);
                    case Mark m when m.trades() -> tradeWriter.watermark(m.time());
                    case Mark m -> quoteWriter.watermark(m.time());
                    default -> throw new IllegalStateException();
                }
            }
        }
    }

    private static List<List<String>> fresh(int queries) {
        List<List<String>> results = new ArrayList<>();
        for (int i = 0; i < queries; i++) {
            results.add(new ArrayList<>());
        }
        return results;
    }

    private static List<List<String>> uninterrupted(StreamDef t, StreamDef q, List<String> sqls, List<Object> events) {
        List<List<String>> results = fresh(sqls.size());
        Rig rig = new Rig(t, q, sqls, results);
        rig.push(events);
        rig.engine.close();
        return results;
    }

    private static List<List<String>> interrupted(StreamDef t, StreamDef q, StreamDef restoredT, StreamDef restoredQ,
            List<String> sqls, List<Object> events, int... splits) throws IOException {
        List<List<String>> results = fresh(sqls.size());
        Rig rig = new Rig(t, q, sqls, results);
        int position = 0;
        for (int split : splits) {
            rig.push(events.subList(position, split));
            position = split;
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            rig.engine.checkpoint(bytes);
            rig.collecting = false;
            rig.engine.close();
            rig = new Rig(restoredT, restoredQ, sqls, results);
            rig.engine.restore(new ByteArrayInputStream(bytes.toByteArray()));
        }
        rig.push(events.subList(position, events.size()));
        rig.engine.close();
        return results;
    }

    private static void check(String name, StreamDef t, StreamDef q, StreamDef restoredT, StreamDef restoredQ,
            List<String> sqls, List<Object> events, long seed) throws IOException {
        List<List<String>> expected = uninterrupted(t, q, sqls, events);
        for (int i = 0; i < sqls.size(); i++) {
            assertFalse(expected.get(i).isEmpty(), name + ": query " + i + " produced nothing");
        }
        Random random = new Random(seed);
        TreeSet<Integer> points = new TreeSet<>(List.of(0, 1, events.size() - 1, events.size()));
        while (points.size() < 40) {
            points.add(random.nextInt(events.size() + 1));
        }
        for (int split : points) {
            assertEquals(expected, interrupted(t, q, restoredT, restoredQ, sqls, events, split),
                    name + ": split at " + split);
        }
        int[] chain = points.stream().mapToInt(Integer::intValue).toArray();
        assertEquals(expected, interrupted(t, q, restoredT, restoredQ, sqls, events, chain), name + ": chain");
    }

    @Test
    void aJoinGivesTheSameResultsWhenCheckpointedAnywhere() throws IOException {
        check("join", trades(1024, 0), quotes(1024, 0), trades(1024, 0), quotes(1024, 0), List.of(JOIN),
                events(1, 700), 31);
    }

    @Test
    void rowsWaitingForTheOtherSideAreCarriedAcrossTheCheckpoint() throws IOException {
        // Small batches, so rows reach the join before the checkpoint, and the restored engine
        // uses other batch sizes than the first.
        check("small batches", trades(3, 0), quotes(2, 0), trades(5, 0), quotes(1024, 0), List.of(JOIN),
                events(2, 700), 32);
    }

    @Test
    void disorderWithSlackAndAJoinWithOtherQueriesOverTheSameStreams() throws IOException {
        List<Object> events = events(3, 700);
        check("slack", trades(4, 6), quotes(4, 6), trades(4, 6), quotes(4, 6),
                List.of(JOIN, "SELECT COUNT(*) AS n FROM trades GROUP BY TUMBLE(20ms)",
                        "SELECT t.sym AS s, COUNT(*) AS n FROM trades AS t JOIN quotes AS q ON t.sym = q.sym "
                                + "WITHIN 2ms GROUP BY t.sym, TUMBLE(25ms)"),
                events, 33);
    }
}
