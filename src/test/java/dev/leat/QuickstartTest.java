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
package dev.leat;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.leat.batch.Schema;
import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.LatePolicy;
import dev.leat.ingest.RecordWriter;
import dev.leat.ingest.RowWriter;
import dev.leat.query.CompiledQuery;
import dev.leat.query.Engine;
import dev.leat.query.StreamDef;
import dev.leat.query.TickUnit;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The example in the README and the user guide. If this changes, change them too. */
class QuickstartTest {

    record Trade(long ts, String symbol, double price, int qty) {}

    @Test
    void readmeExample() {
        // 1. Describe the stream with a record. Its components become the columns.
        Engine engine = new Engine().register(
                StreamDef.of("trades", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));

        // 2. Write a query and say where the results go.
        CompiledQuery query = engine.query("""
                SELECT symbol, COUNT(*) AS n, SUM(qty) AS volume, AVG(price) AS avg_price, window_start
                FROM trades
                GROUP BY symbol, TUMBLE(1s)
                """);
        List<String> results = new ArrayList<>();
        query.onRow(row -> results.add(row.getString("symbol")
                + " [" + row.getLong("window_start") + ") n=" + row.getLong("n")
                + " volume=" + row.getLong("volume") + " avg=" + row.getDouble("avg_price")));

        // 3. Push events.
        RecordWriter<Trade> trades = engine.writer("trades", Trade.class);
        trades.append(new Trade(100, "ACME", 10.0, 5));
        trades.append(new Trade(400, "ACME", 12.0, 3));
        trades.append(new Trade(900, "ZED", 7.5, 1));
        trades.append(new Trade(1200, "ACME", 11.0, 2));

        // 4. End the stream. Windows still open are emitted.
        engine.close();

        assertEquals(List.of(
                "ACME [0) n=2 volume=8 avg=11.0",
                "ZED [0) n=1 volume=1 avg=7.5",
                "ACME [1000) n=1 volume=2 avg=11.0"), results);
    }

    @Test
    void guideJoinAndSideOutputExample() {
        Schema trades = Schema.builder().addLong("ts").addObject("symbol", String.class).addDouble("price").build();
        Schema quotes = Schema.builder().addLong("ts").addObject("symbol", String.class).addDouble("bid").build();
        Engine engine = new Engine()
                .register(StreamDef.of("trades", trades, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))
                .register(StreamDef.of("quotes", quotes, TickUnit.MILLISECONDS)
                        .withDefaultTimeColumn("ts")
                        .withIngest(IngestSettings.defaults().withSlack(5).withLatePolicy(LatePolicy.SIDE_OUTPUT)));

        CompiledQuery query = engine.query("""
                SELECT t.symbol, t.price, q.bid
                FROM trades AS t JOIN quotes AS q ON t.symbol = q.symbol WITHIN 2ms
                """);
        List<String> matches = new ArrayList<>();
        List<String> tooLate = new ArrayList<>();
        query.onRow(row -> matches.add(row.getString("symbol") + " " + row.getDouble("price")
                + " " + row.getDouble("bid")));
        // Late rows come back with the stream's own columns (ts, symbol, bid).
        query.onLateRow("q", row -> tooLate.add("quote at " + row.getLong("ts")));

        RowWriter t = engine.rows("trades");
        RowWriter q = engine.rows("quotes");
        t.setLong("ts", 10).setObject("symbol", "A").setDouble("price", 5.0).append();
        q.setLong("ts", 9).setObject("symbol", "A").setDouble("bid", 4.9).append();
        q.setLong("ts", 13).setObject("symbol", "A").setDouble("bid", 5.1).append();
        q.setLong("ts", 1).setObject("symbol", "A").setDouble("bid", 0.1).append(); // 12 behind: too late
        engine.close();

        assertEquals(List.of("A 5.0 4.9"), matches);
        assertEquals(List.of("quote at 1"), tooLate);
    }
}
