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

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.LatePolicy;
import dev.leat.ingest.RowWriter;
import dev.leat.operator.Receiver;
import dev.leat.query.CompiledQuery;
import dev.leat.query.Engine;
import dev.leat.query.StreamDef;
import dev.leat.query.TickUnit;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The example in the README and the user guide. If this changes, change them too. */
class QuickstartTest {

    @Test
    void readmeExample() {
        // 1. Describe the stream.
        Schema trades = Schema.builder()
                .addLong("ts")
                .addObject("symbol", String.class)
                .addDouble("price")
                .addInt("qty")
                .build();

        Engine engine = new Engine().register(
                StreamDef.of("trades", trades, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));

        // 2. Write a query and say where the results go.
        CompiledQuery query = engine.query("""
                SELECT symbol, COUNT(*) AS n, SUM(qty) AS volume, AVG(price) AS avg_price, window_start
                FROM trades
                GROUP BY symbol, TUMBLE(1s)
                """);
        List<String> results = new ArrayList<>();
        query.output((Receiver) batch -> {
            for (int row = 0; row < batch.count(); row++) {
                if (batch.kind(row) == EventKind.WATERMARK) {
                    continue; // a promise that time has passed; no data
                }
                int symbol = query.outputSchema().indexOf("symbol");
                int n = query.outputSchema().indexOf("n");
                int volume = query.outputSchema().indexOf("volume");
                int avg = query.outputSchema().indexOf("avg_price");
                int start = query.outputSchema().indexOf("window_start");
                results.add(batch.objectColumn(symbol).values()[row]
                        + " [" + batch.longColumn(start).values()[row] + ") n=" + batch.longColumn(n).values()[row]
                        + " volume=" + batch.longColumn(volume).values()[row]
                        + " avg=" + batch.doubleColumn(avg).values()[row]);
            }
            batch.release(); // whoever receives a batch releases it
        });

        // 3. Push events.
        RowWriter rows = engine.rows("trades");
        rows.setLong("ts", 100).setObject("symbol", "ACME").setDouble("price", 10.0).setInt("qty", 5).append();
        rows.setLong("ts", 400).setObject("symbol", "ACME").setDouble("price", 12.0).setInt("qty", 3).append();
        rows.setLong("ts", 900).setObject("symbol", "ZED").setDouble("price", 7.5).setInt("qty", 1).append();
        rows.setLong("ts", 1200).setObject("symbol", "ACME").setDouble("price", 11.0).setInt("qty", 2).append();
        rows.flush();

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
        query.output((Receiver) batch -> {
            for (int row = 0; row < batch.count(); row++) {
                if (batch.kind(row) != EventKind.WATERMARK) {
                    matches.add(batch.objectColumn(0).values()[row] + " " + batch.doubleColumn(1).values()[row]
                            + " " + batch.doubleColumn(2).values()[row]);
                }
            }
            batch.release();
        });
        // Late rows come back with the stream's own schema (ts, symbol, bid).
        query.lateOutput("q", (Receiver) batch -> {
            for (int row = 0; row < batch.count(); row++) {
                tooLate.add("quote at " + batch.longColumn(0).values()[row]);
            }
            batch.release();
        });

        RowWriter t = engine.rows("trades");
        RowWriter q = engine.rows("quotes");
        t.setLong("ts", 10).setObject("symbol", "A").setDouble("price", 5.0).append();
        q.setLong("ts", 9).setObject("symbol", "A").setDouble("bid", 4.9).append();
        q.setLong("ts", 13).setObject("symbol", "A").setDouble("bid", 5.1).append();
        q.setLong("ts", 1).setObject("symbol", "A").setDouble("bid", 0.1).append(); // 12 behind: too late
        t.flush();
        q.flush();
        engine.close();

        assertEquals(List.of("A 5.0 4.9"), matches);
        assertEquals(List.of("quote at 1"), tooLate);
    }
}
