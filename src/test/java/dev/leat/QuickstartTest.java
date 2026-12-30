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

    record Reading(long ts, String sensor, double celsius) {}

    record Maintenance(long ts, String sensor, String note) {}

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

    record Venue(String name, String country) {}

    record VenueTrade(long ts, Venue venue, double price) {}

    /** The nested records example in the user guide. */
    @Test
    void guideNestedRecordsExample() {
        List<String> lines = new ArrayList<>();
        Engine engine = new Engine().register(
                StreamDef.of("trades", VenueTrade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
        engine.query("SELECT venue.name, price FROM trades WHERE venue.country = 'US'")
                .onRow(row -> lines.add(row.getString("venue.name") + " " + row.getDouble("price")));

        RecordWriter<VenueTrade> writer = engine.writer("trades", VenueTrade.class);
        writer.append(new VenueTrade(1000, new Venue("NYSE", "US"), 10.5));
        writer.append(new VenueTrade(2000, new Venue("LSE", "UK"), 11.0));
        writer.append(new VenueTrade(3000, null, 12.0));
        engine.close();

        assertEquals(List.of("NYSE 10.5"), lines);
    }

    record NullableTrade(long ts, String symbol, Double price, int qty) {}

    /** The "Missing values" example in the user guide. */
    @Test
    void guideMissingValuesExample() {
        List<String> lines = new ArrayList<>();
        Engine engine = new Engine().register(
                StreamDef.of("trades", NullableTrade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
        engine.query("SELECT symbol, COALESCE(price, 0.0) AS price, price IS NULL AS missing FROM trades")
                .onRow(row -> lines.add(row.getString("symbol") + " " + row.getDouble("price")
                        + " " + row.getBoolean("missing")));

        RecordWriter<NullableTrade> writer = engine.writer("trades", NullableTrade.class);
        writer.append(new NullableTrade(1000, "ACME", 10.5, 5));
        writer.append(new NullableTrade(2000, "ACME", null, 3));
        engine.close();

        assertEquals(List.of("ACME 10.5 false", "ACME 0.0 true"), lines);
    }

    /** The program at the top of the README, with its output collected instead of printed. */
    @Test
    void readmeFirstQuery() {
        List<String> lines = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS)
                    .withDefaultTimeColumn("ts"));
            engine.query("""
                    SELECT sensor, AVG(celsius) AS average, MAX(celsius) AS peak, window_start
                    FROM readings
                    GROUP BY sensor, TUMBLE(10s)
                    """)
                    .onRow(row -> lines.add(String.format("%-8s window starting at %5d ms: average %.1f, peak %.1f",
                            row.getString("sensor"), row.getLong("window_start"),
                            row.getDouble("average"), row.getDouble("peak"))));
            var readings = engine.writer("readings", Reading.class);
            readings.append(new Reading(1_000, "kitchen", 21.0));
            readings.append(new Reading(4_000, "kitchen", 23.0));
            readings.append(new Reading(6_000, "garage", 12.5));
            readings.append(new Reading(12_000, "kitchen", 22.0));
        }
        assertEquals(List.of(
                "kitchen  window starting at     0 ms: average 22.0, peak 23.0",
                "garage   window starting at     0 ms: average 12.5, peak 12.5",
                "kitchen  window starting at 10000 ms: average 22.0, peak 22.0"), lines);
    }

    /** The records example in the README. */
    @Test
    void readmeResultsAsRecords() {
        record Summary(String sensor, double average, double peak, long windowStart) {}
        List<String> lines = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.query("""
                    SELECT sensor, AVG(celsius) AS average, MAX(celsius) AS peak, window_start
                    FROM readings
                    GROUP BY sensor, TUMBLE(10s)
                    """)
                    .onRow(Summary.class, s -> lines.add(s.sensor() + " peaked at " + s.peak()));
            var readings = engine.writer("readings", Reading.class);
            readings.append(new Reading(1_000, "kitchen", 21.0));
            readings.append(new Reading(4_000, "kitchen", 23.0));
        }
        assertEquals(List.of("kitchen peaked at 23.0"), lines);
    }

    /** The bad row example in the user guide. */
    @Test
    void guideBadRows() {
        List<String> lines = new ArrayList<>();
        try (Engine engine = new Engine().register(
                StreamDef.of("trades", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))) {
            engine.query("SELECT symbol, price / qty AS unit_price FROM trades")
                    .onRow(row -> lines.add(row.getString("symbol") + " " + row.getDouble("unit_price")))
                    .onBadRow(bad -> lines.add("skipped " + bad.values() + ": " + bad.error().getMessage()));
            var trades = engine.writer("trades", Trade.class);
            trades.append(new Trade(100, "ACME", 10.0, 5));
            trades.append(new Trade(400, "ZED", 12.0, 0));
        }
        assertEquals(List.of("ACME 2.0",
                "skipped {ts=400, symbol=ZED, price=12.0, qty=0}: R201: division by zero"), lines);
    }

    /** The checkpoint example in the README: save, restart with the same queries, restore, carry on. */
    @Test
    void readmeCheckpoint(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws java.io.IOException {
        java.nio.file.Path file = dir.resolve("state.leat");
        String sql = "SELECT sensor, AVG(celsius) AS average, MAX(celsius) AS peak, window_start "
                + "FROM readings GROUP BY sensor, TUMBLE(10s)";
        StreamDef readings = StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
        List<String> after = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(readings);
            engine.query(sql).onRow(row -> { });
            var writer = engine.writer("readings", Reading.class);
            writer.append(new Reading(1_000, "kitchen", 21.0));
            writer.append(new Reading(4_000, "kitchen", 23.0));
            try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(file)) {
                engine.checkpoint(out);
            }
        }
        try (Engine restarted = new Engine()) {
            restarted.register(readings);
            restarted.query(sql).onRow(row -> after.add(row.getString("sensor") + " " + row.getLong("window_start")
                    + " " + row.getDouble("average") + " " + row.getDouble("peak")));
            try (java.io.InputStream in = java.nio.file.Files.newInputStream(file)) {
                restarted.restore(in);
            }
            restarted.writer("readings", Reading.class).append(new Reading(12_000, "kitchen", 22.0));
        }
        assertEquals(List.of("kitchen 0 22.0 23.0", "kitchen 10000 22.0 22.0"), after);
    }

    /** Every query shown in the README's table must compile against these streams. */
    @Test
    void readmeQueryShapesCompile() {
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))
                    .register(StreamDef.of("maintenance", Maintenance.class, TickUnit.MILLISECONDS)
                            .withDefaultTimeColumn("ts"));
            for (String sql : List.of(
                    "SELECT sensor, celsius * 9 / 5 + 32 AS fahrenheit FROM readings WHERE celsius > 30",
                    "SELECT sensor, COUNT(*) AS n, AVG(celsius) AS average FROM readings GROUP BY sensor, TUMBLE(1m)",
                    "SELECT sensor, MAX(celsius) AS peak FROM readings GROUP BY sensor, TUMBLE(1m)"
                            + " HAVING MAX(celsius) > 30",
                    "SELECT sensor, CASE WHEN celsius > 30 THEN 'hot' ELSE 'ok' END AS state FROM readings",
                    "SELECT sensor, MAX(celsius) AS peak, window_start FROM readings GROUP BY sensor, HOP(1m, 10s)",
                    "SELECT sensor, COUNT(*) AS n, window_start, window_end FROM readings GROUP BY sensor, SESSION(30s)",
                    "SELECT r.sensor, r.celsius, m.note FROM readings AS r JOIN maintenance AS m"
                            + " ON r.sensor = m.sensor WITHIN 5m")) {
                engine.query(sql).onRow(row -> {});
            }
        }
    }
}
