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
package dev.leat.bench;

import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.RowWriter;
import dev.leat.query.Engine;
import dev.leat.query.StreamDef;
import dev.leat.query.TickUnit;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Measures how long {@link Engine#checkpoint} and {@link Engine#restore} take, and how big a
 * checkpoint is, for engines holding different amounts of state. The engine is fed until every key
 * has an open window, session or stored row, then checkpointed repeatedly; checkpointing does not
 * change the state, so every repeat does the same work.
 *
 * <p>The checkpoint is built in memory while the engine is locked and written afterwards, so the
 * time measured here, with output going nowhere, is the time the engine is paused. Writing to a file
 * or a network adds time, but not pause.
 */
public final class CheckpointBenchmark {

    record Reading(long ts, String sensor, double celsius, int site) {}

    record Note(long ts, String sensor, int level) {}

    private static final int WARMUPS = Integer.parseInt(System.getProperty("bench.warmups", "5"));
    private static final int RUNS = Integer.parseInt(System.getProperty("bench.runs", "15"));

    /** Throws away what it is given, so only the time to produce the checkpoint is measured. */
    private static final class Discard extends OutputStream {
        long count;

        @Override
        public void write(int b) {
            count++;
        }

        @Override
        public void write(byte[] b, int off, int len) {
            count += len;
        }
    }

    /** One scenario: the queries to run and how many events to feed before measuring. */
    private record Case(String name, String sql, int keys, int events, long slack, boolean join) {}

    private static final String TUMBLE = "SELECT sensor, COUNT(*) AS n, AVG(celsius) AS a, MAX(celsius) AS m "
            + "FROM readings GROUP BY sensor, TUMBLE(1h)";
    private static final String SESSION = "SELECT sensor, COUNT(*) AS n, AVG(celsius) AS a FROM readings "
            + "GROUP BY sensor, SESSION(1h)";
    private static final String JOIN = "SELECT r.sensor, r.celsius, n.level FROM readings AS r "
            + "JOIN notes AS n ON r.sensor = n.sensor WITHIN 60s";

    private static List<Case> cases() {
        List<Case> c = new ArrayList<>();
        // Event times advance one millisecond per event, so 3M events stay inside one hour.
        c.add(new Case("tumble 1h, 1,000 keys", TUMBLE, 1_000, 3_000_000, 0, false));
        c.add(new Case("tumble 1h, 100,000 keys", TUMBLE, 100_000, 3_000_000, 0, false));
        c.add(new Case("session 1h gap, 1,000 keys", SESSION, 1_000, 3_000_000, 0, false));
        c.add(new Case("session 1h gap, 100,000 keys", SESSION, 100_000, 3_000_000, 0, false));
        c.add(new Case("tumble 1h, 1,000 keys, 5 s slack", TUMBLE, 1_000, 3_000_000, 5_000, false));
        c.add(new Case("join within 60 s, 1,000 keys", JOIN, 1_000, 200_000, 0, true));
        c.add(new Case("join within 60 s, 100,000 keys", JOIN, 100_000, 200_000, 0, true));
        return c;
    }

    private static StreamDef readings(long slack) {
        return StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withSlack(slack));
    }

    private static Engine engine(Case c) {
        Engine engine = new Engine();
        engine.register(readings(c.slack()));
        if (c.join()) {
            engine.register(StreamDef.of("notes", Note.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
        }
        engine.query(c.sql()).onRow(r -> { });
        return engine;
    }

    private static void feed(Engine engine, Case c) {
        RowWriter readings = engine.rows("readings");
        RowWriter notes = c.join() ? engine.rows("notes") : null;
        String[] keys = new String[c.keys()];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = "sensor-" + i;
        }
        for (long i = 0; i < c.events(); i++) {
            // A prime stride that reaches every key, so all keys are present early.
            readings.setLong(0, i).setObject(1, keys[(int) ((i * 31) % keys.length)])
                    .setDouble(2, 20 + (i % 200) / 10.0).setInt(3, (int) (i & 7)).append();
            if (notes != null) {
                notes.setLong(0, i).setObject(1, keys[(int) ((i * 17) % keys.length)]).setInt(2, (int) (i & 3)).append();
            }
        }
    }

    private static double median(double[] v) {
        double[] sorted = v.clone();
        Arrays.sort(sorted);
        return sorted[sorted.length / 2];
    }

    private static double millis(long nanos) {
        return nanos / 1e6;
    }

    public static void main(String[] args) throws IOException {
        String filter = System.getProperty("bench.bench", "").toLowerCase(Locale.ROOT);
        System.out.printf("JVM %s, %d cores, heap %d MB; %d warm-up and %d timed checkpoints per case%n%n",
                System.getProperty("java.version"), Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().maxMemory() >> 20, WARMUPS, RUNS);
        System.out.printf("%-36s %10s %12s %10s %10s %10s %10s%n", "case", "events", "checkpoint", "median ms", "max ms",
                "restore ms", "B/key");
        for (Case c : cases()) {
            if (!c.name().toLowerCase(Locale.ROOT).contains(filter)) {
                continue;
            }
            try (Engine engine = engine(c)) {
                feed(engine, c);
                for (int i = 0; i < WARMUPS; i++) {
                    engine.checkpoint(new Discard());
                }
                double[] times = new double[RUNS];
                for (int i = 0; i < RUNS; i++) {
                    long start = System.nanoTime();
                    engine.checkpoint(new Discard());
                    times[i] = millis(System.nanoTime() - start);
                }
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                engine.checkpoint(bytes);
                byte[] saved = bytes.toByteArray();
                double[] restores = new double[Math.max(RUNS / 3, 3)];
                for (int i = 0; i < restores.length; i++) {
                    try (Engine fresh = engine(c)) {
                        long start = System.nanoTime();
                        fresh.restore(new ByteArrayInputStream(saved));
                        restores[i] = millis(System.nanoTime() - start);
                    }
                }
                System.out.printf("%-36s %,10d %,9.1f MB %10.1f %10.1f %10.1f %10.0f%n", c.name(), c.events(),
                        saved.length / 1e6, median(times), Arrays.stream(times).max().getAsDouble(), median(restores),
                        (double) saved.length / c.keys());
            }
        }
    }
}
