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

import com.sun.management.ThreadMXBean;
import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.RowWriter;
import dev.leat.query.CompiledQuery;
import dev.leat.query.Engine;
import dev.leat.query.StreamDef;
import dev.leat.query.TickUnit;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryUsage;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Measures how many input events, and how many bytes of event data, typical queries consume per
 * second, single-threaded, in one JVM, and what that costs in memory. Each case gets a warm-up run
 * and then several timed runs of a fixed length; the engine is fed as fast as it will take events.
 * Event times advance one tick (a millisecond) per event.
 *
 * <p>Not a rigorous harness: it runs in one JVM, so earlier cases can influence later ones, and
 * the results consumer does almost no work.
 */
public final class Benchmarks {

    record Reading(long ts, String sensor, double celsius, int site) {}

    record Note(long ts, String sensor, int level) {}

    private static final double SECONDS = Double.parseDouble(System.getProperty("bench.seconds", "30"));
    private static final int RUNS = Integer.parseInt(System.getProperty("bench.runs", "3"));
    private static final boolean SWEEP = Boolean.parseBoolean(System.getProperty("bench.sweep", "true"));
    private static final int CHUNK = 4096;

    /** Counts what the query returns, so the work cannot be optimized away. */
    static final class Sink {
        long rows;
    }

    /** One scenario: feeds events until the deadline and says how many it sent. */
    interface Scenario {
        long run(Sink sink, long deadlineNanos);

        /** Average bytes of event data per input event: the fixed-width fields plus UTF-8 text. */
        double payloadBytesPerEvent();
    }

    private static String[] keys(int n) {
        String[] k = new String[n];
        for (int i = 0; i < n; i++) {
            k[i] = "sensor-" + i;
        }
        return k;
    }

    private static double averageLength(String[] keys) {
        long total = 0;
        for (String k : keys) {
            total += k.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        }
        return (double) total / keys.length;
    }

    private static StreamDef readings(IngestSettings ingest) {
        return StreamDef.of("readings", Reading.class, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts").withIngest(ingest);
    }

    /** A reading query fed through a RowWriter: no per-event allocation in the feed. */
    private static Scenario rowFeed(String sql, int keyCount, IngestSettings ingest, long disorder) {
        String[] keys = keys(keyCount);
        double bytes = 8 + 8 + 4 + averageLength(keys);
        return new Scenario() {
            @Override
            public long run(Sink sink, long deadline) {
                long i = 0;
                try (Engine engine = new Engine()) {
                    engine.register(readings(ingest));
                    CompiledQuery q = engine.query(sql);
                    q.onRow(r -> sink.rows++);
                    RowWriter w = engine.rows("readings");
                    while (System.nanoTime() < deadline) {
                        for (int n = 0; n < CHUNK; n++, i++) {
                            long t = disorder == 0 ? i : Math.max(i - (i * 2654435761L) % disorder, 0);
                            w.setLong(0, t).setObject(1, keys[(int) ((i * 31) % keys.length)])
                                    .setDouble(2, 20 + (i % 200) / 10.0).setInt(3, (int) (i & 7)).append();
                        }
                    }
                }
                return i;
            }

            @Override
            public double payloadBytesPerEvent() {
                return bytes;
            }
        };
    }

    /** The same, but one record object per event, as the convenient API does it. */
    private static Scenario recordFeed(String sql, int keyCount) {
        String[] keys = keys(keyCount);
        double bytes = 8 + 8 + 4 + averageLength(keys);
        return new Scenario() {
            @Override
            public long run(Sink sink, long deadline) {
                long i = 0;
                try (Engine engine = new Engine()) {
                    engine.register(readings(IngestSettings.defaults()));
                    engine.query(sql).onRow(r -> sink.rows++);
                    var w = engine.writer("readings", Reading.class);
                    while (System.nanoTime() < deadline) {
                        for (int n = 0; n < CHUNK; n++, i++) {
                            w.append(new Reading(i, keys[(int) ((i * 31) % keys.length)], 20 + (i % 200) / 10.0,
                                    (int) (i & 7)));
                        }
                    }
                }
                return i;
            }

            @Override
            public double payloadBytesPerEvent() {
                return bytes;
            }
        };
    }

    /** Two streams of equal rate joined on the sensor, each event counted once. */
    private static Scenario join(int keyCount) {
        String[] keys = keys(keyCount);
        double len = averageLength(keys);
        double bytes = ((8 + 8 + 4 + len) + (8 + 4 + len)) / 2;
        return new Scenario() {
            @Override
            public long run(Sink sink, long deadline) {
                long i = 0;
                try (Engine engine = new Engine()) {
                    engine.register(readings(IngestSettings.defaults()));
                    engine.register(StreamDef.of("notes", Note.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
                    engine.query("SELECT r.sensor, r.celsius, n.level FROM readings AS r "
                            + "JOIN notes AS n ON r.sensor = n.sensor WITHIN 5ms").onRow(r -> sink.rows++);
                    RowWriter rw = engine.rows("readings");
                    RowWriter nw = engine.rows("notes");
                    while (System.nanoTime() < deadline) {
                        for (int n = 0; n < CHUNK; n++, i++) {
                            rw.setLong(0, i).setObject(1, keys[(int) ((i * 31) % keys.length)])
                                    .setDouble(2, 20 + (i % 200) / 10.0).setInt(3, 0).append();
                            nw.setLong(0, i).setObject(1, keys[(int) ((i * 17) % keys.length)])
                                    .setInt(2, (int) (i & 3)).append();
                        }
                    }
                }
                return i * 2;
            }

            @Override
            public double payloadBytesPerEvent() {
                return bytes;
            }
        };
    }

    private static final String FILTER = "SELECT sensor, celsius * 9 / 5 + 32 AS f FROM readings WHERE celsius > 30";
    private static final String COUNT_ONLY = "SELECT COUNT(*) AS n FROM readings GROUP BY TUMBLE(1s)";
    private static final String TUMBLE = "SELECT sensor, COUNT(*) AS n, AVG(celsius) AS a, MAX(celsius) AS m "
            + "FROM readings GROUP BY sensor, TUMBLE(1s)";

    private record Case(String name, Scenario scenario, double seconds) {}

    private static List<Case> cases() {
        List<Case> c = new ArrayList<>();
        IngestSettings d = IngestSettings.defaults();
        c.add(new Case("filter+project, rows feed", rowFeed(FILTER, 100, d, 0), SECONDS));
        c.add(new Case("filter+project, record feed", recordFeed(FILTER, 100), SECONDS));
        c.add(new Case("count per 1s window, no key", rowFeed(COUNT_ONLY, 1, d, 0), SECONDS));
        c.add(new Case("tumble 1s, 10 keys", rowFeed(TUMBLE, 10, d, 0), SECONDS));
        c.add(new Case("tumble 1s, 1000 keys", rowFeed(TUMBLE, 1000, d, 0), SECONDS));
        c.add(new Case("tumble 1s, 100000 keys", rowFeed(TUMBLE, 100_000, d, 0), SECONDS));
        c.add(new Case("hop 10s/1s, 1000 keys", rowFeed("SELECT sensor, AVG(celsius) AS a FROM readings "
                + "GROUP BY sensor, HOP(10s, 1s)", 1000, d, 0), SECONDS));
        c.add(new Case("session 100ms gap, 1000 keys", rowFeed("SELECT sensor, COUNT(*) AS n FROM readings "
                + "GROUP BY sensor, SESSION(100ms)", 1000, d, 0), SECONDS));
        c.add(new Case("tumble 1s, 1000 keys, 50ms disorder", rowFeed(TUMBLE, 1000, d.withSlack(50), 50), SECONDS));
        c.add(new Case("join within 5ms, 1000 keys", join(1000), SECONDS));
        if (SWEEP) {
            double sweepSeconds = Math.min(SECONDS, 8);
            for (int size : new int[] {16, 64, 256, 1024, 4096, 16384, 65536}) {
                c.add(new Case("sweep filter, batch " + size, rowFeed(FILTER, 100, d.withBatchSize(size), 0), sweepSeconds));
                c.add(new Case("sweep tumble 1000 keys, batch " + size,
                        rowFeed(TUMBLE, 1000, d.withBatchSize(size), 0), sweepSeconds));
            }
        }
        return c;
    }

    /** What one timed run cost. */
    private record Result(double eventsPerSecond, double megabytesPerSecond, double allocatedPerEvent,
            long gcCount, long gcMillis, double gcShare, double peakLiveMb, long rows) {}

    private static long[] gcTotals() {
        long count = 0;
        long millis = 0;
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            count += Math.max(gc.getCollectionCount(), 0);
            millis += Math.max(gc.getCollectionTime(), 0);
        }
        return new long[] {count, millis};
    }

    /** Memory in use after the most recent collection, summed over the heap pools. */
    private static long liveAfterGc() {
        long used = 0;
        for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
            MemoryUsage u = pool.getCollectionUsage();
            if (u != null && pool.getType() == java.lang.management.MemoryType.HEAP) {
                used += u.getUsed();
            }
        }
        return used;
    }

    private static Result measure(Scenario s, double seconds) {
        System.gc();
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long thread = Thread.currentThread().threadId();
        long[] gc0 = gcTotals();
        long alloc0 = threads.getThreadAllocatedBytes(thread);
        long[] peak = {0};
        Thread sampler = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                peak[0] = Math.max(peak[0], liveAfterGc());
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    return;
                }
            }
        });
        sampler.setDaemon(true);
        sampler.start();
        Sink sink = new Sink();
        long start = System.nanoTime();
        long events = s.run(sink, start + (long) (seconds * 1e9));
        double elapsed = (System.nanoTime() - start) / 1e9;
        long alloc = threads.getThreadAllocatedBytes(thread) - alloc0;
        long[] gc1 = gcTotals();
        sampler.interrupt();
        peak[0] = Math.max(peak[0], liveAfterGc());
        double eps = events / elapsed;
        return new Result(eps, eps * s.payloadBytesPerEvent() / 1e6, (double) alloc / events, gc1[0] - gc0[0],
                gc1[1] - gc0[1], (gc1[1] - gc0[1]) / (elapsed * 1000), peak[0] / 1e6, sink.rows);
    }

    private static double median(double[] v) {
        double[] c = v.clone();
        Arrays.sort(c);
        return c[c.length / 2];
    }

    public static void main(String[] args) {
        String filter = System.getProperty("bench.bench", "").toLowerCase(Locale.ROOT);
        System.out.printf("JVM %s, %d cores, heap %d MB, GC %s%n", System.getProperty("java.version"),
                Runtime.getRuntime().availableProcessors(), Runtime.getRuntime().maxMemory() >> 20,
                ManagementFactory.getGarbageCollectorMXBeans().stream().map(g -> g.getName()).toList());
        System.out.printf("%d timed runs of %.0f s per case after a warm-up run; payload bytes = fixed-width fields + UTF-8 text%n%n",
                RUNS, SECONDS);
        System.out.printf("%-40s %4s %11s %9s %9s %6s %6s %7s %9s%n",
                "case", "run", "events/s", "MB/s", "alloc B/ev", "GCs", "GC ms", "GC %", "live MB");
        for (Case c : cases()) {
            if (!c.name().toLowerCase(Locale.ROOT).contains(filter)) {
                continue;
            }
            measure(c.scenario(), Math.min(5, c.seconds()));
            double[] eps = new double[RUNS];
            double[] mbs = new double[RUNS];
            for (int i = 0; i < RUNS; i++) {
                Result r = measure(c.scenario(), c.seconds());
                eps[i] = r.eventsPerSecond();
                mbs[i] = r.megabytesPerSecond();
                System.out.printf("%-40s %4d %,11.0f %9.1f %9.1f %6d %6d %6.1f%% %9.1f%n", c.name(), i + 1,
                        r.eventsPerSecond(), r.megabytesPerSecond(), r.allocatedPerEvent(), r.gcCount(), r.gcMillis(),
                        r.gcShare() * 100, r.peakLiveMb());
            }
            double lo = Arrays.stream(eps).min().getAsDouble();
            double hi = Arrays.stream(eps).max().getAsDouble();
            System.out.printf("%-40s  med %,11.0f %9.1f   (events/s spread %.1f%%)%n%n", c.name(), median(eps),
                    median(mbs), (hi - lo) / median(eps) * 100);
        }
    }
}
