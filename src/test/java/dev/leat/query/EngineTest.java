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
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.leat.batch.Batch;
import dev.leat.batch.BatchPool;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.LatePolicy;
import dev.leat.ingest.RecordWriter;
import dev.leat.ingest.RowWriter;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class EngineTest {

    private static final Schema TICKS = Schema.builder()
            .addLong("ts").addLong("alt").addObject("symbol", String.class).addInt("v").build();

    private static final class Rows implements Receiver {
        final List<String> data = new java.util.concurrent.CopyOnWriteArrayList<>();

        int size() {
            return data.size();
        }

        List<String> snapshot() {
            return List.copyOf(data);
        }

        @Override
        public void onBatch(Batch b) {
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) != EventKind.WATERMARK && !b.filtered().get(r)) {
                    data.add(QueryCompilerTest.text(b, r));
                }
            }
            b.release();
        }
    }

    private static Engine engine() {
        return new Engine().register(StreamDef.of("ticks", TICKS, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
    }

    /** Rows are {ts, alt, symbol, v}. */
    private static Batch ticks(Object[]... rows) {
        Batch b = Batch.create(TICKS, Math.max(rows.length, 1));
        for (Object[] row : rows) {
            int i = b.add(EventKind.INTERVAL, 0, 0);
            b.longColumn(0).values()[i] = ((Number) row[0]).longValue();
            b.longColumn(1).values()[i] = ((Number) row[1]).longValue();
            b.objectColumn(2).values()[i] = row[2];
            b.intColumn(3).values()[i] = ((Number) row[3]).intValue();
        }
        return b;
    }

    private static Object[] tick(long ts, long alt, String symbol, int v) {
        return new Object[] {ts, alt, symbol, v};
    }

    @Test
    void oneBatchReachesEveryQueryThatReadsTheStream() {
        Engine engine = engine();
        Rows big = engine.query("SELECT symbol, v FROM ticks WHERE v > 5").output(new Rows());
        Rows all = engine.query("SELECT v FROM ticks").output(new Rows());
        engine.push("ticks", ticks(tick(1, 0, "a", 3), tick(2, 0, "b", 9)));
        engine.close();
        assertEquals(List.of("b|9"), big.data);
        assertEquals(List.of("3", "9"), all.data);
    }

    @Test
    void queriesMayUseDifferentTimeColumns() {
        Engine engine = engine();
        // By ts the rows are in order. By alt the second row is earlier than the first, so with no
        // slack that query drops it as late.
        Rows byTs = engine.query("SELECT v FROM ticks").output(new Rows());
        Rows byAlt = engine.query("SELECT v FROM ticks USE TIMESTAMP alt").output(new Rows());
        engine.push("ticks", ticks(tick(10, 20, "a", 1), tick(20, 10, "a", 2)));
        engine.close();
        assertEquals(List.of("1", "2"), byTs.data);
        assertEquals(List.of("1"), byAlt.data);
    }

    @Test
    void aStreamJoinedWithItselfGetsTwoCopies() {
        Engine engine = engine();
        CompiledQuery q = engine.query(
                "SELECT a.v AS x, b.v AS y FROM ticks AS a JOIN ticks AS b ON a.symbol = b.symbol WITHIN 1ms");
        assertEquals(List.of("ticks", "ticks"), q.inputStreams());
        Rows out = q.output(new Rows());
        engine.push("ticks", ticks(tick(1, 0, "s", 10), tick(2, 0, "s", 20), tick(9, 0, "t", 30)));
        engine.close();
        assertEquals(List.of("10|10", "10|20", "20|10", "20|20", "30|30"), out.data.stream().sorted().toList());
    }

    @Test
    void theCallersBatchIsNotChangedByTheCopies() {
        Engine engine = engine();
        engine.query("SELECT v FROM ticks").output(new Rows());
        engine.query("SELECT v FROM ticks").output(new Rows());
        Batch b = ticks(tick(1, 0, "a", 7));
        engine.push("ticks", b);
        assertEquals(1, b.count());
        assertEquals(7, b.intColumn(3).values()[0]);
    }

    @Test
    void pooledBatchesAreReleasedOnceEvenWithSeveralReaders() {
        Engine engine = engine();
        Rows a = engine.query("SELECT v FROM ticks").output(new Rows());
        Rows b = engine.query("SELECT v FROM ticks").output(new Rows());
        Rows c = engine.query("SELECT v FROM ticks").output(new Rows());
        BatchPool pool = new BatchPool(TICKS, 4, 2);
        for (int i = 0; i < 5; i++) {
            Batch batch = pool.acquire();
            int r = batch.add(EventKind.INTERVAL, 0, 0);
            batch.longColumn(0).values()[r] = i;
            batch.intColumn(3).values()[r] = i;
            engine.push("ticks", batch);
        }
        engine.close();
        assertEquals(List.of("0", "1", "2", "3", "4"), a.data);
        assertEquals(a.data, b.data);
        assertEquals(a.data, c.data);
        // The last reader gets the batch itself and returns it, so one batch serves every push.
        assertEquals(1, pool.allocated());
    }

    @Test
    void aQueryOnlySeesDataPushedAfterItWasAdded() {
        Engine engine = engine();
        Rows first = engine.query("SELECT v FROM ticks").output(new Rows());
        engine.push("ticks", ticks(tick(1, 0, "a", 1)));
        Rows second = engine.query("SELECT v FROM ticks").output(new Rows());
        engine.push("ticks", ticks(tick(2, 0, "a", 2)));
        engine.close();
        assertEquals(List.of("1", "2"), first.data);
        assertEquals(List.of("2"), second.data);
    }

    @Test
    void aStoppedQueryFlushesAndStopsReceivingWhileOthersContinue() {
        Engine engine = engine();
        CompiledQuery stopped = engine.query("SELECT COUNT(*) AS n FROM ticks GROUP BY TUMBLE(10ms)");
        Rows s = stopped.output(new Rows());
        Rows other = engine.query("SELECT v FROM ticks").output(new Rows());
        engine.push("ticks", ticks(tick(1, 0, "a", 1)));
        engine.stop(stopped);
        assertEquals(1, s.data.size());
        engine.push("ticks", ticks(tick(2, 0, "a", 2)));
        engine.stop(stopped);
        engine.close();
        assertEquals(1, s.data.size());
        assertEquals(List.of("1", "2"), other.data);
    }

    @Test
    void closingEndsOpenWindowsAndIsIdempotent() {
        Engine engine = engine();
        Rows out = engine.query("SELECT COUNT(*) AS n FROM ticks GROUP BY TUMBLE(10ms)").output(new Rows());
        engine.push("ticks", ticks(tick(1, 0, "a", 1), tick(2, 0, "a", 2)));
        assertEquals(List.of(), out.data);
        engine.close();
        engine.close();
        assertEquals(1, out.data.size());
        assertEquals("2", out.data.get(0));
    }

    @Test
    void pushWithNoReadersIsFine() {
        Engine engine = engine();
        engine.push("ticks", ticks(tick(1, 0, "a", 1)));
        engine.close();
    }

    @Test
    void rejectsBadUse() {
        Engine engine = engine();
        assertThrows(IllegalArgumentException.class, () -> engine.push("nope", ticks()));
        Schema other = Schema.builder().addLong("ts").build();
        assertThrows(SchemaException.class, () -> engine.push("ticks", Batch.create(other, 1)));
        assertThrows(IllegalArgumentException.class, () -> engine.register(StreamDef.of("ticks", TICKS, TickUnit.MILLISECONDS)));
        assertThrows(QueryException.class, () -> engine.query("SELECT v FROM missing"));
        engine.close();
        assertThrows(IllegalStateException.class, () -> engine.push("ticks", ticks()));
        assertThrows(IllegalStateException.class, () -> engine.query("SELECT v FROM ticks"));
        assertThrows(IllegalStateException.class, () -> engine.register(StreamDef.of("x", TICKS, TickUnit.MILLISECONDS)));
    }

    private static Engine sideOutputEngine() {
        return new Engine().register(StreamDef.of("ticks", TICKS, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withLatePolicy(LatePolicy.SIDE_OUTPUT)));
    }

    @Test
    void lateRowsGoToEachQuerysOwnSideOutput() {
        Engine engine = sideOutputEngine();
        Rows byTsOut = new Rows();
        Rows byTsLate = new Rows();
        Rows byAltOut = new Rows();
        Rows byAltLate = new Rows();
        CompiledQuery byTs = engine.query("SELECT v FROM ticks");
        byTs.output(byTsOut);
        byTs.lateOutput(byTsLate);
        CompiledQuery byAlt = engine.query("SELECT v FROM ticks USE TIMESTAMP alt");
        byAlt.output(byAltOut);
        byAlt.lateOutput(byAltLate);
        engine.push("ticks", ticks(tick(10, 20, "a", 1), tick(20, 10, "a", 2)));
        engine.close();
        assertEquals(List.of("1", "2"), byTsOut.data);
        assertEquals(List.of(), byTsLate.data);
        assertEquals(List.of("1"), byAltOut.data);
        // Late rows keep the stream's schema: ts, alt, symbol, v.
        assertEquals(List.of("20|10|a|2"), byAltLate.data);
    }

    @Test
    void aSideOutputStreamNeedsALateOutputBeforeData() {
        Engine engine = sideOutputEngine();
        engine.query("SELECT v FROM ticks").output(new Rows());
        assertThrows(IllegalStateException.class, () -> engine.push("ticks", ticks(tick(1, 0, "a", 1))));
    }

    @Test
    void lateOutputByAliasWorksForJoinsAndTheSingleFormRejectsThem() {
        Engine engine = sideOutputEngine();
        CompiledQuery q = engine.query(
                "SELECT a.v AS x FROM ticks AS a JOIN ticks AS b ON a.symbol = b.symbol WITHIN 1ms");
        assertThrows(IllegalStateException.class, () -> q.lateOutput(new Rows()));
        assertThrows(IllegalArgumentException.class, () -> q.lateOutput("zzz", new Rows()));
        Rows late = new Rows();
        q.lateOutput("a", new Rows()).lateOutput("b", late);
        q.output(new Rows());
        engine.push("ticks", ticks(tick(5, 0, "s", 1), tick(2, 0, "s", 2)));
        engine.close();
        assertEquals(List.of("2|0|s|2"), late.data);
    }

    @Test
    void theRowWriterFeedsEveryReadingQuery() {
        Engine engine = new Engine().register(StreamDef.of("ticks", TICKS, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts").withIngest(IngestSettings.defaults().withBatchSize(2)));
        Rows one = engine.query("SELECT symbol, v FROM ticks").output(new Rows());
        Rows two = engine.query("SELECT v FROM ticks").output(new Rows());
        RowWriter w = engine.rows("ticks");
        for (int i = 0; i < 5; i++) {
            w.setLong("ts", i).setObject("symbol", "s" + i).setInt("v", i).append();
        }
        engine.close(); // sends the last, partly filled batch
        assertEquals(List.of("s0|0", "s1|1", "s2|2", "s3|3", "s4|4"), one.data);
        assertEquals(List.of("0", "1", "2", "3", "4"), two.data);
        assertThrows(IllegalArgumentException.class, () -> engine.rows("nope"));
    }

    @Test
    void aWatermarkSendsTheRowsBeforeItAndClosesWindowsWithoutClose() {
        Engine engine = engine();
        Rows out = engine.query("SELECT COUNT(*) AS n FROM ticks GROUP BY TUMBLE(10ms)").output(new Rows());
        RowWriter w = engine.rows("ticks");
        w.setLong("ts", 1).append();
        w.setLong("ts", 3).append();
        assertEquals(List.of(), out.data);
        w.watermark(10);
        assertEquals(List.of("2"), out.data);
        engine.close();
    }

    @Test
    void partlyFilledBatchesWaitWithoutMaxDelay() throws InterruptedException {
        Engine engine = engine();
        Rows out = engine.query("SELECT v FROM ticks").output(new Rows());
        RowWriter w = engine.rows("ticks");
        w.setLong("ts", 1).setInt("v", 1).append();
        w.setLong("ts", 5).setInt("v", 5).append();
        Thread.sleep(150);
        assertEquals(0, out.size());
        engine.close();
        assertEquals(List.of("1", "5"), out.snapshot());
    }

    @Test
    void maxDelaySendsAPartlyFilledBatchWithoutClose() throws InterruptedException {
        Engine engine = engine().maxDelay(Duration.ofMillis(20));
        try {
            Rows out = engine.query("SELECT v FROM ticks").output(new Rows());
            RowWriter w = engine.rows("ticks");
            w.setLong("ts", 1).setInt("v", 1).append();
            w.setLong("ts", 5).setInt("v", 5).append(); // releases row 1: its time is behind the watermark
            assertEventually(() -> out.size() >= 1);
            assertEquals(List.of("1"), out.snapshot());
        } finally {
            engine.close();
        }
    }

    @Test
    void maxDelayDoesNotLoseAHalfBuiltRow() throws InterruptedException {
        Engine engine = engine().maxDelay(Duration.ofMillis(5));
        Rows out = engine.query("SELECT symbol, v FROM ticks").output(new Rows());
        RowWriter w = engine.rows("ticks");
        w.setLong("ts", 1).setObject("symbol", "a").setInt("v", 1).append();
        w.setLong("ts", 2); // half built; several timer ticks pass
        Thread.sleep(100);
        w.setObject("symbol", "b").setInt("v", 2).append();
        engine.close();
        assertEquals(List.of("a|1", "b|2"), out.snapshot());
    }

    @Test
    void aBackgroundFailureIsThrownFromTheNextPushAndClose() throws InterruptedException {
        Engine engine = new Engine().register(StreamDef.of("ticks", TICKS, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withLatePolicy(LatePolicy.FAIL)));
        engine.maxDelay(Duration.ofMillis(5));
        engine.query("SELECT v FROM ticks").output(new Rows());
        RowWriter w = engine.rows("ticks");
        w.setLong("ts", 10).append();
        w.setLong("ts", 1).append(); // late: fails when the timer sends the batch
        IllegalStateException e = null;
        for (int i = 0; i < 200 && e == null; i++) {
            try {
                engine.push("ticks", ticks());
            } catch (IllegalStateException failure) {
                e = failure;
            }
            Thread.sleep(10);
        }
        assertEquals(dev.leat.ingest.LateEventException.class, e.getCause().getClass());
        engine.close();
    }

    @Test
    void maxDelayChecksItsArguments() {
        Engine engine = engine();
        assertThrows(IllegalArgumentException.class, () -> engine.maxDelay(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> engine.maxDelay(Duration.ofMillis(-1)));
        engine.maxDelay(Duration.ofSeconds(1));
        assertThrows(IllegalStateException.class, () -> engine.maxDelay(Duration.ofSeconds(1)));
        engine.close();
        assertThrows(IllegalStateException.class, () -> engine.maxDelay(Duration.ofSeconds(1)));
    }

    private static void assertEventually(java.util.function.BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 300 && !condition.getAsBoolean(); i++) {
            Thread.sleep(10);
        }
        org.junit.jupiter.api.Assertions.assertTrue(condition.getAsBoolean(), "condition not met in 3 s");
    }

    @Test
    void rowHandlersSeeResultsAndLateRowsWithoutAnyBatchHandling() {
        Engine engine = sideOutputEngine();
        List<String> out = new ArrayList<>();
        List<String> late = new ArrayList<>();
        List<Long> watermarks = new ArrayList<>();
        engine.query("SELECT symbol, v FROM ticks WHERE v > 1")
                .onRow(new RowHandler() {
                    @Override
                    public void onRow(Row row) {
                        out.add(row.getString("symbol") + row.getInt("v"));
                    }

                    @Override
                    public void onWatermark(long time) {
                        watermarks.add(time);
                    }
                })
                .onLateRow(row -> late.add(row.getString("symbol") + row.getLong("ts")));
        RowWriter w = engine.rows("ticks");
        w.setLong("ts", 10).setObject("symbol", "a").setInt("v", 1).append();
        w.setLong("ts", 11).setObject("symbol", "b").setInt("v", 2).append();
        w.setLong("ts", 3).setObject("symbol", "c").setInt("v", 3).append(); // late
        engine.close();
        assertEquals(List.of("b2"), out);
        assertEquals(List.of("c3"), late);
        assertEquals(Long.MAX_VALUE, watermarks.get(watermarks.size() - 1));
    }

    @Test
    void lateRowHandlersByAliasAndArgumentChecks() {
        Engine engine = sideOutputEngine();
        CompiledQuery q = engine.query(
                "SELECT a.v AS x FROM ticks AS a JOIN ticks AS b ON a.symbol = b.symbol WITHIN 1ms");
        assertThrows(IllegalStateException.class, () -> q.onLateRow(row -> {}));
        assertThrows(IllegalArgumentException.class, () -> q.onLateRow("zzz", row -> {}));
        assertThrows(IllegalArgumentException.class, () -> q.onRow(null));
        List<String> late = new ArrayList<>();
        q.onLateRow("a", row -> {}).onLateRow("b", row -> late.add("b" + row.getLong("ts")));
        q.onRow(row -> {});
        RowWriter w = engine.rows("ticks");
        w.setLong("ts", 9).setObject("symbol", "s").append();
        w.setLong("ts", 2).setObject("symbol", "s").append();
        engine.close();
        assertEquals(List.of("b2"), late);
    }

    private record TickRow(long ts, long alt, String symbol, int v) {}

    private record Wrong(long ts, String symbol) {}

    @Test
    void aStreamCanBeRegisteredFromARecordAndWrittenWithRecords() {
        StreamDef def = StreamDef.of("ticks", TickRow.class, TickUnit.MILLISECONDS);
        assertEquals(TICKS, def.schema());
        Engine engine = new Engine().register(def.withDefaultTimeColumn("ts"));
        List<String> out = new ArrayList<>();
        engine.query("SELECT symbol, v FROM ticks WHERE v > 1")
                .onRow(row -> out.add(row.getString("symbol") + row.getInt("v")));
        RecordWriter<TickRow> w = engine.writer("ticks", TickRow.class);
        w.append(new TickRow(1, 0, "a", 1));
        w.append(new TickRow(2, 0, "b", 2));
        w.append(new TickRow(3, 0, "c", 3));
        engine.close();
        assertEquals(List.of("b2", "c3"), out);
    }

    @Test
    void aRecordWriterMustMatchTheStream() {
        Engine engine = engine();
        assertThrows(SchemaException.class, () -> engine.writer("ticks", Wrong.class));
        assertThrows(IllegalArgumentException.class, () -> engine.writer("nope", TickRow.class));
        assertEquals(TICKS, Schema.of(TickRow.class));
    }

    @Test
    void aQueryWithNoOutputFailsWithAMessageThatSaysWhatToDo() {
        Engine engine = engine();
        engine.query("SELECT v FROM ticks"); // forgot onRow
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> engine.push("ticks", ticks(tick(1, 0, "a", 1), tick(2, 0, "a", 2))));
        assertEquals(true, e.getMessage().contains("onRow"), e.getMessage());
    }
}
