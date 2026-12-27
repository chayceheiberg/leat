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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.LatePolicy;
import dev.leat.ingest.RecordWriter;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The checks a restore makes, the error codes, and how checkpointing treats the engine. */
class CheckpointErrorsTest {

    record Tick(long ts, String sym, double price) {}

    record Other(long ts, String sym, long price) {}

    record Wide(long ts, long alt, String sym, double price, CharSequence note) {}

    record WideNullable(long ts, long alt, String sym, Double price, CharSequence note) {}

    record WideObject(long ts, long alt, String sym, double price, Object note) {}

    record WithList(long ts, List<String> tags) {}

    private static final String SUM = "SELECT sym, SUM(price) AS s FROM t GROUP BY sym, TUMBLE(10ms)";
    private static final String COUNT = "SELECT COUNT(*) AS n FROM t GROUP BY TUMBLE(10ms)";

    private static StreamDef def() {
        return StreamDef.of("t", Tick.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
    }

    private static Engine engine(StreamDef def, String... sqls) {
        Engine e = new Engine().register(def);
        for (String sql : sqls) {
            e.query(sql).onRow(r -> { });
        }
        return e;
    }

    private static byte[] checkpoint(Engine e) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        e.checkpoint(out);
        return out.toByteArray();
    }

    private static CheckpointException restoreFails(Engine e, byte[] bytes) {
        return assertThrows(CheckpointException.class, () -> e.restore(new ByteArrayInputStream(bytes)));
    }

    private static byte[] sample() throws IOException {
        Engine e = engine(def(), SUM);
        RecordWriter<Tick> w = e.writer("t", Tick.class);
        w.append(new Tick(1, "a", 1));
        return checkpoint(e);
    }

    // ---- C301: the checkpoint does not match this engine

    @Test
    void aDifferentQueryIsRefusedAndTheMessageShowsBoth() throws IOException {
        byte[] bytes = sample();
        CheckpointException e = restoreFails(engine(def(), "SELECT sym, MAX(price) AS s FROM t GROUP BY sym, TUMBLE(10ms)"), bytes);
        assertEquals("C301", e.code());
        assertTrue(e.getMessage().contains("SUM(price)") && e.getMessage().contains("MAX(price)"), e.getMessage());
    }

    @Test
    void theQueryTextMustMatchExactlyEvenInSpacingAndKeywordCase() throws IOException {
        byte[] bytes = sample();
        assertEquals("C301", restoreFails(engine(def(), SUM.replace("SELECT", "select")), bytes).code());
        assertEquals("C301", restoreFails(engine(def(), SUM + " "), bytes).code());
        assertEquals("C301", restoreFails(engine(def(), SUM.replace("sym, SUM", "sym,  SUM")), bytes).code());
    }

    @Test
    void anExtraOrMissingQueryIsRefused() throws IOException {
        byte[] bytes = sample();
        CheckpointException more = restoreFails(engine(def(), SUM, COUNT), bytes);
        assertEquals("C301", more.code());
        assertTrue(more.getMessage().contains(COUNT), more.getMessage());
        CheckpointException fewer = restoreFails(engine(def()), bytes);
        assertEquals("C301", fewer.code());
        assertTrue(fewer.getMessage().contains(SUM), fewer.getMessage());
    }

    @Test
    void queriesInADifferentOrderAreRefused() throws IOException {
        Engine e = engine(def(), SUM, COUNT);
        byte[] bytes = checkpoint(e);
        assertEquals("C301", restoreFails(engine(def(), COUNT, SUM), bytes).code());
        assertDoesNotThrow(() -> engine(def(), SUM, COUNT).restore(new ByteArrayInputStream(bytes)));
    }

    @Test
    void aStoppedQueryIsNotPartOfTheCheckpoint() throws IOException {
        Engine e = new Engine().register(def());
        CompiledQuery first = e.query(SUM);
        first.onRow(r -> { });
        e.query(COUNT).onRow(r -> { });
        e.stop(first);
        byte[] bytes = checkpoint(e);
        assertDoesNotThrow(() -> engine(def(), COUNT).restore(new ByteArrayInputStream(bytes)));
        assertEquals("C301", restoreFails(engine(def(), SUM, COUNT), bytes).code());
    }

    @Test
    void aDifferentStreamDefinitionIsRefusedWhicheverPartDiffers() throws IOException {
        StreamDef base = StreamDef.of("t", Wide.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
        byte[] bytes = checkpoint(engine(base, SUM));
        assertDoesNotThrow(() -> engine(base, SUM).restore(new ByteArrayInputStream(bytes)));
        List<StreamDef> different = List.of(
                StreamDef.of("t", Other.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"),
                StreamDef.of("t", WideNullable.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"),
                StreamDef.of("t", WideObject.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"),
                StreamDef.of("t", Wide.class, TickUnit.MICROSECONDS).withDefaultTimeColumn("ts"),
                StreamDef.of("t", Wide.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("alt"),
                base.withIngest(IngestSettings.defaults().withSlack(5)),
                base.withIngest(IngestSettings.defaults().withLatePolicy(LatePolicy.FAIL)));
        for (StreamDef d : different) {
            CheckpointException e = restoreFails(engine(d, SUM), bytes);
            assertEquals("C301", e.code(), d.toString());
            assertTrue(e.getMessage().contains("stream 't'"), e.getMessage());
        }
    }

    @Test
    void aDifferentColumnIsNamedInTheMessage() throws IOException {
        CheckpointException e = restoreFails(
                engine(StreamDef.of("t", Other.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"),
                        "SELECT sym, SUM(price) AS s FROM t GROUP BY sym, TUMBLE(10ms)"), sample());
        assertTrue(e.getMessage().contains("price DOUBLE") && e.getMessage().contains("price LONG"), e.getMessage());
    }

    @Test
    void aStreamThatIsAddedOrMissingOrRenamedIsRefused() throws IOException {
        byte[] bytes = sample();
        Engine extra = engine(def(), SUM).register(StreamDef.of("u", Tick.class, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts"));
        assertEquals("C301", restoreFails(extra, bytes).code());
        Engine renamed = new Engine().register(StreamDef.of("x", Tick.class, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts"));
        renamed.query("SELECT sym, SUM(price) AS s FROM x GROUP BY sym, TUMBLE(10ms)").onRow(r -> { });
        assertEquals("C301", restoreFails(renamed, bytes).code());
    }

    @Test
    void theOrderStreamsWereRegisteredInDoesNotMatter() throws IOException {
        // "Aa" and "BB" have the same hash code, so a hash map keeps them in the order they were added.
        assertEquals("Aa".hashCode(), "BB".hashCode());
        StreamDef aa = StreamDef.of("Aa", Tick.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
        StreamDef bb = StreamDef.of("BB", Tick.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
        Engine a = new Engine().register(aa).register(bb);
        byte[] bytes = checkpoint(a);
        Engine b = new Engine().register(bb).register(aa);
        assertDoesNotThrow(() -> b.restore(new ByteArrayInputStream(bytes)));
    }

    @Test
    void theBatchSizeNeedNotMatch() throws IOException {
        byte[] bytes = sample();
        StreamDef other = def().withIngest(IngestSettings.defaults().withBatchSize(5));
        assertDoesNotThrow(() -> engine(other, SUM).restore(new ByteArrayInputStream(bytes)));
    }

    // ---- C302: not a checkpoint, or damaged

    @Test
    void thingsThatAreNotCheckpointsAreRefused() throws IOException {
        for (byte[] junk : List.of(new byte[0], new byte[] {1, 2, 3}, "LEATCKPT".getBytes(), new byte[100],
                "this is some text that is long enough to be a checkpoint header".getBytes())) {
            CheckpointException e = restoreFails(engine(def(), SUM), junk);
            assertEquals("C302", e.code(), new String(junk));
            assertTrue(e.getMessage().contains("not a Leat checkpoint"), e.getMessage());
        }
    }

    @Test
    void anyFlippedByteIsCaught() throws IOException {
        byte[] bytes = sample();
        for (int i = 0; i < bytes.length; i++) {
            byte[] bad = bytes.clone();
            bad[i] ^= 0x10;
            CheckpointException e = restoreFails(engine(def(), SUM), bad);
            assertEquals("C302", e.code(), "byte " + i);
        }
    }

    @Test
    void anyTruncationIsCaught() throws IOException {
        byte[] bytes = sample();
        for (int cut = 0; cut < bytes.length; cut++) {
            assertEquals("C302", restoreFails(engine(def(), SUM), java.util.Arrays.copyOf(bytes, cut)).code(), "cut " + cut);
        }
    }

    @Test
    void extraBytesAtTheEndAreCaught() throws IOException {
        byte[] bytes = sample();
        byte[] longer = java.util.Arrays.copyOf(bytes, bytes.length + 1);
        assertEquals("C302", restoreFails(engine(def(), SUM), longer).code());
    }

    @Test
    void aNewerFormatVersionIsNamed() throws IOException {
        byte[] bytes = sample();
        bytes[11] = 2;
        CheckpointException e = restoreFails(engine(def(), SUM), bytes);
        assertEquals("C302", e.code());
        assertTrue(e.getMessage().contains("version 2"), e.getMessage());
    }

    @Test
    void aRefusedCheckpointLeavesTheEngineExactlyAsItWas() throws IOException {
        byte[] good = sample();
        byte[] bad = good.clone();
        bad[bad.length / 2] ^= 1;
        Engine e = engine(def(), SUM);
        assertEquals("C302", restoreFails(e, bad).code());
        assertEquals("C301", restoreFails(engine(def(), COUNT), good).code());
        // Still fresh: the good checkpoint loads, and the engine takes data.
        assertDoesNotThrow(() -> e.restore(new ByteArrayInputStream(good)));
        RecordWriter<Tick> w = e.writer("t", Tick.class);
        w.append(new Tick(2, "a", 2));
        e.close();
    }

    // ---- a checkpoint that passes the checksum but is not what this version expects

    /** Returns {@code data} with its checksum recomputed, as if the contents had been written that way. */
    private static byte[] withValidChecksum(byte[] data) {
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(data, 0, data.length - 4);
        int value = (int) crc.getValue();
        byte[] out = data.clone();
        for (int i = 0; i < 4; i++) {
            out[data.length - 4 + i] = (byte) (value >>> (24 - 8 * i));
        }
        return out;
    }

    /** Returns where {@code text} last occurs, so the header's description of a stream is not found first. */
    private static int indexOf(byte[] data, String text) {
        byte[] pattern = text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        outer:
        for (int i = data.length - pattern.length; i >= 0; i--) {
            for (int j = 0; j < pattern.length; j++) {
                if (data[i + j] != pattern[j]) {
                    continue outer;
                }
            }
            return i;
        }
        throw new AssertionError(text + " is not in the checkpoint");
    }

    @Test
    void aSectionOfAnotherKindIsRefused() throws IOException {
        byte[] forged = sample();
        forged[indexOf(forged, "ingest") + 5] = 'x';
        CheckpointException e = restoreFails(engine(def(), SUM), withValidChecksum(forged));
        assertEquals("C302", e.code());
        assertTrue(e.getMessage().contains("not laid out"), e.getMessage());
    }

    @Test
    void bytesAfterTheLastSectionAreRefused() throws IOException {
        byte[] data = sample();
        byte[] longer = java.util.Arrays.copyOf(data, data.length + 3);
        System.arraycopy(data, data.length - 4, longer, data.length - 1, 4);
        CheckpointException e = restoreFails(engine(def(), SUM), withValidChecksum(longer));
        assertEquals("C302", e.code());
        assertTrue(e.getMessage().contains("unexpected bytes"), e.getMessage());
    }

    @Test
    void aSectionWithBytesLeftOverIsRefused() throws IOException {
        byte[] data = sample();
        // Grow the last section by one byte that its reader will not use.
        int at = indexOf(data, "fixed-window-aggregate") + "fixed-window-aggregate".length();
        byte[] grown = new byte[data.length + 1];
        System.arraycopy(data, 0, grown, 0, data.length - 4);
        System.arraycopy(data, data.length - 4, grown, data.length - 3, 4);
        grown[at + 3]++;
        CheckpointException e = restoreFails(engine(def(), SUM), withValidChecksum(grown));
        assertEquals("C302", e.code());
        assertTrue(e.getMessage().contains("did not read"), e.getMessage());
    }

    @Test
    void aNegativeSectionLengthIsRefused() throws IOException {
        byte[] forged = sample();
        int at = indexOf(forged, "ingest") + "ingest".length();
        for (int i = 0; i < 4; i++) {
            forged[at + i] = (byte) 0xff;
        }
        CheckpointException e = restoreFails(engine(def(), SUM), withValidChecksum(forged));
        assertEquals("C302", e.code());
    }

    @Test
    void aSectionCutShortIsRefusedAsDamaged() throws IOException {
        byte[] forged = sample();
        int at = indexOf(forged, "ingest") + "ingest".length();
        forged[at + 3]--;
        CheckpointException e = restoreFails(engine(def(), SUM), withValidChecksum(forged));
        assertEquals("C302", e.code());
    }

    enum Color { RED, GREEN }

    record Colored(long ts, Color color) {}

    private static byte[] coloredSample() throws IOException {
        StreamDef def = StreamDef.of("t", Colored.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withSlack(50));
        Engine e = new Engine().register(def);
        e.query("SELECT ts FROM t").onRow(r -> { });
        e.writer("t", Colored.class).append(new Colored(1, Color.RED));
        return checkpoint(e);
    }

    private static Engine coloredEngine() {
        StreamDef def = StreamDef.of("t", Colored.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withSlack(50));
        Engine e = new Engine().register(def);
        e.query("SELECT ts FROM t").onRow(r -> { });
        return e;
    }

    @Test
    void anEnumConstantThatNoLongerExistsIsAMismatch() throws IOException {
        byte[] data = coloredSample();
        assertDoesNotThrow(() -> coloredEngine().restore(new ByteArrayInputStream(data)));
        byte[] forged = data.clone();
        forged[indexOf(forged, "RED") + 2] = 'X';
        CheckpointException e = restoreFails(coloredEngine(), withValidChecksum(forged));
        assertEquals("C301", e.code());
        assertTrue(e.getMessage().contains("REX"), e.getMessage());
    }

    @Test
    void aValueWithAnUnknownTagIsDamage() throws IOException {
        byte[] data = coloredSample();
        // The enum value is a tag byte (13), then its class name; change the tag.
        int at = indexOf(data, Color.class.getName()) - 5;
        assertEquals(13, data[at]);
        byte[] forged = data.clone();
        forged[at] = 99;
        CheckpointException e = restoreFails(coloredEngine(), withValidChecksum(forged));
        assertEquals("C302", e.code());
        assertTrue(e.getMessage().contains("99"), e.getMessage());
    }

    // ---- C303: a value that cannot be saved

    @Test
    void aValueOfAnUnsupportedClassIsRefusedByColumnNameAndNothingIsWritten() throws IOException {
        StreamDef def = StreamDef.of("t", WithList.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withSlack(50));
        Engine e = new Engine().register(def);
        e.query("SELECT ts FROM t").onRow(r -> { });
        RecordWriter<WithList> w = e.writer("t", WithList.class);
        w.append(new WithList(1, List.of("x")));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CheckpointException ex = assertThrows(CheckpointException.class, () -> e.checkpoint(out));
        assertEquals("C303", ex.code());
        assertTrue(ex.getMessage().contains("'tags'") && ex.getMessage().contains("SELECT ts FROM t"), ex.getMessage());
        assertEquals(0, out.size());
        // The engine is unharmed.
        w.append(new WithList(100, null));
        e.close();
    }

    @Test
    void anUnsupportedColumnIsNotAProblemWhileNoRowIsHeldBack() throws IOException {
        StreamDef def = StreamDef.of("t", WithList.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts");
        Engine e = new Engine().register(def);
        e.query("SELECT ts FROM t").onRow(r -> { });
        assertDoesNotThrow(() -> checkpoint(e), "no data yet");
        RecordWriter<WithList> w = e.writer("t", WithList.class);
        w.append(new WithList(1, List.of("x")));
        // The row with the latest time is held until time moves past it; a producer watermark does that.
        w.watermark(10);
        assertDoesNotThrow(() -> checkpoint(e), "the row has been released");
    }

    // ---- C304: only a fresh engine can be restored

    @Test
    void anEngineThatAlreadyReceivedDataCannotBeRestored() throws IOException {
        byte[] bytes = sample();
        StreamDef def = def().withIngest(IngestSettings.defaults().withBatchSize(1));
        Engine e = engine(def, SUM);
        e.writer("t", Tick.class).append(new Tick(1, "a", 1));
        CheckpointException ex = restoreFails(e, bytes);
        assertEquals("C304", ex.code());
    }

    @Test
    void anEngineCanBeRestoredOnlyOnce() throws IOException {
        byte[] bytes = sample();
        Engine e = engine(def(), SUM);
        e.restore(new ByteArrayInputStream(bytes));
        assertEquals("C304", restoreFails(e, bytes).code());
    }

    // ---- C305: operators that cannot be checkpointed yet

    @Test
    void aSessionWindowAndAJoinAreRefusedWithTheirQuery() {
        String session = "SELECT sym, COUNT(*) AS n FROM t GROUP BY sym, SESSION(5ms)";
        CheckpointException s = assertThrows(CheckpointException.class, () -> checkpoint(engine(def(), SUM, session)));
        assertEquals("C305", s.code());
        assertTrue(s.getMessage().contains(session) && s.getMessage().contains("SESSION"), s.getMessage());
        Engine joined = new Engine().register(def()).register(StreamDef.of("u", Tick.class, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("ts"));
        String join = "SELECT t.sym FROM t JOIN u ON t.sym = u.sym WITHIN 5ms";
        joined.query(join).onRow(r -> { });
        CheckpointException j = assertThrows(CheckpointException.class, () -> checkpoint(joined));
        assertEquals("C305", j.code());
        assertTrue(j.getMessage().contains("join"), j.getMessage());
    }

    // ---- how the engine and the streams are treated

    private static final class Recording extends OutputStream {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        boolean flushed;
        boolean closed;

        @Override
        public void write(int b) {
            bytes.write(b);
        }

        @Override
        public void flush() {
            flushed = true;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    @Test
    void theCheckpointStreamIsFlushedButNotClosed() throws IOException {
        Recording out = new Recording();
        engine(def(), SUM).checkpoint(out);
        assertTrue(out.flushed);
        assertEquals(false, out.closed);
        assertTrue(out.bytes.size() > 0);
    }

    @Test
    void aFailingOutputStreamFailsTheCheckpointButNotTheEngine() throws IOException {
        Engine e = engine(def(), SUM);
        OutputStream broken = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("disk full");
            }
        };
        IOException ex = assertThrows(IOException.class, () -> e.checkpoint(broken));
        assertEquals("disk full", ex.getMessage());
        assertDoesNotThrow(() -> checkpoint(e));
    }

    @Test
    void aFailingInputStreamFailsTheRestoreAndLeavesTheEngineFresh() throws IOException {
        byte[] bytes = sample();
        Engine e = engine(def(), SUM);
        InputStream broken = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("gone");
            }
        };
        assertThrows(IOException.class, () -> e.restore(broken));
        assertDoesNotThrow(() -> e.restore(new ByteArrayInputStream(bytes)));
    }

    @Test
    void aClosedEngineCannotBeCheckpointedOrRestored() throws IOException {
        byte[] bytes = sample();
        Engine e = engine(def(), SUM);
        e.close();
        assertThrows(IllegalStateException.class, () -> e.checkpoint(new ByteArrayOutputStream()));
        assertThrows(IllegalStateException.class, () -> e.restore(new ByteArrayInputStream(bytes)));
    }

    @Test
    void nullStreamsAreRejected() {
        Engine e = engine(def(), SUM);
        assertThrows(NullPointerException.class, () -> e.checkpoint(null));
        assertThrows(NullPointerException.class, () -> e.restore(null));
    }

    @Test
    void checkpointingTwiceInARowGivesTheSameBytes() throws IOException {
        Engine e = engine(def(), SUM);
        e.writer("t", Tick.class).append(new Tick(1, "a", 1));
        assertArrayEquals(checkpoint(e), checkpoint(e));
    }

    @Test
    void checkpointingDoesNotChangeWhatTheEngineProducesAfterwards() throws IOException {
        List<String> plain = new ArrayList<>();
        List<String> with = new ArrayList<>();
        for (boolean checkpoints : new boolean[] {false, true}) {
            Engine e = new Engine().register(def());
            List<String> into = checkpoints ? with : plain;
            e.query(SUM).onRow(r -> into.add(r.getString("sym") + "/" + r.getDouble("s")));
            RecordWriter<Tick> w = e.writer("t", Tick.class);
            for (int i = 0; i < 100; i++) {
                w.append(new Tick(i, "k" + (i % 3), i));
                if (checkpoints && i % 10 == 0) {
                    checkpoint(e);
                }
            }
            e.close();
        }
        assertEquals(plain, with);
    }

    @Test
    void checkpointingWhileTheDelayTimerRunsDoesNotDeadlock() {
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
            Engine e = engine(def(), SUM).maxDelay(Duration.ofMillis(2));
            RecordWriter<Tick> w = e.writer("t", Tick.class);
            for (int i = 0; i < 300; i++) {
                w.append(new Tick(i, "a", i));
                if (i % 5 == 0) {
                    checkpoint(e);
                }
            }
            e.close();
        });
    }
}
