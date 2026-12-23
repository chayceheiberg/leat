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
package dev.leat.ingest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RecordWriterTest {

    // Not public on purpose: the writer must still be able to read it.
    private record Tick(long ts, String symbol, double price, int qty, boolean buy) {}

    private record Other(long ts, String symbol) {}

    private static final class Sink {
        final List<String> rows = new ArrayList<>();
        final Ingest ingest;

        Sink() {
            ingest = new Ingest(Schema.of(Tick.class), "ts", IngestSettings.defaults());
            ingest.connect(batch -> {
                for (int r = 0; r < batch.count(); r++) {
                    if (batch.kind(r) == EventKind.WATERMARK) {
                        rows.add("W" + batch.syncTimes()[r]);
                    } else {
                        rows.add(batch.longColumn(0).values()[r] + "/" + batch.objectColumn(1).values()[r] + "/"
                                + batch.doubleColumn(2).values()[r] + "/" + batch.intColumn(3).values()[r] + "/"
                                + batch.booleanColumn(4).values()[r]);
                    }
                }
                batch.release();
            });
        }
    }

    private static List<String> data(Sink sink) {
        return sink.rows.stream().filter(r -> !r.startsWith("W")).toList();
    }

    @Test
    void writesEveryComponentOfEachRecord() {
        Sink sink = new Sink();
        RecordWriter<Tick> w = RecordWriter.of(sink.ingest.rows(), Tick.class);
        w.append(new Tick(1, "ACME", 10.5, 7, true));
        w.append(new Tick(2, "ZED", 0.25, -3, false));
        sink.ingest.close();
        assertEquals(List.of("1/ACME/10.5/7/true", "W2", "2/ZED/0.25/-3/false", "W" + Long.MAX_VALUE), sink.rows);
    }

    @Test
    void aNullObjectComponentIsWrittenAsNull() {
        Sink sink = new Sink();
        RecordWriter<Tick> w = RecordWriter.of(sink.ingest.rows(), Tick.class);
        w.append(new Tick(1, null, 1, 1, false));
        sink.ingest.close();
        assertEquals(List.of("1/null/1.0/1/false"), data(sink));
    }

    @Test
    void rowsAfterAFullBatchAreNotMixedWithStaleValues() {
        Schema schema = Schema.of(Tick.class);
        Ingest in = new Ingest(schema, "ts", IngestSettings.defaults().withBatchSize(2));
        List<Long> qty = new ArrayList<>();
        in.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) != EventKind.WATERMARK) {
                    qty.add((long) batch.intColumn(3).values()[r]);
                }
            }
            batch.release();
        });
        RecordWriter<Tick> w = RecordWriter.of(in.rows(), Tick.class);
        for (int i = 0; i < 9; i++) {
            w.append(new Tick(i, "s", 0, i * 10, false));
        }
        in.close();
        assertEquals(List.of(0L, 10L, 20L, 30L, 40L, 50L, 60L, 70L, 80L), qty);
    }

    @Test
    void writesWatermarks() {
        Sink sink = new Sink();
        RecordWriter<Tick> w = RecordWriter.of(sink.ingest.rows(), Tick.class);
        w.append(new Tick(1, "a", 1, 1, true));
        w.watermark(5);
        assertEquals(List.of("1/a/1.0/1/true", "W5"), sink.rows);
    }

    @Test
    void rejectsARecordThatIsNotTheWritersSchemaAndANullRecord() {
        Sink sink = new Sink();
        SchemaException e = assertThrows(SchemaException.class, () -> RecordWriter.of(sink.ingest.rows(), Other.class));
        assertEquals(true, e.getMessage().contains("Other") && e.getMessage().contains("Tick") == false);
        RecordWriter<Tick> w = RecordWriter.of(sink.ingest.rows(), Tick.class);
        assertThrows(NullPointerException.class, () -> w.append(null));
        assertThrows(NullPointerException.class, () -> RecordWriter.of(null, Tick.class));
    }

    @Test
    void aFailedAppendLeavesNoHalfBuiltRow() {
        Sink sink = new Sink();
        RecordWriter<Tick> w = RecordWriter.of(sink.ingest.rows(), Tick.class);
        assertThrows(NullPointerException.class, () -> w.append(null));
        w.append(new Tick(1, "a", 2, 3, true));
        sink.ingest.close();
        assertEquals(List.of("1/a/2.0/3/true"), data(sink));
    }
}
