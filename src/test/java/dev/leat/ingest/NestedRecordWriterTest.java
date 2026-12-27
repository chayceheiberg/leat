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
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.NonNull;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Writing records that contain records. */
class NestedRecordWriterTest {

    // Not public on purpose: the writer must still be able to read them.
    private record Venue(String name, String country) {}

    private record Trade(long ts, Venue venue, double price) {}

    private record Inner(String s, double d) {}

    private record Mid(Inner inner, int n) {}

    private record Outer(long ts, Mid mid, boolean flag) {}

    private record Strict(long ts, @NonNull Venue venue, double price) {}

    private record Both(long ts, Venue a, Venue b) {}

    /** Collects each row as its cells joined by '/', with NULL for a null cell. */
    private static final class Capture {
        final List<String> rows = new ArrayList<>();
        final Ingest ingest;

        Capture(Schema schema) {
            ingest = new Ingest(schema, "ts", IngestSettings.defaults());
            ingest.connect(batch -> {
                for (int r = 0; r < batch.count(); r++) {
                    if (batch.kind(r) == EventKind.WATERMARK) {
                        continue;
                    }
                    StringBuilder sb = new StringBuilder();
                    for (int c = 0; c < schema.size(); c++) {
                        Object v = batch.column(c).isNull(r) ? "NULL" : switch (schema.type(c)) {
                            case LONG -> batch.longColumn(c).values()[r];
                            case INT -> batch.intColumn(c).values()[r];
                            case DOUBLE -> batch.doubleColumn(c).values()[r];
                            case BOOLEAN -> batch.booleanColumn(c).values()[r];
                            case OBJECT -> batch.objectColumn(c).values()[r];
                        };
                        sb.append(c > 0 ? "/" : "").append(v);
                    }
                    rows.add(sb.toString());
                }
                batch.release();
            });
        }
    }

    @Test
    void writesTheFieldsOfANestedRecordIntoItsFlattenedColumns() {
        Capture c = new Capture(Schema.of(Trade.class));
        RecordWriter<Trade> w = RecordWriter.of(c.ingest.rows(), Trade.class);
        w.append(new Trade(1, new Venue("NYSE", "US"), 10.5));
        w.append(new Trade(2, new Venue("LSE", "UK"), 20.0));
        c.ingest.close();
        assertEquals(List.of("1/NYSE/US/10.5", "2/LSE/UK/20.0"), c.rows);
    }

    @Test
    void aNullRecordWritesNullIntoEveryColumnItOwns() {
        Capture c = new Capture(Schema.of(Trade.class));
        RecordWriter<Trade> w = RecordWriter.of(c.ingest.rows(), Trade.class);
        w.append(new Trade(1, null, 10.5));
        w.append(new Trade(2, new Venue("LSE", "UK"), 20.0));
        c.ingest.close();
        assertEquals(List.of("1/NULL/NULL/10.5", "2/LSE/UK/20.0"), c.rows);
    }

    @Test
    void aNullFieldInsideAPresentRecordIsOnlyThatFieldNull() {
        Capture c = new Capture(Schema.of(Trade.class));
        RecordWriter<Trade> w = RecordWriter.of(c.ingest.rows(), Trade.class);
        w.append(new Trade(1, new Venue(null, "US"), 1));
        c.ingest.close();
        assertEquals(List.of("1/NULL/US/1.0"), c.rows);
    }

    @Test
    void deepNestingWritesEveryLevelInOrder() {
        Capture c = new Capture(Schema.of(Outer.class));
        RecordWriter<Outer> w = RecordWriter.of(c.ingest.rows(), Outer.class);
        w.append(new Outer(1, new Mid(new Inner("x", 2.5), 7), true));
        c.ingest.close();
        assertEquals(List.of("1/x/2.5/7/true"), c.rows);
    }

    @Test
    void aNullInTheMiddleOfAChainNullsOnlyWhatIsBelowIt() {
        Capture c = new Capture(Schema.of(Outer.class));
        RecordWriter<Outer> w = RecordWriter.of(c.ingest.rows(), Outer.class);
        w.append(new Outer(1, new Mid(null, 7), true));
        w.append(new Outer(2, null, false));
        w.append(new Outer(3, new Mid(new Inner("y", 1.0), 8), false));
        c.ingest.close();
        assertEquals(List.of("1/NULL/NULL/7/true", "2/NULL/NULL/NULL/false", "3/y/1.0/8/false"), c.rows);
    }

    @Test
    void severalNestedRecordsInOneRecordFillTheirOwnColumns() {
        Capture c = new Capture(Schema.of(Both.class));
        RecordWriter<Both> w = RecordWriter.of(c.ingest.rows(), Both.class);
        w.append(new Both(1, new Venue("a", "A"), null));
        w.append(new Both(2, null, new Venue("b", "B")));
        c.ingest.close();
        assertEquals(List.of("1/a/A/NULL/NULL", "2/NULL/NULL/b/B"), c.rows);
    }

    @Test
    void aNullValueIsNotCarriedOverFromTheRowBefore() {
        Capture c = new Capture(Schema.of(Trade.class));
        RecordWriter<Trade> w = RecordWriter.of(c.ingest.rows(), Trade.class);
        w.append(new Trade(1, null, 1));
        w.append(new Trade(2, new Venue("V", "C"), 2));
        w.append(new Trade(3, null, 3));
        c.ingest.close();
        assertEquals(List.of("1/NULL/NULL/1.0", "2/V/C/2.0", "3/NULL/NULL/3.0"), c.rows);
    }

    @Test
    void aNullForANonNullRecordIsRejectedWithItsNameAndLeavesNothingBehind() {
        Capture c = new Capture(Schema.of(Strict.class));
        RecordWriter<Strict> w = RecordWriter.of(c.ingest.rows(), Strict.class);
        SchemaException e = assertThrows(SchemaException.class, () -> w.append(new Strict(1, null, 5)));
        assertTrue(e.getMessage().contains("'venue'") && e.getMessage().contains("not nullable"), e.getMessage());
        w.append(new Strict(2, new Venue("V", "C"), 6));
        c.ingest.close();
        assertEquals(List.of("2/V/C/6.0"), c.rows);
    }

    @Test
    void aWriterForARecordWhoseColumnsDoNotMatchTheStreamIsStillRejected() {
        Capture c = new Capture(Schema.of(Trade.class));
        assertThrows(SchemaException.class, () -> RecordWriter.of(c.ingest.rows(), Both.class));
    }
}
