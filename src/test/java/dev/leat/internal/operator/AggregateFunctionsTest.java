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
package dev.leat.internal.operator;

import dev.leat.batch.Batch;
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.operator.Operator;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests of avg and string min/max, which all three window types share. */
class AggregateFunctionsTest {

    private static final Schema S = Schema.builder()
            .addLong("ts").addObject("name", String.class).addInt("i").addLong("l").addDouble("d")
            .addBoolean("flag").addObject("other", Object.class).build();

    private static final class Recorder implements Receiver {
        final List<String> rows = new ArrayList<>();

        @Override
        public void onBatch(Batch b) {
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) == EventKind.WATERMARK) {
                    continue;
                }
                StringBuilder sb = new StringBuilder();
                for (int c = 0; c < b.schema().size() - 2; c++) {
                    if (c > 0) {
                        sb.append('|');
                    }
                    sb.append(switch (b.schema().type(c)) {
                        case LONG -> b.longColumn(c).values()[r];
                        case INT -> b.intColumn(c).values()[r];
                        case DOUBLE -> b.doubleColumn(c).values()[r];
                        case BOOLEAN -> b.booleanColumn(c).values()[r];
                        case OBJECT -> b.objectColumn(c).values()[r];
                    });
                }
                rows.add(sb.toString());
            }
            b.release();
        }
    }

    /** Rows are (time, name, i, l, d). */
    private static Batch events(Object... rows) {
        Batch b = Batch.create(S, rows.length / 5 + 4);
        for (int i = 0; i + 4 < rows.length; i += 5) {
            long t = ((Number) rows[i]).longValue();
            int row = b.add(EventKind.INTERVAL, t, t + 1);
            b.longColumn(0).values()[row] = t;
            b.objectColumn(1).values()[row] = rows[i + 1];
            b.intColumn(2).values()[row] = ((Number) rows[i + 2]).intValue();
            b.longColumn(3).values()[row] = ((Number) rows[i + 3]).longValue();
            b.doubleColumn(4).values()[row] = ((Number) rows[i + 4]).doubleValue();
        }
        return b;
    }

    private static Batch watermark(long t) {
        Batch b = Batch.create(S, 4);
        b.add(EventKind.WATERMARK, t, 0);
        return b;
    }

    private static List<String> run(Operator op, Recorder out, Batch in, long wm) {
        op.connect(out);
        ((Receiver) op).onBatch(in);
        ((Receiver) op).onBatch(watermark(wm));
        return out.rows;
    }

    @Test
    void avgOfEachNumericTypeIsADouble() {
        TumblingAggregate agg = TumblingAggregate.from(S).size(10)
                .avg("ai", "i").avg("al", "l").avg("ad", "d").build();
        for (int c = 0; c < 3; c++) {
            assertEquals(ColumnType.DOUBLE, agg.outputSchema().type(c));
        }
        List<String> rows = run(agg, new Recorder(),
                events(1, "a", 1, 10, 0.5, 2, "a", 2, 20, 1.0, 3, "a", 4, 33, 2.0), 10);
        assertEquals(List.of("2.3333333333333335|21.0|1.1666666666666667"), rows);
    }

    @Test
    void avgOfASingleEventIsItsValue() {
        TumblingAggregate agg = TumblingAggregate.from(S).size(10).avg("ai", "i").avg("ad", "d").count("n").build();
        assertEquals(List.of("7.0|2.5|1"), run(agg, new Recorder(), events(1, "a", 7, 0, 2.5), 10));
    }

    @Test
    void avgWithGroupingKeysIsPerGroupAndPerWindow() {
        TumblingAggregate agg = TumblingAggregate.from(S).size(10).groupBy("name").avg("m", "l").build();
        assertEquals(List.of("a|15.0", "b|7.0", "a|100.0"), run(agg, new Recorder(),
                events(1, "a", 0, 10, 0, 2, "b", 0, 7, 0, 3, "a", 0, 20, 0, 12, "a", 0, 100, 0), 20));
    }

    @Test
    void stringMinAndMaxAcrossAWindow() {
        TumblingAggregate agg = TumblingAggregate.from(S).size(10).min("lo", "name").max("hi", "name").build();
        assertEquals(ColumnType.OBJECT, agg.outputSchema().type(0));
        assertEquals(String.class, agg.outputSchema().javaType(1));
        assertEquals(List.of("kiwi|pear", "zed|zed"), run(agg, new Recorder(),
                events(1, "pear", 0, 0, 0, 2, "kiwi", 0, 0, 0, 3, "melon", 0, 0, 0, 11, "zed", 0, 0, 0), 20));
    }

    @Test
    void stringMinAndMaxWithGroupingKeys() {
        TumblingAggregate agg = TumblingAggregate.from(S).size(10).groupBy("i").min("lo", "name")
                .max("hi", "name").build();
        assertEquals(List.of("1|apple|cherry", "2|zed|zed"), run(agg, new Recorder(),
                events(1, "cherry", 1, 0, 0, 2, "apple", 1, 0, 0, 3, "zed", 2, 0, 0, 4, "banana", 1, 0, 0), 10));
    }

    @Test
    void minAndMaxOverTimestampColumns() {
        TumblingAggregate agg = TumblingAggregate.from(S).size(10).min("first", "ts").max("last", "ts").build();
        assertEquals(List.of("3|8"), run(agg, new Recorder(),
                events(8, "a", 0, 0, 0, 3, "a", 0, 0, 0, 5, "a", 0, 0, 0), 10));
    }

    @Test
    void existingAggregatesAreUnchanged() {
        TumblingAggregate agg = TumblingAggregate.from(S).size(10).count("n").sum("si", "i").sum("sd", "d")
                .min("li", "i").max("ml", "l").build();
        assertEquals(List.of("3|7|3.5|1|33"), run(agg, new Recorder(),
                events(1, "a", 1, 10, 0.5, 2, "a", 2, 20, 1.0, 3, "a", 4, 33, 2.0), 10));
    }

    @Test
    void hoppingWindowsSupportTheNewAggregates() {
        HoppingAggregate agg = HoppingAggregate.from(S).size(10).slide(5).avg("m", "l")
                .min("lo", "name").max("hi", "name").build();
        // Windows [-5,5) holds only the first event, [0,10) both, [5,15) only the second.
        assertEquals(List.of("10.0|a|a", "15.0|a|b", "20.0|b|b"), run(agg, new Recorder(),
                events(1, "a", 0, 10, 0, 7, "b", 0, 20, 0), 15));
    }

    @Test
    void sessionWindowsSupportTheNewAggregates() {
        SessionAggregate agg = SessionAggregate.from(S).gap(5).avg("m", "i")
                .min("lo", "name").max("hi", "name").build();
        assertEquals(List.of("3.0|a|c", "10.0|z|z"), run(agg, new Recorder(),
                events(1, "c", 2, 0, 0, 2, "a", 4, 0, 0, 30, "z", 10, 0, 0), 100));
    }

    @Test
    void rejectsColumnsThatCannotBeAggregated() {
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(S).sum("x", "name"));
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(S).avg("x", "name"));
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(S).avg("x", "flag"));
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(S).min("x", "flag"));
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(S).max("x", "other"));
        assertThrows(SchemaException.class, () -> TumblingAggregate.from(S).min("x", "nope"));
        SchemaException e = assertThrows(SchemaException.class, () -> TumblingAggregate.from(S).min("x", "other"));
        assertEquals(true, e.getMessage().contains("other") && e.getMessage().contains("String"));
    }
}
