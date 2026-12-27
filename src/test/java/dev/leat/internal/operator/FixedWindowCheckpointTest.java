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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * Saving a window aggregate and restoring it into a new one must make no difference to what it sends
 * on, compared as raw batches including the watermark rows that a query's results never show.
 */
class FixedWindowCheckpointTest {

    private static final Schema INPUT = Schema.builder().addObject("k", String.class).addDouble("v", true).build();

    private sealed interface Step permits Row, Mark {}

    private record Row(long ts, String k, Double v) implements Step {}

    private record Mark(long time) implements Step {}

    private static Supplier<FixedWindowAggregate> tumbling() {
        return () -> TumblingAggregate.from(INPUT).size(10).groupBy("k").count("n").sum("s", "v").min("lo", "v")
                .max("hi", "v").build();
    }

    private static Supplier<FixedWindowAggregate> hopping() {
        return () -> HoppingAggregate.from(INPUT).size(10).slide(4).groupBy("k").count("n").avg("a", "v").build();
    }

    private static Supplier<FixedWindowAggregate> textual() {
        return () -> TumblingAggregate.from(INPUT).size(10).groupBy("k").min("lo", "k").max("hi", "k").build();
    }

    private static List<String> render(Batch batch) {
        List<String> lines = new ArrayList<>();
        for (int r = 0; r < batch.count(); r++) {
            StringBuilder sb = new StringBuilder(batch.kind(r) + " " + batch.syncTimes()[r] + " " + batch.otherTimes()[r]);
            if (batch.kind(r) != EventKind.WATERMARK) {
                Schema schema = batch.schema();
                for (int c = 0; c < schema.size(); c++) {
                    sb.append(' ');
                    if (batch.column(c).isNull(r)) {
                        sb.append("null");
                        continue;
                    }
                    sb.append(switch (schema.type(c)) {
                        case LONG -> batch.longColumn(c).values()[r];
                        case INT -> batch.intColumn(c).values()[r];
                        case DOUBLE -> batch.doubleColumn(c).values()[r];
                        case BOOLEAN -> batch.booleanColumn(c).values()[r];
                        case OBJECT -> batch.objectColumn(c).values()[r];
                    });
                }
            }
            lines.add(sb.toString());
        }
        return lines;
    }

    private static FixedWindowAggregate rig(Supplier<FixedWindowAggregate> make, List<String> into) {
        FixedWindowAggregate op = make.get();
        Receiver sink = batch -> {
            into.addAll(render(batch));
            batch.release();
        };
        op.connect(sink);
        return op;
    }

    private static void apply(FixedWindowAggregate op, Step step) {
        Batch batch = Batch.create(INPUT, 1);
        if (step instanceof Row row) {
            int r = batch.add(EventKind.INTERVAL, row.ts(), row.ts() + 1);
            batch.objectColumn(0).values()[r] = row.k();
            if (row.v() == null) {
                batch.column(1).nulls().set(r);
            } else {
                batch.doubleColumn(1).values()[r] = row.v();
            }
        } else {
            batch.add(EventKind.WATERMARK, ((Mark) step).time(), 0);
        }
        op.onBatch(batch);
    }

    /** Rows in time order with a watermark now and then that stays behind the rows still to come. */
    private static List<Step> steps(long seed) {
        Random random = new Random(seed);
        List<Step> steps = new ArrayList<>();
        long time = 0;
        for (int i = 0; i < 300; i++) {
            time += random.nextInt(3);
            if (random.nextInt(12) == 0) {
                steps.add(new Mark(time));
            } else {
                steps.add(new Row(time, "k" + random.nextInt(4), random.nextInt(4) == 0 ? null : (double) random.nextInt(50)));
            }
        }
        steps.add(new Mark(Validity.FOREVER));
        return steps;
    }

    private static byte[] save(FixedWindowAggregate op) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        op.saveState(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    private static void restore(FixedWindowAggregate op, byte[] state) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(state));
        op.restoreState(in);
        assertEquals(0, in.available(), "the whole state is read");
    }

    private static void check(Supplier<FixedWindowAggregate> make) throws IOException {
        for (long seed = 1; seed <= 3; seed++) {
            List<Step> steps = steps(seed);
            List<String> expected = new ArrayList<>();
            FixedWindowAggregate whole = rig(make, expected);
            steps.forEach(step -> apply(whole, step));
            for (int split = 0; split <= steps.size(); split += 11) {
                List<String> actual = new ArrayList<>();
                FixedWindowAggregate first = rig(make, actual);
                for (Step step : steps.subList(0, split)) {
                    apply(first, step);
                }
                byte[] state = save(first);
                FixedWindowAggregate second = rig(make, actual);
                restore(second, state);
                for (Step step : steps.subList(split, steps.size())) {
                    apply(second, step);
                }
                assertEquals(expected, actual, "split at " + split);
            }
        }
    }

    @Test
    void aRestoredTumblingAggregateSendsOnExactlyWhatAnUninterruptedOneWould() throws IOException {
        check(tumbling());
    }

    @Test
    void aRestoredHoppingAggregateSendsOnExactlyWhatAnUninterruptedOneWould() throws IOException {
        check(hopping());
    }

    @Test
    void textMinAndMaxAreRestored() throws IOException {
        check(textual());
    }

    @Test
    void aRestoredAggregateStillRefusesAnEventBehindTheWatermarkItAlreadySaw() throws IOException {
        FixedWindowAggregate first = rig(tumbling(), new ArrayList<>());
        apply(first, new Row(5, "a", 1.0));
        apply(first, new Mark(20));
        FixedWindowAggregate second = rig(tumbling(), new ArrayList<>());
        restore(second, save(first));
        assertThrows(IllegalStateException.class, () -> apply(second, new Row(19, "a", 1.0)));
    }

    @Test
    void aRestoredAggregateDoesNotRepeatAWatermarkItAlreadySent() throws IOException {
        List<String> before = new ArrayList<>();
        FixedWindowAggregate first = rig(tumbling(), before);
        apply(first, new Row(5, "a", 1.0));
        apply(first, new Mark(12));
        int sent = before.size();
        List<String> after = new ArrayList<>();
        FixedWindowAggregate second = rig(tumbling(), after);
        restore(second, save(first));
        apply(second, new Mark(13));
        apply(second, new Mark(12));
        assertEquals(List.of(), after, "13 stays inside the same window grid as 12, and 12 is not an advance");
        assertEquals(true, sent > 0);
    }

    @Test
    void aNegativeGroupCountIsRefused() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeLong(0);
        out.writeLong(0);
        out.writeInt(1);
        out.writeLong(10);
        out.writeInt(-1);
        FixedWindowAggregate op = rig(tumbling(), new ArrayList<>());
        IOException e = assertThrows(IOException.class, () -> restore(op, bytes.toByteArray()));
        assertEquals(true, e.getMessage().contains("negative"), e.getMessage());
    }

    @Test
    void restoringIntoAnAggregateThatAlreadyHoldsWindowsIsRefused() throws IOException {
        FixedWindowAggregate first = rig(tumbling(), new ArrayList<>());
        apply(first, new Row(5, "a", 1.0));
        byte[] state = save(first);
        FixedWindowAggregate second = rig(tumbling(), new ArrayList<>());
        apply(second, new Row(5, "a", 1.0));
        assertThrows(IllegalStateException.class, () -> restore(second, state));
    }
}
