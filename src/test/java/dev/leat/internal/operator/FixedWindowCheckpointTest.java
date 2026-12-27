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

import static dev.leat.internal.operator.OperatorCheckpointSupport.INPUT;
import static dev.leat.internal.operator.OperatorCheckpointSupport.apply;
import static dev.leat.internal.operator.OperatorCheckpointSupport.check;
import static dev.leat.internal.operator.OperatorCheckpointSupport.restore;
import static dev.leat.internal.operator.OperatorCheckpointSupport.rig;
import static dev.leat.internal.operator.OperatorCheckpointSupport.save;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.leat.internal.operator.OperatorCheckpointSupport.Mark;
import dev.leat.internal.operator.OperatorCheckpointSupport.Row;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * Saving a window aggregate and restoring it into a new one must make no difference to what it sends
 * on, compared as raw batches including the watermark rows that a query's results never show.
 */
class FixedWindowCheckpointTest {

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
