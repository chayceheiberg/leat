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
import dev.leat.internal.operator.OperatorCheckpointSupport.Step;
import dev.leat.time.Validity;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** Saving a session aggregate and restoring it into a new one changes nothing about what it sends on. */
class SessionCheckpointTest {

    private static Supplier<SessionAggregate> sessions(long gap) {
        return () -> SessionAggregate.from(INPUT).gap(gap).groupBy("k").count("n").sum("s", "v").min("lo", "v")
                .max("hi", "v").build();
    }

    @Test
    void aRestoredSessionAggregateSendsOnExactlyWhatAnUninterruptedOneWould() throws IOException {
        check(sessions(3));
        check(sessions(6));
    }

    @Test
    void textMinAndMaxAreRestored() throws IOException {
        check(() -> SessionAggregate.from(INPUT).gap(4).groupBy("k").min("lo", "k").max("hi", "k").build());
    }

    @Test
    void aSessionClosedButWaitingForAnEarlierOneIsCarriedAcrossTheCheckpoint() throws IOException {
        // Key a's first session is closed by its second event, but key b's session started earlier and
        // is still open, so a's first session cannot go out yet.
        List<Step> steps = List.of(new Row(0, "b", 1.0), new Row(1, "a", 2.0), new Row(2, "a", 3.0),
                new Row(20, "a", 4.0), new Mark(10), new Row(21, "b", 5.0), new Mark(30), new Row(31, "a", 6.0),
                new Mark(50), new Mark(Validity.FOREVER));
        check(sessions(5), steps, 1);
    }

    @Test
    void sessionsThatStartAtTheSameTimeKeepTheirOrder() throws IOException {
        List<Step> steps = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            steps.add(new Row(5, "k" + i, (double) i));
        }
        for (int i = 0; i < 6; i++) {
            steps.add(new Row(50, "k" + i, (double) i));
        }
        steps.add(new Mark(Validity.FOREVER));
        check(sessions(10), steps, 1);
    }

    @Test
    void aRestoredAggregateStillRefusesAnEventBehindTheWatermarkItAlreadySaw() throws IOException {
        SessionAggregate first = rig(sessions(5), new ArrayList<>());
        apply(first, new Row(5, "a", 1.0));
        apply(first, new Mark(20));
        SessionAggregate second = rig(sessions(5), new ArrayList<>());
        restore(second, save(first));
        assertThrows(IllegalStateException.class, () -> apply(second, new Row(19, "a", 1.0)));
    }

    @Test
    void aRestoredSessionKeepsGrowingAndOneEarlierThanItsLastEventIsRefused() throws IOException {
        SessionAggregate first = rig(sessions(5), new ArrayList<>());
        apply(first, new Row(10, "a", 1.0));
        SessionAggregate second = rig(sessions(5), new ArrayList<>());
        restore(second, save(first));
        assertThrows(IllegalStateException.class, () -> apply(second, new Row(9, "a", 1.0)));
    }

    @Test
    void aRestoredAggregateDoesNotRepeatAWatermarkItAlreadySent() throws IOException {
        List<String> before = new ArrayList<>();
        SessionAggregate first = rig(sessions(5), before);
        apply(first, new Row(5, "a", 1.0));
        apply(first, new Mark(7));
        assertEquals(false, before.isEmpty());
        List<String> after = new ArrayList<>();
        SessionAggregate second = rig(sessions(5), after);
        restore(second, save(first));
        apply(second, new Mark(7));
        apply(second, new Mark(6));
        assertEquals(List.of(), after, "neither is an advance");
    }

    @Test
    void aNegativeSessionCountIsRefused() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeLong(0);
        out.writeLong(0);
        out.writeLong(0);
        out.writeInt(-1);
        SessionAggregate op = rig(sessions(5), new ArrayList<>());
        IOException e = assertThrows(IOException.class, () -> restore(op, bytes.toByteArray()));
        assertEquals(true, e.getMessage().contains("negative"), e.getMessage());
    }

    @Test
    void restoringIntoAnAggregateThatAlreadyHoldsSessionsIsRefused() throws IOException {
        SessionAggregate first = rig(sessions(5), new ArrayList<>());
        apply(first, new Row(5, "a", 1.0));
        byte[] state = save(first);
        SessionAggregate second = rig(sessions(5), new ArrayList<>());
        apply(second, new Row(5, "a", 1.0));
        assertThrows(IllegalStateException.class, () -> restore(second, state));
    }

    /** Reads the session sections of a saved count-per-key aggregate: (seq, start, last, key) for each. */
    private static List<List<Object>> sessionsIn(byte[] state, int section) throws IOException {
        java.io.DataInputStream in = new java.io.DataInputStream(new java.io.ByteArrayInputStream(state));
        in.readLong();
        in.readLong();
        in.readLong();
        List<List<Object>> found = new ArrayList<>();
        for (int s = 0; s <= section; s++) {
            found.clear();
            int count = in.readInt();
            for (int i = 0; i < count; i++) {
                long seq = in.readLong();
                long start = in.readLong();
                long last = in.readLong();
                Object key = dev.leat.internal.checkpoint.Values.read(in);
                // One COUNT aggregate: three longs and an object slot.
                in.readLong();
                in.readLong();
                in.readLong();
                dev.leat.internal.checkpoint.Values.read(in);
                found.add(List.of(seq, start, last, key == null ? "null" : key));
            }
        }
        return found;
    }

    @Test
    void sessionsAreWrittenInTheOrderTheyWereCreatedWhateverTheirKeysHashTo() throws IOException {
        Supplier<SessionAggregate> counting = () -> SessionAggregate.from(INPUT).gap(5).groupBy("k").count("n").build();
        SessionAggregate op = rig(counting, new ArrayList<>());
        // Created in this order; a hash map would hold them in another.
        String[] keys = {"k9", "k1", "k7", "k3", "k5", "k0"};
        // Starts go down, so the queue of closed sessions does not hold them in creation order either.
        for (int i = 0; i < keys.length; i++) {
            apply(op, new Row(60 - 10 * i, keys[i], 1.0));
        }
        for (int i = 0; i < keys.length; i++) {
            // A second event a gap later closes the key's first session without emitting it.
            apply(op, new Row(100 + i, keys[i], 1.0));
        }
        byte[] state = save(op);
        List<List<Object>> open = sessionsIn(state, 0);
        List<List<Object>> closed = sessionsIn(state, 1);
        assertEquals(List.of(6L, 7L, 8L, 9L, 10L, 11L), open.stream().map(s -> s.get(0)).toList());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L), closed.stream().map(s -> s.get(0)).toList());
        assertEquals(List.of("k9", "k1", "k7", "k3", "k5", "k0"), closed.stream().map(s -> s.get(3)).toList());
    }

    @Test
    void theSameStateAlwaysGivesTheSameBytes() throws IOException {
        SessionAggregate op = rig(sessions(3), new ArrayList<>());
        for (Step step : OperatorCheckpointSupport.steps(4).subList(0, 150)) {
            apply(op, step);
        }
        byte[] first = save(op);
        SessionAggregate copy = rig(sessions(3), new ArrayList<>());
        restore(copy, first);
        org.junit.jupiter.api.Assertions.assertArrayEquals(first, save(copy));
    }
}
