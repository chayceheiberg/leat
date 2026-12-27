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
package dev.leat.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Records nested in records become flattened, dotted columns. */
class NestedRecordSchemaTest {

    record Venue(String name, String country) {}

    record Trade(long ts, Venue venue, double price) {}

    record Inner(String s, double d) {}

    record Mid(Inner inner, int n) {}

    record Outer(long id, Mid mid) {}

    record Pair(long ts, Venue from, Venue to) {}

    record Strict(long ts, @NonNull Venue venue) {}

    record StrictLeaves(long ts, @NonNull Leaves leaves) {}

    record Leaves(long count, @NonNull String name, String note, Long maybe, @NonNull Long sure, Instant when) {}

    record Loose(long ts, Leaves leaves) {}

    record Flags(boolean on, int count, double ratio, long total) {}

    record HoldsFlags(long ts, Flags flags) {}

    record StrictInLoose(Wrapper wrapper) {}

    record Wrapper(@NonNull Leaves leaves) {}

    record WithList(long ts, List<Venue> venues, Instant when) {}

    record Hollow() {}

    record HoldsHollow(long ts, Hollow hollow) {}

    record Node(long id, Node next) {}

    record A(long id, B b) {}

    record B(A a) {}

    record Tiny(short s) {}

    record HoldsTiny(long ts, Tiny tiny) {}

    record NonNullObject(@NonNull List<String> tags) {}

    record HoldsNonNullObject(long ts, NonNullObject inner) {}

    @Test
    void aNestedRecordBecomesColumnsNamedWithThePathInDeclarationOrder() {
        Schema s = Schema.of(Trade.class);
        assertEquals(List.of("ts", "venue.name", "venue.country", "price"), names(s));
        assertEquals(ColumnType.LONG, s.type(0));
        assertEquals(ColumnType.OBJECT, s.type(1));
        assertEquals(String.class, s.javaType(1));
        assertEquals(ColumnType.DOUBLE, s.type(3));
    }

    @Test
    void nestingFollowsAnyDepthDepthFirst() {
        assertEquals(List.of("id", "mid.inner.s", "mid.inner.d", "mid.n"), names(Schema.of(Outer.class)));
    }

    @Test
    void theSameRecordTypeUsedTwiceIsNotACycle() {
        assertEquals(List.of("ts", "from.name", "from.country", "to.name", "to.country"), names(Schema.of(Pair.class)));
    }

    @Test
    void everyColumnUnderAnUnmarkedRecordIsNullableWhateverItsType() {
        Schema s = Schema.of(Loose.class);
        assertEquals(false, s.isNullable(0), "top-level long");
        for (int i = 1; i < s.size(); i++) {
            assertEquals(true, s.isNullable(i), s.name(i));
        }
        assertEquals(ColumnType.LONG, s.type(1), "a nullable long column is still a long column");
        assertEquals(Schema.builder().addLong("ts").addLong("leaves.count", true)
                .addObject("leaves.name", String.class, true).addObject("leaves.note", String.class, true)
                .addLong("leaves.maybe", true).addLong("leaves.sure", true)
                .addObject("leaves.when", Instant.class, true).build(), s);
    }

    @Test
    void nestedPrimitivesOfEveryKindBecomeNullableColumnsOfTheirOwnType() {
        Schema s = Schema.of(HoldsFlags.class);
        assertEquals(ColumnType.BOOLEAN, s.type(1));
        assertEquals(ColumnType.INT, s.type(2));
        assertEquals(ColumnType.DOUBLE, s.type(3));
        assertEquals(ColumnType.LONG, s.type(4));
        for (int i = 1; i <= 4; i++) {
            assertEquals(true, s.isNullable(i), s.name(i));
        }
    }

    @Test
    void aNonNullRecordLeavesItsColumnsWithTheirOwnNullability() {
        Schema s = Schema.of(StrictLeaves.class);
        assertEquals(false, s.isNullable(s.indexOf("leaves.count")), "primitive");
        assertEquals(false, s.isNullable(s.indexOf("leaves.name")), "@NonNull String");
        assertEquals(true, s.isNullable(s.indexOf("leaves.note")), "plain String");
        assertEquals(true, s.isNullable(s.indexOf("leaves.maybe")), "plain Long");
        assertEquals(false, s.isNullable(s.indexOf("leaves.sure")), "@NonNull Long");
        assertEquals(true, s.isNullable(s.indexOf("leaves.when")), "any other class");
    }

    @Test
    void aNonNullRecordOnlyHelpsIfEveryRecordAboveItIsAlsoNonNull() {
        Schema s = Schema.of(StrictInLoose.class);
        assertEquals(true, s.isNullable(s.indexOf("wrapper.leaves.count")), "wrapper itself may be null");
        assertEquals(true, s.isNullable(s.indexOf("wrapper.leaves.name")));
    }

    @Test
    void aNonNullRecordDoesNotMakeItsUnmarkedStringsNonNull() {
        Schema s = Schema.of(Strict.class);
        assertEquals(true, s.isNullable(s.indexOf("venue.name")), "a String is nullable unless marked");
        assertEquals(false, s.isNullable(0));
    }

    @Test
    void onlyComponentsDeclaredAsRecordsAreFlattened() {
        Schema s = Schema.of(WithList.class);
        assertEquals(List.of("ts", "venues", "when"), names(s));
        assertEquals(List.class, s.javaType(1));
        assertEquals(Instant.class, s.javaType(2));
    }

    @Test
    void aFlatRecordIsUnchanged() {
        record Flat(long ts, String symbol, double price) {}
        assertEquals(Schema.builder().addLong("ts").addObject("symbol", String.class).addDouble("price").build(),
                Schema.of(Flat.class));
    }

    @Test
    void aNestedRecordWithNoComponentsIsRejectedWithItsPath() {
        SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(HoldsHollow.class));
        assertTrue(e.getMessage().contains("'hollow'") && e.getMessage().contains("no components"), e.getMessage());
    }

    @Test
    void aRecordThatContainsItselfIsRejectedWithItsPath() {
        SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(Node.class));
        assertTrue(e.getMessage().contains("'next'") && e.getMessage().contains("contains it"), e.getMessage());
    }

    @Test
    void aCycleThroughAnotherRecordIsRejectedWithTheFullPath() {
        SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(A.class));
        assertTrue(e.getMessage().contains("'b.a'"), e.getMessage());
    }

    @Test
    void aProblemInANestedComponentNamesTheFullPath() {
        SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(HoldsTiny.class));
        assertTrue(e.getMessage().contains("'tiny.s'") && e.getMessage().contains("no column type"), e.getMessage());
        e = assertThrows(SchemaException.class, () -> Schema.of(HoldsNonNullObject.class));
        assertTrue(e.getMessage().contains("'inner.tags'") && e.getMessage().contains("@NonNull"), e.getMessage());
    }

    @Test
    void theColumnsCanBeFoundByTheirDottedNames() {
        Schema s = Schema.of(Trade.class);
        assertEquals(2, s.indexOf("venue.country"));
        assertThrows(SchemaException.class, () -> s.indexOf("venue"), "the record itself is not a column");
    }

    private static List<String> names(Schema s) {
        return java.util.stream.IntStream.range(0, s.size()).mapToObj(s::name).toList();
    }
}
